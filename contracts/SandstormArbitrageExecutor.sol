// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

// Compiled in CI with the pinned Solidity 0.8.24 compiler.

/// @notice Owner-operated, pre-funded atomic two-venue arbitrage executor.
/// @dev No flash loans, arbitrary calls, mempool targeting, or transaction submission.
interface IERC20Minimal {
    function balanceOf(address account) external view returns (uint256);
    function approve(address spender, uint256 amount) external returns (bool);
    function transfer(address to, uint256 amount) external returns (bool);
    function transferFrom(address from, address to, uint256 amount) external returns (bool);
}

interface IV2RouterMinimal {
    function swapExactTokensForTokens(
        uint256 amountIn,
        uint256 amountOutMin,
        address[] calldata path,
        address to,
        uint256 deadline
    ) external returns (uint256[] memory amounts);
}

interface IV3RouterMinimal {
    struct ExactInputSingleParams {
        address tokenIn;
        address tokenOut;
        uint24 fee;
        address recipient;
        uint256 amountIn;
        uint256 amountOutMinimum;
        uint160 sqrtPriceLimitX96;
    }

    function exactInputSingle(ExactInputSingleParams calldata params)
        external
        payable
        returns (uint256 amountOut);
}

contract SandstormArbitrageExecutor {
    address public owner;
    mapping(address => bool) public approvedV2Router;
    mapping(address => bool) public approvedV3Router;
    uint256 private entered;

    error Unauthorized();
    error InvalidAddress();
    error InvalidAmount();
    error RouterNotApproved();
    error Expired();
    error ReentrantCall();
    error SwapFailed();
    error InsufficientProfit(uint256 actual, uint256 required);
    error TokenTransferFailed();

    event OwnerChanged(address indexed previousOwner, address indexed newOwner);
    event RouterApproval(address indexed router, bool isV3, bool approved);
    event ArbitrageExecuted(
        address indexed tokenIn,
        address indexed intermediateToken,
        uint256 amountIn,
        uint256 amountOut,
        uint256 profit,
        bool firstVenueIsV3
    );
    event TokenWithdrawn(address indexed token, address indexed to, uint256 amount);

    modifier onlyOwner() {
        if (msg.sender != owner) revert Unauthorized();
        _;
    }

    modifier nonReentrant() {
        if (entered != 0) revert ReentrantCall();
        entered = 1;
        _;
        entered = 0;
    }

    constructor(address initialOwner) {
        if (initialOwner == address(0)) revert InvalidAddress();
        owner = initialOwner;
        emit OwnerChanged(address(0), initialOwner);
    }

    function setOwner(address newOwner) external onlyOwner {
        if (newOwner == address(0)) revert InvalidAddress();
        emit OwnerChanged(owner, newOwner);
        owner = newOwner;
    }

    function setV2Router(address router, bool approved) external onlyOwner {
        if (router == address(0)) revert InvalidAddress();
        approvedV2Router[router] = approved;
        emit RouterApproval(router, false, approved);
    }

    function setV3Router(address router, bool approved) external onlyOwner {
        if (router == address(0)) revert InvalidAddress();
        approvedV3Router[router] = approved;
        emit RouterApproval(router, true, approved);
    }

    /// @notice Execute V2 tokenIn -> intermediate, then V3 intermediate -> tokenIn.
    function executeV2ThenV3(
        address v2Router,
        address v3Router,
        address tokenIn,
        address intermediateToken,
        uint24 v3Fee,
        uint256 amountIn,
        uint256 minIntermediateOut,
        uint256 minFinalOut,
        uint256 minProfit,
        uint256 deadline
    ) external onlyOwner nonReentrant returns (uint256 finalOut, uint256 profit) {
        if (!approvedV2Router[v2Router] || !approvedV3Router[v3Router]) revert RouterNotApproved();
        return _execute(
            v2Router, v3Router, tokenIn, intermediateToken, v3Fee,
            amountIn, minIntermediateOut, minFinalOut, minProfit, deadline, false
        );
    }

    /// @notice Execute V3 tokenIn -> intermediate, then V2 intermediate -> tokenIn.
    function executeV3ThenV2(
        address v3Router,
        address v2Router,
        address tokenIn,
        address intermediateToken,
        uint24 v3Fee,
        uint256 amountIn,
        uint256 minIntermediateOut,
        uint256 minFinalOut,
        uint256 minProfit,
        uint256 deadline
    ) external onlyOwner nonReentrant returns (uint256 finalOut, uint256 profit) {
        if (!approvedV3Router[v3Router] || !approvedV2Router[v2Router]) revert RouterNotApproved();
        return _execute(
            v2Router, v3Router, tokenIn, intermediateToken, v3Fee,
            amountIn, minIntermediateOut, minFinalOut, minProfit, deadline, true
        );
    }


    /// @notice Execute a V3-to-V3 round trip using independently approved routers and fee tiers.
    function executeV3ThenV3(
        address firstV3Router,
        address secondV3Router,
        address tokenIn,
        address intermediateToken,
        uint24 firstV3Fee,
        uint24 secondV3Fee,
        uint256 amountIn,
        uint256 minIntermediateOut,
        uint256 minFinalOut,
        uint256 minProfit,
        uint256 deadline
    ) external onlyOwner nonReentrant returns (uint256 finalOut, uint256 profit) {
        if (!approvedV3Router[firstV3Router] || !approvedV3Router[secondV3Router]) {
            revert RouterNotApproved();
        }
        if (tokenIn == address(0) || intermediateToken == address(0) ||
            tokenIn == intermediateToken) revert InvalidAddress();
        if (amountIn == 0 || minIntermediateOut == 0 || minFinalOut == 0 || minProfit == 0) {
            revert InvalidAmount();
        }
        if (deadline < block.timestamp) revert Expired();

        uint256 startingBalance = IERC20Minimal(tokenIn).balanceOf(address(this));
        if (startingBalance < amountIn) revert InvalidAmount();

        _approve(tokenIn, firstV3Router, amountIn);
        uint256 intermediateOut = IV3RouterMinimal(firstV3Router).exactInputSingle(
            IV3RouterMinimal.ExactInputSingleParams({
                tokenIn: tokenIn, tokenOut: intermediateToken, fee: firstV3Fee,
                recipient: address(this), amountIn: amountIn,
                amountOutMinimum: minIntermediateOut, sqrtPriceLimitX96: 0
            })
        );
        _safeApprove(tokenIn, firstV3Router, 0);
        if (intermediateOut == 0 || intermediateOut < minIntermediateOut) revert SwapFailed();

        _approve(intermediateToken, secondV3Router, intermediateOut);
        finalOut = IV3RouterMinimal(secondV3Router).exactInputSingle(
            IV3RouterMinimal.ExactInputSingleParams({
                tokenIn: intermediateToken, tokenOut: tokenIn, fee: secondV3Fee,
                recipient: address(this), amountIn: intermediateOut,
                amountOutMinimum: minFinalOut, sqrtPriceLimitX96: 0
            })
        );
        _safeApprove(intermediateToken, secondV3Router, 0);

        if (finalOut < minFinalOut) revert SwapFailed();
        uint256 endingBalance = IERC20Minimal(tokenIn).balanceOf(address(this));
        if (endingBalance < startingBalance) revert SwapFailed();
        profit = endingBalance - startingBalance;
        if (profit < minProfit) revert InsufficientProfit(profit, minProfit);
        emit ArbitrageExecuted(tokenIn, intermediateToken, amountIn, finalOut, profit, true);
    }

    function _execute(
        address v2Router,
        address v3Router,
        address tokenIn,
        address intermediateToken,
        uint24 v3Fee,
        uint256 amountIn,
        uint256 minIntermediateOut,
        uint256 minFinalOut,
        uint256 minProfit,
        uint256 deadline,
        bool firstVenueIsV3
    ) private returns (uint256 finalOut, uint256 profit) {
        if (
            tokenIn == address(0) || intermediateToken == address(0) ||
            tokenIn == intermediateToken
        ) revert InvalidAddress();
        if (amountIn == 0) revert InvalidAmount();
        if (deadline < block.timestamp) revert Expired();

        uint256 startingBalance = IERC20Minimal(tokenIn).balanceOf(address(this));
        if (startingBalance < amountIn) revert InvalidAmount();

        uint256 intermediateOut;
        if (firstVenueIsV3) {
            _approve(tokenIn, v3Router, amountIn);
            intermediateOut = IV3RouterMinimal(v3Router).exactInputSingle(
                IV3RouterMinimal.ExactInputSingleParams({
                    tokenIn: tokenIn,
                    tokenOut: intermediateToken,
                    fee: v3Fee,
                    recipient: address(this),
                    amountIn: amountIn,
                    amountOutMinimum: minIntermediateOut,
                    sqrtPriceLimitX96: 0
                })
            );
            _safeApprove(tokenIn, v3Router, 0);
        } else {
            _approve(tokenIn, v2Router, amountIn);
            address[] memory firstPath = new address[](2);
            firstPath[0] = tokenIn;
            firstPath[1] = intermediateToken;
            uint256[] memory firstAmounts = IV2RouterMinimal(v2Router)
                .swapExactTokensForTokens(
                    amountIn, minIntermediateOut, firstPath, address(this), deadline
                );
            if (firstAmounts.length < 2) revert SwapFailed();
            intermediateOut = firstAmounts[firstAmounts.length - 1];
            _safeApprove(tokenIn, v2Router, 0);
        }
        if (intermediateOut < minIntermediateOut || intermediateOut == 0) revert SwapFailed();

        if (firstVenueIsV3) {
            _approve(intermediateToken, v2Router, intermediateOut);
            address[] memory secondPath = new address[](2);
            secondPath[0] = intermediateToken;
            secondPath[1] = tokenIn;
            uint256[] memory secondAmounts = IV2RouterMinimal(v2Router)
                .swapExactTokensForTokens(
                    intermediateOut, minFinalOut, secondPath, address(this), deadline
                );
            if (secondAmounts.length < 2) revert SwapFailed();
            finalOut = secondAmounts[secondAmounts.length - 1];
            _safeApprove(intermediateToken, v2Router, 0);
        } else {
            _approve(intermediateToken, v3Router, intermediateOut);
            finalOut = IV3RouterMinimal(v3Router).exactInputSingle(
                IV3RouterMinimal.ExactInputSingleParams({
                    tokenIn: intermediateToken,
                    tokenOut: tokenIn,
                    fee: v3Fee,
                    recipient: address(this),
                    amountIn: intermediateOut,
                    amountOutMinimum: minFinalOut,
                    sqrtPriceLimitX96: 0
                })
            );
            _safeApprove(intermediateToken, v3Router, 0);
        }

        if (finalOut < minFinalOut) revert SwapFailed();
        uint256 endingBalance = IERC20Minimal(tokenIn).balanceOf(address(this));
        if (endingBalance < startingBalance) revert SwapFailed();
        profit = endingBalance - startingBalance;
        if (profit < minProfit) revert InsufficientProfit(profit, minProfit);

        emit ArbitrageExecuted(
            tokenIn, intermediateToken, amountIn, finalOut, profit, firstVenueIsV3
        );
    }

    function withdrawToken(address token, address to, uint256 amount)
        external
        onlyOwner
        nonReentrant
    {
        if (token == address(0) || to == address(0)) revert InvalidAddress();
        _safeTransfer(token, to, amount);
        emit TokenWithdrawn(token, to, amount);
    }

    function _approve(address token, address spender, uint256 amount) private {
        // Reset first for tokens that require zero-before-nonzero approvals.
        _safeApprove(token, spender, 0);
        _safeApprove(token, spender, amount);
    }

    function _safeApprove(address token, address spender, uint256 amount) private {
        (bool ok, bytes memory data) = token.call(
            abi.encodeWithSelector(IERC20Minimal.approve.selector, spender, amount)
        );
        if (!ok || (data.length != 0 && !abi.decode(data, (bool)))) {
            revert TokenTransferFailed();
        }
    }

    function _safeTransfer(address token, address to, uint256 amount) private {
        (bool ok, bytes memory data) = token.call(
            abi.encodeWithSelector(IERC20Minimal.transfer.selector, to, amount)
        );
        if (!ok || (data.length != 0 && !abi.decode(data, (bool)))) {
            revert TokenTransferFailed();
        }
    }
}
