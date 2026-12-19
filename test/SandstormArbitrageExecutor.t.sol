// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

import "../contracts/SandstormArbitrageExecutor.sol";

contract MockToken is IERC20Minimal {
    mapping(address => uint256) public override balanceOf;
    mapping(address => mapping(address => uint256)) public allowance;

    function mint(address to, uint256 amount) external {
        balanceOf[to] += amount;
    }

    function approve(address spender, uint256 amount) external override returns (bool) {
        allowance[msg.sender][spender] = amount;
        return true;
    }

    function transfer(address to, uint256 amount) external override returns (bool) {
        require(balanceOf[msg.sender] >= amount, "balance");
        balanceOf[msg.sender] -= amount;
        balanceOf[to] += amount;
        return true;
    }

    function transferFrom(address from, address to, uint256 amount) external returns (bool) {
        uint256 allowed = allowance[from][msg.sender];
        require(allowed >= amount, "allowance");
        require(balanceOf[from] >= amount, "balance");
        if (allowed != type(uint256).max) allowance[from][msg.sender] = allowed - amount;
        balanceOf[from] -= amount;
        balanceOf[to] += amount;
        return true;
    }
}

contract MockV2Router is IV2RouterMinimal {
    uint256 public rateBps;

    constructor(uint256 rate) {
        rateBps = rate;
    }

    function swapExactTokensForTokens(
        uint256 amountIn,
        uint256 amountOutMin,
        address[] calldata path,
        address recipient,
        uint256
    ) external override returns (uint256[] memory amounts) {
        require(path.length == 2, "path");
        require(IERC20Minimal(path[0]).transferFrom(msg.sender, address(this), amountIn), "in");
        uint256 out = amountIn * rateBps / 10_000;
        require(out >= amountOutMin, "min");
        require(IERC20Minimal(path[1]).transfer(recipient, out), "out");
        amounts = new uint256[](2);
        amounts[0] = amountIn;
        amounts[1] = out;
    }
}

contract MockV2EmptyReturnRouter is IV2RouterMinimal {
    function swapExactTokensForTokens(
        uint256,
        uint256,
        address[] calldata,
        address,
        uint256
    ) external pure override returns (uint256[] memory amounts) {
        amounts = new uint256[](0);
    }
}

contract MockV3Router is IV3RouterMinimal {
    uint256 public rateBps;

    constructor(uint256 rate) {
        rateBps = rate;
    }

    function exactInputSingle(ExactInputSingleParams calldata params)
        external
        payable
        override
        returns (uint256 amountOut)
    {
        require(
            IERC20Minimal(params.tokenIn).transferFrom(
                msg.sender, address(this), params.amountIn
            ),
            "in"
        );
        amountOut = params.amountIn * rateBps / 10_000;
        require(amountOut >= params.amountOutMinimum, "min");
        require(IERC20Minimal(params.tokenOut).transfer(params.recipient, amountOut), "out");
    }
}

contract SandstormArbitrageExecutorTest {
    function _deploy(uint256 firstRate, uint256 secondRate)
        private
        returns (
            SandstormArbitrageExecutor executor,
            MockToken tokenA,
            MockToken tokenB,
            MockV2Router v2,
            MockV3Router v3
        )
    {
        executor = new SandstormArbitrageExecutor(address(this));
        tokenA = new MockToken();
        tokenB = new MockToken();
        v2 = new MockV2Router(firstRate);
        v3 = new MockV3Router(secondRate);

        executor.setV2Router(address(v2), true);
        executor.setV3Router(address(v3), true);
        tokenA.mint(address(executor), 1_000);
        tokenB.mint(address(v2), 2_000);
        tokenB.mint(address(v3), 2_000);
        tokenA.mint(address(v2), 2_000);
        tokenA.mint(address(v3), 2_000);
    }

    function testProfitableV2ThenV3Route() external {
        (
            SandstormArbitrageExecutor executor,
            MockToken tokenA,
            MockToken tokenB,
            MockV2Router v2,
            MockV3Router v3
        ) = _deploy(11_000, 10_000);

        (uint256 finalOut, uint256 profit) = executor.executeV2ThenV3(
            address(v2), address(v3), address(tokenA), address(tokenB),
            3_000, 1_000, 1_100, 1_100, 100, block.timestamp + 60
        );

        require(finalOut == 1_100, "final output");
        require(profit == 100, "profit");
        require(tokenA.balanceOf(address(executor)) == 1_100, "ending balance");
        require(tokenA.allowance(address(executor), address(v2)) == 0, "first allowance");
        require(tokenB.allowance(address(executor), address(v3)) == 0, "second allowance");
    }

    function testRejectsMalformedEmptyV2RouterReturnArray() external {
        (
            SandstormArbitrageExecutor executor,
            MockToken tokenA,
            MockToken tokenB,
            MockV2Router v2,
            MockV3Router v3
        ) = _deploy(11_000, 10_000);
        tokenB; v2; v3;
        MockV2EmptyReturnRouter emptyRouter = new MockV2EmptyReturnRouter();
        executor.setV2Router(address(emptyRouter), true);
        (bool success, bytes memory result) = address(executor).call(
            abi.encodeCall(
                executor.executeV2ThenV3,
                (
                    address(emptyRouter), address(v3), address(tokenA), address(tokenB),
                    uint24(3_000), uint256(1_000), uint256(1),
                    uint256(1), uint256(1), block.timestamp + 60
                )
            )
        );
        require(!success, "empty router return accepted");
        require(
            bytes4(result) == SandstormArbitrageExecutor.SwapFailed.selector,
            "wrong revert for malformed router return"
        );
        require(tokenA.balanceOf(address(executor)) == 1_000, "funds changed");
    }

    function testProfitableV3ThenV2Route() external {
        (
            SandstormArbitrageExecutor executor,
            MockToken tokenA,
            MockToken tokenB,
            MockV2Router v2,
            MockV3Router v3
        ) = _deploy(10_000, 11_000);

        (uint256 finalOut, uint256 profit) = executor.executeV3ThenV2(
            address(v3), address(v2), address(tokenA), address(tokenB),
            3_000, 1_000, 1_100, 1_100, 100, block.timestamp + 60
        );

        require(finalOut == 1_100, "final output");
        require(profit == 100, "profit");
        require(tokenA.balanceOf(address(executor)) == 1_100, "ending balance");
        require(tokenA.allowance(address(executor), address(v3)) == 0, "first allowance");
        require(tokenB.allowance(address(executor), address(v2)) == 0, "second allowance");
    }

    function testRouteRevertsWhenMinimumProfitIsNotMet() external {
        (
            SandstormArbitrageExecutor executor,
            MockToken tokenA,
            MockToken tokenB,
            MockV2Router v2,
            MockV3Router v3
        ) = _deploy(11_000, 10_000);

        (bool success,) = address(executor).call(
            abi.encodeCall(
                executor.executeV2ThenV3,
                (
                    address(v2), address(v3), address(tokenA), address(tokenB),
                    uint24(3_000), uint256(1_000), uint256(1_100),
                    uint256(1_100), uint256(101), block.timestamp + 60
                )
            )
        );

        require(!success, "expected minimum-profit revert");
        require(tokenA.balanceOf(address(executor)) == 1_000, "atomic rollback");
        require(tokenB.balanceOf(address(executor)) == 0, "intermediate rollback");
    }

    function testUnapprovedRouterCannotExecute() external {
        (
            SandstormArbitrageExecutor executor,
            MockToken tokenA,
            MockToken tokenB,
            MockV2Router v2,
            MockV3Router v3
        ) = _deploy(11_000, 10_000);
        executor.setV2Router(address(v2), false);
        (bool success,) = address(executor).call(
            abi.encodeCall(
                executor.executeV2ThenV3,
                (
                    address(v2), address(v3), address(tokenA), address(tokenB),
                    uint24(3_000), uint256(1_000), uint256(1_100),
                    uint256(1_100), uint256(1), block.timestamp + 60
                )
            )
        );
        require(!success, "unapproved router executed");
        require(tokenA.balanceOf(address(executor)) == 1_000, "funds changed");
    }

    function testExpiredDeadlineCannotExecute() external {
        (
            SandstormArbitrageExecutor executor,
            MockToken tokenA,
            MockToken tokenB,
            MockV2Router v2,
            MockV3Router v3
        ) = _deploy(11_000, 10_000);
        (bool success,) = address(executor).call(
            abi.encodeCall(
                executor.executeV2ThenV3,
                (
                    address(v2), address(v3), address(tokenA), address(tokenB),
                    uint24(3_000), uint256(1_000), uint256(1_100),
                    uint256(1_100), uint256(1), block.timestamp - 1
                )
            )
        );
        require(!success, "expired route executed");
        require(tokenA.balanceOf(address(executor)) == 1_000, "funds changed");
    }

    function testNonOwnerCannotWithdrawTokens() external {
        (
            SandstormArbitrageExecutor executor,
            MockToken tokenA,
            MockToken tokenB,
            MockV2Router v2,
            MockV3Router v3
        ) = _deploy(11_000, 10_000);
        // The extra fixtures are intentionally unused; only the executor's owner check matters.
        tokenB; v2; v3;
        executor.setOwner(address(0xBEEF));
        (bool success,) = address(executor).call(
            abi.encodeWithSignature(
                "withdrawToken(address,address,uint256)",
                address(tokenA), address(this), uint256(1_000)
            )
        );
        require(!success, "non-owner withdrew tokens");
        require(tokenA.balanceOf(address(executor)) == 1_000, "funds changed");
    }

    function testProfitableV3ThenV3RouteUsesIndependentRoutersAndFees() external {
        SandstormArbitrageExecutor executor = new SandstormArbitrageExecutor(address(this));
        MockToken tokenA = new MockToken();
        MockToken tokenB = new MockToken();
        MockV3Router firstV3 = new MockV3Router(11_000);
        MockV3Router secondV3 = new MockV3Router(10_000);
        executor.setV3Router(address(firstV3), true);
        executor.setV3Router(address(secondV3), true);
        tokenA.mint(address(executor), 1_000);
        tokenB.mint(address(firstV3), 2_000);
        tokenB.mint(address(secondV3), 2_000);
        tokenA.mint(address(secondV3), 2_000);

        (uint256 finalOut, uint256 profit) = executor.executeV3ThenV3(
            address(firstV3), address(secondV3), address(tokenA), address(tokenB),
            500, 3_000, 1_000, 1_100, 1_100, 100, block.timestamp + 60
        );
        require(finalOut == 1_100, "final output");
        require(profit == 100, "profit");
        require(tokenA.balanceOf(address(executor)) == 1_100, "ending balance");
        require(tokenA.allowance(address(executor), address(firstV3)) == 0, "first allowance");
        require(tokenB.allowance(address(executor), address(secondV3)) == 0, "second allowance");
    }

    function testV3ThenV3RejectsUnprofitableRouteAndRollsBack() external {
        SandstormArbitrageExecutor executor = new SandstormArbitrageExecutor(address(this));
        MockToken tokenA = new MockToken();
        MockToken tokenB = new MockToken();
        MockV3Router firstV3 = new MockV3Router(10_000);
        MockV3Router secondV3 = new MockV3Router(10_000);
        executor.setV3Router(address(firstV3), true);
        executor.setV3Router(address(secondV3), true);
        tokenA.mint(address(executor), 1_000);
        tokenB.mint(address(firstV3), 2_000);
        tokenB.mint(address(secondV3), 2_000);
        tokenA.mint(address(secondV3), 2_000);
        (bool success,) = address(executor).call(
            abi.encodeCall(executor.executeV3ThenV3, (
                address(firstV3), address(secondV3), address(tokenA), address(tokenB),
                uint24(500), uint24(3_000), uint256(1_000), uint256(1_000),
                uint256(1_000), uint256(1), block.timestamp + 60
            ))
        );
        require(!success, "unprofitable route accepted");
        require(tokenA.balanceOf(address(executor)) == 1_000, "atomic rollback");
        require(tokenB.balanceOf(address(executor)) == 0, "intermediate rollback");
    }

}
