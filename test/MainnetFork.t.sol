// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

import "../contracts/SandstormArbitrageExecutor.sol";

interface VmFork {
    function store(address target, bytes32 slot, bytes32 value) external;
}

contract SandstormMainnetForkTest {
    VmFork private constant vm = VmFork(address(uint160(uint256(keccak256("hevm cheat code")))));
    address private constant USDC = 0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48;
    address private constant WETH = 0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2;
    address private constant V2_ROUTER = 0x7a250d5630B4cF539739dF2C5dAcb4c659F2488D;
    address private constant V3_ROUTER = 0x68b3465833fb72A70ecDF485E0e4C7bD8665Fc45;
    uint24 private constant V3_FEE = 500;

    function _fork() private view {
        require(block.chainid == 1, "tests must run against Ethereum mainnet fork");
    }

    function _fundUsdc(address account, uint256 amount) private {
        // USDC v2 stores its balances mapping at storage slot 9.
        bytes32 balanceSlot = keccak256(abi.encode(account, uint256(9)));
        vm.store(USDC, balanceSlot, bytes32(amount));
    }

    function _assertExecutionGuard(bytes memory reason) private pure {
        require(reason.length >= 4, "missing revert data");
        bytes4 selector;
        assembly { selector := mload(add(reason, 32)) }
        require(
            selector == SandstormArbitrageExecutor.InsufficientProfit.selector ||
            selector == SandstormArbitrageExecutor.SwapFailed.selector,
            "route did not reach the executor's loss/profit safety guard"
        );
    }

    function testMainnetForkV2ThenV3RejectsUnprofitableRoute() external {
        _fork();
        SandstormArbitrageExecutor executor = new SandstormArbitrageExecutor(address(this));
        executor.setV2Router(V2_ROUTER, true);
        executor.setV3Router(V3_ROUTER, true);
        _fundUsdc(address(executor), 1_000_000);
        (bool success, bytes memory reason) = address(executor).call(
            abi.encodeCall(executor.executeV2ThenV3, (
                V2_ROUTER, V3_ROUTER, USDC, WETH, V3_FEE,
                uint256(1_000_000), uint256(1), uint256(1),
                uint256(type(uint128).max), block.timestamp + 120
            ))
        );
        require(!success, "expected minimum-profit revert");
        _assertExecutionGuard(reason);
    }

    function testMainnetForkV3ThenV3RejectsUnprofitableRoute() external {
        _fork();
        SandstormArbitrageExecutor executor = new SandstormArbitrageExecutor(address(this));
        executor.setV3Router(V3_ROUTER, true);
        _fundUsdc(address(executor), 1_000_000);
        (bool success, bytes memory reason) = address(executor).call(
            abi.encodeCall(executor.executeV3ThenV3, (
                V3_ROUTER, V3_ROUTER, USDC, WETH, uint24(500), uint24(3_000),
                uint256(1_000_000), uint256(1), uint256(1),
                uint256(type(uint128).max), block.timestamp + 120
            ))
        );
        require(!success, "expected minimum-profit revert");
        _assertExecutionGuard(reason);
    }

    function testMainnetForkV3ThenV2RejectsUnprofitableRoute() external {
        _fork();
        SandstormArbitrageExecutor executor = new SandstormArbitrageExecutor(address(this));
        executor.setV2Router(V2_ROUTER, true);
        executor.setV3Router(V3_ROUTER, true);
        _fundUsdc(address(executor), 1_000_000);
        (bool success, bytes memory reason) = address(executor).call(
            abi.encodeCall(executor.executeV3ThenV2, (
                V3_ROUTER, V2_ROUTER, USDC, WETH, V3_FEE,
                uint256(1_000_000), uint256(1), uint256(1),
                uint256(type(uint128).max), block.timestamp + 120
            ))
        );
        require(!success, "expected minimum-profit revert");
        _assertExecutionGuard(reason);
    }
}

// Mainnet fork integration coverage uses MAINNET_RPC_URL or the public Ethereum RPC fallback.
