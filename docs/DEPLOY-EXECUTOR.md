# Deploying the Sandstorm executor

## Important status

`contracts/SandstormArbitrageExecutor.sol` is source code. It is **not** automatically deployed by the Railway dashboard, and a GitHub commit does not create an Ethereum contract address.

The executor has passed the repository's Solidity compile, local mock-router tests, and Ethereum-mainnet-fork loss-guard tests. Those tests do not constitute an independent security audit, do not establish profitability, and do not make a mainnet deployment safe. Do not fund or deploy it for live trading until the source and configuration have been independently reviewed.

## Existing Sepolia instance warning

The repository's README previously listed `0x7F00A771EBa409457940D1e9aecf2e14D4261C61`, while an earlier draft of this guide listed `0xB0c8F0eb0138B38D23A188c090F206B3bA946580`. These records conflict; the latter address currently has no visible Sepolia transactions on the explorer. Do not assume either address is the current executor or use either for approvals. Before relying on a prior deployment, query Sepolia `eth_getCode`, verify its runtime bytecode against the exact compiler settings and source, read `owner()`, and check each router allowlist entry. A contract address or explorer page alone is not proof of source identity or configuration.

The new V3→V3 function requires a fresh deployment from this source. It is not added to any existing contract by updating Railway or GitHub.

## Deploy to a test network first

Use Foundry on a trusted computer. Install Foundry from its official installation instructions, clone this repository, then run:

```sh
forge build
forge test
```

Set a testnet RPC URL and a fresh test wallet address. The constructor takes the initial owner address:

```sh
export ETH_RPC_URL="YOUR_TESTNET_RPC_URL"
export DEPLOYER_ADDRESS="YOUR_TEST_WALLET_ADDRESS"
read -rsp "Test wallet private key: " DEPLOYER_PRIVATE_KEY; echo
export DEPLOYER_PRIVATE_KEY
```

After reviewing the compiled source and confirming the wallet is funded with Sepolia test ETH for gas, deploy to the test network. The signing key stays in your local terminal and is never pasted into ChatGPT, GitHub, or Railway:

```sh
forge create --rpc-url "$ETH_RPC_URL" --private-key "$DEPLOYER_PRIVATE_KEY" --broadcast --constructor-args "$DEPLOYER_ADDRESS" contracts/SandstormArbitrageExecutor.sol:SandstormArbitrageExecutor
unset DEPLOYER_PRIVATE_KEY
```

Foundry prints the deployer, deployed contract address, and transaction hash. Save all three. The address is the contract instance; it cannot be known before deployment.

## Verify the deployed address

Set the address returned by Foundry, then use Sandstorm's read-only endpoint:

```sh
curl -X POST "https://sandstorm-production-223898dd.up.railway.app/api/executor/contract-status" \
  -H "content-type: application/json" \
  -d '{"contract_address":"YOUR_DEPLOYED_ADDRESS"}'
```

This endpoint checks Ethereum mainnet only (chain ID 1). A testnet deployment will correctly show no code on mainnet. For testnet verification, query that testnet's own RPC with `eth_getCode`.

Bytecode presence is only the first check. Before any call, verify the explorer source and constructor owner, confirm the router addresses independently, configure the V2/V3 router allowlists from the owner wallet, and confirm token balances and allowances. The current executor supports ordinary ERC-20 tokens; fee-on-transfer and rebasing token behavior is not supported by this design.

## Sepolia V3 router configuration

The official Uniswap V3 SwapRouter02 deployment on Ethereum Sepolia is `0x3bFA4769FB09eefC5a80d6E87c3B9C650f7Ae48E` (verify against the live Uniswap deployments page before use). The executor constructor only sets the owner; it does not silently approve any router. After deployment, the owner may call `setV3Router(0x3bFA4769FB09eefC5a80d6E87c3B9C650f7Ae48E, true)` as a separate transaction. Do not add any router until its chain, bytecode, ABI, and intended role have been verified. Router allowlisting is not the same as token approval or funding; do not fund the executor for deployment verification.

## Mainnet deployment gate

Do not deploy to Ethereum mainnet merely to obtain an address. First complete an independent contract review/audit, validate the exact router addresses and token behavior, rehearse deployment and router approvals on a fork/testnet, and decide the maximum capital at risk. Never paste a wallet seed phrase or private key into ChatGPT, GitHub, Railway variables, or chat. Keep signing keys in a wallet or secure local signer under your control.

The application does not request or store a private key and does not sign or submit executor transactions. The calldata endpoint remains unsigned-only.
