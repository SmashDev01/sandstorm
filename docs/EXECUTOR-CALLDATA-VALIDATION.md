# Executor calldata validation

The unsigned calldata encoder applies these input checks before ABI encoding:

- All router and token addresses must be non-zero, 20-byte hexadecimal addresses.
- The input and intermediate token must differ.
- The V2 and V3 router addresses must differ.
- The V3 fee tier must fit the Solidity `uint24` field.
- Input amount, both per-leg minimum outputs, minimum profit, and deadline must be non-zero.
- Route-specific router argument order is tested against the Solidity function signatures.

These checks are input-shape guardrails only. They do not establish that an address is a real router, that a router is allowlisted by the executor, that balances or allowances exist, or that a route is profitable. Always obtain minimum outputs from fresh quotes and simulate the exact transaction against current chain state. The endpoint produces unsigned calldata only; it never signs or broadcasts.
