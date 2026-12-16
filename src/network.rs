/// Sandstorm's currently deployed executor and router approvals are on Ethereum Sepolia.
/// Keep the scanner, quote engine, gas simulation and executor checks on this same chain.
pub const CHAIN_ID: u64 = 11_155_111;
pub const CHAIN_NAME: &str = "Ethereum Sepolia";
pub const DEFAULT_WS_URL: &str = "wss://ethereum-sepolia-rpc.publicnode.com";

/// Prefer a user-supplied Sepolia WebSocket endpoint, otherwise use the public,
/// rate-limited Sepolia endpoint. Mainnet ETH_WS_URL is deliberately not reused.
pub fn websocket_url_env() -> Result<String, std::env::VarError> {
    Ok(std::env::var("SEPOLIA_WS_URL")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_WS_URL.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sepolia_chain_configuration_is_explicit() {
        assert_eq!(CHAIN_ID, 11_155_111);
        assert!(DEFAULT_WS_URL.starts_with("wss://"));
    }
}
