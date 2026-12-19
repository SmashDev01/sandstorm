use serde::Serialize;

/// A verified on-chain V2 pair snapshot. Reserve values remain raw token units; venue and factory identify its protocol.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct PoolSnapshot {
    pub transaction_hash: String,
    pub token_in: String,
    pub token_out: String,
    pub pair_address: String,
    pub venue: String,
    pub factory_address: String,
    pub token0: String,
    pub token0_decimals: Option<u8>,
    pub token1_decimals: Option<u8>,
    pub reserve0: String,
    pub reserve1: String,
    pub reserve_timestamp: u32,
    pub observed_at_unix_secs: u64,
}

/// Builds a JSON-RPC eth_call request for the supplied contract and calldata.
#[allow(clippy::manual_is_multiple_of)]
pub fn eth_call_request(id: u64, to: &str, data: &str) -> Option<serde_json::Value> {
    let address = normalize_address(to)?;
    if !data.starts_with("0x")
        || data.len() < 10
        || !data[2..].bytes().all(|byte| byte.is_ascii_hexdigit())
        || data.len() % 2 != 0
    {
        return None;
    }
    Some(serde_json::json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "eth_call",
        "params": [{"to": format!("0x{address}"), "data": data}, "latest"]
    }))
}

/// Read-only ABI helpers for discovering Uniswap V2 pools on Ethereum Sepolia.
///
/// These helpers only encode/decode eth_call payloads. They do not submit
/// transactions and do not assume that a pair exists until the factory says so.
pub const UNISWAP_V2_FACTORY: &str = "0xf62c03e08ada871a0beb309762e260a7a6a880e6";

pub const V2_VENUES: &[(&str, &str)] = &[("Uniswap V2", UNISWAP_V2_FACTORY)];
const GET_PAIR_SELECTOR: &str = "e6a43905";
const GET_RESERVES_SELECTOR: &str = "0902f1ac";
const TOKEN0_SELECTOR: &str = "0dfe1681";
const TOKEN1_SELECTOR: &str = "d21220a7";
const DECIMALS_SELECTOR: &str = "313ce567";
/// Sepolia Uniswap V2 Router02 deployment used for exact getAmountsOut quotes.
pub const UNISWAP_V2_ROUTER: &str = "0xee567fe1712faf6149d80da1e6934e354124cfe3";
const GET_AMOUNTS_OUT_SELECTOR: &str = "d06ca61f";

/// Encodes Router02.getAmountsOut(amountIn, [tokenIn, tokenOut]).
pub fn encode_v2_get_amounts_out(
    amount_in: u128,
    token_in: &str,
    token_out: &str,
) -> Option<String> {
    if amount_in == 0 || normalize_address(token_in)? == normalize_address(token_out)? {
        return None;
    }
    Some(format!(
        "0x{GET_AMOUNTS_OUT_SELECTOR}{:064x}{:064x}{:064x}{}{}",
        amount_in,
        64,
        2,
        encode_address_word(token_in)?,
        encode_address_word(token_out)?
    ))
}

/// Decodes Router02.getAmountsOut output for a two-token path.
pub fn decode_v2_get_amounts_out(result: &str) -> Option<u128> {
    let raw = result.strip_prefix("0x")?;
    if raw.len() != 64 * 4 || !raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let offset = u128::from_str_radix(&raw[0..64], 16).ok()?;
    let length = u128::from_str_radix(&raw[64..128], 16).ok()?;
    if offset != 32 || length != 2 {
        return None;
    }
    u128::from_str_radix(&raw[192..256], 16).ok()
}

fn normalize_address(address: &str) -> Option<String> {
    let raw = address.strip_prefix("0x").unwrap_or(address);
    if raw.len() != 40 || !raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    Some(raw.to_ascii_lowercase())
}

fn encode_address_word(address: &str) -> Option<String> {
    Some(format!("{}{}", "0".repeat(24), normalize_address(address)?))
}

/// Builds factory.getPair(tokenA, tokenB) calldata.
pub fn encode_get_pair(token_a: &str, token_b: &str) -> Option<String> {
    Some(format!(
        "0x{GET_PAIR_SELECTOR}{}{}",
        encode_address_word(token_a)?,
        encode_address_word(token_b)?
    ))
}

/// Decodes the address returned by factory.getPair. A zero address means no pair.
pub fn decode_pair_address(result: &str) -> Option<Option<String>> {
    let raw = result.strip_prefix("0x")?;
    if raw.len() != 64 || !raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    if raw[..24].bytes().any(|byte| byte != b'0') {
        return None;
    }
    let address = raw[24..].to_ascii_lowercase();
    if address.bytes().all(|byte| byte == b'0') {
        Some(None)
    } else {
        Some(Some(format!("0x{address}")))
    }
}

/// Builds pair.token0() calldata.
pub fn encode_token0() -> String {
    format!("0x{TOKEN0_SELECTOR}")
}

/// Builds pair.token1() calldata.
pub fn encode_token1() -> String {
    format!("0x{TOKEN1_SELECTOR}")
}

/// Decodes a non-zero token address returned by pair.token0() or pair.token1().
pub fn decode_token_address(result: &str) -> Option<String> {
    decode_pair_address(result).flatten()
}

/// Builds ERC-20 decimals() calldata.
pub fn encode_decimals() -> String {
    format!("0x{DECIMALS_SELECTOR}")
}

/// Decodes a standard ABI uint8 decimals() response, capped at 36 decimals.
pub fn decode_decimals(result: &str) -> Option<u8> {
    let raw = result.strip_prefix("0x")?;
    if raw.len() != 64 || !raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    if raw[..62].bytes().any(|byte| byte != b'0') {
        return None;
    }
    let decimals = u8::from_str_radix(&raw[62..], 16).ok()?;
    (decimals <= 36).then_some(decimals)
}

/// Builds pair.getReserves() calldata.
pub fn encode_get_reserves() -> String {
    format!("0x{GET_RESERVES_SELECTOR}")
}

/// Decodes reserve0, reserve1, and the last block timestamp from getReserves().
pub fn decode_reserves(result: &str) -> Option<(u128, u128, u32)> {
    let raw = result.strip_prefix("0x")?;
    if raw.len() != 192 || !raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let reserve0 = u128::from_str_radix(&raw[32..64], 16).ok()?;
    let reserve1 = u128::from_str_radix(&raw[96..128], 16).ok()?;
    let timestamp = u32::from_str_radix(&raw[160..192], 16).ok()?;
    Some((reserve0, reserve1, timestamp))
}

/// Selects the reserve orientation for a requested token direction.
pub fn orient_reserves(
    token_in: &str,
    token0: &str,
    reserve0: u128,
    reserve1: u128,
) -> Option<(u128, u128)> {
    let input = normalize_address(token_in)?;
    let first = normalize_address(token0)?;
    if input == first {
        Some((reserve0, reserve1))
    } else {
        Some((reserve1, reserve0))
    }
}

#[cfg(test)]
mod tests {
    use super::{
        decode_decimals, decode_pair_address, decode_reserves, decode_token_address,
        decode_v2_get_amounts_out, encode_decimals, encode_get_pair, encode_get_reserves,
        encode_token0, encode_token1, encode_v2_get_amounts_out, eth_call_request, orient_reserves,
        UNISWAP_V2_ROUTER,
    };

    fn address(value: u8) -> String {
        format!("0x{:040x}", value)
    }

    #[test]
    fn uses_official_sepolia_uniswap_v2_router_address() {
        assert_eq!(
            UNISWAP_V2_ROUTER,
            "0xee567fe1712faf6149d80da1e6934e354124cfe3"
        );
    }

    #[test]
    fn encodes_router_get_amounts_out_selector() {
        let calldata = encode_v2_get_amounts_out(123, &address(1), &address(2)).unwrap();
        assert_eq!(&calldata[..10], "0xd06ca61f");
        assert_eq!(calldata.len(), 2 + 8 + 64 * 5);
    }

    #[test]
    fn builds_valid_eth_call_request_and_rejects_bad_inputs() {
        let request = eth_call_request(7, &address(1), "0x0902f1ac").unwrap();
        assert_eq!(request["id"], 7);
        assert_eq!(request["method"], "eth_call");
        assert_eq!(request["params"][0]["to"], address(1));
        assert_eq!(request["params"][0]["data"], "0x0902f1ac");
        assert!(eth_call_request(8, "bad", "0x0902f1ac").is_none());
        assert!(eth_call_request(8, &address(1), "0xzz").is_none());
    }

    #[test]
    fn encodes_factory_get_pair_call() {
        let calldata = encode_get_pair(&address(1), &address(2)).unwrap();
        assert_eq!(&calldata[..10], "0xe6a43905");
        assert_eq!(calldata.len(), 2 + 8 + 64 * 2);
    }

    #[test]
    fn decodes_existing_and_missing_pair_addresses() {
        let existing = format!("0x{}{:040x}", "0".repeat(24), 123);
        assert_eq!(
            decode_pair_address(&existing),
            Some(Some(format!("0x{:040x}", 123)))
        );
        assert_eq!(
            decode_pair_address(&format!("0x{}", "0".repeat(64))),
            Some(None)
        );
    }

    #[test]
    fn encodes_and_decodes_pair_reserves() {
        assert_eq!(encode_get_reserves(), "0x0902f1ac");
        let result = format!("0x{:064x}{:064x}{:064x}", 1000, 2000, 42);
        assert_eq!(decode_reserves(&result), Some((1000, 2000, 42)));
    }

    #[test]
    fn encodes_and_decodes_pair_token_addresses() {
        assert_eq!(encode_token0(), "0x0dfe1681");
        assert_eq!(encode_token1(), "0xd21220a7");
        let encoded = format!("0x{}{:040x}", "0".repeat(24), 456);
        assert_eq!(
            decode_token_address(&encoded),
            Some(format!("0x{:040x}", 456))
        );
        assert_eq!(decode_token_address(&format!("0x{}", "0".repeat(64))), None);
    }

    #[test]
    fn encodes_and_decodes_erc20_decimals() {
        assert_eq!(encode_decimals(), "0x313ce567");
        assert_eq!(decode_decimals(&format!("0x{:064x}", 18)), Some(18));
        assert_eq!(decode_decimals(&format!("0x{:064x}", 36)), Some(36));
        assert_eq!(decode_decimals(&format!("0x{:064x}", 37)), None);
        assert_eq!(decode_decimals("0x1234"), None);
    }

    #[test]
    fn orients_reserves_for_input_token() {
        assert_eq!(
            orient_reserves(&address(1), &address(1), 10, 20),
            Some((10, 20))
        );
        assert_eq!(
            orient_reserves(&address(2), &address(1), 10, 20),
            Some((20, 10))
        );
    }
}
