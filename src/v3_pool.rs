use serde::Serialize;

pub const UNISWAP_V3_FACTORY: &str = "0x0227628f3f023bb0b980b67d528571c95c6dac1c";
pub const UNISWAP_V3_QUOTER_V2: &str = "0xed1f6473345f45b75f8179591dd5ba1888cf2fb3";
const QUOTE_EXACT_INPUT_SELECTOR: &str = "cdca1753";
const QUOTE_EXACT_OUTPUT_SELECTOR: &str = "2f80bb1d";
const GET_POOL_SELECTOR: &str = "1698ee82";
const LIQUIDITY_SELECTOR: &str = "1a686502";
const SLOT0_SELECTOR: &str = "3850c7bd";

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct V3PoolSnapshot {
    pub transaction_hash: String,
    pub token_in: String,
    pub token_out: String,
    pub pool_address: String,
    pub token0: String,
    pub token1: String,
    pub token0_decimals: Option<u8>,
    pub token1_decimals: Option<u8>,
    pub fee_tier: u32,
    pub sqrt_price_x96: String,
    pub tick: i32,
    pub liquidity: String,
    pub observed_at_unix_secs: u64,
}

fn normalize_address(address: &str) -> Option<String> {
    let raw = address.strip_prefix("0x").unwrap_or(address);
    if raw.len() != 40 || !raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    Some(raw.to_ascii_lowercase())
}

fn address_word(address: &str) -> Option<String> {
    Some(format!("{}{}", "0".repeat(24), normalize_address(address)?))
}

/// Encodes factory.getPool(tokenA, tokenB, fee) for a V3 fee tier.
pub fn encode_get_pool(token_a: &str, token_b: &str, fee: u32) -> Option<String> {
    if fee > 0x00ff_ffff {
        return None;
    }
    Some(format!(
        "0x{GET_POOL_SELECTOR}{}{}{:064x}",
        address_word(token_a)?,
        address_word(token_b)?,
        fee
    ))
}

/// Decodes the factory's pool address; zero address means no pool at this fee.
pub fn decode_pool_address(result: &str) -> Option<Option<String>> {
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

pub fn encode_liquidity() -> String {
    format!("0x{LIQUIDITY_SELECTOR}")
}

pub fn encode_slot0() -> String {
    format!("0x{SLOT0_SELECTOR}")
}

/// Returns sqrtPriceX96 as a 160-bit hex string and the signed int24 tick.
pub fn decode_slot0(result: &str) -> Option<(String, i32)> {
    let raw = result.strip_prefix("0x")?;
    if raw.len() != 64 * 7 || !raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let sqrt_price = raw.get(24..64)?.to_ascii_lowercase();
    let tick_raw = u32::from_str_radix(raw.get(64 + 58..64 + 64)?, 16).ok()?;
    let tick = if tick_raw & 0x0080_0000 != 0 {
        (tick_raw | 0xff00_0000) as i32
    } else {
        tick_raw as i32
    };
    Some((format!("0x{sqrt_price}"), tick))
}

/// Decodes the uint128 liquidity() result without narrowing it to a machine float.
pub fn decode_liquidity(result: &str) -> Option<String> {
    let raw = result.strip_prefix("0x")?;
    if raw.len() != 64
        || !raw.bytes().all(|byte| byte.is_ascii_hexdigit())
        || raw[..32].bytes().any(|byte| byte != b'0')
    {
        return None;
    }
    Some(u128::from_str_radix(raw, 16).ok()?.to_string())
}

/// Encodes the packed V3 path: token(20) + fee(3) + token(20) ...
#[allow(clippy::chunks_exact_to_as_chunks)]
pub fn encode_packed_path(tokens: &[String], fees: &[u32]) -> Option<Vec<u8>> {
    if tokens.len() < 2 || tokens.len() > 10 || fees.len() != tokens.len() - 1 {
        return None;
    }
    let mut path = Vec::with_capacity(tokens.len() * 20 + fees.len() * 3);
    for (index, token) in tokens.iter().enumerate() {
        let normalized = normalize_address(token)?;
        for chunk in normalized.as_bytes().chunks_exact(2) {
            let pair = std::str::from_utf8(chunk).ok()?;
            path.push(u8::from_str_radix(pair, 16).ok()?);
        }
        if let Some(fee) = fees.get(index) {
            if *fee > 0x00ff_ffff {
                return None;
            }
            path.push((fee >> 16) as u8);
            path.push((fee >> 8) as u8);
            path.push(*fee as u8);
        }
    }
    Some(path)
}

/// Builds QuoterV2 quoteExactInput(bytes,uint256) calldata for a multi-hop route.
pub fn encode_quote_exact_input(
    tokens: &[String],
    fees: &[u32],
    amount_in: &str,
) -> Option<String> {
    let amount = amount_in.parse::<u128>().ok()?;
    let path = encode_packed_path(tokens, fees)?;
    let padded_len = path.len().checked_add(31)? / 32 * 32;
    let mut encoded_path = String::with_capacity(padded_len * 2);
    for byte in &path {
        encoded_path.push_str(&format!("{byte:02x}"));
    }
    encoded_path.push_str(&"0".repeat((padded_len - path.len()) * 2));
    Some(format!(
        "0x{QUOTE_EXACT_INPUT_SELECTOR}{:064x}{:064x}{:064x}{}",
        64_u64,
        amount,
        path.len(),
        encoded_path
    ))
}

/// Builds QuoterV2 quoteExactOutput(bytes,uint256) calldata.
/// Exact-output routes are encoded in reverse token and fee order.
pub fn encode_quote_exact_output(
    tokens: &[String],
    fees: &[u32],
    amount_out: &str,
) -> Option<String> {
    let amount = amount_out.parse::<u128>().ok()?;
    if tokens.len() < 2 || tokens.len() > 10 || fees.len() != tokens.len() - 1 {
        return None;
    }
    let reversed_tokens: Vec<String> = tokens.iter().cloned().rev().collect();
    let reversed_fees: Vec<u32> = fees.iter().copied().rev().collect();
    let path = encode_packed_path(&reversed_tokens, &reversed_fees)?;
    let padded_len = path.len().checked_add(31)? / 32 * 32;
    let mut encoded_path = String::with_capacity(padded_len * 2);
    for byte in &path {
        encoded_path.push_str(&format!("{byte:02x}"));
    }
    encoded_path.push_str(&"0".repeat((padded_len - path.len()) * 2));
    Some(format!(
        "0x{QUOTE_EXACT_OUTPUT_SELECTOR}{:064x}{:064x}{:064x}{}",
        64_u64,
        amount,
        path.len(),
        encoded_path
    ))
}

/// Reads amountIn and gasEstimate from a QuoterV2 quoteExactOutput result.
pub fn decode_quote_exact_output(result: &str) -> Option<(String, String)> {
    decode_quote_exact_input(result)
}

/// Reads the amountOut and gasEstimate words from a QuoterV2 quoteExactInput result.
pub fn decode_quote_exact_input(result: &str) -> Option<(String, String)> {
    let raw = result.strip_prefix("0x")?;
    if raw.len() < 256 || !raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let amount_out = u128::from_str_radix(raw.get(0..64)?, 16).ok()?.to_string();
    let gas_estimate = u128::from_str_radix(raw.get(192..256)?, 16)
        .ok()?
        .to_string();
    Some((amount_out, gas_estimate))
}

#[cfg(test)]
mod tests {
    use super::{
        decode_liquidity, decode_pool_address, decode_quote_exact_input, decode_quote_exact_output,
        decode_slot0, encode_get_pool, encode_liquidity, encode_quote_exact_input,
        encode_quote_exact_output, encode_slot0,
    };

    fn address(value: u8) -> String {
        format!("0x{:040x}", value)
    }

    #[test]
    fn encodes_v3_factory_lookup_with_fee_tier() {
        let data = encode_get_pool(&address(1), &address(2), 3000).unwrap();
        assert_eq!(&data[..10], "0x1698ee82");
        assert_eq!(data.len(), 2 + 8 + 64 * 3);
        assert!(encode_get_pool(&address(1), &address(2), 0x0100_0000).is_none());
    }

    #[test]
    fn decodes_existing_and_missing_v3_pool_addresses() {
        assert_eq!(
            decode_pool_address(&format!("0x{}{:040x}", "0".repeat(24), 123)),
            Some(Some(address(123)))
        );
        assert_eq!(
            decode_pool_address(&format!("0x{}", "0".repeat(64))),
            Some(None)
        );
    }

    #[test]
    fn encodes_pool_state_calls_and_decodes_liquidity() {
        assert_eq!(encode_liquidity(), "0x1a686502");
        assert_eq!(encode_slot0(), "0x3850c7bd");
        assert_eq!(
            decode_liquidity(&format!("0x{:064x}", 987654)),
            Some("987654".to_owned())
        );
    }

    #[test]
    fn encodes_quoter_v2_multihop_quote_call() {
        let tokens = vec![address(1), address(2)];
        let call = encode_quote_exact_input(&tokens, &[3000], "1000").unwrap();
        assert!(call.starts_with("0xcdca1753"));
        assert_eq!(call.len(), 2 + 8 + 64 * 3 + 128);
    }

    #[test]
    fn encodes_exact_output_path_in_reverse_order() {
        let tokens = vec![address(1), address(2), address(3)];
        let call = encode_quote_exact_output(&tokens, &[500, 3000], "777").unwrap();
        assert!(call.starts_with("0x2f80bb1d"));
        let path = &call[2 + 8 + 64 * 3..];
        assert!(path.starts_with(&format!(
            "{:040x}{:06x}{:040x}{:06x}{:040x}",
            3, 3000, 2, 500, 1
        )));
        assert_eq!(call.len(), 2 + 8 + 64 * 3 + 192);
    }

    #[test]
    fn rejects_invalid_exact_output_route() {
        assert!(encode_quote_exact_output(&[address(1)], &[], "1").is_none());
        assert!(
            encode_quote_exact_output(&[address(1), address(2)], &[0x0100_0000], "1").is_none()
        );
    }

    #[test]
    fn decodes_exact_output_amount_in_and_gas_words() {
        let words = [999_u64, 128, 128, 45678].map(|v| format!("{v:064x}"));
        assert_eq!(
            decode_quote_exact_output(&format!("0x{}", words.join(""))),
            Some(("999".to_owned(), "45678".to_owned()))
        );
    }

    #[test]
    fn decodes_quoter_v2_amount_and_gas_words() {
        let words = [
            format!("{:064x}", 1234_u64),
            format!("{:064x}", 128_u64),
            format!("{:064x}", 128_u64),
            format!("{:064x}", 45678_u64),
        ];
        let result = format!("0x{}", words.join(""));
        assert_eq!(
            decode_quote_exact_input(&result),
            Some(("1234".to_owned(), "45678".to_owned()))
        );
    }

    #[test]
    fn decodes_slot0_sqrt_price_and_signed_tick() {
        let mut words = vec![
            format!("{:064x}", 123456789_u128),
            format!("{:064x}", 0x00ff_fffe_u32),
        ];
        words.extend((0..5).map(|_| format!("{:064x}", 0)));
        let result = format!("0x{}", words.join(""));
        assert_eq!(
            decode_slot0(&result),
            Some((format!("0x{:040x}", 123456789), -2))
        );
    }
}
