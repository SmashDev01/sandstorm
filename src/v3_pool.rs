use serde::Serialize;

pub const UNISWAP_V3_FACTORY: &str = "0x1f98431c8ad98523631ae4a59f267346ea31f984";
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
        || raw[..32].bytes().any(|byte| *byte != b'0')
    {
        return None;
    }
    Some(u128::from_str_radix(raw, 16).ok()?.to_string())
}

#[cfg(test)]
mod tests {
    use super::{
        decode_liquidity, decode_pool_address, decode_slot0, encode_get_pool, encode_liquidity,
        encode_slot0,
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
