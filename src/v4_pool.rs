//! Read-only Uniswap v4 Sepolia ABI helpers.
//!
//! Pool discovery is intentionally restricted to standard, hookless fee/tick-spacing
//! combinations. A PoolKey is not discoverable from token addresses alone: fee,
//! tick spacing and hooks are all part of its identity.
use serde::Serialize;
use tiny_keccak::{Hasher, Keccak};

pub const UNISWAP_V4_POOL_MANAGER: &str = "0xE03A1074c86CFeDd5C142C4F04F1a1536e203543";
pub const UNISWAP_V4_STATE_VIEW: &str = "0xe1dd9c3fa50edb962e442f60dfbc432e24537e4c";
pub const UNISWAP_V4_QUOTER: &str = "0x68aFa8b853cAa7a2D40B0F6AEE5C4DbC147C8244";
const ZERO_HOOKS: &str = "0x0000000000000000000000000000000000000000";

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct V4PoolSnapshot {
    pub transaction_hash: String,
    pub token0: String,
    pub token1: String,
    pub fee: u32,
    pub tick_spacing: i32,
    pub hooks: String,
    pub pool_id: String,
    pub sqrt_price_x96: String,
    pub tick: i32,
    pub protocol_fee: u32,
    pub lp_fee: u32,
    pub liquidity: String,
    pub observed_at_unix_secs: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct V4PoolKey {
    pub currency0: String,
    pub currency1: String,
    pub fee: u32,
    pub tick_spacing: i32,
    pub hooks: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct V4PoolState {
    pub pool_id: String,
    pub sqrt_price_x96: String,
    pub tick: i32,
    pub protocol_fee: u32,
    pub lp_fee: u32,
    pub liquidity: String,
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

fn keccak256(data: &[u8]) -> [u8; 32] {
    let mut hash = [0_u8; 32];
    let mut hasher = Keccak::v256();
    hasher.update(data);
    hasher.finalize(&mut hash);
    hash
}

fn selector(signature: &str) -> String {
    format!("0x{}", hex_prefix(&keccak256(signature.as_bytes()), 4))
}

fn hex_prefix(bytes: &[u8], count: usize) -> String {
    bytes
        .iter()
        .take(count)
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn signed_int24_word(value: i32) -> Option<String> {
    if !(-8_388_608..=8_388_607).contains(&value) {
        return None;
    }
    Some(format!(
        "{:064x}",
        value as i64 as u64 | if value < 0 { u64::MAX << 32 } else { 0 }
    ))
}

/// Build a canonical hookless PoolKey for one of the standard Uniswap fee tiers.
pub fn standard_pool_key(token_a: &str, token_b: &str, fee: u32) -> Option<V4PoolKey> {
    let a = normalize_address(token_a)?;
    let b = normalize_address(token_b)?;
    if a == b {
        return None;
    }
    let tick_spacing = match fee {
        100 => 1,
        500 => 10,
        3_000 => 60,
        10_000 => 200,
        _ => return None,
    };
    let (currency0, currency1) = if a < b { (a, b) } else { (b, a) };
    Some(V4PoolKey {
        currency0,
        currency1,
        fee,
        tick_spacing,
        hooks: ZERO_HOOKS.to_owned(),
    })
}

/// PoolId = keccak256(abi.encode(currency0,currency1,fee,tickSpacing,hooks)).
pub fn pool_id(key: &V4PoolKey) -> Option<String> {
    let mut encoded = String::new();
    encoded.push_str(&address_word(&key.currency0)?);
    encoded.push_str(&address_word(&key.currency1)?);
    if key.fee > 0x00ff_ffff {
        return None;
    }
    encoded.push_str(&format!("{:064x}", key.fee));
    encoded.push_str(&signed_int24_word(key.tick_spacing)?);
    encoded.push_str(&address_word(&key.hooks)?);
    let bytes = (0..encoded.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&encoded[i..i + 2], 16).ok())
        .collect::<Option<Vec<_>>>()?;
    Some(format!("0x{}", hex_prefix(&keccak256(&bytes), 32)))
}

pub fn encode_get_slot0(pool_id: &str) -> Option<String> {
    let raw = pool_id.strip_prefix("0x")?;
    if raw.len() != 64 || !raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    // getSlot0(bytes32)
    Some(format!(
        "{}{}",
        selector("getSlot0(bytes32)"),
        raw.to_ascii_lowercase()
    ))
}

pub fn encode_get_liquidity(pool_id: &str) -> Option<String> {
    let raw = pool_id.strip_prefix("0x")?;
    if raw.len() != 64 || !raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    // getLiquidity(bytes32)
    Some(format!(
        "{}{}",
        selector("getLiquidity(bytes32)"),
        raw.to_ascii_lowercase()
    ))
}

/// Decode StateView.getSlot0: uint160, int24, uint24, uint24.
pub fn decode_slot0(result: &str) -> Option<(String, i32, u32, u32)> {
    let raw = result.strip_prefix("0x")?;
    if raw.len() != 256 || !raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let sqrt_price = format!("0x{}", raw[24..64].to_ascii_lowercase());
    let tick_raw = u32::from_str_radix(&raw[122..128], 16).ok()?;
    let tick = if tick_raw & 0x0080_0000 != 0 {
        (tick_raw | 0xff00_0000) as i32
    } else {
        tick_raw as i32
    };
    let protocol_fee = u32::from_str_radix(&raw[186..192], 16).ok()?;
    let lp_fee = u32::from_str_radix(&raw[250..256], 16).ok()?;
    Some((sqrt_price, tick, protocol_fee, lp_fee))
}

pub fn decode_liquidity(result: &str) -> Option<String> {
    let raw = result.strip_prefix("0x")?;
    if raw.len() != 64 || !raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    Some(u128::from_str_radix(raw, 16).ok()?.to_string())
}

/// Encode Quoter.quoteExactInputSingle(QuoteExactSingleParams).
/// The only hook data used by this discovery adapter is empty bytes.
pub fn encode_quote_exact_input_single(
    key: &V4PoolKey,
    zero_for_one: bool,
    amount_in: u128,
) -> Option<String> {
    if amount_in == 0 {
        return None;
    }
    let signature =
        "quoteExactInputSingle(((address,address,uint24,int24,address),bool,uint128,bytes))";
    let mut data = selector(signature);
    // The sole function argument is a dynamic tuple because hookData is bytes.
    data.push_str(&format!("{:064x}", 32));
    data.push_str(&address_word(&key.currency0)?);
    data.push_str(&address_word(&key.currency1)?);
    data.push_str(&format!("{:064x}", key.fee));
    data.push_str(&signed_int24_word(key.tick_spacing)?);
    data.push_str(&address_word(&key.hooks)?);
    data.push_str(&format!("{:064x}", u8::from(zero_for_one)));
    data.push_str(&format!("{:064x}", amount_in));
    data.push_str(&format!("{:064x}", 8 * 32));
    data.push_str(&format!("{:064x}", 0)); // empty hookData
    Some(data)
}

/// Decode the Quoter's (amountOut, gasEstimate) return tuple.
pub fn decode_quote(result: &str) -> Option<(String, String)> {
    let raw = result.strip_prefix("0x")?;
    if raw.len() < 128 || !raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    Some((
        u128::from_str_radix(&raw[0..64], 16).ok()?.to_string(),
        u128::from_str_radix(&raw[64..128], 16).ok()?.to_string(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn address(value: u8) -> String {
        format!("0x{:040x}", value)
    }

    #[test]
    fn standard_keys_are_sorted_and_restrict_fee_tiers() {
        let key = standard_pool_key(&address(2), &address(1), 500).unwrap();
        assert_eq!(key.currency0, normalize_address(&address(1)).unwrap());
        assert_eq!(key.currency1, normalize_address(&address(2)).unwrap());
        assert_eq!(key.tick_spacing, 10);
        assert!(standard_pool_key(&address(1), &address(2), 250).is_none());
        assert!(standard_pool_key(&address(1), &address(1), 500).is_none());
    }

    #[test]
    fn pool_id_is_deterministic_and_key_sensitive() {
        let key = standard_pool_key(&address(1), &address(2), 500).unwrap();
        let id = pool_id(&key).unwrap();
        assert_eq!(id.len(), 66);
        assert_eq!(id, pool_id(&key).unwrap());
        let other = standard_pool_key(&address(1), &address(2), 3_000).unwrap();
        assert_ne!(id, pool_id(&other).unwrap());
    }

    #[test]
    fn state_view_calls_use_expected_selectors() {
        let id = format!("0x{}", "11".repeat(32));
        assert!(encode_get_slot0(&id)
            .unwrap()
            .starts_with(&selector("getSlot0(bytes32)")));
        assert!(encode_get_liquidity(&id)
            .unwrap()
            .starts_with(&selector("getLiquidity(bytes32)")));
    }

    #[test]
    fn quote_calldata_and_return_decode_are_well_formed() {
        let key = standard_pool_key(&address(1), &address(2), 500).unwrap();
        let data = encode_quote_exact_input_single(&key, true, 1_000).unwrap();
        assert!(data.starts_with(&selector(
            "quoteExactInputSingle(((address,address,uint24,int24,address),bool,uint128,bytes))"
        )));
        assert_eq!(data.len(), 10 + 10 * 64);
        assert_eq!(
            decode_quote(&format!("0x{:064x}{:064x}", 123, 456)),
            Some(("123".to_owned(), "456".to_owned()))
        );
    }
}
