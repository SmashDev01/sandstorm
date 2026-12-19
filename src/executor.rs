use tiny_keccak::{Hasher, Keccak};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutorRoute {
    V2ThenV3,
    V3ThenV2,
    V3ThenV3,
}

fn valid_address(value: &str) -> bool {
    value.len() == 42
        && value.starts_with("0x")
        && value[2..].bytes().all(|byte| byte.is_ascii_hexdigit())
        && value[2..].bytes().any(|byte| byte != b'0')
}

fn address_word(value: &str) -> Option<[u8; 32]> {
    if !valid_address(value) {
        return None;
    }
    let mut word = [0_u8; 32];
    let bytes = value.as_bytes();
    for index in 0..20 {
        let high = hex_nibble(bytes[2 + index * 2])?;
        let low = hex_nibble(bytes[3 + index * 2])?;
        word[12 + index] = (high << 4) | low;
    }
    Some(word)
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn uint_word(value: u128) -> [u8; 32] {
    let mut word = [0_u8; 32];
    word[16..].copy_from_slice(&value.to_be_bytes());
    word
}

/// ABI-encode the fixed, typed executor call. This creates unsigned calldata only.
// Mirrors the fixed Solidity ABI call argument list.
#[allow(clippy::too_many_arguments)]
pub fn encode_executor_calldata(
    route: ExecutorRoute,
    v2_router: &str,
    v3_router: &str,
    token_in: &str,
    intermediate_token: &str,
    v3_fee: u32,
    v3_fee_second: u32,
    amount_in: u128,
    min_intermediate_out: u128,
    min_final_out: u128,
    min_profit: u128,
    deadline: u128,
) -> Option<String> {
    if v3_fee > 0x00ff_ffff || (route == ExecutorRoute::V3ThenV3 && v3_fee_second > 0x00ff_ffff)
        || amount_in == 0
        || min_intermediate_out == 0
        || min_final_out == 0
        || min_profit == 0
        || deadline == 0
        || token_in.eq_ignore_ascii_case(intermediate_token)
        || v2_router.eq_ignore_ascii_case(v3_router)
    {
        return None;
    }
    let signature = match route {
        ExecutorRoute::V2ThenV3 =>
            "executeV2ThenV3(address,address,address,address,uint24,uint256,uint256,uint256,uint256,uint256)",
        ExecutorRoute::V3ThenV2 =>
            "executeV3ThenV2(address,address,address,address,uint24,uint256,uint256,uint256,uint256,uint256)",
        ExecutorRoute::V3ThenV3 =>
            "executeV3ThenV3(address,address,address,address,uint24,uint24,uint256,uint256,uint256,uint256,uint256)",
    };
    let mut hasher = Keccak::v256();
    hasher.update(signature.as_bytes());
    let mut hash = [0_u8; 32];
    hasher.finalize(&mut hash);

    let word_count = if route == ExecutorRoute::V3ThenV3 { 11 } else { 10 };
    let mut bytes = Vec::with_capacity(4 + 32 * word_count);
    bytes.extend_from_slice(&hash[..4]);
    let (first_router, second_router) = match route {
        ExecutorRoute::V2ThenV3 => (v2_router, v3_router),
        ExecutorRoute::V3ThenV2 => (v3_router, v2_router),
        ExecutorRoute::V3ThenV3 => (v2_router, v3_router),
    };
    for address in [first_router, second_router, token_in, intermediate_token] {
        bytes.extend_from_slice(&address_word(address)?);
    }
    let mut values = vec![u128::from(v3_fee)];
    if route == ExecutorRoute::V3ThenV3 {
        values.push(u128::from(v3_fee_second));
    }
    values.extend([amount_in, min_intermediate_out, min_final_out, min_profit, deadline]);
    for value in values {
        bytes.extend_from_slice(&uint_word(value));
    }
    let mut encoded = String::with_capacity(2 + bytes.len() * 2);
    encoded.push_str("0x");
    for byte in bytes {
        use std::fmt::Write as _;
        write!(&mut encoded, "{byte:02x}").ok()?;
    }
    Some(encoded)
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "0x1111111111111111111111111111111111111111";
    const B: &str = "0x2222222222222222222222222222222222222222";
    const C: &str = "0x3333333333333333333333333333333333333333";
    const D: &str = "0x4444444444444444444444444444444444444444";

    #[test]
    fn encodes_both_typed_executor_routes_with_expected_calldata_length() {
        for route in [ExecutorRoute::V2ThenV3, ExecutorRoute::V3ThenV2] {
            let data =
                encode_executor_calldata(route, A, B, C, D, 3000, 3000,  3000, 100, 110, 105, 5, 999).unwrap();
            assert_eq!(data.len(), 2 + 4 * 2 + 10 * 64);
            assert!(data.starts_with("0x"));
        }
    }

    #[test]
    fn rejects_invalid_addresses_and_zero_swap_bounds() {
        assert!(encode_executor_calldata(
            ExecutorRoute::V2ThenV3,
            "0x1234",
            B,
            C,
            D,
            3000,
            3000,
             3000, 100,
            110,
            105,
            5,
            999
        )
        .is_none());
        assert!(encode_executor_calldata(
            ExecutorRoute::V2ThenV3,
            A,
            B,
            C,
            D,
            3000,
             3000, 100,
            0,
            105,
            5,
            999
        )
        .is_none());
    }

    #[test]
    fn encodes_router_arguments_in_contract_function_order() {
        let v2_first = encode_executor_calldata(
            ExecutorRoute::V2ThenV3,
            A,
            B,
            C,
            D,
            3000,
             3000, 100,
            110,
            105,
            5,
            999,
        )
        .unwrap();
        let v3_first = encode_executor_calldata(
            ExecutorRoute::V3ThenV2,
            A,
            B,
            C,
            D,
            3000,
             3000, 100,
            110,
            105,
            5,
            999,
        )
        .unwrap();
        // First ABI address word starts immediately after the 4-byte selector.
        assert_eq!(&v2_first[10..74], format!("{:0>64}", &A[2..]).as_str());
        assert_eq!(&v2_first[74..138], format!("{:0>64}", &B[2..]).as_str());
        assert_eq!(&v3_first[10..74], format!("{:0>64}", &B[2..]).as_str());
        assert_eq!(&v3_first[74..138], format!("{:0>64}", &A[2..]).as_str());
    }

    #[test]
    fn rejects_same_token_pair_same_router_and_zero_profit_floor() {
        assert!(encode_executor_calldata(
            ExecutorRoute::V2ThenV3,
            A,
            B,
            C,
            C,
            3000,
             3000, 100,
            110,
            105,
            5,
            999
        )
        .is_none());
        assert!(encode_executor_calldata(
            ExecutorRoute::V2ThenV3,
            A,
            A,
            C,
            D,
            3000,
             3000, 100,
            110,
            105,
            5,
            999
        )
        .is_none());
        assert!(encode_executor_calldata(
            ExecutorRoute::V2ThenV3,
            A,
            B,
            C,
            D,
            3000,
             3000, 100,
            110,
            105,
            0,
            999
        )
        .is_none());
    }

    #[test]
    fn uses_distinct_selectors_for_each_execution_order() {
        let v2_first = encode_executor_calldata(
            ExecutorRoute::V2ThenV3,
            A,
            B,
            C,
            D,
            3000,
             3000, 100,
            110,
            105,
            5,
            999,
        )
        .unwrap();
        let v3_first = encode_executor_calldata(
            ExecutorRoute::V3ThenV2,
            A,
            B,
            C,
            D,
            3000,
             3000, 100,
            110,
            105,
            5,
            999,
        )
        .unwrap();
        assert_ne!(&v2_first[..10], &v3_first[..10]);
    }

    #[test]
    fn encodes_v3_then_v3_with_two_router_addresses_and_fee_tiers() {
        let data = encode_executor_calldata(
            ExecutorRoute::V3ThenV3, A, B, C, D, 500, 3000,
            100, 110, 105, 5, 999,
        ).unwrap();
        assert_eq!(data.len(), 2 + 4 * 2 + 11 * 64);
        assert_eq!(&data[10..74], format!("{:0>64}", &A[2..]).as_str());
        assert_eq!(&data[74..138], format!("{:0>64}", &B[2..]).as_str());
        assert_eq!(&data[266..330], format!("{:0>64}", "1f4").as_str());
        assert_eq!(&data[330..394], format!("{:0>64}", "bb8").as_str());
    }

}
