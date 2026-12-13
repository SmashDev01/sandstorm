use serde::Serialize;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DecodedSwap {
    pub method: String,
    pub amount_specified: String,
    pub amount_limit: Option<String>,
    pub amount_semantics: String,
    pub transaction_value: Option<String>,
    pub token_path: Vec<String>,
    pub fee_tiers: Vec<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct OpportunityCandidate {
    pub hash: String,
    pub classification: String,
    pub protocol_hint: String,
    pub selector: String,
    pub detected_at_unix_ms: u128,
    pub decoded_swap: Option<DecodedSwap>,
}

/// Returns the method and the ABI word containing the dynamic address[] path.
/// Only common V2-compatible router methods are decoded at this stage.
fn v2_method(selector: &str) -> Option<(&'static str, usize, &'static str)> {
    match selector {
        "0x38ed1739" => Some(("swapExactTokensForTokens", 2, "exact_input")),
        "0x8803dbee" => Some(("swapTokensForExactTokens", 2, "exact_output")),
        "0x18cbafe5" => Some(("swapExactTokensForETH", 2, "exact_input")),
        "0x4a25d94a" => Some(("swapTokensForExactETH", 2, "exact_output")),
        "0x7ff36ab5" => Some(("swapExactETHForTokens", 1, "exact_input")),
        "0xfb3bdb41" => Some(("swapETHForExactTokens", 1, "exact_output")),
        "0x5c11d795" => Some((
            "swapExactTokensForTokensSupportingFeeOnTransferTokens",
            2,
            "exact_input",
        )),
        "0x791ac947" => Some((
            "swapExactTokensForETHSupportingFeeOnTransferTokens",
            2,
            "exact_input",
        )),
        "0xb6f9de95" => Some((
            "swapExactETHForTokensSupportingFeeOnTransferTokens",
            1,
            "exact_input",
        )),
        _ => None,
    }
}

fn hex_bytes(input: &str) -> Option<Vec<u8>> {
    let raw = input.strip_prefix("0x")?;
    if raw.len() % 2 != 0 {
        return None;
    }
    (0..raw.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&raw[index..index + 2], 16).ok())
        .collect()
}

fn word(bytes: &[u8], index: usize) -> Option<&[u8]> {
    let start = index.checked_mul(32)?;
    bytes.get(start..start.checked_add(32)?)
}

fn word_usize(bytes: &[u8], index: usize) -> Option<usize> {
    let value = word(bytes, index)?;
    if value[..24].iter().any(|byte| *byte != 0) {
        return None;
    }
    let mut tail = [0_u8; 8];
    tail.copy_from_slice(&value[24..]);
    usize::try_from(u64::from_be_bytes(tail)).ok()
}

fn uint_string(bytes: &[u8], index: usize) -> Option<String> {
    let value = word(bytes, index)?;
    let first_nonzero = value.iter().position(|byte| *byte != 0).unwrap_or(31);
    Some(format!(
        "0x{}",
        value[first_nonzero..]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    ))
}

#[allow(clippy::chunks_exact_to_as_chunks)]
fn decode_v2_swap(
    input: &str,
    selector: &str,
    transaction_value: Option<&str>,
) -> Option<DecodedSwap> {
    let (method, path_word, semantics) = v2_method(selector)?;
    let calldata = hex_bytes(input)?;
    let args = calldata.get(4..)?;
    let path_offset = word_usize(args, path_word)?;
    if path_offset % 32 != 0 {
        return None;
    }
    let path_start = path_offset;
    let length_end = path_start.checked_add(32)?;
    let length_word = args.get(path_start..length_end)?;
    if length_word[..24].iter().any(|byte| *byte != 0) {
        return None;
    }
    let mut length_tail = [0_u8; 8];
    length_tail.copy_from_slice(&length_word[24..]);
    let path_len = usize::try_from(u64::from_be_bytes(length_tail)).ok()?;
    if !(2..=10).contains(&path_len) {
        return None;
    }
    let addresses_start = length_end;
    let addresses_end = addresses_start.checked_add(path_len.checked_mul(32)?)?;
    let encoded_addresses = args.get(addresses_start..addresses_end)?;
    let mut token_path: Vec<String> = Vec::with_capacity(path_len);
    for chunk in encoded_addresses.chunks_exact(32) {
        if chunk[..12].iter().any(|byte| *byte != 0) {
            return None;
        }
        let address = format!(
            "0x{}",
            chunk[12..]
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        );
        // Reject impossible hops early: the zero address is not a tradable
        // ERC-20, and a token cannot be swapped against itself in one hop.
        if address[2..].bytes().all(|byte| byte == b'0')
            || token_path
                .last()
                .is_some_and(|previous| previous.eq_ignore_ascii_case(&address))
        {
            return None;
        }
        token_path.push(address);
    }

    let (amount_specified, amount_limit) = match selector {
        "0x7ff36ab5" | "0xb6f9de95" => (transaction_value?.to_owned(), Some(uint_string(args, 0)?)),
        "0xfb3bdb41" => (uint_string(args, 0)?, Some(transaction_value?.to_owned())),
        _ => (uint_string(args, 0)?, Some(uint_string(args, 1)?)),
    };

    Some(DecodedSwap {
        method: method.to_owned(),
        amount_specified,
        amount_limit,
        amount_semantics: semantics.to_owned(),
        transaction_value: transaction_value.map(str::to_owned),
        token_path,
        fee_tiers: Vec::new(),
    })
}

fn address_string(bytes: &[u8], index: usize) -> Option<String> {
    let value = word(bytes, index)?;
    if value[..12].iter().any(|byte| *byte != 0) {
        return None;
    }
    Some(format!(
        "0x{}",
        value[12..]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    ))
}

#[allow(clippy::manual_is_multiple_of)]
fn decode_v3_packed_path(path: &[u8]) -> Option<(Vec<String>, Vec<u32>)> {
    if path.len() < 43 || (path.len() - 20) % 23 != 0 {
        return None;
    }
    let mut tokens = Vec::with_capacity((path.len() - 20) / 23 + 1);
    let mut fee_tiers = Vec::with_capacity((path.len() - 20) / 23);
    let mut offset = 0_usize;
    loop {
        tokens.push(format!(
            "0x{}",
            path.get(offset..offset.checked_add(20)?)?
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        ));
        if offset + 20 == path.len() {
            break;
        }
        let fee_start = offset.checked_add(20)?;
        let fee_end = fee_start.checked_add(3)?;
        let fee = path.get(fee_start..fee_end)?;
        fee_tiers.push((u32::from(fee[0]) << 16) | (u32::from(fee[1]) << 8) | u32::from(fee[2]));
        offset = offset.checked_add(23)?;
    }
    (2..=10)
        .contains(&tokens.len())
        .then_some((tokens, fee_tiers))
}

fn decode_v3_dynamic_path(args: &[u8], exact_output: bool) -> Option<DecodedSwap> {
    let tuple_start = word_usize(args, 0)?;
    if tuple_start % 32 != 0 {
        return None;
    }
    let tuple = args.get(tuple_start..)?;
    let path_offset = word_usize(tuple, 0)?;
    if path_offset % 32 != 0 {
        return None;
    }
    let length_start = path_offset;
    let length_word = tuple.get(length_start..length_start.checked_add(32)?)?;
    if length_word[..24].iter().any(|byte| *byte != 0) {
        return None;
    }
    let mut tail = [0_u8; 8];
    tail.copy_from_slice(&length_word[24..]);
    let path_len = usize::try_from(u64::from_be_bytes(tail)).ok()?;
    let path_start = length_start.checked_add(32)?;
    let path_end = path_start.checked_add(path_len)?;
    let (token_path, fee_tiers) = decode_v3_packed_path(tuple.get(path_start..path_end)?)?;
    Some(DecodedSwap {
        method: if exact_output {
            "exactOutput"
        } else {
            "exactInput"
        }
        .to_owned(),
        amount_specified: uint_string(tuple, 3)?,
        amount_limit: Some(uint_string(tuple, 4)?),
        amount_semantics: if exact_output {
            "exact_output"
        } else {
            "exact_input"
        }
        .to_owned(),
        transaction_value: None,
        token_path: if exact_output {
            token_path.into_iter().rev().collect()
        } else {
            token_path
        },
        fee_tiers: if exact_output {
            fee_tiers.into_iter().rev().collect()
        } else {
            fee_tiers
        },
    })
}

fn decode_v3_single(input: &str, selector: &str) -> Option<DecodedSwap> {
    let calldata = hex_bytes(input)?;
    let args = calldata.get(4..)?;
    let legacy = matches!(selector, "0x414bf389" | "0xdb3e2198");
    let exact_output = matches!(selector, "0x5023b4df" | "0xdb3e2198");
    let token_in = address_string(args, 0)?;
    let token_out = address_string(args, 1)?;
    let fee_word = word(args, 2)?;
    if fee_word[..29].iter().any(|byte| *byte != 0) {
        return None;
    }
    let fee_tier =
        (u32::from(fee_word[29]) << 16) | (u32::from(fee_word[30]) << 8) | u32::from(fee_word[31]);
    let amount_index = if legacy { 5 } else { 4 };
    Some(DecodedSwap {
        method: if exact_output {
            "exactOutputSingle"
        } else {
            "exactInputSingle"
        }
        .to_owned(),
        amount_specified: uint_string(args, amount_index)?,
        amount_limit: Some(uint_string(args, amount_index + 1)?),
        amount_semantics: if exact_output {
            "exact_output"
        } else {
            "exact_input"
        }
        .to_owned(),
        transaction_value: None,
        token_path: vec![token_in, token_out],
        fee_tiers: vec![fee_tier],
    })
}

fn decode_v3_swap(input: &str, selector: &str) -> Option<DecodedSwap> {
    match selector {
        "0x04e45aaf" | "0x414bf389" | "0x5023b4df" | "0xdb3e2198" => {
            decode_v3_single(input, selector)
        }
        "0xb858183f" | "0x09b81346" => {
            let calldata = hex_bytes(input)?;
            decode_v3_dynamic_path(calldata.get(4..)?, selector == "0x09b81346")
        }
        _ => None,
    }
}

/// Classifies common public swap entrypoints. A selector match is a screening
/// signal only; it does not establish a profitable or executable opportunity.
pub fn classify_swap_input(input: &str) -> Option<(&'static str, &'static str)> {
    let selector = input.get(..10)?.to_ascii_lowercase();
    match selector.as_str() {
        "0x38ed1739" | "0x8803dbee" | "0x7ff36ab5" | "0x18cbafe5" | "0x4a25d94a" | "0xfb3bdb41"
        | "0x5c11d795" | "0x791ac947" | "0xb6f9de95" => {
            Some(("swap_activity", "v2-compatible-router"))
        }
        "0x04e45aaf" | "0xb858183f" | "0x5023b4df" | "0x09b81346" | "0xdb3e2198" | "0x414bf389" => {
            Some(("swap_activity", "v3-compatible-router"))
        }
        _ => None,
    }
}

pub fn candidate_from_transaction(
    hash: &str,
    input: &str,
    transaction_value: Option<&str>,
) -> Option<OpportunityCandidate> {
    let (classification, protocol_hint) = classify_swap_input(input)?;
    let selector = input.get(..10)?.to_ascii_lowercase();
    Some(OpportunityCandidate {
        hash: hash.to_owned(),
        classification: classification.to_owned(),
        protocol_hint: protocol_hint.to_owned(),
        selector: selector.clone(),
        detected_at_unix_ms: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
        decoded_swap: if protocol_hint == "v2-compatible-router" {
            decode_v2_swap(input, &selector, transaction_value)
        } else {
            decode_v3_swap(input, &selector)
        },
    })
}

#[cfg(test)]
mod tests {
    use super::{candidate_from_transaction, classify_swap_input, decode_v2_swap};

    fn word(value: u64) -> String {
        format!("{value:064x}")
    }

    fn address(value: u8) -> String {
        format!("{}{:040x}", "0".repeat(24), value)
    }

    #[test]
    fn recognizes_common_v2_and_v3_swap_selectors() {
        assert_eq!(
            classify_swap_input("0x38ed1739deadbeef"),
            Some(("swap_activity", "v2-compatible-router"))
        );
        assert_eq!(
            classify_swap_input("0x04e45aafdeadbeef"),
            Some(("swap_activity", "v3-compatible-router"))
        );
    }

    #[test]
    fn recognizes_and_decodes_fee_on_transfer_v2_router_methods() {
        let token_input_args = format!(
            "{}{}{}{}{}{}{}{}",
            word(100),
            word(0),
            word(160),
            word(0),
            word(0),
            word(2),
            address(1),
            address(2)
        );
        let eth_input_args = format!(
            "{}{}{}{}{}{}",
            word(90),
            word(128),
            word(0),
            word(0),
            word(2),
            address(1)
        ) + &address(2);
        for (selector, expected_method, args, value, expected_amount) in [
            (
                "0x5c11d795",
                "swapExactTokensForTokensSupportingFeeOnTransferTokens",
                token_input_args.as_str(),
                None,
                "0x64",
            ),
            (
                "0x791ac947",
                "swapExactTokensForETHSupportingFeeOnTransferTokens",
                token_input_args.as_str(),
                None,
                "0x64",
            ),
            (
                "0xb6f9de95",
                "swapExactETHForTokensSupportingFeeOnTransferTokens",
                eth_input_args.as_str(),
                Some("0xde0b6b3a7640000"),
                "0xde0b6b3a7640000",
            ),
        ] {
            let input = format!("{selector}{args}");
            assert_eq!(
                classify_swap_input(&input),
                Some(("swap_activity", "v2-compatible-router"))
            );
            let decoded = decode_v2_swap(&input, selector, value).unwrap();
            assert_eq!(decoded.method, expected_method);
            assert_eq!(decoded.amount_semantics, "exact_input");
            assert_eq!(decoded.amount_specified, expected_amount);
            assert_eq!(decoded.token_path.len(), 2);
        }
    }

    #[test]
    fn rejects_zero_address_and_identical_adjacent_tokens_in_v2_paths() {
        for second_token in [0_u8, 1_u8] {
            let args = format!(
                "{}{}{}{}{}{}{}{}",
                word(100),
                word(90),
                word(160),
                word(0),
                word(0),
                word(2),
                address(1),
                address(second_token)
            );
            let input = format!("0x38ed1739{args}");
            assert!(decode_v2_swap(&input, "0x38ed1739", None).is_none());
        }
    }

    #[test]
    fn ignores_unknown_or_malformed_calldata() {
        assert_eq!(classify_swap_input("0x12345678"), None);
        assert_eq!(classify_swap_input("not-hex"), None);
    }

    #[test]
    fn decodes_v2_token_path_and_amount_constraints() {
        let args = format!(
            "{}{}{}{}{}{}{}{}",
            word(100),
            word(90),
            word(160),
            word(0),
            word(0),
            word(2),
            address(1),
            address(2)
        );
        let input = format!("0x38ed1739{args}");
        let decoded = decode_v2_swap(&input, "0x38ed1739", None).unwrap();
        assert_eq!(decoded.method, "swapExactTokensForTokens");
        assert_eq!(decoded.amount_semantics, "exact_input");
        assert_eq!(
            decoded.token_path,
            vec![
                "0x0000000000000000000000000000000000000001",
                "0x0000000000000000000000000000000000000002"
            ]
        );
    }

    #[test]
    fn decodes_eth_input_using_transaction_value_and_minimum_output() {
        let args = format!(
            "{}{}{}{}{}{}{}",
            word(90),
            word(128),
            word(0),
            word(0),
            word(2),
            address(1),
            address(2)
        );
        let input = format!("0x7ff36ab5{args}");
        let decoded = decode_v2_swap(&input, "0x7ff36ab5", Some("0xde0b6b3a7640000")).unwrap();
        assert_eq!(decoded.amount_specified, "0xde0b6b3a7640000");
        assert_eq!(decoded.amount_limit.as_deref(), Some("0x5a"));
        assert_eq!(decoded.amount_semantics, "exact_input");
    }

    #[test]
    fn decodes_v3_exact_input_single_router02() {
        let args = format!(
            "{}{}{}{}{}{}{}",
            address(1),
            address(2),
            word(3000),
            word(9),
            word(100),
            word(90),
            word(0)
        );
        let candidate = candidate_from_transaction(
            &format!("0x{}", "b".repeat(64)),
            &format!("0x04e45aaf{args}"),
            None,
        )
        .unwrap();
        let decoded = candidate.decoded_swap.unwrap();
        assert_eq!(decoded.method, "exactInputSingle");
        assert_eq!(decoded.amount_specified, "0x64");
        assert_eq!(decoded.amount_limit.as_deref(), Some("0x5a"));
        assert_eq!(decoded.fee_tiers, vec![3000]);
        assert_eq!(
            decoded.token_path,
            vec![
                "0x0000000000000000000000000000000000000001",
                "0x0000000000000000000000000000000000000002"
            ]
        );
    }

    #[test]
    fn decodes_v3_exact_input_packed_multi_hop_path() {
        let packed_path = format!("{:040x}{:06x}{:040x}", 1, 3000, 2);
        let mut tuple = format!(
            "{}{}{}{}{}",
            word(160),
            word(9),
            word(0),
            word(100),
            word(90)
        );
        tuple.push_str(&word(packed_path.len() as u64 / 2));
        tuple.push_str(&packed_path);
        if packed_path.len() % 64 != 0 {
            tuple.push_str(&"0".repeat(64 - packed_path.len() % 64));
        }
        let args = format!("{}{}", word(32), tuple);
        let candidate = candidate_from_transaction(
            &format!("0x{}", "c".repeat(64)),
            &format!("0xb858183f{args}"),
            None,
        )
        .unwrap();
        let decoded = candidate.decoded_swap.unwrap();
        assert_eq!(decoded.method, "exactInput");
        assert_eq!(decoded.amount_specified, "0x64");
        assert_eq!(decoded.token_path.len(), 2);
        assert_eq!(decoded.fee_tiers, vec![3000]);
        assert_eq!(decoded.token_path[0], format!("0x{:040x}", 1));
        assert_eq!(decoded.token_path[1], format!("0x{:040x}", 2));
    }

    #[test]
    fn creates_screening_candidate_without_claiming_profitability() {
        let candidate = candidate_from_transaction(
            &format!("0x{}", "a".repeat(64)),
            "0x38ed1739deadbeef",
            None,
        )
        .unwrap();
        assert_eq!(candidate.classification, "swap_activity");
        assert_eq!(candidate.protocol_hint, "v2-compatible-router");
        assert!(candidate.decoded_swap.is_none());
    }
}
