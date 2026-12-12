use serde::Serialize;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DecodedSwap {
    pub method: String,
    pub amount_specified: String,
    pub amount_limit: Option<String>,
    pub amount_semantics: String,
    pub transaction_value: Option<String>,
    pub token_path: Vec<String>,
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
    let mut token_path = Vec::with_capacity(path_len);
    for chunk in encoded_addresses.chunks_exact(32) {
        if chunk[..12].iter().any(|byte| *byte != 0) {
            return None;
        }
        token_path.push(format!(
            "0x{}",
            chunk[12..]
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        ));
    }

    let (amount_specified, amount_limit) = match selector {
        "0x7ff36ab5" => (transaction_value?.to_owned(), Some(uint_string(args, 0)?)),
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
    })
}

/// Classifies common public swap entrypoints. A selector match is a screening
/// signal only; it does not establish a profitable or executable opportunity.
pub fn classify_swap_input(input: &str) -> Option<(&'static str, &'static str)> {
    let selector = input.get(..10)?.to_ascii_lowercase();
    match selector.as_str() {
        "0x38ed1739" | "0x8803dbee" | "0x7ff36ab5" | "0x18cbafe5" | "0x4a25d94a" | "0xfb3bdb41" => {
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
        decoded_swap: decode_v2_swap(input, &selector, transaction_value),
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
