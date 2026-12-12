use serde::Serialize;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct OpportunityCandidate {
    pub hash: String,
    pub classification: String,
    pub protocol_hint: String,
    pub selector: String,
    pub detected_at_unix_ms: u128,
}

/// Classifies common public swap entrypoints for downstream, read-only analysis.
/// This is a screening signal only: it does not estimate profit or imply an
/// executable arbitrage opportunity.
pub fn classify_swap_input(input: &str) -> Option<(&'static str, &'static str)> {
    let selector = input.get(..10)?.to_ascii_lowercase();
    match selector.as_str() {
        // Uniswap V2-compatible router methods.
        "0x38ed1739" | "0x8803dbee" | "0x7ff36ab5" | "0x18cbafe5" | "0x4a25d94a" | "0xfb3bdb41" => {
            Some(("swap_activity", "v2-compatible-router"))
        }
        // Uniswap V3 SwapRouter / SwapRouter02 methods.
        "0x04e45aaf" | "0xb858183f" | "0x5023b4df" | "0x09b81346" | "0xdb3e2198" | "0x414bf389" => {
            Some(("swap_activity", "v3-compatible-router"))
        }
        _ => None,
    }
}

pub fn candidate_from_transaction(hash: &str, input: &str) -> Option<OpportunityCandidate> {
    let (classification, protocol_hint) = classify_swap_input(input)?;
    let selector = input.get(..10)?.to_ascii_lowercase();
    Some(OpportunityCandidate {
        hash: hash.to_owned(),
        classification: classification.to_owned(),
        protocol_hint: protocol_hint.to_owned(),
        selector,
        detected_at_unix_ms: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
    })
}

#[cfg(test)]
mod tests {
    use super::{candidate_from_transaction, classify_swap_input};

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
    fn creates_screening_candidate_without_claiming_profitability() {
        let candidate =
            candidate_from_transaction(&format!("0x{}", "a".repeat(64)), "0x38ed1739deadbeef")
                .unwrap();
        assert_eq!(candidate.classification, "swap_activity");
        assert_eq!(candidate.protocol_hint, "v2-compatible-router");
    }
}
