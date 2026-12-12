use serde_json::Value;

pub fn pending_transaction_hash(message: &Value) -> Option<&str> {
    if message.get("method").and_then(Value::as_str) != Some("eth_subscription") {
        return None;
    }

    message
        .get("params")?
        .get("result")?
        .as_str()
        .filter(|value| {
            value.starts_with("0x")
                && value.len() == 66
                && value[2..].bytes().all(|byte| byte.is_ascii_hexdigit())
        })
}

#[cfg(test)]
mod tests {
    use super::pending_transaction_hash;
    use serde_json::json;

    #[test]
    fn extracts_valid_pending_hash() {
        let message = json!({
            "jsonrpc": "2.0",
            "method": "eth_subscription",
            "params": { "subscription": "0x1", "result": format!("0x{}", "a".repeat(64)) }
        });
        assert_eq!(pending_transaction_hash(&message).unwrap().len(), 66);
    }

    #[test]
    fn rejects_non_subscription_and_malformed_hashes() {
        assert!(pending_transaction_hash(&json!({"result": "0x123"})).is_none());
        let message = json!({
            "method": "eth_subscription",
            "params": { "result": "0x123" }
        });
        assert!(pending_transaction_hash(&message).is_none());
    }
}
