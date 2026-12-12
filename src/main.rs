mod api;
mod metrics;
mod opportunity;
pub mod pool;
mod quote;
mod transaction;

use api::{
    record_opportunity, record_transaction, serve, set_connected, AppState, DashboardSnapshot,
};
use futures_util::{SinkExt, StreamExt};
use metrics::{summary_interval, PendingMetrics};
use opportunity::candidate_from_transaction;
use serde_json::{json, Value};
use std::{collections::HashMap, sync::Arc};
use tokio::{select, sync::RwLock, time::interval};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{error, info, warn};
use transaction::pending_transaction_hash;

fn install_crypto_provider() {
    // Select Ring explicitly because multiple TLS providers may be compiled in.
    // Rustls currently deprecates this constructor while retaining it for Ring users.
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    provider
        .install_default()
        .expect("failed to install the Rustls Ring CryptoProvider");
}

#[tokio::main]
async fn main() {
    install_crypto_provider();
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let state = AppState {
        dashboard: Arc::new(RwLock::new(DashboardSnapshot::default())),
    };
    let port = std::env::var("PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8080);
    let api_state = state.clone();
    tokio::spawn(async move {
        if let Err(err) = serve(api_state, port).await {
            error!(error = %err, "dashboard/API server stopped");
        }
    });

    match std::env::var("ETH_WS_URL") {
        Ok(endpoint) if !endpoint.trim().is_empty() => loop {
            if let Err(err) = observe_pending_transactions(&endpoint, state.clone()).await {
                error!(error = %err, "Ethereum WebSocket observer failed");
            }
            set_connected(&state, false).await;
            warn!("Ethereum WebSocket observer stopped; retrying in 5 seconds");
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        },
        _ => {
            warn!("ETH_WS_URL is not configured; dashboard API remains available in offline mode");
            info!("No network connection or transaction submission performed.");
            std::future::pending::<()>().await;
        }
    }
}

async fn observe_pending_transactions(
    endpoint: &str,
    state: AppState,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!("connecting to Ethereum WebSocket endpoint in read-only mode");
    let (mut socket, response) = connect_async(endpoint).await?;
    info!(status = %response.status(), "WebSocket connected");

    let subscription = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "eth_subscribe",
        "params": ["newPendingTransactions"]
    });
    socket
        .send(Message::Text(subscription.to_string().into()))
        .await?;

    let mut metrics = PendingMetrics::default();
    let mut report_tick = interval(summary_interval());
    let mut subscription_id: Option<String> = None;
    let mut lookup_requests: HashMap<u64, String> = HashMap::new();
    let mut next_request_id = 2_u64;

    loop {
        select! {
            message = socket.next() => {
                let Some(message) = message else {
                    warn!("Ethereum WebSocket stream ended; provider closed the connection");
                    break;
                };
                match message? {
                    Message::Text(text) => {
                        let parsed: Value = match serde_json::from_str(&text) {
                            Ok(value) => value,
                            Err(err) => { warn!(error = %err, "received invalid JSON message"); continue; }
                        };
                        if let Some(id) = parsed.get("result").and_then(Value::as_str) {
                            if parsed.get("id").and_then(Value::as_u64) == Some(1) {
                                subscription_id = Some(id.to_owned());
                                set_connected(&state, true).await;
                                info!(subscription = %id, "pending transaction subscription active");
                                continue;
                            }
                        }
                        if let Some(request_id) = parsed.get("id").and_then(Value::as_u64) {
                            if let Some(hash) = lookup_requests.remove(&request_id) {
                                if let Some(input) = parsed.get("result").and_then(|tx| tx.get("input")).and_then(Value::as_str) {
                                    let transaction_value = parsed.get("result").and_then(|tx| tx.get("value")).and_then(Value::as_str);
                                    if let Some(candidate) = candidate_from_transaction(&hash, input, transaction_value) {
                                        info!(transaction_hash = %hash, protocol = %candidate.protocol_hint, selector = %candidate.selector, "swap activity candidate screened");
                                        record_opportunity(&state, candidate).await;
                                    }
                                }
                                continue;
                            }
                        }
                        if let Some(hash) = pending_transaction_hash(&parsed) {
                            let is_new = metrics.record(hash);
                            record_transaction(
                                &state,
                                hash,
                                is_new,
                                metrics.total_notifications,
                                metrics.unique_transactions,
                                metrics.duplicate_notifications,
                            )
                            .await;
                            if is_new {
                                info!(transaction_hash = %hash, unique_seen = metrics.unique_count(), "pending transaction observed");
                                let request_id = next_request_id;
                                next_request_id = next_request_id.saturating_add(1);
                                lookup_requests.insert(request_id, hash.to_owned());
                                let lookup = json!({
                                    "jsonrpc": "2.0",
                                    "id": request_id,
                                    "method": "eth_getTransactionByHash",
                                    "params": [hash]
                                });
                                socket.send(Message::Text(lookup.to_string().into())).await?;
                            }
                        } else if let Some(err) = parsed.get("error") {
                            if parsed.get("id").and_then(Value::as_u64) == Some(1) {
                                return Err(std::io::Error::other(format!("subscription rejected: {err}")).into());
                            }
                            warn!(error = %err, "JSON-RPC returned an error");
                        }
                    }
                    Message::Ping(payload) => socket.send(Message::Pong(payload)).await?,
                    Message::Close(frame) => {
                        warn!(?frame, subscribed = subscription_id.is_some(), "WebSocket closed by provider");
                        break;
                    }
                    _ => {}
                }
            }
            _ = report_tick.tick() => {
                info!(summary = %metrics.summary(), "pending transaction telemetry");
            }
        }
    }
    set_connected(&state, false).await;
    if let Some(id) = subscription_id {
        info!(subscription = %id, summary = %metrics.summary(), "observer disconnected");
    }
    Ok(())
}

#[cfg(test)]
mod observer_tests {
    use super::*;
    use tokio_tungstenite::accept_async;

    #[tokio::test]
    async fn observer_receives_pending_hash_and_updates_dashboard_state() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let hash = format!("0x{}", "a".repeat(64));

        let provider_hash = hash.clone();
        let provider = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();

            let subscription_request = socket.next().await.unwrap().unwrap();
            let request: Value =
                serde_json::from_str(subscription_request.to_text().unwrap()).unwrap();
            assert_eq!(request["method"], "eth_subscribe");
            assert_eq!(request["params"][0], "newPendingTransactions");

            socket
                .send(Message::Text(
                    json!({"jsonrpc":"2.0","id":1,"result":"0xsubscription"})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
            socket
                .send(Message::Text(
                    json!({
                        "jsonrpc":"2.0",
                        "method":"eth_subscription",
                        "params":{
                            "subscription":"0xsubscription",
                            "result":provider_hash
                        }
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();

            let lookup_request = socket.next().await.unwrap().unwrap();
            let lookup: Value = serde_json::from_str(lookup_request.to_text().unwrap()).unwrap();
            assert_eq!(lookup["method"], "eth_getTransactionByHash");
            assert_eq!(lookup["params"][0], provider_hash);
            socket
                .send(Message::Text(
                    json!({
                        "jsonrpc":"2.0",
                        "id":lookup["id"],
                        "result":{"hash":provider_hash,"input":"0x38ed1739deadbeef"}
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
            socket.close(None).await.unwrap();
        });

        let state = AppState {
            dashboard: Arc::new(RwLock::new(DashboardSnapshot::default())),
        };
        let endpoint = format!("ws://{address}");
        observe_pending_transactions(&endpoint, state.clone())
            .await
            .unwrap();
        provider.await.unwrap();

        let snapshot = state.dashboard.read().await.clone();
        assert!(!snapshot.connected);
        assert_eq!(snapshot.total_notifications, 1);
        assert_eq!(snapshot.unique_transactions, 1);
        assert_eq!(snapshot.latest_transactions.len(), 1);
        assert_eq!(snapshot.latest_transactions[0].hash, hash);
        assert_eq!(snapshot.opportunity_candidates.len(), 1);
        assert_eq!(
            snapshot.opportunity_candidates[0].protocol_hint,
            "v2-compatible-router"
        );
    }
}
