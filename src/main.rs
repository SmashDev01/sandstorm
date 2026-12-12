mod metrics;
mod transaction;

use futures_util::{SinkExt, StreamExt};
use metrics::{summary_interval, PendingMetrics};
use serde_json::{json, Value};
use tokio::{select, time::interval};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{error, info, warn};
use transaction::pending_transaction_hash;

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let endpoint = match std::env::var("ETH_WS_URL") {
        Ok(value) if !value.trim().is_empty() => value,
        _ => {
            warn!("ETH_WS_URL is not configured; set it in .env to start read-only monitoring");
            info!("Sandstorm configuration check complete. No network connection or transaction submission performed.");
            return;
        }
    };

    if let Err(err) = observe_pending_transactions(&endpoint).await {
        error!(error = %err, "observer stopped");
        std::process::exit(1);
    }
}

async fn observe_pending_transactions(
    endpoint: &str,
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

    loop {
        select! {
            message = socket.next() => {
                let Some(message) = message else {
                    break;
                };
                match message? {
                    Message::Text(text) => {
                        let parsed: Value = match serde_json::from_str(&text) {
                            Ok(value) => value,
                            Err(err) => {
                                warn!(error = %err, "received invalid JSON message");
                                continue;
                            }
                        };

                        if let Some(id) = parsed.get("result").and_then(Value::as_str) {
                            if parsed.get("id").and_then(Value::as_u64) == Some(1) {
                                subscription_id = Some(id.to_owned());
                                info!(subscription = %id, "pending transaction subscription active");
                                continue;
                            }
                        }

                        if let Some(hash) = pending_transaction_hash(&parsed) {
                            let is_new = metrics.record(hash);
                            if is_new {
                                info!(transaction_hash = %hash, unique_seen = metrics.unique_count(), "pending transaction observed");
                            }
                        } else if let Some(err) = parsed.get("error") {
                            warn!(error = %err, "JSON-RPC returned an error");
                        }
                    }
                    Message::Ping(payload) => socket.send(Message::Pong(payload)).await?,
                    Message::Close(frame) => {
                        info!(?frame, "WebSocket closed by provider");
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

    if let Some(id) = subscription_id {
        info!(subscription = %id, summary = %metrics.summary(), "observer disconnected");
    }
    Ok(())
}
