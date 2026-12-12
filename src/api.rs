use axum::{extract::State, routing::get, Json, Router};
use serde::Serialize;
use std::sync::Arc;
use tokio::sync::RwLock;
use tower_http::services::ServeDir;

#[derive(Clone)]
pub struct AppState {
    pub dashboard: Arc<RwLock<DashboardSnapshot>>,
}

#[derive(Clone, Default, Serialize)]
pub struct DashboardSnapshot {
    pub connected: bool,
    pub total_notifications: u64,
    pub unique_transactions: u64,
    pub duplicate_notifications: u64,
    pub latest_transactions: Vec<ObservedTransaction>,
}

#[derive(Clone, Serialize)]
pub struct ObservedTransaction {
    pub hash: String,
    pub observed_at_unix_ms: u128,
}

impl Default for DashboardSnapshot {
    fn default() -> Self {
        Self {
            connected: false,
            total_notifications: 0,
            unique_transactions: 0,
            duplicate_notifications: 0,
            latest_transactions: Vec::new(),
        }
    }
}

pub async fn serve(
    state: AppState,
    port: u16,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let app = Router::new()
        .route("/api/status", get(status))
        .route("/api/transactions", get(transactions))
        .fallback_service(ServeDir::new("dashboard").append_index_html_on_directories(true))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await?;
    tracing::info!(port, "Sandstorm dashboard/API listening");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn status(State(state): State<AppState>) -> Json<DashboardSnapshot> {
    Json(state.dashboard.read().await.clone())
}

async fn transactions(State(state): State<AppState>) -> Json<Vec<ObservedTransaction>> {
    Json(state.dashboard.read().await.latest_transactions.clone())
}

pub async fn set_connected(state: &AppState, connected: bool) {
    state.dashboard.write().await.connected = connected;
}

pub async fn record_transaction(
    state: &AppState,
    hash: &str,
    _is_new: bool,
    total: u64,
    unique: u64,
    duplicates: u64,
) {
    let mut snapshot = state.dashboard.write().await;
    snapshot.total_notifications = total;
    snapshot.unique_transactions = unique;
    snapshot.duplicate_notifications = duplicates;
    snapshot.latest_transactions.insert(
        0,
        ObservedTransaction {
            hash: hash.to_owned(),
            observed_at_unix_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis(),
        },
    );
    snapshot.latest_transactions.truncate(50);
}
