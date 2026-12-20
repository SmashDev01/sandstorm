use crate::{
    backtest::{run_backtest, BacktestRequest, BacktestResult},
    opportunity::OpportunityCandidate,
    pool::{
        decode_decimals, decode_pair_address, decode_reserves, decode_token_address,
        decode_v2_get_amounts_out, encode_decimals, encode_get_pair, encode_get_reserves,
        encode_token0, encode_token1, encode_v2_get_amounts_out, eth_call_request, PoolSnapshot,
        UNISWAP_V2_ROUTER, V2_VENUES,
    },
    quote::constant_product_amount_out,
    simulator::{estimate_v2_round_trip, V2RoundTripInput},
    v3_pool::{
        decode_liquidity, decode_pool_address, decode_quote_exact_input, decode_quote_exact_output,
        decode_slot0, encode_get_pool, encode_liquidity, encode_quote_exact_input,
        encode_quote_exact_output, encode_slot0, V3PoolSnapshot, UNISWAP_V3_FACTORY,
        UNISWAP_V3_QUOTER_V2,
    },
    v4_pool::{
        decode_liquidity as decode_v4_liquidity, decode_quote as decode_v4_quote,
        decode_slot0 as decode_v4_slot0, encode_get_liquidity as encode_v4_get_liquidity,
        encode_get_slot0 as encode_v4_get_slot0,
        encode_quote_exact_input_single as encode_v4_quote_exact_input_single,
        pool_id as v4_pool_id, standard_pool_key, V4PoolSnapshot, UNISWAP_V4_QUOTER,
        UNISWAP_V4_STATE_VIEW,
    },
};
use axum::{
    extract::State,
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::PathBuf,
    sync::{Arc, Mutex},
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::RwLock,
};
use tokio_tungstenite::{connect_async, tungstenite::Message, WebSocketStream};
use tower_http::services::{ServeDir, ServeFile};

#[derive(Clone)]
pub struct AppState {
    pub dashboard: Arc<RwLock<DashboardSnapshot>>,
    pub history: Option<Arc<Mutex<HistoryStore>>>,
}

pub struct HistoryStore {
    path: PathBuf,
}

impl HistoryStore {
    pub fn new(path: PathBuf) -> Result<Self, std::io::Error> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        OpenOptions::new().create(true).append(true).open(&path)?;
        Ok(Self { path })
    }

    fn append(&self, event_type: &str, data: serde_json::Value) -> Result<(), std::io::Error> {
        let event = serde_json::json!({
            "event_type": event_type,
            "recorded_at_unix_secs": std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs(),
            "data": data
        });
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        writeln!(file, "{}", event)?;
        file.flush()
    }

    fn append_imported(
        &self,
        events: &[serde_json::Value],
    ) -> Result<(usize, usize), std::io::Error> {
        let existing = OpenOptions::new().read(true).open(&self.path)?;
        let reader = BufReader::new(existing);
        let mut seen = std::collections::HashSet::new();
        for line in reader.lines().map_while(Result::ok) {
            if let Ok(event) = serde_json::from_str::<serde_json::Value>(&line) {
                let key = serde_json::to_string(&event)
                    .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
                seen.insert(key);
            }
        }

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        let mut imported = 0;
        let mut skipped_duplicates = 0;
        for event in events {
            let key = serde_json::to_string(event)
                .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
            if !seen.insert(key.clone()) {
                skipped_duplicates += 1;
                continue;
            }
            file.write_all(key.as_bytes())?;
            file.write_all(b"\n")?;
            imported += 1;
        }
        file.flush()?;
        Ok((imported, skipped_duplicates))
    }

    fn recent(&self, limit: usize) -> Result<Vec<serde_json::Value>, std::io::Error> {
        let file = OpenOptions::new().read(true).open(&self.path)?;
        let reader = BufReader::new(file);
        let keep = limit.min(5000);
        let mut events = std::collections::VecDeque::with_capacity(keep);
        for line in reader.lines().map_while(Result::ok) {
            if let Ok(event) = serde_json::from_str::<serde_json::Value>(&line) {
                if keep == 0 {
                    continue;
                }
                if events.len() == keep {
                    events.pop_front();
                }
                events.push_back(event);
            }
        }
        Ok(events.into_iter().collect())
    }
}

#[derive(Clone, Default, Serialize)]
pub struct DashboardSnapshot {
    pub connected: bool,
    pub total_notifications: u64,
    pub unique_transactions: u64,
    pub duplicate_notifications: u64,
    pub latest_transactions: Vec<ObservedTransaction>,
    pub opportunity_candidates: Vec<OpportunityCandidate>,
    pub pools: Vec<PoolSnapshot>,
    pub v3_pools: Vec<V3PoolSnapshot>,
    pub v4_pools: Vec<V4PoolSnapshot>,
    pub v2_venue_metrics: Vec<V2VenueMetrics>,
    pub v2_swap_decodes: Vec<V2SwapDecodeMetrics>,
}

#[derive(Clone, Debug, Serialize)]
pub struct V2SwapDecodeMetrics {
    pub selector: String,
    pub method: String,
    pub decoded_count: u64,
    pub last_token_path: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct V2VenueMetrics {
    pub venue: String,
    pub factory_address: String,
    pub lookup_attempts: u64,
    pub pair_not_found: u64,
    pub pairs_verified: u64,
    pub rpc_errors: u64,
    pub invalid_responses: u64,
    pub last_lookup_unix_secs: Option<u64>,
    pub last_pair_address: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct V3MarketGroup {
    pub token0: String,
    pub token1: String,
    pub distinct_pool_count: usize,
    pub fee_tiers: Vec<u32>,
    pub pool_addresses: Vec<String>,
    pub latest_observed_at_unix_secs: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct CrossVenuePool {
    pub protocol: &'static str,
    pub pool_address: String,
    pub fee_tier: Option<u32>,
    pub observed_at_unix_secs: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct CrossVenueMarket {
    pub token0: String,
    pub token1: String,
    pub distinct_pool_count: usize,
    pub venues: Vec<CrossVenuePool>,
    pub latest_observed_at_unix_secs: u64,
}

#[derive(Clone, Serialize)]
pub struct ObservedTransaction {
    pub hash: String,
    pub observed_at_unix_ms: u128,
}

pub fn app(state: AppState) -> Router {
    Router::new()
        .route("/api/status", get(status))
        .route("/api/transactions", get(transactions))
        .route("/api/opportunities", get(opportunities))
        .route("/api/backtest", post(backtest))
        .route("/api/history", get(history))
        .route("/api/history/import", post(import_history))
        .route("/api/history/backtest-v2", post(backtest_history_v2))
        .route("/api/pools", get(pools))
        .route("/api/pools/v3", get(v3_pools))
        .route("/api/pools/v4", get(v4_pools))
        .route("/api/markets/v3", get(v3_markets))
        .route("/api/markets", get(cross_venue_markets))
        .route("/api/quote", post(quote))
        .route("/api/arbitrage/simulate-v2", post(simulate_v2_round_trip))
        .route("/api/quote/pool", post(quote_from_pool))
        .route("/api/quote/v3", post(quote_v3))
        .route("/api/quote/v4", post(quote_v4))
        .route("/api/arbitrage/evaluate-v4", post(evaluate_v4_cross_venue))
        .route("/api/diagnostics/v4-sepolia", get(v4_sepolia_diagnostics))
        .route("/api/diagnostics/v3-quote", get(v3_quote_diagnostics))
        .route("/api/diagnostics/arbitrage", get(arbitrage_diagnostics))
        .route(
            "/api/diagnostics/markets",
            get(multi_market_arbitrage_diagnostics),
        )
        .route("/api/compare/v3", post(compare_v3))
        .route("/api/compare", post(compare_cross_protocol))
        .route(
            "/api/arbitrage/simulate",
            post(simulate_cross_venue_arbitrage),
        )
        .route("/api/quote/v3/exact-output", post(quote_v3_exact_output))
        .route(
            "/api/executor/contract-status",
            post(executor_contract_status),
        )
        .route("/api/executor/calldata", post(executor_calldata))
        .route("/api/gas/estimate", post(estimate_transaction_gas))
        .route("/api/executor/dry-run", post(executor_dry_run))
        .route(
            "/api/diagnostics/executor-dry-run",
            get(executor_dry_run_diagnostics),
        )
        .fallback_service(
            ServeDir::new("dashboard")
                .append_index_html_on_directories(true)
                .not_found_service(ServeFile::new("dashboard/index.html")),
        )
        .with_state(state)
}

pub async fn serve(
    state: AppState,
    port: u16,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // The periodic scanner opens its own RPC socket. Keep it opt-in so the
    // pending-transaction observer and on-demand diagnostics do not compete
    // for a shared public RPC quota by default.
    let proactive_scan_enabled = std::env::var("SANDSTORM_PROACTIVE_SCAN")
        .map(|value| value.eq_ignore_ascii_case("true") || value == "1")
        .unwrap_or(true);
    if proactive_scan_enabled {
        if let Ok(endpoint) = crate::network::websocket_url_env() {
            if !endpoint.trim().is_empty() {
                let scanner_state = state.clone();
                tokio::spawn(async move {
                    proactive_market_scan_loop(endpoint, scanner_state).await;
                });
            }
        }
    } else {
        tracing::info!(
            "periodic market scanner disabled; enable SANDSTORM_PROACTIVE_SCAN=true to opt in"
        );
    }

    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await?;
    tracing::info!(port, "Sandstorm dashboard/API listening");
    axum::serve(listener, app(state)).await?;
    Ok(())
}

#[derive(Deserialize)]
struct V2RoundTripRequest {
    amount_in: String,
    first_reserve_in: String,
    first_reserve_out: String,
    second_reserve_in: String,
    second_reserve_out: String,
    first_fee_bps: u16,
    second_fee_bps: u16,
    #[serde(default)]
    gas_cost_start_token: String,
    #[serde(default)]
    safety_margin_bps: u16,
    first_snapshot_age_secs: u64,
    second_snapshot_age_secs: u64,
    #[serde(default = "default_simulation_max_age")]
    max_snapshot_age_secs: u64,
}

fn default_simulation_max_age() -> u64 {
    30
}

async fn simulate_v2_round_trip(
    Json(request): Json<V2RoundTripRequest>,
) -> Result<Json<crate::simulator::V2RoundTripEstimate>, (StatusCode, String)> {
    let parse = |value: &str, field: &str| {
        value.parse::<u128>().map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                format!("{field} must be a non-negative integer string"),
            )
        })
    };
    let input = V2RoundTripInput {
        amount_in: parse(&request.amount_in, "amount_in")?,
        first_reserve_in: parse(&request.first_reserve_in, "first_reserve_in")?,
        first_reserve_out: parse(&request.first_reserve_out, "first_reserve_out")?,
        second_reserve_in: parse(&request.second_reserve_in, "second_reserve_in")?,
        second_reserve_out: parse(&request.second_reserve_out, "second_reserve_out")?,
        first_fee_bps: request.first_fee_bps,
        second_fee_bps: request.second_fee_bps,
        gas_cost_start_token: parse(&request.gas_cost_start_token, "gas_cost_start_token")?,
        safety_margin_bps: request.safety_margin_bps,
        first_snapshot_age_secs: request.first_snapshot_age_secs,
        second_snapshot_age_secs: request.second_snapshot_age_secs,
        max_snapshot_age_secs: request.max_snapshot_age_secs,
    };
    estimate_v2_round_trip(&input)
        .map(Json)
        .map_err(|message| (StatusCode::BAD_REQUEST, message.to_owned()))
}

#[derive(Deserialize)]
struct QuoteRequest {
    amount_in: String,
    reserve_in: String,
    reserve_out: String,
    fee_bps: u16,
}

#[derive(Serialize)]
struct QuoteResponse {
    amount_out: String,
    fee_bps: u16,
    model: &'static str,
}

#[derive(Deserialize)]
struct PoolQuoteRequest {
    token_in: String,
    token_out: String,
    amount_in: String,
    fee_bps: u16,
}

#[derive(Serialize)]
struct PoolQuoteResponse {
    amount_out: String,
    fee_bps: u16,
    model: &'static str,
    pair_address: String,
    reserve_timestamp: u32,
    token_in_decimals: Option<u8>,
    token_out_decimals: Option<u8>,
    amount_in_formatted: Option<String>,
    amount_out_formatted: Option<String>,
}

async fn import_history(
    State(state): State<AppState>,
    Json(payload): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let Some(store) = state.history else {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "History storage is not configured.".to_owned(),
        ));
    };
    let events = payload
        .get("events")
        .and_then(serde_json::Value::as_array)
        .ok_or((
            StatusCode::BAD_REQUEST,
            "Import payload must contain an events array.".to_owned(),
        ))?;
    if events.is_empty() || events.len() > 5_000 {
        return Err((
            StatusCode::BAD_REQUEST,
            "Import must contain between 1 and 5000 events.".to_owned(),
        ));
    }
    for (index, event) in events.iter().enumerate() {
        let valid = event
            .get("event_type")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|value| !value.trim().is_empty() && value.len() <= 80)
            && event
                .get("recorded_at_unix_secs")
                .and_then(serde_json::Value::as_u64)
                .is_some()
            && event.get("data").is_some();
        let size_ok = serde_json::to_vec(event)
            .map(|bytes| bytes.len() <= 65_536)
            .unwrap_or(false);
        if !valid || !size_ok {
            return Err((
                StatusCode::BAD_REQUEST,
                format!("Event {index} has an invalid shape or exceeds 64 KiB."),
            ));
        }
    }
    let guard = store.lock().map_err(|_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "History storage lock unavailable".to_owned(),
        )
    })?;
    let (imported, skipped_duplicates) = guard.append_imported(events).map_err(|error| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Could not import history: {error}"),
        )
    })?;
    Ok(Json(serde_json::json!({
        "imported": imported,
        "skipped_duplicates": skipped_duplicates,
        "note": "New events were appended; exact duplicate JSON events already in history or repeated in this import were skipped."
    })))
}

async fn history(
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let Some(store) = state.history else {
        return Ok(Json(serde_json::json!({
            "enabled": false, "count":  0, "events": [],
            "note": "History storage is not configured."
        })));
    };
    let guard = store.lock().map_err(|_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "History storage lock unavailable".to_owned(),
        )
    })?;
    let events = guard.recent(5000).map_err(|error| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Could not read history: {error}"),
        )
    })?;
    Ok(Json(serde_json::json!({
        "enabled": true, "count": events.len(), "events": events,
        "note": "Exports up to the latest 5000 observed events. This is not a reconstructed historical backtest."
    })))
}

#[derive(Deserialize)]
struct HistoryV2BacktestRequest {
    token_in: String,
    token_out: String,
    amount_in: String,
    #[serde(default)]
    pool_address: Option<String>,
    #[serde(default = "default_v2_fee_bps")]
    fee_bps: u16,
    #[serde(default)]
    gas_cost_input_token: String,
    #[serde(default)]
    safety_margin_bps: u16,
}

async fn backtest_history_v2(
    State(state): State<AppState>,
    Json(request): Json<HistoryV2BacktestRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let amount_in = request.amount_in.parse::<u128>().map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            "amount_in must be a positive u128 integer string".to_owned(),
        )
    })?;
    if amount_in == 0 || request.fee_bps >= 10_000 || request.safety_margin_bps > 10_000 {
        return Err((
            StatusCode::BAD_REQUEST,
            "amount_in must be positive; fee_bps must be below 10000; safety_margin_bps must be at most 10000"
                .to_owned(),
        ));
    }
    if encode_quote_exact_input(
        &[request.token_in.clone(), request.token_out.clone()],
        &[3000],
        &request.amount_in,
    )
    .is_none()
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "token_in and token_out must be valid, distinct EVM addresses".to_owned(),
        ));
    }
    let gas_cost = request.gas_cost_input_token.parse::<u128>().map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            "gas_cost_input_token must be a non-negative u128 integer string".to_owned(),
        )
    })?;
    if let Some(address) = &request.pool_address {
        if encode_quote_exact_input(
            &[request.token_in.clone(), request.token_out.clone()],
            &[3000],
            &request.amount_in,
        )
        .is_none()
            || address.len() != 42
            || !address.starts_with("0x")
            || !address[2..].bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err((
                StatusCode::BAD_REQUEST,
                "pool_address must be a 20-byte EVM address".to_owned(),
            ));
        }
    }
    let store = state.history.ok_or((
        StatusCode::SERVICE_UNAVAILABLE,
        "Historical storage is not configured".to_owned(),
    ))?;
    let events = {
        let guard = store.lock().map_err(|_| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "History storage lock unavailable".to_owned(),
            )
        })?;
        guard.recent(5000).map_err(|error| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Could not read history: {error}"),
            )
        })?
    };
    let mut samples = Vec::new();
    let mut matched_snapshots = 0usize;
    for event in events {
        let event_type = event.get("event_type").and_then(serde_json::Value::as_str);
        if event_type != Some("v2_pool_snapshot") && event_type != Some("uniswap_v2_pool_snapshot")
        {
            continue;
        }
        let Some(data) = event.get("data") else {
            continue;
        };
        let get = |key: &str| {
            data.get(key)
                .and_then(serde_json::Value::as_str)
                .unwrap_or("")
        };
        let token0 = get("token0");
        let observed_token_in = get("token_in");
        let observed_token_out = get("token_out");
        let pair = get("pair_address");
        let pair_matches = request
            .pool_address
            .as_ref()
            .is_none_or(|address| address.eq_ignore_ascii_case(pair));
        let pair_tokens_match = (observed_token_in.eq_ignore_ascii_case(&request.token_in)
            && observed_token_out.eq_ignore_ascii_case(&request.token_out))
            || (observed_token_in.eq_ignore_ascii_case(&request.token_out)
                && observed_token_out.eq_ignore_ascii_case(&request.token_in));
        if !pair_matches || !pair_tokens_match {
            continue;
        }
        let (Ok(reserve0), Ok(reserve1)) = (
            get("reserve0").parse::<u128>(),
            get("reserve1").parse::<u128>(),
        ) else {
            continue;
        };
        let (reserve_in, reserve_out) = if token0.eq_ignore_ascii_case(&request.token_in) {
            (reserve0, reserve1)
        } else {
            (reserve1, reserve0)
        };
        let Some(amount_out) =
            constant_product_amount_out(amount_in, reserve_in, reserve_out, request.fee_bps)
        else {
            continue;
        };
        let timestamp = data
            .get("observed_at_unix_secs")
            .and_then(serde_json::Value::as_u64)
            .or_else(|| {
                event
                    .get("recorded_at_unix_secs")
                    .and_then(serde_json::Value::as_u64)
            })
            .unwrap_or_default();
        samples.push(crate::backtest::BacktestSampleInput {
            timestamp_unix_secs: timestamp,
            amount_in: request.amount_in.clone(),
            amount_returned: amount_out.to_string(),
            gas_cost_input_token: gas_cost.to_string(),
            label: Some(format!("{}:{}", pair, timestamp)),
        });
        matched_snapshots += 1;
    }
    if samples.is_empty() {
        return Err((
            StatusCode::NOT_FOUND,
            "No matching V2 history snapshots found for this token pair and pool filter".to_owned(),
        ));
    }
    let result = run_backtest(BacktestRequest {
        samples,
        safety_margin_bps: request.safety_margin_bps,
    })
    .map_err(|error| (StatusCode::BAD_REQUEST, error.to_owned()))?;
    Ok(Json(serde_json::json!({
        "matched_snapshots": matched_snapshots,
        "token_in": request.token_in,
        "token_out": request.token_out,
        "amount_in": request.amount_in,
        "fee_bps_assumption": request.fee_bps,
        "pool_address_filter": request.pool_address,
        "result": result,
        "model": "historical_v2_constant_product_quote_replay",
        "limitations": "Replays theoretical V2 quotes against recorded reserve snapshots. It does not model intervening transactions, exact block ordering, token taxes, executable fills, or historical gas conversion. Gas cost is caller-supplied in raw input-token units. No transaction is signed or sent."
    })))
}

async fn backtest(
    Json(request): Json<BacktestRequest>,
) -> Result<Json<BacktestResult>, (StatusCode, String)> {
    run_backtest(request)
        .map(Json)
        .map_err(|error| (StatusCode::BAD_REQUEST, error.to_owned()))
}

async fn quote(
    Json(request): Json<QuoteRequest>,
) -> Result<Json<QuoteResponse>, (StatusCode, String)> {
    let parse_amount = |value: &str, field: &str| {
        value.parse::<u128>().map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                format!("{field} must be a non-negative integer string"),
            )
        })
    };
    let amount_in = parse_amount(&request.amount_in, "amount_in")?;
    let reserve_in = parse_amount(&request.reserve_in, "reserve_in")?;
    let reserve_out = parse_amount(&request.reserve_out, "reserve_out")?;
    let amount_out =
        constant_product_amount_out(amount_in, reserve_in, reserve_out, request.fee_bps).ok_or(
            (
                StatusCode::BAD_REQUEST,
                "Invalid quote inputs or arithmetic overflow".to_owned(),
            ),
        )?;

    Ok(Json(QuoteResponse {
        amount_out: amount_out.to_string(),
        fee_bps: request.fee_bps,
        model: "constant_product_v2",
    }))
}

/// Formats a raw ERC-20 integer amount without floating-point precision loss.
fn format_token_units(amount: u128, decimals: u8) -> String {
    let raw = amount.to_string();
    let decimals = decimals as usize;
    if decimals == 0 {
        return raw;
    }
    let padded = if raw.len() <= decimals {
        format!("{}{}", "0".repeat(decimals + 1 - raw.len()), raw)
    } else {
        raw
    };
    let split = padded.len() - decimals;
    let whole = &padded[..split];
    let fraction = padded[split..].trim_end_matches('0');
    if fraction.is_empty() {
        whole.to_owned()
    } else {
        format!("{whole}.{fraction}")
    }
}

#[derive(Serialize)]
struct V3QuoteDiagnosticTier {
    fee_tier: u32,
    amount_out: Option<String>,
    gas_estimate: Option<String>,
    error: Option<String>,
}

/// Read-only live Sepolia diagnostic for the WETH/USDC QuoterV2 path.
/// This endpoint sends only eth_call requests and never signs or submits a transaction.
async fn v3_quote_diagnostics() -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    const WETH: &str = "0xfff9976782d46cc05630d1f6ebab18b2324d6b14";
    const USDC: &str = "0x1c7d4b196cb0c7b01d743fbc6116a902379c7238";
    const AMOUNT_IN: u128 = 1_000_000_000_000_000; // 0.001 Sepolia WETH
    let endpoint = crate::network::websocket_url_env().map_err(|error| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("Sepolia WebSocket endpoint unavailable: {error}"),
        )
    })?;
    let (mut socket, _) = connect_async(&endpoint).await.map_err(|error| {
        (
            StatusCode::BAD_GATEWAY,
            format!("Sepolia RPC WebSocket connection failed: {error}"),
        )
    })?;
    let path = vec![WETH.to_owned(), USDC.to_owned()];
    let mut tiers = Vec::new();
    for (index, fee_tier) in [100_u32, 500, 3000, 10000].into_iter().enumerate() {
        match quote_v3_exact_input_rpc(&mut socket, 8700 + index as u64, &path, fee_tier, AMOUNT_IN)
            .await
        {
            Ok((amount_out, gas_estimate)) => tiers.push(V3QuoteDiagnosticTier {
                fee_tier,
                amount_out: Some(amount_out.to_string()),
                gas_estimate: Some(gas_estimate.to_string()),
                error: None,
            }),
            Err(error) => tiers.push(V3QuoteDiagnosticTier {
                fee_tier,
                amount_out: None,
                gas_estimate: None,
                error: Some(error),
            }),
        }
    }
    let successful_quotes = tiers
        .iter()
        .filter(|tier| tier.amount_out.is_some())
        .count();
    Ok(Json(serde_json::json!({
        "chain_id": crate::network::CHAIN_ID,
        "chain_name": crate::network::CHAIN_NAME,
        "token_in": WETH,
        "token_out": USDC,
        "amount_in": AMOUNT_IN.to_string(),
        "amount_in_human": "0.001 WETH",
        "quoter": UNISWAP_V3_QUOTER_V2,
        "successful_quotes": successful_quotes,
        "checked_fee_tiers": tiers,
        "execution": "read_only_eth_call_no_signing_no_submission"
    })))
}

#[derive(Deserialize)]
struct V3QuoteRequest {
    token_path: Vec<String>,
    fee_tiers: Vec<u32>,
    amount_in: String,
}

#[derive(Serialize)]
struct V3QuoteResponse {
    amount_out: String,
    gas_estimate: String,
    amount_in: String,
    model: &'static str,
    quoter: &'static str,
}

async fn quote_v3(
    Json(request): Json<V3QuoteRequest>,
) -> Result<Json<V3QuoteResponse>, (StatusCode, String)> {
    let calldata =
        encode_quote_exact_input(&request.token_path, &request.fee_tiers, &request.amount_in)
            .ok_or((
                StatusCode::BAD_REQUEST,
                "Invalid V3 route, fee tier, or amount_in (expected a u128 integer string)"
                    .to_owned(),
            ))?;
    let endpoint = crate::network::websocket_url_env()
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or((
            StatusCode::SERVICE_UNAVAILABLE,
            "SEPOLIA_WS_URL is not configured (or public Sepolia fallback unavailable)".to_owned(),
        ))?;
    let (mut socket, _) = connect_async(&endpoint).await.map_err(|error| {
        (
            StatusCode::BAD_GATEWAY,
            format!("RPC WebSocket connection failed: {error}"),
        )
    })?;
    let request_id = 73_u64;
    let rpc_request = eth_call_request(request_id, UNISWAP_V3_QUOTER_V2, &calldata).ok_or((
        StatusCode::BAD_REQUEST,
        "Could not construct QuoterV2 eth_call".to_owned(),
    ))?;
    socket
        .send(Message::Text(rpc_request.to_string().into()))
        .await
        .map_err(|error| {
            (
                StatusCode::BAD_GATEWAY,
                format!("RPC request failed: {error}"),
            )
        })?;
    loop {
        let message = socket
            .next()
            .await
            .ok_or((
                StatusCode::BAD_GATEWAY,
                "RPC WebSocket closed before quote response".to_owned(),
            ))?
            .map_err(|error| {
                (
                    StatusCode::BAD_GATEWAY,
                    format!("RPC response failed: {error}"),
                )
            })?;
        match message {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).map_err(|error| {
                    (
                        StatusCode::BAD_GATEWAY,
                        format!("Invalid RPC JSON: {error}"),
                    )
                })?;
                if response.get("id").and_then(serde_json::Value::as_u64) != Some(request_id) {
                    continue;
                }
                if let Some(error) = response.get("error") {
                    return Err((
                        StatusCode::UNPROCESSABLE_ENTITY,
                        format!("QuoterV2 could not quote this route: {error}"),
                    ));
                }
                let result = response
                    .get("result")
                    .and_then(serde_json::Value::as_str)
                    .ok_or((
                        StatusCode::BAD_GATEWAY,
                        "RPC quote response has no result".to_owned(),
                    ))?;
                let (amount_out, gas_estimate) = decode_quote_exact_input(result).ok_or((
                    StatusCode::BAD_GATEWAY,
                    "QuoterV2 returned malformed quote data".to_owned(),
                ))?;
                return Ok(Json(V3QuoteResponse {
                    amount_out,
                    gas_estimate,
                    amount_in: request.amount_in,
                    model: "uniswap_v3_quoter_v2_exact_input",
                    quoter: UNISWAP_V3_QUOTER_V2,
                }));
            }
            Message::Ping(payload) => {
                socket.send(Message::Pong(payload)).await.map_err(|error| {
                    (StatusCode::BAD_GATEWAY, format!("RPC pong failed: {error}"))
                })?;
            }
            Message::Close(_) => {
                return Err((
                    StatusCode::BAD_GATEWAY,
                    "RPC WebSocket closed before quote response".to_owned(),
                ))
            }
            _ => {}
        }
    }
}

#[derive(Deserialize)]
struct V3CompareRequest {
    token_path: Vec<String>,
    amount_in: String,
    fee_routes: Vec<Vec<u32>>,
}

#[derive(Serialize)]
struct V3ComparedRoute {
    fee_tiers: Vec<u32>,
    amount_out: Option<String>,
    gas_estimate: Option<String>,
    error: Option<String>,
}

#[derive(Serialize)]
struct V3CompareResponse {
    amount_in: String,
    routes: Vec<V3ComparedRoute>,
    best_route_index: Option<usize>,
    comparison: &'static str,
    quoter: &'static str,
}

async fn compare_v3(
    Json(request): Json<V3CompareRequest>,
) -> Result<Json<V3CompareResponse>, (StatusCode, String)> {
    if request.fee_routes.is_empty() || request.fee_routes.len() > 8 {
        return Err((
            StatusCode::BAD_REQUEST,
            "fee_routes must contain between 1 and 8 candidate routes".to_owned(),
        ));
    }
    if request
        .fee_routes
        .iter()
        .any(|fees| fees.len() != request.token_path.len().saturating_sub(1))
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "Each fee route must contain exactly one fee tier per hop".to_owned(),
        ));
    }
    let endpoint = crate::network::websocket_url_env()
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or((
            StatusCode::SERVICE_UNAVAILABLE,
            "SEPOLIA_WS_URL is not configured (public Sepolia fallback is available)".to_owned(),
        ))?;
    let (mut socket, _) = connect_async(&endpoint).await.map_err(|error| {
        (
            StatusCode::BAD_GATEWAY,
            format!("RPC WebSocket connection failed: {error}"),
        )
    })?;

    let mut routes = Vec::with_capacity(request.fee_routes.len());
    for (index, fees) in request.fee_routes.iter().enumerate() {
        let calldata = encode_quote_exact_input(&request.token_path, fees, &request.amount_in)
            .ok_or((
                StatusCode::BAD_REQUEST,
                "Invalid token path, fee tier, or amount_in".to_owned(),
            ))?;
        let request_id = 1000_u64 + index as u64;
        let rpc_request = eth_call_request(request_id, UNISWAP_V3_QUOTER_V2, &calldata).ok_or((
            StatusCode::BAD_REQUEST,
            "Could not construct QuoterV2 eth_call".to_owned(),
        ))?;
        socket
            .send(Message::Text(rpc_request.to_string().into()))
            .await
            .map_err(|error| {
                (
                    StatusCode::BAD_GATEWAY,
                    format!("RPC request failed: {error}"),
                )
            })?;

        loop {
            let message = socket
                .next()
                .await
                .ok_or((
                    StatusCode::BAD_GATEWAY,
                    "RPC WebSocket closed before comparison completed".to_owned(),
                ))?
                .map_err(|error| {
                    (
                        StatusCode::BAD_GATEWAY,
                        format!("RPC response failed: {error}"),
                    )
                })?;
            match message {
                Message::Text(text) => {
                    let response: serde_json::Value =
                        serde_json::from_str(&text).map_err(|error| {
                            (
                                StatusCode::BAD_GATEWAY,
                                format!("Invalid RPC JSON: {error}"),
                            )
                        })?;
                    if response.get("id").and_then(serde_json::Value::as_u64) != Some(request_id) {
                        continue;
                    }
                    if let Some(error) = response.get("error") {
                        routes.push(V3ComparedRoute {
                            fee_tiers: fees.clone(),
                            amount_out: None,
                            gas_estimate: None,
                            error: Some(error.to_string()),
                        });
                    } else if let Some(result) =
                        response.get("result").and_then(serde_json::Value::as_str)
                    {
                        if let Some((amount_out, gas_estimate)) = decode_quote_exact_input(result) {
                            routes.push(V3ComparedRoute {
                                fee_tiers: fees.clone(),
                                amount_out: Some(amount_out),
                                gas_estimate: Some(gas_estimate),
                                error: None,
                            });
                        } else {
                            routes.push(V3ComparedRoute {
                                fee_tiers: fees.clone(),
                                amount_out: None,
                                gas_estimate: None,
                                error: Some("Malformed QuoterV2 response".to_owned()),
                            });
                        }
                    } else {
                        routes.push(V3ComparedRoute {
                            fee_tiers: fees.clone(),
                            amount_out: None,
                            gas_estimate: None,
                            error: Some("RPC response has no result".to_owned()),
                        });
                    }
                    break;
                }
                Message::Ping(payload) => {
                    socket.send(Message::Pong(payload)).await.map_err(|error| {
                        (StatusCode::BAD_GATEWAY, format!("RPC pong failed: {error}"))
                    })?;
                }
                Message::Close(_) => {
                    return Err((
                        StatusCode::BAD_GATEWAY,
                        "RPC WebSocket closed before comparison completed".to_owned(),
                    ));
                }
                _ => {}
            }
        }
    }

    let best_route_index = routes
        .iter()
        .enumerate()
        .filter_map(|(index, route)| {
            route
                .amount_out
                .as_ref()?
                .parse::<u128>()
                .ok()
                .map(|amount| (index, amount))
        })
        .max_by_key(|(_, amount)| *amount)
        .map(|(index, _)| index);

    Ok(Json(V3CompareResponse {
        amount_in: request.amount_in,
        routes,
        best_route_index,
        comparison: "gross_output_only_excludes_gas_costs_and_execution_risk",
        quoter: UNISWAP_V3_QUOTER_V2,
    }))
}

#[derive(Deserialize)]
struct TransactionGasEstimateRequest {
    from: String,
    to: String,
    data: String,
    #[serde(default = "default_rpc_zero")]
    value: String,
}

fn default_rpc_zero() -> String {
    "0x0".to_owned()
}

#[derive(Serialize)]
struct TransactionGasEstimateResponse {
    call_result: String,
    gas_estimate: String,
    model: &'static str,
    block_tag: &'static str,
    note: &'static str,
}

async fn rpc_transaction_eth_call<S>(
    socket: &mut WebSocketStream<S>,
    request_id: u64,
    from: &str,
    to: &str,
    data: &str,
    value: &str,
) -> Result<String, (StatusCode, String)>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let rpc_request = serde_json::json!({
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "eth_call",
        "params": [{
            "from": from,
            "to": to,
            "data": data,
            "value": value
        }, "latest"]
    });
    socket
        .send(Message::Text(rpc_request.to_string().into()))
        .await
        .map_err(|error| {
            (
                StatusCode::BAD_GATEWAY,
                format!("eth_call request failed: {error}"),
            )
        })?;
    loop {
        let message = socket
            .next()
            .await
            .ok_or((
                StatusCode::BAD_GATEWAY,
                "RPC closed before eth_call response".to_owned(),
            ))?
            .map_err(|error| {
                (
                    StatusCode::BAD_GATEWAY,
                    format!("eth_call response failed: {error}"),
                )
            })?;
        match message {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).map_err(|error| {
                    (
                        StatusCode::BAD_GATEWAY,
                        format!("Invalid eth_call JSON: {error}"),
                    )
                })?;
                if response.get("id").and_then(serde_json::Value::as_u64) != Some(request_id) {
                    continue;
                }
                if let Some(error) = response.get("error") {
                    return Err((
                        StatusCode::UNPROCESSABLE_ENTITY,
                        format!("Transaction eth_call reverted or was rejected: {error}"),
                    ));
                }
                return response
                    .get("result")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned)
                    .ok_or((
                        StatusCode::BAD_GATEWAY,
                        "eth_call response omitted its result".to_owned(),
                    ));
            }
            Message::Ping(payload) => {
                socket.send(Message::Pong(payload)).await.map_err(|error| {
                    (
                        StatusCode::BAD_GATEWAY,
                        format!("eth_call pong failed: {error}"),
                    )
                })?
            }
            Message::Close(_) => {
                return Err((
                    StatusCode::BAD_GATEWAY,
                    "RPC closed during eth_call".to_owned(),
                ))
            }
            _ => {}
        }
    }
}

// Read-only Sepolia code-presence check; this does not validate executor identity or configuration.
#[derive(Deserialize)]
struct ExecutorContractStatusRequest {
    contract_address: String,
}

#[derive(Serialize)]
struct ExecutorContractStatusResponse {
    chain_id: u64,
    contract_address: String,
    deployed: bool,
    bytecode_bytes: usize,
    next_step: &'static str,
    warning: &'static str,
}

async fn executor_contract_status(
    Json(request): Json<ExecutorContractStatusRequest>,
) -> Result<Json<ExecutorContractStatusResponse>, (StatusCode, String)> {
    let address = request.contract_address.trim();
    let valid_address = address.len() == 42
        && address.starts_with("0x")
        && address[2..].bytes().all(|byte| byte.is_ascii_hexdigit())
        && address[2..].bytes().any(|byte| byte != b'0');
    if !valid_address {
        return Err((
            StatusCode::BAD_REQUEST,
            "contract_address must be a non-zero 20-byte EVM address".to_owned(),
        ));
    }

    let endpoint = crate::network::websocket_url_env()
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or((
            StatusCode::SERVICE_UNAVAILABLE,
            "SEPOLIA_WS_URL is not configured (public Sepolia fallback is available)".to_owned(),
        ))?;
    let (mut socket, _) = connect_async(&endpoint).await.map_err(|error| {
        (
            StatusCode::BAD_GATEWAY,
            format!("RPC WebSocket connection failed: {error}"),
        )
    })?;
    let chain_request = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 9700_u64,
        "method": "eth_chainId",
        "params": []
    });
    socket
        .send(Message::Text(chain_request.to_string().into()))
        .await
        .map_err(|error| {
            (
                StatusCode::BAD_GATEWAY,
                format!("eth_chainId request failed: {error}"),
            )
        })?;
    loop {
        let message = socket
            .next()
            .await
            .ok_or((
                StatusCode::BAD_GATEWAY,
                "RPC closed before eth_chainId response".to_owned(),
            ))?
            .map_err(|error| {
                (
                    StatusCode::BAD_GATEWAY,
                    format!("eth_chainId response failed: {error}"),
                )
            })?;
        match message {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).map_err(|error| {
                    (
                        StatusCode::BAD_GATEWAY,
                        format!("Invalid eth_chainId JSON: {error}"),
                    )
                })?;
                if response.get("id").and_then(serde_json::Value::as_u64) != Some(9700) {
                    continue;
                }
                let raw = response
                    .get("result")
                    .and_then(serde_json::Value::as_str)
                    .ok_or((
                        StatusCode::BAD_GATEWAY,
                        "eth_chainId response omitted its result".to_owned(),
                    ))?;
                let chain_id = u64::from_str_radix(raw.strip_prefix("0x").unwrap_or(raw), 16)
                    .map_err(|_| {
                        (
                            StatusCode::BAD_GATEWAY,
                            "Invalid eth_chainId quantity".to_owned(),
                        )
                    })?;
                if chain_id != crate::network::CHAIN_ID {
                    return Err((
                        StatusCode::PRECONDITION_FAILED,
                        format!(
                            "Executor status endpoint is {}-only; RPC reports chain ID {chain_id}.",
                            crate::network::CHAIN_NAME
                        ),
                    ));
                }
                break;
            }
            Message::Ping(payload) => socket
                .send(Message::Pong(payload))
                .await
                .map_err(|error| (StatusCode::BAD_GATEWAY, format!("RPC pong failed: {error}")))?,
            Message::Close(_) => {
                return Err((
                    StatusCode::BAD_GATEWAY,
                    "RPC closed during eth_chainId".to_owned(),
                ))
            }
            _ => {}
        }
    }

    let rpc_request = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 9701_u64,
        "method": "eth_getCode",
        "params": [address, "latest"]
    });
    socket
        .send(Message::Text(rpc_request.to_string().into()))
        .await
        .map_err(|error| {
            (
                StatusCode::BAD_GATEWAY,
                format!("eth_getCode request failed: {error}"),
            )
        })?;

    loop {
        let message = socket
            .next()
            .await
            .ok_or((
                StatusCode::BAD_GATEWAY,
                "RPC closed before eth_getCode response".to_owned(),
            ))?
            .map_err(|error| {
                (
                    StatusCode::BAD_GATEWAY,
                    format!("eth_getCode response failed: {error}"),
                )
            })?;
        match message {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).map_err(|error| {
                    (
                        StatusCode::BAD_GATEWAY,
                        format!("Invalid eth_getCode JSON: {error}"),
                    )
                })?;
                if response.get("id").and_then(serde_json::Value::as_u64) != Some(9701) {
                    continue;
                }
                if let Some(error) = response.get("error") {
                    return Err((
                        StatusCode::BAD_GATEWAY,
                        format!("eth_getCode RPC error: {error}"),
                    ));
                }
                let code = response
                    .get("result")
                    .and_then(serde_json::Value::as_str)
                    .ok_or((
                        StatusCode::BAD_GATEWAY,
                        "eth_getCode response omitted bytecode".to_owned(),
                    ))?;
                if !code.starts_with("0x")
                    || code.len() % 2 != 0
                    || !code[2..].bytes().all(|byte| byte.is_ascii_hexdigit())
                {
                    return Err((
                        StatusCode::BAD_GATEWAY,
                        "RPC returned malformed bytecode".to_owned(),
                    ));
                }
                let deployed = code.len() > 2 && code[2..].bytes().any(|byte| byte != b'0');
                return Ok(Json(ExecutorContractStatusResponse {
                    chain_id: crate::network::CHAIN_ID,
                    contract_address: address.to_owned(),
                    deployed,
                    bytecode_bytes: code.len().saturating_sub(2) / 2,
                    next_step: if deployed {
                        "Bytecode exists at this address. Verify source, owner, approved routers, token balances and allowances before any simulation."
                    } else {
                        "No contract bytecode exists at this address on Ethereum Sepolia. Deploy the contract first."
                    },
                    warning: "Bytecode presence alone does not prove this is the Sandstorm executor, that it is safe, or that it is configured correctly. This check is read-only and sends no transaction."
                }));
            }
            Message::Ping(payload) => socket
                .send(Message::Pong(payload))
                .await
                .map_err(|error| (StatusCode::BAD_GATEWAY, format!("RPC pong failed: {error}")))?,
            Message::Close(_) => {
                return Err((
                    StatusCode::BAD_GATEWAY,
                    "RPC closed during eth_getCode".to_owned(),
                ))
            }
            _ => {}
        }
    }
}

#[derive(Deserialize)]
struct ExecutorCalldataRequest {
    contract_address: String,
    route: String,
    v2_router: String,
    v3_router: String,
    token_in: String,
    intermediate_token: String,
    v3_fee: u32,
    #[serde(default)]
    v3_fee_second: u32,
    amount_in: String,
    min_intermediate_out: String,
    min_final_out: String,
    min_profit: String,
    deadline: String,
}

#[derive(Serialize)]
struct ExecutorCalldataResponse {
    chain_id: u64,
    to: String,
    data: String,
    value: &'static str,
    execution: &'static str,
    warning: &'static str,
}

async fn executor_calldata(
    Json(request): Json<ExecutorCalldataRequest>,
) -> Result<Json<ExecutorCalldataResponse>, (StatusCode, String)> {
    let parse_amount = |value: &str, field: &str| {
        value.parse::<u128>().map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                format!("{field} must be a non-negative integer string fitting uint128"),
            )
        })
    };
    let route = match request.route.as_str() {
        "v2_then_v3" => crate::executor::ExecutorRoute::V2ThenV3,
        "v3_then_v2" => crate::executor::ExecutorRoute::V3ThenV2,
        "v3_then_v3" => crate::executor::ExecutorRoute::V3ThenV3,
        _ => {
            return Err((
                StatusCode::BAD_REQUEST,
                "route must be v2_then_v3, v3_then_v2, or v3_then_v3".to_owned(),
            ))
        }
    };
    let contract_address_valid = |value: &str| {
        value.len() == 42
            && value.starts_with("0x")
            && value[2..].bytes().all(|byte| byte.is_ascii_hexdigit())
            && value[2..].bytes().any(|byte| byte != b'0')
    };
    if !contract_address_valid(&request.contract_address) {
        return Err((
            StatusCode::BAD_REQUEST,
            "contract_address must be a non-zero 20-byte EVM address".to_owned(),
        ));
    }
    let amount_in = parse_amount(&request.amount_in, "amount_in")?;
    let min_intermediate_out = parse_amount(&request.min_intermediate_out, "min_intermediate_out")?;
    let min_final_out = parse_amount(&request.min_final_out, "min_final_out")?;
    let min_profit = parse_amount(&request.min_profit, "min_profit")?;
    let deadline = parse_amount(&request.deadline, "deadline")?;
    let data = crate::executor::encode_executor_calldata(
        route,
        &request.v2_router,
        &request.v3_router,
        &request.token_in,
        &request.intermediate_token,
        request.v3_fee,
        request.v3_fee_second,
        amount_in,
        min_intermediate_out,
        min_final_out,
        min_profit,
        deadline,
    )
    .ok_or((
        StatusCode::BAD_REQUEST,
        "Invalid router/token address, fee, amount, minimum output, or deadline".to_owned(),
    ))?;
    Ok(Json(ExecutorCalldataResponse {
        chain_id: crate::network::CHAIN_ID,
        to: request.contract_address,
        data,
        value: "0x0",
        execution: "unsigned_calldata_only_no_signing_or_submission",
        warning: "This endpoint does not verify contract deployment, router allowlists, balances, allowances, live quotes, or profitability. Derive minimum outputs from fresh on-chain quotes, verify the contract and router addresses on Ethereum Sepolia, and simulate the exact transaction before signing.",
    }))
}

async fn estimate_transaction_gas(
    Json(request): Json<TransactionGasEstimateRequest>,
) -> Result<Json<TransactionGasEstimateResponse>, (StatusCode, String)> {
    let valid_address = |value: &str| {
        value.len() == 42
            && value.starts_with("0x")
            && value[2..].bytes().all(|byte| byte.is_ascii_hexdigit())
    };
    let valid_hex = |value: &str| {
        value.starts_with("0x")
            && value.len() >= 4
            && value.len() & 1 == 0
            && value[2..].bytes().all(|byte| byte.is_ascii_hexdigit())
    };
    if !valid_address(&request.from) || !valid_address(&request.to) {
        return Err((
            StatusCode::BAD_REQUEST,
            "from and to must be valid 20-byte EVM addresses".to_owned(),
        ));
    }
    if !valid_hex(&request.data) {
        return Err((
            StatusCode::BAD_REQUEST,
            "data must be 0x-prefixed even-length transaction calldata".to_owned(),
        ));
    }
    if !request.value.starts_with("0x")
        || request.value.len() < 3
        || !request.value[2..]
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "value must be a 0x-prefixed hexadecimal wei quantity".to_owned(),
        ));
    }

    let endpoint = crate::network::websocket_url_env()
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or((
            StatusCode::SERVICE_UNAVAILABLE,
            "SEPOLIA_WS_URL is not configured (public Sepolia fallback is available)".to_owned(),
        ))?;
    let (mut socket, _) = connect_async(&endpoint).await.map_err(|error| {
        (
            StatusCode::BAD_GATEWAY,
            format!("RPC WebSocket connection failed: {error}"),
        )
    })?;
    let call_result = rpc_transaction_eth_call(
        &mut socket,
        9600,
        &request.from,
        &request.to,
        &request.data,
        &request.value,
    )
    .await?;
    let rpc_request = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 9601_u64,
        "method": "eth_estimateGas",
        "params": [{
            "from": request.from,
            "to": request.to,
            "data": request.data,
            "value": request.value
        }, "latest"]
    });
    socket
        .send(Message::Text(rpc_request.to_string().into()))
        .await
        .map_err(|error| {
            (
                StatusCode::BAD_GATEWAY,
                format!("eth_estimateGas request failed: {error}"),
            )
        })?;

    loop {
        let message = socket
            .next()
            .await
            .ok_or((
                StatusCode::BAD_GATEWAY,
                "RPC closed before eth_estimateGas response".to_owned(),
            ))?
            .map_err(|error| {
                (
                    StatusCode::BAD_GATEWAY,
                    format!("eth_estimateGas response failed: {error}"),
                )
            })?;
        match message {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).map_err(|error| {
                    (
                        StatusCode::BAD_GATEWAY,
                        format!("Invalid eth_estimateGas JSON: {error}"),
                    )
                })?;
                if response.get("id").and_then(serde_json::Value::as_u64) != Some(9601) {
                    continue;
                }
                if let Some(error) = response.get("error") {
                    return Err((
                        StatusCode::UNPROCESSABLE_ENTITY,
                        format!("Transaction gas simulation reverted or was rejected: {error}"),
                    ));
                }
                let raw = response
                    .get("result")
                    .and_then(serde_json::Value::as_str)
                    .ok_or((
                        StatusCode::BAD_GATEWAY,
                        "eth_estimateGas response omitted its result".to_owned(),
                    ))?;
                let gas = u128::from_str_radix(raw.strip_prefix("0x").unwrap_or(raw), 16).map_err(
                    |_| {
                        (
                            StatusCode::BAD_GATEWAY,
                            "eth_estimateGas returned an invalid gas quantity".to_owned(),
                        )
                    },
                )?;
                return Ok(Json(TransactionGasEstimateResponse {
                    call_result,
                    gas_estimate: gas.to_string(),
                    model: "ethereum_eth_estimateGas",
                    block_tag: "latest",
                    note: "Exact only for the supplied from/to/data/value against the RPC node's latest state. It does not build a router transaction, guarantee execution, or submit a transaction. Sender balance, token allowance, router address, calldata, and current chain state affect the result.",
                }));
            }
            Message::Ping(payload) => socket
                .send(Message::Pong(payload))
                .await
                .map_err(|error| (StatusCode::BAD_GATEWAY, format!("RPC pong failed: {error}")))?,
            Message::Close(_) => {
                return Err((
                    StatusCode::BAD_GATEWAY,
                    "RPC closed during eth_estimateGas".to_owned(),
                ))
            }
            _ => {}
        }
    }
}

#[derive(Deserialize)]
struct ExecutorDryRunRequest {
    #[serde(default = "dry_run_amount_in")]
    amount_in: String,
    #[serde(default = "dry_run_min_intermediate")]
    min_intermediate_out: String,
    #[serde(default = "dry_run_min_final")]
    min_final_out: String,
    #[serde(default = "dry_run_min_profit")]
    min_profit: String,
}

fn dry_run_amount_in() -> String {
    "1000000000000000".to_owned()
}
// The diagnostic GET performs eth_call only (never broadcasts). Use the
// smallest nonzero swap bounds so this plumbing check does not impose an
// invented 48-USDC intermediate quote or a fabricated final-output target.
// The executor's independent min_profit and no-loss checks remain enforced.
fn dry_run_min_intermediate() -> String {
    "1".to_owned()
}
fn dry_run_min_final() -> String {
    "1".to_owned()
}
fn dry_run_min_profit() -> String {
    "1000000000".to_owned()
}

#[derive(Serialize)]
struct ExecutorDryRunResponse {
    chain_id: u64,
    block_number: String,
    executor: &'static str,
    route: &'static str,
    amount_in: String,
    simulated_amount_out: String,
    simulated_profit: String,
    gas_estimate: String,
    gas_price_wei: String,
    rpc_gas_price_wei: String,
    estimated_gas_cost_wei: String,
    required_profit_with_20pct_margin: String,
    passes_gas_safety_check: bool,
    simulation_only: bool,
    broadcast: bool,
    note: &'static str,
}

async fn executor_dry_run_diagnostics() -> Json<serde_json::Value> {
    // This GET endpoint is read-only and always returns HTTP 200 so monitoring
    // clients can inspect structured failure details even when an RPC call fails.
    // The POST execution/simulation endpoint retains its normal HTTP error codes.
    match executor_dry_run(Json(ExecutorDryRunRequest {
        amount_in: dry_run_amount_in(),
        min_intermediate_out: dry_run_min_intermediate(),
        min_final_out: dry_run_min_final(),
        min_profit: dry_run_min_profit(),
    }))
    .await
    {
        Ok(Json(result)) => Json(serde_json::json!({
            "ok": true,
            "status": 200,
            "simulation_only": true,
            "broadcast": false,
            "result": result
        })),
        Err((status, message)) => {
            tracing::warn!(
                http_status = status.as_u16(),
                error = %message,
                "Executor dry-run diagnostics failed"
            );
            let gross_loss = message.starts_with("GROSS_LOSS:");
            Json(serde_json::json!({
                "ok": false,
                "status": status.as_u16(),
                "simulation_only": true,
                "broadcast": false,
                "reason": if gross_loss { "gross_loss" } else { "simulation_error" },
                "blocked_reason": if gross_loss {
                    message.trim_start_matches("GROSS_LOSS:").trim()
                } else {
                    message.as_str()
                },
                "error": message
            }))
        }
    }
}

async fn executor_dry_run(
    Json(request): Json<ExecutorDryRunRequest>,
) -> Result<Json<ExecutorDryRunResponse>, (StatusCode, String)> {
    const EXECUTOR: &str = "0x7d59AEC53fF3e5B90712d0E24E85a56256BdCafA";
    const OWNER: &str = "0xD809Ee732545992AcFBcfE1EC9bE371caD1d98E3";
    const WETH: &str = "0xfff9976782d46cc05630d1f6ebab18b2324d6b14";
    const USDC: &str = "0x1c7d4b196cb0c7b01d743fbc6116a902379c7238";
    const V2_ROUTER: &str = "0xeE567Fe1712Faf6149d80dA1E6934E354124CfE3";
    const V3_ROUTER: &str = "0x3bFA4769FB09eefC5a80d6E87c3B9C650f7Ae48E";
    let parse = |value: &str, field: &str| -> Result<u128, (StatusCode, String)> {
        let n = value.parse::<u128>().map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                format!("{field} must be a uint128 integer string"),
            )
        })?;
        if n == 0 {
            return Err((
                StatusCode::BAD_REQUEST,
                format!("{field} must be greater than zero"),
            ));
        }
        Ok(n)
    };
    let amount_in = parse(&request.amount_in, "amount_in")?;
    let min_intermediate = parse(&request.min_intermediate_out, "min_intermediate_out")?;
    let min_final = parse(&request.min_final_out, "min_final_out")?;
    let min_profit = parse(&request.min_profit, "min_profit")?;
    if amount_in > 10_000_000_000_000_000 {
        return Err((
            StatusCode::BAD_REQUEST,
            "amount_in is capped at 0.01 WETH for this testnet dry-run".to_owned(),
        ));
    }

    let endpoint = crate::network::websocket_url_env()
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or((
            StatusCode::SERVICE_UNAVAILABLE,
            "SEPOLIA_WS_URL is not configured".to_owned(),
        ))?;
    let (mut socket, _) = connect_async(&endpoint).await.map_err(|error| {
        (
            StatusCode::BAD_GATEWAY,
            format!("RPC WebSocket connection failed: {error}"),
        )
    })?;

    async fn rpc<S>(
        socket: &mut WebSocketStream<S>,
        id: u64,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, (StatusCode, String)>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        socket
            .send(Message::Text(
                serde_json::json!({
                    "jsonrpc":"2.0", "id":id, "method":method, "params":params
                })
                .to_string()
                .into(),
            ))
            .await
            .map_err(|e| {
                (
                    StatusCode::BAD_GATEWAY,
                    format!("{method} send failed: {e}"),
                )
            })?;
        loop {
            let msg = socket
                .next()
                .await
                .ok_or((
                    StatusCode::BAD_GATEWAY,
                    format!("RPC closed during {method}"),
                ))?
                .map_err(|e| {
                    (
                        StatusCode::BAD_GATEWAY,
                        format!("{method} receive failed: {e}"),
                    )
                })?;
            match msg {
                Message::Text(text) => {
                    let value: serde_json::Value = serde_json::from_str(&text).map_err(|e| {
                        (
                            StatusCode::BAD_GATEWAY,
                            format!("Invalid {method} JSON: {e}"),
                        )
                    })?;
                    if value.get("id").and_then(serde_json::Value::as_u64) != Some(id) {
                        continue;
                    }
                    if let Some(error) = value.get("error") {
                        tracing::warn!(
                            rpc_method = method,
                            rpc_error = %error,
                            "Executor dry-run RPC request rejected"
                        );
                        return Err((
                            StatusCode::UNPROCESSABLE_ENTITY,
                            format!("{method} RPC error: {error}"),
                        ));
                    }
                    return value.get("result").cloned().ok_or((
                        StatusCode::BAD_GATEWAY,
                        format!("{method} response omitted result"),
                    ));
                }
                Message::Ping(payload) => socket
                    .send(Message::Pong(payload))
                    .await
                    .map_err(|e| (StatusCode::BAD_GATEWAY, format!("RPC pong failed: {e}")))?,
                Message::Close(_) => {
                    return Err((
                        StatusCode::BAD_GATEWAY,
                        format!("RPC closed during {method}"),
                    ))
                }
                _ => {}
            }
        }
    }

    let chain = rpc(&mut socket, 9800, "eth_chainId", serde_json::json!([])).await?;
    let chain_raw = chain.as_str().unwrap_or("0x0");
    let chain_id = u64::from_str_radix(chain_raw.strip_prefix("0x").unwrap_or(chain_raw), 16)
        .map_err(|_| {
            (
                StatusCode::BAD_GATEWAY,
                "Invalid chain ID response".to_owned(),
            )
        })?;
    if chain_id != 11155111 {
        return Err((
            StatusCode::PRECONDITION_FAILED,
            format!("Dry-run is Sepolia-only; RPC chain ID is {chain_id}"),
        ));
    }

    let code = rpc(
        &mut socket,
        9801,
        "eth_getCode",
        serde_json::json!([EXECUTOR, "latest"]),
    )
    .await?;
    if code
        .as_str()
        .is_none_or(|v| v.len() <= 2 || !v.starts_with("0x"))
    {
        return Err((
            StatusCode::PRECONDITION_FAILED,
            "Configured executor has no deployed bytecode".to_owned(),
        ));
    }

    // Confirm live ownership. Router approvals remain false on-chain; the
    // simulation below enables them only through eth_call state overrides.
    let owner_result = rpc(
        &mut socket,
        9802,
        "eth_call",
        serde_json::json!([{"to": EXECUTOR, "data": "0x8da5cb5b"}, "latest"]),
    )
    .await?;
    let owner_raw = owner_result.as_str().unwrap_or("");
    if owner_raw.len() < 66 || !owner_raw[owner_raw.len() - 40..].eq_ignore_ascii_case(&OWNER[2..])
    {
        return Err((
            StatusCode::PRECONDITION_FAILED,
            "Executor owner does not match the configured owner; refusing dry-run".to_owned(),
        ));
    }

    // The executor layout is owner slot 0, approvedV2Router slot 1,
    // approvedV3Router slot 2, entered slot 3. Build mapping keys as
    // keccak256(abi.encode(address, slot)); these changes exist only in this
    // eth_call state override and are never written on-chain.
    let mapping_storage_key = |address: &str, slot: u8| -> Result<String, (StatusCode, String)> {
        if address.len() != 42 || !address.starts_with("0x") {
            return Err((
                StatusCode::BAD_REQUEST,
                format!("Invalid mapping address: {address}"),
            ));
        }
        let mut input = [0_u8; 64];
        for i in 0..20 {
            input[12 + i] =
                u8::from_str_radix(&address[2 + i * 2..4 + i * 2], 16).map_err(|_| {
                    (
                        StatusCode::BAD_REQUEST,
                        format!("Invalid mapping address: {address}"),
                    )
                })?;
        }
        input[63] = slot;
        let mut hasher = tiny_keccak::Keccak::v256();
        use tiny_keccak::Hasher;
        hasher.update(&input);
        let mut hash = [0_u8; 32];
        hasher.finalize(&mut hash);
        let mut key = String::from("0x");
        for byte in hash {
            use std::fmt::Write as _;
            write!(&mut key, "{byte:02x}").ok();
        }
        Ok(key)
    };
    let balance_slot = mapping_storage_key(EXECUTOR, 3)?;
    let v2_approval_slot = mapping_storage_key(V2_ROUTER, 1)?;
    let v3_approval_slot = mapping_storage_key(V3_ROUTER, 2)?;
    let balance_value = format!("0x{:064x}", 10_000_000_000_000_000_u128);
    let overrides = serde_json::json!({
        (WETH): {"stateDiff": {(balance_slot): balance_value}},
        (EXECUTOR): {"stateDiff": {
            (v2_approval_slot): format!("0x{:064x}", 1_u8),
            (v3_approval_slot): format!("0x{:064x}", 1_u8)
        }}
    });
    // Verify the ephemeral storage override through the token's own balanceOf
    // getter before invoking the executor. This isolates storage-layout/RPC issues.
    let mut balance_call = String::from("0x70a08231");
    balance_call.push_str(&format!("{:0>64}", &EXECUTOR[2..]));
    let overridden_balance_raw = rpc(
        &mut socket,
        9809,
        "eth_call",
        serde_json::json!([
            {"to":WETH,"data":balance_call}, "latest", overrides.clone()
        ]),
    )
    .await
    .map_err(|(status, message)| {
        (
            status,
            format!("WETH balance override probe failed: {message}"),
        )
    })?;
    let overridden_balance_hex = overridden_balance_raw.as_str().unwrap_or("0x");
    let overridden_balance =
        u128::from_str_radix(overridden_balance_hex.strip_prefix("0x").unwrap_or("0"), 16)
            .map_err(|_| {
                (
        StatusCode::BAD_GATEWAY,
        format!("WETH balance override probe returned invalid data: {overridden_balance_hex}"),
    )
            })?;
    if overridden_balance < amount_in {
        return Err((
            StatusCode::PRECONDITION_FAILED,
            format!(
                "Temporary WETH balance override did not take effect: balanceOf(executor)={overridden_balance}, required={amount_in}; refusing executor simulation"
            ),
        ));
    }
    // Evaluate both executor-supported cross-venue directions over every
    // supported V3 fee tier, then screen all 16 V3-to-V3 fee combinations.
    // Select the highest live final WETH output. All preflight calls are eth_call.
    let fee_tiers = [100_u32, 500, 3000, 10000];
    let mut best: Option<(u128, crate::executor::ExecutorRoute, u32, u32, u128)> = None;

    if let Some(v2_to_usdc_data) = encode_v2_get_amounts_out(amount_in, WETH, USDC) {
        if let Ok(raw) = rpc(
            &mut socket,
            9810,
            "eth_call",
            serde_json::json!([{ "to": V2_ROUTER, "data": v2_to_usdc_data }, "latest"]),
        )
        .await
        {
            if let Some(v2_intermediate) = decode_v2_get_amounts_out(raw.as_str().unwrap_or("")) {
                for (index, fee) in fee_tiers.iter().copied().enumerate() {
                    let Some(quote_data) = encode_quote_exact_input(
                        &[USDC.to_owned(), WETH.to_owned()],
                        &[fee],
                        &v2_intermediate.to_string(),
                    ) else {
                        continue;
                    };
                    let Ok(raw) = rpc(
                        &mut socket,
                        9811 + index as u64,
                        "eth_call",
                        serde_json::json!([
                            { "to": UNISWAP_V3_QUOTER_V2, "data": quote_data },
                            "latest"
                        ]),
                    )
                    .await
                    else {
                        continue;
                    };
                    let Some((returned, _)) = decode_quote_exact_input(raw.as_str().unwrap_or(""))
                    else {
                        continue;
                    };
                    let Ok(returned) = returned.parse::<u128>() else {
                        continue;
                    };
                    if best.as_ref().is_none_or(|candidate| returned > candidate.0) {
                        best = Some((
                            returned,
                            crate::executor::ExecutorRoute::V2ThenV3,
                            fee,
                            0,
                            v2_intermediate,
                        ));
                    }
                }
            }
        }
    }

    // Reverse direction: V3 WETH->USDC followed by the exact V2 USDC->WETH quote.
    for (index, fee) in fee_tiers.iter().copied().enumerate() {
        let Some(quote_data) = encode_quote_exact_input(
            &[WETH.to_owned(), USDC.to_owned()],
            &[fee],
            &amount_in.to_string(),
        ) else {
            continue;
        };
        let Ok(raw) = rpc(
            &mut socket,
            9820 + index as u64,
            "eth_call",
            serde_json::json!([
                { "to": UNISWAP_V3_QUOTER_V2, "data": quote_data },
                "latest"
            ]),
        )
        .await
        else {
            continue;
        };
        let Some((intermediate, _)) = decode_quote_exact_input(raw.as_str().unwrap_or("")) else {
            continue;
        };
        let Ok(intermediate) = intermediate.parse::<u128>() else {
            continue;
        };
        let Some(v2_data) = encode_v2_get_amounts_out(intermediate, USDC, WETH) else {
            continue;
        };
        let Ok(v2_raw) = rpc(
            &mut socket,
            9830 + index as u64,
            "eth_call",
            serde_json::json!([{ "to": V2_ROUTER, "data": v2_data }, "latest"]),
        )
        .await
        else {
            continue;
        };
        let Some(returned) = decode_v2_get_amounts_out(v2_raw.as_str().unwrap_or("")) else {
            continue;
        };
        if best.as_ref().is_none_or(|candidate| returned > candidate.0) {
            best = Some((
                returned,
                crate::executor::ExecutorRoute::V3ThenV2,
                fee,
                0,
                intermediate,
            ));
        }
    }

    // V3-to-V3 uses the same approved router interface with independent fee tiers.
    for (first_index, first_fee) in fee_tiers.iter().copied().enumerate() {
        let Some(first_quote_data) = encode_quote_exact_input(
            &[WETH.to_owned(), USDC.to_owned()],
            &[first_fee],
            &amount_in.to_string(),
        ) else {
            continue;
        };
        let Ok(first_raw) = rpc(
            &mut socket,
            9840 + first_index as u64,
            "eth_call",
            serde_json::json!([
                { "to": UNISWAP_V3_QUOTER_V2, "data": first_quote_data },
                "latest"
            ]),
        )
        .await
        else {
            continue;
        };
        let Some((intermediate, _)) = decode_quote_exact_input(first_raw.as_str().unwrap_or(""))
        else {
            continue;
        };
        let Ok(intermediate) = intermediate.parse::<u128>() else {
            continue;
        };

        for (second_index, second_fee) in fee_tiers.iter().copied().enumerate() {
            let Some(second_quote_data) = encode_quote_exact_input(
                &[USDC.to_owned(), WETH.to_owned()],
                &[second_fee],
                &intermediate.to_string(),
            ) else {
                continue;
            };
            let Ok(second_raw) = rpc(
                &mut socket,
                9850 + (first_index * fee_tiers.len() + second_index) as u64,
                "eth_call",
                serde_json::json!([
                    { "to": UNISWAP_V3_QUOTER_V2, "data": second_quote_data },
                    "latest"
                ]),
            )
            .await
            else {
                continue;
            };
            let Some((returned, _)) = decode_quote_exact_input(second_raw.as_str().unwrap_or(""))
            else {
                continue;
            };
            let Ok(returned) = returned.parse::<u128>() else {
                continue;
            };
            if best.as_ref().is_none_or(|candidate| returned > candidate.0) {
                best = Some((
                    returned,
                    crate::executor::ExecutorRoute::V3ThenV3,
                    first_fee,
                    second_fee,
                    intermediate,
                ));
            }
        }
    }

    let (final_out, route, v3_fee, v3_fee_second, intermediate_out) = best.ok_or((
        StatusCode::UNPROCESSABLE_ENTITY,
        "No executable cross-venue route produced valid live quotes; no execution attempted."
            .to_owned(),
    ))?;
    let required_out = amount_in.checked_add(min_profit).ok_or((
        StatusCode::BAD_REQUEST,
        "amount_in plus min_profit overflows uint128".to_owned(),
    ))?;
    if final_out <= required_out {
        let gross_delta = if final_out >= amount_in {
            format!("gross_profit={} wei", final_out - amount_in)
        } else {
            format!("gross_loss={} wei", amount_in - final_out)
        };
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            format!(
                "GROSS_LOSS: best supported route {:?}, fee_tiers={v3_fee}/{v3_fee_second}, amount_in={amount_in} wei, intermediate_out={intermediate_out}, final_out={final_out} wei, {gross_delta}, required_min_profit={min_profit} wei. No execution attempted.",
                route
            ),
        ));
    }

    // Apply a 0.5% quote buffer to each leg while preserving nonzero bounds.
    let safe_min_intermediate =
        (intermediate_out.saturating_mul(9950) / 10000).max(min_intermediate);
    let safe_min_final = (final_out.saturating_mul(9950) / 10000).max(min_final);
    let data = crate::executor::encode_executor_calldata(
        route,
        V2_ROUTER,
        V3_ROUTER,
        WETH,
        USDC,
        v3_fee,
        v3_fee_second,
        amount_in,
        safe_min_intermediate.max(1),
        safe_min_final.max(1),
        min_profit,
        9_999_999_999,
    )
    .ok_or((
        StatusCode::BAD_REQUEST,
        "Could not encode selected cross-venue executor call".to_owned(),
    ))?;

    let tx = serde_json::json!({"from":OWNER,"to":EXECUTOR,"data":data,"value":"0x0"});
    let call = rpc(
        &mut socket,
        9805,
        "eth_call",
        serde_json::json!([tx.clone(), "latest", overrides.clone()]),
    )
    .await?;
    let output = call.as_str().ok_or((
        StatusCode::BAD_GATEWAY,
        "Executor dry-run returned non-hex data".to_owned(),
    ))?;
    if output.len() < 130 || !output.starts_with("0x") {
        return Err((
            StatusCode::BAD_GATEWAY,
            "Executor dry-run returned malformed result data".to_owned(),
        ));
    }
    let amount_out = u128::from_str_radix(&output[2..66], 16).map_err(|_| {
        (
            StatusCode::BAD_GATEWAY,
            "Could not decode simulated amountOut".to_owned(),
        )
    })?;
    let profit = u128::from_str_radix(&output[66..130], 16).map_err(|_| {
        (
            StatusCode::BAD_GATEWAY,
            "Could not decode simulated profit".to_owned(),
        )
    })?;

    let gas_raw = rpc(
        &mut socket,
        9806,
        "eth_estimateGas",
        serde_json::json!([tx, "latest", overrides]),
    )
    .await?;
    let gas_hex = gas_raw.as_str().unwrap_or("0x0");
    let gas =
        u128::from_str_radix(gas_hex.strip_prefix("0x").unwrap_or(gas_hex), 16).map_err(|_| {
            (
                StatusCode::BAD_GATEWAY,
                "Invalid eth_estimateGas quantity".to_owned(),
            )
        })?;
    let price_raw = rpc(&mut socket, 9807, "eth_gasPrice", serde_json::json!([])).await?;
    let price_hex = price_raw.as_str().unwrap_or("0x0");
    let rpc_gas_price = u128::from_str_radix(price_hex.strip_prefix("0x").unwrap_or(price_hex), 16)
        .map_err(|_| {
            (
                StatusCode::BAD_GATEWAY,
                "Invalid eth_gasPrice quantity".to_owned(),
            )
        })?;
    // Treat sub-1-gwei Sepolia quotes as unreliable for safety calculations.
    // The effective price is floored conservatively; retain the raw RPC value for diagnostics.
    let gas_price = rpc_gas_price.max(1_000_000_000_u128);
    let block = rpc(&mut socket, 9808, "eth_blockNumber", serde_json::json!([])).await?;
    let block_number = block.as_str().unwrap_or("unknown").to_owned();
    let gas_cost = gas
        .checked_mul(gas_price)
        .ok_or((StatusCode::BAD_GATEWAY, "Gas cost overflow".to_owned()))?;
    let required = gas_cost
        .checked_mul(120)
        .and_then(|v| v.checked_div(100))
        .ok_or((
            StatusCode::BAD_GATEWAY,
            "Safety-margin calculation overflow".to_owned(),
        ))?;
    Ok(Json(ExecutorDryRunResponse {
        chain_id,
        block_number,
        executor: EXECUTOR,
        route: match route {
            crate::executor::ExecutorRoute::V2ThenV3 => "v2_then_v3",
            crate::executor::ExecutorRoute::V3ThenV2 => "v3_then_v2",
            crate::executor::ExecutorRoute::V3ThenV3 => "v3_then_v3",
        },
        amount_in: amount_in.to_string(), simulated_amount_out: amount_out.to_string(),
        simulated_profit: profit.to_string(), gas_estimate: gas.to_string(),
        gas_price_wei: gas_price.to_string(), rpc_gas_price_wei: rpc_gas_price.to_string(),
        estimated_gas_cost_wei: gas_cost.to_string(),
        required_profit_with_20pct_margin: required.to_string(),
        passes_gas_safety_check: profit > required,
        simulation_only: true, broadcast: false,
        note: "Read-only Sepolia eth_call and eth_estimateGas using temporary WETH balance and router-allowlist storage overrides. These overrides exist only inside the simulation and are not written on-chain. No signing or broadcast occurs. A passing dry-run is not a guarantee of execution or profitability after state changes."
    }))
}

#[derive(Deserialize)]
struct V3ExactOutputQuoteRequest {
    token_path: Vec<String>,
    fee_tiers: Vec<u32>,
    amount_out: String,
}

#[derive(Serialize)]
struct V3ExactOutputQuoteResponse {
    amount_in: String,
    gas_estimate: String,
    amount_out: String,
    model: &'static str,
    quoter: &'static str,
}

async fn quote_v3_exact_output(
    Json(request): Json<V3ExactOutputQuoteRequest>,
) -> Result<Json<V3ExactOutputQuoteResponse>, (StatusCode, String)> {
    let calldata =
        encode_quote_exact_output(&request.token_path, &request.fee_tiers, &request.amount_out)
            .ok_or((
                StatusCode::BAD_REQUEST,
                "Invalid V3 route, fee tier, or amount_out (expected a u128 integer string)"
                    .to_owned(),
            ))?;
    let endpoint = crate::network::websocket_url_env()
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or((
            StatusCode::SERVICE_UNAVAILABLE,
            "SEPOLIA_WS_URL is not configured (public Sepolia fallback is available)".to_owned(),
        ))?;
    let (mut socket, _) = connect_async(&endpoint).await.map_err(|error| {
        (
            StatusCode::BAD_GATEWAY,
            format!("RPC WebSocket connection failed: {error}"),
        )
    })?;
    let request_id = 74_u64;
    let rpc_request = eth_call_request(request_id, UNISWAP_V3_QUOTER_V2, &calldata).ok_or((
        StatusCode::BAD_REQUEST,
        "Could not construct QuoterV2 eth_call".to_owned(),
    ))?;
    socket
        .send(Message::Text(rpc_request.to_string().into()))
        .await
        .map_err(|error| {
            (
                StatusCode::BAD_GATEWAY,
                format!("RPC request failed: {error}"),
            )
        })?;
    loop {
        let message = socket
            .next()
            .await
            .ok_or((
                StatusCode::BAD_GATEWAY,
                "RPC WebSocket closed before quote response".to_owned(),
            ))?
            .map_err(|error| {
                (
                    StatusCode::BAD_GATEWAY,
                    format!("RPC response failed: {error}"),
                )
            })?;
        match message {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).map_err(|error| {
                    (
                        StatusCode::BAD_GATEWAY,
                        format!("Invalid RPC JSON: {error}"),
                    )
                })?;
                if response.get("id").and_then(serde_json::Value::as_u64) != Some(request_id) {
                    continue;
                }
                if let Some(error) = response.get("error") {
                    return Err((
                        StatusCode::UNPROCESSABLE_ENTITY,
                        format!("QuoterV2 could not quote this route: {error}"),
                    ));
                }
                let result = response
                    .get("result")
                    .and_then(serde_json::Value::as_str)
                    .ok_or((
                        StatusCode::BAD_GATEWAY,
                        "RPC quote response has no result".to_owned(),
                    ))?;
                let (amount_in, gas_estimate) = decode_quote_exact_output(result).ok_or((
                    StatusCode::BAD_GATEWAY,
                    "QuoterV2 returned malformed quote data".to_owned(),
                ))?;
                return Ok(Json(V3ExactOutputQuoteResponse {
                    amount_in,
                    gas_estimate,
                    amount_out: request.amount_out,
                    model: "uniswap_v3_quoter_v2_exact_output",
                    quoter: UNISWAP_V3_QUOTER_V2,
                }));
            }
            Message::Ping(payload) => socket
                .send(Message::Pong(payload))
                .await
                .map_err(|error| (StatusCode::BAD_GATEWAY, format!("RPC pong failed: {error}")))?,
            Message::Close(_) => {
                return Err((
                    StatusCode::BAD_GATEWAY,
                    "RPC WebSocket closed before quote response".to_owned(),
                ))
            }
            _ => {}
        }
    }
}

#[derive(Deserialize)]
struct CrossProtocolCompareRequest {
    token_in: String,
    token_out: String,
    amount_in: String,
    #[serde(default = "default_v2_fee_bps")]
    v2_fee_bps: u16,
}

fn default_v2_fee_bps() -> u16 {
    30
}

#[derive(Serialize)]
struct CrossProtocolV2Quote {
    venue: String,
    factory_address: String,
    pool_address: String,
    amount_out: String,
    fee_bps_assumption: u16,
    reserve_age_secs: u64,
    model: &'static str,
}

#[derive(Serialize)]
struct CrossProtocolV3Quote {
    pool_address: String,
    fee_tier: u32,
    amount_out: Option<String>,
    gas_estimate: Option<String>,
    error: Option<String>,
}

#[derive(Serialize)]
struct CrossProtocolCompareResponse {
    token_in: String,
    token_out: String,
    amount_in: String,
    v2: CrossProtocolV2Quote,
    v3_quotes: Vec<CrossProtocolV3Quote>,
    best_v3_index: Option<usize>,
    best_gross_output_venue: String,
    best_gross_output_amount: String,
    comparison: &'static str,
}

async fn compare_cross_protocol(
    State(state): State<AppState>,
    Json(request): Json<CrossProtocolCompareRequest>,
) -> Result<Json<CrossProtocolCompareResponse>, (StatusCode, String)> {
    let amount_in = request.amount_in.parse::<u128>().map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            "amount_in must be a positive integer string".to_owned(),
        )
    })?;
    if amount_in == 0 || request.v2_fee_bps >= 10_000 {
        return Err((
            StatusCode::BAD_REQUEST,
            "amount_in must be positive and v2_fee_bps must be below 10000".to_owned(),
        ));
    }
    let route = vec![request.token_in.clone(), request.token_out.clone()];
    if encode_quote_exact_input(&route, &[3000], &request.amount_in).is_none() {
        return Err((
            StatusCode::BAD_REQUEST,
            "token_in and token_out must be valid distinct EVM addresses and amount_in must fit u128".to_owned(),
        ));
    }

    // Use cached observations first. Refresh from RPC when configured, but do not
    // make a cached quote unavailable just because on-demand discovery is offline.
    if let Ok(discovery_endpoint) = crate::network::websocket_url_env() {
        if !discovery_endpoint.trim().is_empty() {
            if let Ok((mut discovery_socket, _)) = connect_async(&discovery_endpoint).await {
                let _ = discover_v3_pair_on_demand(
                    &mut discovery_socket,
                    &state,
                    &request.token_in,
                    &request.token_out,
                )
                .await;
            }
        }
    }

    let snapshot = state.dashboard.read().await;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let v2_pool = snapshot
        .pools
        .iter()
        .filter(|pool| {
            (pool.token_in.eq_ignore_ascii_case(&request.token_in)
                && pool.token_out.eq_ignore_ascii_case(&request.token_out))
                || (pool.token_in.eq_ignore_ascii_case(&request.token_out)
                    && pool.token_out.eq_ignore_ascii_case(&request.token_in))
        })
        .filter(|pool| now.saturating_sub(pool.observed_at_unix_secs) <= MAX_POOL_RESERVE_AGE_SECS)
        .max_by_key(|pool| pool.observed_at_unix_secs)
        .cloned()
        .ok_or((
            StatusCode::NOT_FOUND,
            "No fresh discovered V2 pool for this token pair (maximum reserve age: 120 seconds)"
                .to_owned(),
        ))?;

    let reserve0 = v2_pool.reserve0.parse::<u128>().map_err(|_| {
        (
            StatusCode::BAD_GATEWAY,
            "Stored V2 reserve0 is invalid".to_owned(),
        )
    })?;
    let reserve1 = v2_pool.reserve1.parse::<u128>().map_err(|_| {
        (
            StatusCode::BAD_GATEWAY,
            "Stored V2 reserve1 is invalid".to_owned(),
        )
    })?;
    let (reserve_in, reserve_out) = if request.token_in.eq_ignore_ascii_case(&v2_pool.token0) {
        (reserve0, reserve1)
    } else if request.token_out.eq_ignore_ascii_case(&v2_pool.token0) {
        (reserve1, reserve0)
    } else {
        return Err((
            StatusCode::BAD_GATEWAY,
            "Stored V2 pool token orientation is inconsistent".to_owned(),
        ));
    };
    let v2_amount_out =
        constant_product_amount_out(amount_in, reserve_in, reserve_out, request.v2_fee_bps).ok_or(
            (
                StatusCode::BAD_REQUEST,
                "V2 quote inputs are invalid or arithmetic overflowed".to_owned(),
            ),
        )?;
    let v2 = CrossProtocolV2Quote {
        venue: v2_pool.venue.clone(),
        factory_address: v2_pool.factory_address.clone(),
        pool_address: v2_pool.pair_address.clone(),
        amount_out: v2_amount_out.to_string(),
        fee_bps_assumption: request.v2_fee_bps,
        reserve_age_secs: now.saturating_sub(v2_pool.observed_at_unix_secs),
        model: "v2_constant_product_live_reserves_estimate",
    };

    let mut v3_pools: Vec<V3PoolSnapshot> = snapshot
        .v3_pools
        .iter()
        .filter(|pool| {
            ((pool.token0.eq_ignore_ascii_case(&request.token_in)
                && pool.token1.eq_ignore_ascii_case(&request.token_out))
                || (pool.token1.eq_ignore_ascii_case(&request.token_in)
                    && pool.token0.eq_ignore_ascii_case(&request.token_out)))
                && now.saturating_sub(pool.observed_at_unix_secs) <= MAX_POOL_RESERVE_AGE_SECS
                && pool
                    .liquidity
                    .parse::<u128>()
                    .is_ok_and(|liquidity| liquidity > 0)
        })
        .cloned()
        .collect();
    v3_pools.sort_by_key(|pool| std::cmp::Reverse(pool.observed_at_unix_secs));
    let mut seen_fees = std::collections::BTreeSet::new();
    v3_pools.retain(|pool| seen_fees.insert(pool.fee_tier));
    v3_pools.truncate(8);
    drop(snapshot);

    let mut v3_quotes = Vec::with_capacity(v3_pools.len());
    if !v3_pools.is_empty() {
        let endpoint = crate::network::websocket_url_env()
            .ok()
            .filter(|value| !value.trim().is_empty())
            .ok_or((
                StatusCode::SERVICE_UNAVAILABLE,
                "SEPOLIA_WS_URL is not configured (public Sepolia fallback is available)"
                    .to_owned(),
            ))?;
        let (mut socket, _) = connect_async(&endpoint).await.map_err(|error| {
            (
                StatusCode::BAD_GATEWAY,
                format!("RPC WebSocket connection failed: {error}"),
            )
        })?;
        for (index, pool) in v3_pools.iter().enumerate() {
            let calldata = encode_quote_exact_input(&route, &[pool.fee_tier], &request.amount_in)
                .ok_or((
                StatusCode::BAD_REQUEST,
                "Could not encode discovered V3 route".to_owned(),
            ))?;
            let request_id = 2000_u64 + index as u64;
            let rpc_request =
                eth_call_request(request_id, UNISWAP_V3_QUOTER_V2, &calldata).ok_or((
                    StatusCode::BAD_REQUEST,
                    "Could not construct QuoterV2 eth_call".to_owned(),
                ))?;
            socket
                .send(Message::Text(rpc_request.to_string().into()))
                .await
                .map_err(|error| {
                    (
                        StatusCode::BAD_GATEWAY,
                        format!("RPC request failed: {error}"),
                    )
                })?;
            loop {
                let message = socket
                    .next()
                    .await
                    .ok_or((
                        StatusCode::BAD_GATEWAY,
                        "RPC WebSocket closed before comparison completed".to_owned(),
                    ))?
                    .map_err(|error| {
                        (
                            StatusCode::BAD_GATEWAY,
                            format!("RPC response failed: {error}"),
                        )
                    })?;
                match message {
                    Message::Text(text) => {
                        let response: serde_json::Value =
                            serde_json::from_str(&text).map_err(|error| {
                                (
                                    StatusCode::BAD_GATEWAY,
                                    format!("Invalid RPC JSON: {error}"),
                                )
                            })?;
                        if response.get("id").and_then(serde_json::Value::as_u64)
                            != Some(request_id)
                        {
                            continue;
                        }
                        if let Some(error) = response.get("error") {
                            v3_quotes.push(CrossProtocolV3Quote {
                                pool_address: pool.pool_address.clone(),
                                fee_tier: pool.fee_tier,
                                amount_out: None,
                                gas_estimate: None,
                                error: Some(error.to_string()),
                            });
                        } else if let Some(result) =
                            response.get("result").and_then(serde_json::Value::as_str)
                        {
                            if let Some((amount_out, gas_estimate)) =
                                decode_quote_exact_input(result)
                            {
                                v3_quotes.push(CrossProtocolV3Quote {
                                    pool_address: pool.pool_address.clone(),
                                    fee_tier: pool.fee_tier,
                                    amount_out: Some(amount_out),
                                    gas_estimate: Some(gas_estimate),
                                    error: None,
                                });
                            } else {
                                v3_quotes.push(CrossProtocolV3Quote {
                                    pool_address: pool.pool_address.clone(),
                                    fee_tier: pool.fee_tier,
                                    amount_out: None,
                                    gas_estimate: None,
                                    error: Some("Malformed QuoterV2 response".to_owned()),
                                });
                            }
                        } else {
                            v3_quotes.push(CrossProtocolV3Quote {
                                pool_address: pool.pool_address.clone(),
                                fee_tier: pool.fee_tier,
                                amount_out: None,
                                gas_estimate: None,
                                error: Some("RPC response has no result".to_owned()),
                            });
                        }
                        break;
                    }
                    Message::Ping(payload) => {
                        socket.send(Message::Pong(payload)).await.map_err(|error| {
                            (StatusCode::BAD_GATEWAY, format!("RPC pong failed: {error}"))
                        })?
                    }
                    Message::Close(_) => {
                        return Err((
                            StatusCode::BAD_GATEWAY,
                            "RPC WebSocket closed before comparison completed".to_owned(),
                        ))
                    }
                    _ => {}
                }
            }
        }
    }

    let best_v3_index = v3_quotes
        .iter()
        .enumerate()
        .filter_map(|(index, quote)| {
            quote
                .amount_out
                .as_ref()?
                .parse::<u128>()
                .ok()
                .map(|amount| (index, amount))
        })
        .max_by_key(|(_, amount)| *amount)
        .map(|(index, _)| index);

    let mut best_gross_output_venue = "uniswap_v2".to_owned();
    let mut best_gross_output_amount = v2_amount_out;
    for quote in &v3_quotes {
        if let Some(amount) = quote
            .amount_out
            .as_ref()
            .and_then(|value| value.parse::<u128>().ok())
        {
            if amount > best_gross_output_amount {
                best_gross_output_amount = amount;
                best_gross_output_venue = format!("uniswap_v3_fee_{}", quote.fee_tier);
            }
        }
    }

    Ok(Json(CrossProtocolCompareResponse {
        token_in: request.token_in,
        token_out: request.token_out,
        amount_in: request.amount_in,
        v2,
        v3_quotes,
        best_v3_index,
        best_gross_output_venue,
        best_gross_output_amount: best_gross_output_amount.to_string(),
        comparison: "gross_output_only_same_raw_token_units_excludes_gas_costs_price_impact_between_quotes_and_execution_risk",
    }))
}

#[derive(Debug, Serialize)]
struct CrossVenueCycle {
    route: &'static str,
    v3_pool_address: String,
    v3_fee_tier: u32,
    first_leg_amount_out: Option<String>,
    amount_returned: Option<String>,
    gross_profit: Option<String>,
    profitable_before_gas: Option<bool>,
    v3_gas_estimate: Option<String>,
    estimated_gas_units: Option<String>,
    gas_cost_eth_wei: Option<String>,
    gas_cost_start_token: Option<String>,
    net_profit_start_token: Option<String>,
    profitable_after_gas: Option<bool>,
    gas_conversion_error: Option<String>,
    error: Option<String>,
}

#[derive(Debug, Serialize)]
struct CrossVenueArbitrageSimulation {
    token_in: String,
    token_out: String,
    amount_in: String,
    v2_pool_address: Option<String>,
    v2_fee_bps_assumption: u16,
    v2_quote_method: &'static str,
    v2_reserve_age_secs: Option<u64>,
    cycles: Vec<CrossVenueCycle>,
    best_gross_return_index: Option<usize>,
    gas_price_wei: Option<String>,
    rpc_gas_price_wei: Option<String>,
    gas_price_floor_applied: Option<bool>,
    gas_margin_bps: u16,
    gas_model: &'static str,
    model: &'static str,
    limitations: &'static str,
}

async fn quote_v3_exact_input_rpc<S>(
    socket: &mut WebSocketStream<S>,
    request_id: u64,
    token_path: &[String],
    fee_tier: u32,
    amount_in: u128,
) -> Result<(u128, u128), String>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let calldata = encode_quote_exact_input(token_path, &[fee_tier], &amount_in.to_string())
        .ok_or_else(|| "Invalid V3 path, fee tier, or input amount".to_owned())?;
    let rpc_request = eth_call_request(request_id, UNISWAP_V3_QUOTER_V2, &calldata)
        .ok_or_else(|| "Could not construct QuoterV2 eth_call".to_owned())?;
    socket
        .send(Message::Text(rpc_request.to_string().into()))
        .await
        .map_err(|error| format!("RPC request failed: {error}"))?;

    loop {
        let message = socket
            .next()
            .await
            .ok_or_else(|| "RPC WebSocket closed before quote response".to_owned())?
            .map_err(|error| format!("RPC response failed: {error}"))?;
        match message {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text)
                    .map_err(|error| format!("Invalid RPC JSON: {error}"))?;
                if response.get("id").and_then(serde_json::Value::as_u64) != Some(request_id) {
                    continue;
                }
                if let Some(error) = response.get("error") {
                    return Err(format!("QuoterV2 rejected route: {error}"));
                }
                let result = response
                    .get("result")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| "RPC quote response has no result".to_owned())?;
                let (amount_out, gas_estimate) = decode_quote_exact_input(result)
                    .ok_or_else(|| "QuoterV2 returned malformed quote data".to_owned())?;
                let amount_out = amount_out
                    .parse::<u128>()
                    .map_err(|_| "QuoterV2 amount_out exceeds supported u128 range".to_owned())?;
                let gas_estimate = gas_estimate
                    .parse::<u128>()
                    .map_err(|_| "QuoterV2 gas estimate exceeds supported u128 range".to_owned())?;
                return Ok((amount_out, gas_estimate));
            }
            Message::Ping(payload) => socket
                .send(Message::Pong(payload))
                .await
                .map_err(|error| format!("RPC pong failed: {error}"))?,
            Message::Close(_) => {
                return Err("RPC WebSocket closed before quote response".to_owned())
            }
            _ => {}
        }
    }
}

async fn rpc_read_string<S>(
    socket: &mut WebSocketStream<S>,
    request_id: u64,
    method: &str,
    params: serde_json::Value,
) -> Result<String, String>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let request = serde_json::json!({
        "jsonrpc": "2.0",
        "id": request_id,
        "method": method,
        "params": params
    });
    socket
        .send(Message::Text(request.to_string().into()))
        .await
        .map_err(|error| format!("{method} RPC send failed: {error}"))?;
    loop {
        let message = socket
            .next()
            .await
            .ok_or_else(|| format!("RPC closed during {method}"))?
            .map_err(|error| format!("{method} RPC receive failed: {error}"))?;
        match message {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text)
                    .map_err(|error| format!("Invalid {method} RPC JSON: {error}"))?;
                if response.get("id").and_then(serde_json::Value::as_u64) != Some(request_id) {
                    continue;
                }
                if let Some(error) = response.get("error") {
                    return Err(format!("{method} RPC failed: {error}"));
                }
                return response
                    .get("result")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned)
                    .ok_or_else(|| format!("{method} RPC response omitted string result"));
            }
            Message::Ping(payload) => socket
                .send(Message::Pong(payload))
                .await
                .map_err(|error| format!("{method} RPC pong failed: {error}"))?,
            Message::Close(_) => return Err(format!("RPC closed during {method}")),
            _ => {}
        }
    }
}

async fn quote_v2_exact_input_rpc<S>(
    socket: &mut WebSocketStream<S>,
    request_id: u64,
    token_in: &str,
    token_out: &str,
    amount_in: u128,
) -> Result<u128, String>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let chain_id = rpc_read_string(
        socket,
        request_id.wrapping_add(1_000_000),
        "eth_chainId",
        serde_json::json!([]),
    )
    .await?;
    let chain_id = u64::from_str_radix(chain_id.strip_prefix("0x").unwrap_or(&chain_id), 16)
        .map_err(|_| format!("RPC returned invalid eth_chainId: {chain_id}"))?;
    if chain_id != crate::network::CHAIN_ID {
        return Err(format!(
            "Wrong RPC network: expected Sepolia chain ID {}, received {}",
            crate::network::CHAIN_ID,
            chain_id
        ));
    }

    let router_code = rpc_read_string(
        socket,
        request_id.wrapping_add(2_000_000),
        "eth_getCode",
        serde_json::json!([UNISWAP_V2_ROUTER, "latest"]),
    )
    .await?;
    if router_code == "0x" || router_code == "0x0" || router_code.is_empty() {
        return Err(format!(
            "No contract bytecode at Uniswap V2 Router02 {} on Sepolia; check SEPOLIA_WS_URL",
            UNISWAP_V2_ROUTER
        ));
    }

    let calldata = encode_v2_get_amounts_out(amount_in, token_in, token_out)
        .ok_or_else(|| "Invalid V2 path or input amount".to_owned())?;
    let result = rpc_eth_call(socket, request_id, UNISWAP_V2_ROUTER, &calldata).await?;
    decode_v2_get_amounts_out(&result).ok_or_else(|| {
        let preview = result.chars().take(66).collect::<String>();
        format!(
            "Uniswap V2 Router02 returned malformed getAmountsOut data (hex chars including 0x: {}, response prefix: {})",
            result.len(),
            if preview.is_empty() { "<empty>".to_owned() } else { preview }
        )
    })
}

async fn rpc_gas_price<S>(socket: &mut WebSocketStream<S>, request_id: u64) -> Result<u128, String>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let request = serde_json::json!({
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "eth_gasPrice",
        "params": []
    });
    socket
        .send(Message::Text(request.to_string().into()))
        .await
        .map_err(|error| format!("gas-price request failed: {error}"))?;
    loop {
        let message = socket
            .next()
            .await
            .ok_or_else(|| "RPC closed before gas-price response".to_owned())?
            .map_err(|error| format!("gas-price response failed: {error}"))?;
        match message {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text)
                    .map_err(|error| format!("invalid gas-price JSON: {error}"))?;
                if response.get("id").and_then(serde_json::Value::as_u64) != Some(request_id) {
                    continue;
                }
                let raw = response
                    .get("result")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| "eth_gasPrice returned no result".to_owned())?;
                return u128::from_str_radix(raw.strip_prefix("0x").unwrap_or(raw), 16)
                    .map_err(|_| "eth_gasPrice exceeded supported range".to_owned());
            }
            Message::Ping(payload) => socket
                .send(Message::Pong(payload))
                .await
                .map_err(|error| format!("gas-price pong failed: {error}"))?,
            Message::Close(_) => return Err("RPC closed during gas-price request".to_owned()),
            _ => {}
        }
    }
}

fn signed_profit(returned: u128, amount_in: u128) -> String {
    if returned >= amount_in {
        (returned - amount_in).to_string()
    } else {
        format!("-{}", amount_in - returned)
    }
}

async fn rpc_eth_call<S>(
    socket: &mut WebSocketStream<S>,
    request_id: u64,
    to: &str,
    calldata: &str,
) -> Result<String, String>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let request = eth_call_request(request_id, to, calldata)
        .ok_or_else(|| "Could not construct pool-discovery eth_call".to_owned())?;
    socket
        .send(Message::Text(request.to_string().into()))
        .await
        .map_err(|error| format!("Pool-discovery RPC send failed: {error}"))?;
    loop {
        let message = socket
            .next()
            .await
            .ok_or_else(|| "RPC closed during pool discovery".to_owned())?
            .map_err(|error| format!("Pool-discovery RPC receive failed: {error}"))?;
        match message {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text)
                    .map_err(|error| format!("Invalid pool-discovery RPC JSON: {error}"))?;
                if response.get("id").and_then(serde_json::Value::as_u64) != Some(request_id) {
                    continue;
                }
                if let Some(error) = response.get("error") {
                    return Err(format!("Pool-discovery eth_call failed: {error}"));
                }
                return response
                    .get("result")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned)
                    .ok_or_else(|| "Pool-discovery RPC response omitted result".to_owned());
            }
            Message::Ping(payload) => socket
                .send(Message::Pong(payload))
                .await
                .map_err(|error| format!("Pool-discovery pong failed: {error}"))?,
            Message::Close(_) => return Err("RPC closed during pool discovery".to_owned()),
            _ => {}
        }
    }
}

async fn discover_v2_pair_on_demand<S>(
    socket: &mut WebSocketStream<S>,
    state: &AppState,
    token_in: &str,
    token_out: &str,
) -> Result<usize, String>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut discovered = Vec::new();
    for (index, (venue, factory)) in V2_VENUES.iter().enumerate() {
        let calldata = encode_get_pair(token_in, token_out)
            .ok_or_else(|| "Invalid token pair for V2 factory lookup".to_owned())?;
        let pair_result =
            rpc_eth_call(socket, 13000 + index as u64 * 10, factory, &calldata).await?;
        let Some(pair_address) = decode_pair_address(&pair_result).flatten() else {
            continue;
        };
        let token0_result = rpc_eth_call(
            socket,
            13001 + index as u64 * 10,
            &pair_address,
            &encode_token0(),
        )
        .await?;
        let token1_result = rpc_eth_call(
            socket,
            13002 + index as u64 * 10,
            &pair_address,
            &encode_token1(),
        )
        .await?;
        let reserves_result = rpc_eth_call(
            socket,
            13003 + index as u64 * 10,
            &pair_address,
            &encode_get_reserves(),
        )
        .await?;
        let (Some(token0), Some(token1), Some((reserve0, reserve1, reserve_timestamp))) = (
            decode_token_address(&token0_result),
            decode_token_address(&token1_result),
            decode_reserves(&reserves_result),
        ) else {
            continue;
        };
        if reserve0 == 0 || reserve1 == 0 {
            continue;
        }
        let decimals0_result = rpc_eth_call(
            socket,
            13004 + index as u64 * 10,
            &token0,
            &encode_decimals(),
        )
        .await
        .ok();
        let decimals1_result = rpc_eth_call(
            socket,
            13005 + index as u64 * 10,
            &token1,
            &encode_decimals(),
        )
        .await
        .ok();
        let observed_at_unix_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        discovered.push(PoolSnapshot {
            transaction_hash: "on_demand_evaluator_discovery".to_owned(),
            token_in: token_in.to_owned(),
            token_out: token_out.to_owned(),
            pair_address,
            venue: (*venue).to_owned(),
            factory_address: (*factory).to_owned(),
            token0,
            token0_decimals: decimals0_result.as_deref().and_then(decode_decimals),
            token1_decimals: decimals1_result.as_deref().and_then(decode_decimals),
            reserve0: reserve0.to_string(),
            reserve1: reserve1.to_string(),
            reserve_timestamp,
            observed_at_unix_secs,
        });
    }
    let count = discovered.len();
    if count > 0 {
        let mut snapshot = state.dashboard.write().await;
        for pool in discovered {
            if let Some(existing) = snapshot
                .pools
                .iter_mut()
                .find(|item| item.pair_address.eq_ignore_ascii_case(&pool.pair_address))
            {
                *existing = pool;
            } else {
                snapshot.pools.push(pool);
            }
        }
    }
    Ok(count)
}

async fn discover_v3_pair_on_demand<S>(
    socket: &mut WebSocketStream<S>,
    state: &AppState,
    token_in: &str,
    token_out: &str,
) -> Result<usize, String>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut discovered = Vec::new();
    for (index, fee_tier) in [100_u32, 500, 3000, 10000].into_iter().enumerate() {
        let pool_data = encode_get_pool(token_in, token_out, fee_tier)
            .ok_or_else(|| "Invalid token pair for V3 factory lookup".to_owned())?;
        let pool_result = rpc_eth_call(
            socket,
            12000 + index as u64 * 5,
            UNISWAP_V3_FACTORY,
            &pool_data,
        )
        .await?;
        let Some(pool_address) = decode_pool_address(&pool_result).flatten() else {
            continue;
        };
        let token0_result = rpc_eth_call(
            socket,
            12001 + index as u64 * 5,
            &pool_address,
            "0x0dfe1681",
        )
        .await?;
        let token1_result = rpc_eth_call(
            socket,
            12002 + index as u64 * 5,
            &pool_address,
            "0xd21220a7",
        )
        .await?;
        let liquidity_result = rpc_eth_call(
            socket,
            12003 + index as u64 * 5,
            &pool_address,
            &encode_liquidity(),
        )
        .await?;
        let (Some(token0), Some(token1), Some(liquidity)) = (
            decode_token_address(&token0_result),
            decode_token_address(&token1_result),
            decode_liquidity(&liquidity_result),
        ) else {
            continue;
        };
        if liquidity.parse::<u128>().unwrap_or(0) == 0 {
            continue;
        }
        let slot0_result = rpc_eth_call(
            socket,
            12004 + index as u64 * 5,
            &pool_address,
            &encode_slot0(),
        )
        .await?;
        let Some((sqrt_price_x96, tick)) = decode_slot0(&slot0_result) else {
            continue;
        };
        discovered.push(V3PoolSnapshot {
            transaction_hash: "on_demand_evaluator_discovery".to_owned(),
            token_in: token_in.to_owned(),
            token_out: token_out.to_owned(),
            pool_address,
            token0,
            token1,
            token0_decimals: None,
            token1_decimals: None,
            fee_tier,
            sqrt_price_x96,
            tick,
            liquidity,
            observed_at_unix_secs: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
        });
    }
    let count = discovered.len();
    if count > 0 {
        let mut snapshot = state.dashboard.write().await;
        for pool in discovered {
            if let Some(existing) = snapshot
                .v3_pools
                .iter_mut()
                .find(|item| item.pool_address.eq_ignore_ascii_case(&pool.pool_address))
            {
                *existing = pool;
            } else {
                snapshot.v3_pools.push(pool);
            }
        }
    }
    Ok(count)
}

async fn discover_v4_pair_on_demand<S>(
    socket: &mut WebSocketStream<S>,
    state: &AppState,
    token_a: &str,
    token_b: &str,
) -> Result<usize, String>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut discovered = Vec::new();
    for (index, fee) in [100_u32, 500, 3000, 10000].into_iter().enumerate() {
        let Some(key) = standard_pool_key(token_a, token_b, fee) else {
            return Err("Invalid token pair for V4 standard-pool discovery".to_owned());
        };
        let id = v4_pool_id(&key).ok_or_else(|| "Could not derive V4 PoolId".to_owned())?;
        let slot0_raw = rpc_eth_call(
            socket,
            16000 + index as u64 * 2,
            UNISWAP_V4_STATE_VIEW,
            &encode_v4_get_slot0(&id).ok_or_else(|| "Could not encode V4 getSlot0".to_owned())?,
        )
        .await?;
        let liquidity_raw = rpc_eth_call(
            socket,
            16001 + index as u64 * 2,
            UNISWAP_V4_STATE_VIEW,
            &encode_v4_get_liquidity(&id)
                .ok_or_else(|| "Could not encode V4 getLiquidity".to_owned())?,
        )
        .await?;
        let (Some((sqrt_price_x96, tick, protocol_fee, lp_fee)), Some(liquidity)) = (
            decode_v4_slot0(&slot0_raw),
            decode_v4_liquidity(&liquidity_raw),
        ) else {
            continue;
        };
        if sqrt_price_x96
            .trim_start_matches("0x")
            .bytes()
            .all(|byte| byte == b'0')
            || liquidity == "0"
        {
            continue;
        }
        discovered.push(V4PoolSnapshot {
            transaction_hash: "on_demand_evaluator_discovery".to_owned(),
            token0: format!("0x{}", key.currency0),
            token1: format!("0x{}", key.currency1),
            fee,
            tick_spacing: key.tick_spacing,
            hooks: key.hooks,
            pool_id: id,
            sqrt_price_x96,
            tick,
            protocol_fee,
            lp_fee,
            liquidity,
            observed_at_unix_secs: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
        });
    }
    let count = discovered.len();
    for pool in discovered {
        record_v4_pool(state, pool).await;
    }
    Ok(count)
}

// Bounded, read-only market discovery runs independently of pending swaps.
// Always retain the canonical Sepolia WETH/USDC diagnostic pair, then add
// adjacent token pairs seen in recently decoded public swaps. This avoids
// limiting route discovery to one hard-coded market while bounding RPC load.
const PROACTIVE_MARKET_PAIR_LIMIT: usize = 8;
const DIAGNOSTIC_MARKET_PAIR: (&str, &str) = (
    "0xfff9976782d46cc05630d1f6ebab18b2324d6b14", // Sepolia WETH
    "0x1c7d4b196cb0c7b01d743fbc6116a902379c7238", // Circle Sepolia USDC
);

fn proactive_market_pairs(snapshot: &DashboardSnapshot) -> Vec<(String, String)> {
    fn insert_pair(
        pairs: &mut std::collections::BTreeMap<(String, String), (String, String)>,
        token_a: &str,
        token_b: &str,
    ) {
        let token_a = token_a.trim();
        let token_b = token_b.trim();
        if token_a.len() != 42
            || token_b.len() != 42
            || !token_a.starts_with("0x")
            || !token_b.starts_with("0x")
            || token_a.eq_ignore_ascii_case(token_b)
        {
            return;
        }
        let a = token_a.to_ascii_lowercase();
        let b = token_b.to_ascii_lowercase();
        let key = if a <= b { (a, b) } else { (b, a) };
        pairs
            .entry(key)
            .or_insert_with(|| (token_a.to_owned(), token_b.to_owned()));
    }

    let mut pairs = std::collections::BTreeMap::<(String, String), (String, String)>::new();
    let (anchor_a, anchor_b) = DIAGNOSTIC_MARKET_PAIR;
    pairs.insert(
        (anchor_a.to_ascii_lowercase(), anchor_b.to_ascii_lowercase()),
        (anchor_a.to_owned(), anchor_b.to_owned()),
    );
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    // Prioritize pairs from recent decoded public swaps. These are the strongest
    // current demand signals; stale candidate paths must not consume the bounded
    // RPC budget, and cached pools are fallback seeds rather than first priority.
    let now_ms = (now as u128).saturating_mul(1000);
    for candidate in &snapshot.opportunity_candidates {
        if now_ms.saturating_sub(candidate.detected_at_unix_ms) > 300_000 {
            continue;
        }
        let Some(decoded) = candidate.decoded_swap.as_ref() else {
            continue;
        };
        for hop in decoded.token_path.windows(2) {
            if hop.len() != 2 {
                continue;
            }
            insert_pair(&mut pairs, &hop[0], &hop[1]);
            if pairs.len() >= PROACTIVE_MARKET_PAIR_LIMIT {
                break;
            }
        }
        if pairs.len() >= PROACTIVE_MARKET_PAIR_LIMIT {
            break;
        }
    }

    // Fill remaining slots from fresh pools so the scanner can still discover
    // counterpart venues when no recent swap has mentioned a pair.
    if pairs.len() < PROACTIVE_MARKET_PAIR_LIMIT {
        for pool in snapshot.pools.iter().rev() {
            if now.saturating_sub(pool.observed_at_unix_secs) > MAX_POOL_RESERVE_AGE_SECS {
                continue;
            }
            insert_pair(&mut pairs, &pool.token_in, &pool.token_out);
            if pairs.len() >= PROACTIVE_MARKET_PAIR_LIMIT {
                break;
            }
        }
    }
    if pairs.len() < PROACTIVE_MARKET_PAIR_LIMIT {
        for pool in snapshot.v3_pools.iter().rev() {
            if now.saturating_sub(pool.observed_at_unix_secs) > MAX_POOL_RESERVE_AGE_SECS {
                continue;
            }
            insert_pair(&mut pairs, &pool.token0, &pool.token1);
            if pairs.len() >= PROACTIVE_MARKET_PAIR_LIMIT {
                break;
            }
        }
    }

    pairs.into_values().collect()
}

async fn proactive_market_scan_loop(endpoint: String, state: AppState) {
    loop {
        let pairs = {
            let snapshot = state.dashboard.read().await;
            proactive_market_pairs(&snapshot)
        };

        match connect_async(&endpoint).await {
            Ok((mut socket, _)) => {
                let mut refreshed_v2 = 0usize;
                let mut refreshed_v3 = 0usize;
                let mut refreshed_v4 = 0usize;

                for (token_a, token_b) in &pairs {
                    match discover_v3_pair_on_demand(&mut socket, &state, token_a, token_b).await {
                        Ok(count) => refreshed_v3 += count,
                        Err(error) => tracing::warn!(
                            token_a,
                            token_b,
                            error = %error,
                            "proactive V3 market discovery failed for pair"
                        ),
                    }
                    match discover_v4_pair_on_demand(&mut socket, &state, token_a, token_b).await {
                        Ok(count) => refreshed_v4 += count,
                        Err(error) => tracing::warn!(
                            token_a,
                            token_b,
                            error = %error,
                            "proactive V4 market discovery failed for pair"
                        ),
                    }
                    match discover_v2_pair_on_demand(&mut socket, &state, token_a, token_b).await {
                        Ok(count) => refreshed_v2 += count,
                        Err(error) => tracing::warn!(
                            token_a,
                            token_b,
                            error = %error,
                            "proactive V2 market discovery failed for pair"
                        ),
                    }
                }

                let snapshot = state.dashboard.read().await;
                tracing::info!(
                    pair_count = pairs.len(),
                    refreshed_v2,
                    refreshed_v3,
                    refreshed_v4,
                    cached_v2 = snapshot.pools.len(),
                    cached_v3 = snapshot.v3_pools.len(),
                    cached_v4 = snapshot.v4_pools.len(),
                    "proactive market scan completed"
                );
            }
            Err(error) => tracing::warn!(
                error = %error,
                "could not connect for proactive market discovery"
            ),
        }

        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    }
}

/// Read-only multi-market evaluator. It only sizes markets with verified V2 token decimals,
/// fresh reserves, and at least two fresh V3 pools. All sizes are raw units derived from decimals.
async fn multi_market_arbitrage_diagnostics(
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    const MAX_MARKETS: usize = 8;
    const MAX_POOL_AGE_SECS: u64 = MAX_POOL_RESERVE_AGE_SECS;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let snapshot = state.dashboard.read().await;
    let mut markets = std::collections::BTreeMap::<(String, String), (String, String, u8)>::new();
    let mut skipped = Vec::<serde_json::Value>::new();

    // First seed markets from fresh V2 pools with verified token decimals.
    for pool in &snapshot.pools {
        if now.saturating_sub(pool.observed_at_unix_secs) > MAX_POOL_AGE_SECS {
            continue;
        }
        let (Some(d0), Some(d1)) = (pool.token0_decimals, pool.token1_decimals) else {
            skipped.push(serde_json::json!({
                "token_in": pool.token_in, "token_out": pool.token_out,
                "reason": "verified token decimals unavailable from V2 metadata"
            }));
            continue;
        };
        if d0 > 18 || d1 > 18 {
            skipped.push(serde_json::json!({
                "token_in": pool.token_in, "token_out": pool.token_out,
                "reason": "token decimals exceed supported safe sizing range (0..=18)"
            }));
            continue;
        }
        let token_in = pool.token_in.trim();
        let token_out = pool.token_out.trim();
        if token_in.eq_ignore_ascii_case(token_out)
            || token_in.len() != 42
            || token_out.len() != 42
            || !token_in.starts_with("0x")
            || !token_out.starts_with("0x")
        {
            skipped.push(serde_json::json!({
                "token_in": token_in, "token_out": token_out,
                "reason": "invalid or identical V2 swap token addresses"
            }));
            continue;
        }
        let decimals_in = if token_in.eq_ignore_ascii_case(&pool.token0) {
            d0
        } else {
            d1
        };
        let key = {
            let a = token_in.to_ascii_lowercase();
            let b = token_out.to_ascii_lowercase();
            if a <= b {
                (a, b)
            } else {
                (b, a)
            }
        };
        markets
            .entry(key)
            .or_insert((token_in.to_owned(), token_out.to_owned(), decimals_in));
    }

    // Also discover V3-only markets. The previous evaluator seeded its market
    // list exclusively from V2 snapshots, which silently excluded every pair
    // that had two fresh V3 pools but no V2 pool, despite the quote engine
    // already supporting V3-to-V3 round trips.
    let mut v3_pairs = std::collections::BTreeMap::<
        (String, String),
        (String, String, std::collections::BTreeSet<String>),
    >::new();
    for pool in &snapshot.v3_pools {
        if now.saturating_sub(pool.observed_at_unix_secs) > MAX_POOL_AGE_SECS
            || !pool.liquidity.parse::<u128>().is_ok_and(|value| value > 0)
        {
            continue;
        }
        let token0 = pool.token0.trim();
        let token1 = pool.token1.trim();
        if token0.len() != 42
            || token1.len() != 42
            || !token0.starts_with("0x")
            || !token1.starts_with("0x")
            || token0.eq_ignore_ascii_case(token1)
        {
            continue;
        }
        let a = token0.to_ascii_lowercase();
        let b = token1.to_ascii_lowercase();
        let key = if a <= b { (a, b) } else { (b, a) };
        let entry = v3_pairs.entry(key).or_insert_with(|| {
            (
                if token0.to_ascii_lowercase() <= token1.to_ascii_lowercase() {
                    token0.to_owned()
                } else {
                    token1.to_owned()
                },
                if token0.to_ascii_lowercase() <= token1.to_ascii_lowercase() {
                    token1.to_owned()
                } else {
                    token0.to_owned()
                },
                std::collections::BTreeSet::new(),
            )
        });
        entry.2.insert(pool.pool_address.to_ascii_lowercase());
    }

    let v3_only_candidates = v3_pairs
        .into_iter()
        .filter(|(key, (_, _, pool_addresses))| {
            pool_addresses.len() >= 2 && !markets.contains_key(key)
        })
        .collect::<Vec<_>>();
    drop(snapshot);

    // V3 snapshots do not persist ERC-20 decimals. Fetch them directly from
    // token contracts with read-only eth_call before sizing any V3-only pair.
    if !v3_only_candidates.is_empty() {
        if let Ok(endpoint) = crate::network::websocket_url_env() {
            if let Ok((mut socket, _)) = connect_async(&endpoint).await {
                for (index, (key, (token_a, token_b, _))) in v3_only_candidates.iter().enumerate() {
                    let decimals_a = rpc_eth_call(
                        &mut socket,
                        15000 + index as u64 * 2,
                        token_a,
                        &encode_decimals(),
                    )
                    .await
                    .ok()
                    .and_then(|raw| decode_decimals(&raw));
                    let decimals_b = rpc_eth_call(
                        &mut socket,
                        15001 + index as u64 * 2,
                        token_b,
                        &encode_decimals(),
                    )
                    .await
                    .ok()
                    .and_then(|raw| decode_decimals(&raw));
                    let (Some(decimals_a), Some(decimals_b)) = (decimals_a, decimals_b) else {
                        skipped.push(serde_json::json!({
                            "token_in": token_a, "token_out": token_b,
                            "reason": "V3-only pair skipped because on-chain ERC-20 decimals could not be verified"
                        }));
                        continue;
                    };
                    if decimals_a > 18 || decimals_b > 18 {
                        skipped.push(serde_json::json!({
                            "token_in": token_a, "token_out": token_b,
                            "reason": "V3-only pair skipped because token decimals exceed supported safe sizing range (0..=18)"
                        }));
                        continue;
                    }
                    markets.entry(key.clone()).or_insert((
                        token_a.clone(),
                        token_b.clone(),
                        decimals_a,
                    ));
                }
            } else {
                for (_, (token_a, token_b, _)) in &v3_only_candidates {
                    skipped.push(serde_json::json!({
                        "token_in": token_a, "token_out": token_b,
                        "reason": "V3-only pair skipped because the configured RPC WebSocket is unavailable for decimals verification"
                    }));
                }
            }
        } else {
            for (_, (token_a, token_b, _)) in &v3_only_candidates {
                skipped.push(serde_json::json!({
                    "token_in": token_a, "token_out": token_b,
                    "reason": "V3-only pair skipped because no RPC WebSocket is configured for decimals verification"
                }));
            }
        }
    }

    let mut evaluated = Vec::new();
    for ((a, b), (token_in, token_out, decimals)) in markets.into_iter().take(MAX_MARKETS) {
        let key = (a, b);
        let v3_count = {
            let snap = state.dashboard.read().await;
            snap.v3_pools
                .iter()
                .filter(|p| {
                    let x = p.token0.to_ascii_lowercase();
                    let y = p.token1.to_ascii_lowercase();
                    let pair = if x <= y { (x, y) } else { (y, x) };
                    pair == key
                        && now.saturating_sub(p.observed_at_unix_secs) <= MAX_POOL_AGE_SECS
                        && p.liquidity.parse::<u128>().is_ok_and(|v| v > 0)
                })
                .map(|p| p.pool_address.to_ascii_lowercase())
                .collect::<std::collections::BTreeSet<_>>()
                .len()
        };
        // A V2 + one V3 pool is sufficient for cross-venue cycles.
        // Two V3 pools are only required for V3-to-V3 comparisons.
        if v3_count == 0 {
            skipped.push(serde_json::json!({
                "token_in": token_in, "token_out": token_out,
                "reason": "no fresh non-zero-liquidity V3 pool; no cross-venue round trip"
            }));
            continue;
        }
        let unit = 10u128.checked_pow(decimals as u32).ok_or((
            StatusCode::BAD_REQUEST,
            "token unit overflow during sizing".to_owned(),
        ))?;
        let mut sizes = Vec::new();
        for divisor in [1000u128, 100u128, 10u128] {
            let Some(amount) = unit.checked_div(divisor) else {
                continue;
            };
            if amount == 0 {
                continue;
            }
            let req = CrossProtocolCompareRequest {
                token_in: token_in.clone(),
                token_out: token_out.clone(),
                amount_in: amount.to_string(),
                v2_fee_bps: 30,
            };
            match simulate_cross_venue_arbitrage(State(state.clone()), Json(req)).await {
                Ok(Json(result)) => {
                    sizes.push(serde_json::to_value(result).unwrap_or(serde_json::Value::Null))
                }
                Err((status, reason)) => sizes.push(serde_json::json!({
                    "amount_in": amount.to_string(),
                    "status": status.as_u16(),
                    "error": reason
                })),
            }
        }
        evaluated.push(serde_json::json!({
            "token_in": token_in,
            "token_out": token_out,
            "verified_token_in_decimals": decimals,
            "fresh_v3_pool_count": v3_count,
            "size_ladder": ["0.001", "0.01", "0.1"],
            "evaluations": sizes
        }));
    }
    Ok(Json(serde_json::json!({
        "network": "Sepolia",
        "read_only": true,
        "evaluated_market_count": evaluated.len(),
        "max_markets_per_request": MAX_MARKETS,
        "v3_only_candidate_count": v3_only_candidates.len(),
        "markets": evaluated,
        "skipped_markets": skipped,
        "limitations": "Input sizes are 0.001, 0.01 and 0.1 whole units of token_in, derived from verified V2 token decimals. Markets without verified decimals, fresh reserves, or at least one fresh V3 pool are skipped. Quote gas is not executor gas; profitability after gas remains unknown until the read-only executor eth_estimateGas dry-run is performed. No transaction is signed or sent."
    })))
}

/// Read-only Sepolia cross-venue WETH/USDC cycle simulation for diagnostics.
async fn arbitrage_diagnostics(
    State(state): State<AppState>,
) -> Result<Json<CrossVenueArbitrageSimulation>, (StatusCode, String)> {
    let request = CrossProtocolCompareRequest {
        token_in: "0xfff9976782d46cc05630d1f6ebab18b2324d6b14".to_owned(),
        token_out: "0x1c7d4b196cb0c7b01d743fbc6116a902379c7238".to_owned(),
        amount_in: "1000000000000000".to_owned(),
        v2_fee_bps: 30,
    };
    simulate_cross_venue_arbitrage(State(state), Json(request)).await
}

async fn simulate_cross_venue_arbitrage(
    State(state): State<AppState>,
    Json(request): Json<CrossProtocolCompareRequest>,
) -> Result<Json<CrossVenueArbitrageSimulation>, (StatusCode, String)> {
    let amount_in = request.amount_in.parse::<u128>().map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            "amount_in must be a positive integer string".to_owned(),
        )
    })?;
    if amount_in == 0 || request.v2_fee_bps >= 10_000 {
        return Err((
            StatusCode::BAD_REQUEST,
            "amount_in must be positive and v2_fee_bps must be below 10000".to_owned(),
        ));
    }
    let forward_path = vec![request.token_in.clone(), request.token_out.clone()];
    let reverse_path = vec![request.token_out.clone(), request.token_in.clone()];
    if encode_quote_exact_input(&forward_path, &[3000], &request.amount_in).is_none() {
        return Err((StatusCode::BAD_REQUEST,
            "token_in and token_out must be valid distinct EVM addresses and amount_in must fit u128".to_owned()));
    }

    // Prefer fresh cached observations. If RPC is available, refresh both factories;
    // discovery is best-effort so an RPC hiccup cannot hide a valid cached market.
    if let Ok(discovery_endpoint) = crate::network::websocket_url_env() {
        if !discovery_endpoint.trim().is_empty() {
            if let Ok((mut discovery_socket, _)) = connect_async(&discovery_endpoint).await {
                let _ = discover_v3_pair_on_demand(
                    &mut discovery_socket,
                    &state,
                    &request.token_in,
                    &request.token_out,
                )
                .await;
                let _ = discover_v2_pair_on_demand(
                    &mut discovery_socket,
                    &state,
                    &request.token_in,
                    &request.token_out,
                )
                .await;
            }
        }
    }

    let snapshot = state.dashboard.read().await;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let v2_pool = snapshot
        .pools
        .iter()
        .filter(|pool| {
            (pool.token_in.eq_ignore_ascii_case(&request.token_in)
                && pool.token_out.eq_ignore_ascii_case(&request.token_out))
                || (pool.token_in.eq_ignore_ascii_case(&request.token_out)
                    && pool.token_out.eq_ignore_ascii_case(&request.token_in))
        })
        .filter(|pool| now.saturating_sub(pool.observed_at_unix_secs) <= MAX_POOL_RESERVE_AGE_SECS)
        .max_by_key(|pool| pool.observed_at_unix_secs)
        .cloned();

    let v2_quote = if let Some(pool) = &v2_pool {
        let reserve0 = pool.reserve0.parse::<u128>().map_err(|_| {
            (
                StatusCode::BAD_GATEWAY,
                "Stored V2 reserve0 is invalid".to_owned(),
            )
        })?;
        let reserve1 = pool.reserve1.parse::<u128>().map_err(|_| {
            (
                StatusCode::BAD_GATEWAY,
                "Stored V2 reserve1 is invalid".to_owned(),
            )
        })?;
        let (reserve_in, reserve_out) = if request.token_in.eq_ignore_ascii_case(&pool.token0) {
            (reserve0, reserve1)
        } else if request.token_out.eq_ignore_ascii_case(&pool.token0) {
            (reserve1, reserve0)
        } else {
            return Err((
                StatusCode::BAD_GATEWAY,
                "Stored V2 pool token orientation is inconsistent".to_owned(),
            ));
        };
        Some((reserve_in, reserve_out))
    } else {
        None
    };

    let mut v3_pools: Vec<V3PoolSnapshot> = snapshot
        .v3_pools
        .iter()
        .filter(|pool| {
            ((pool.token0.eq_ignore_ascii_case(&request.token_in)
                && pool.token1.eq_ignore_ascii_case(&request.token_out))
                || (pool.token1.eq_ignore_ascii_case(&request.token_in)
                    && pool.token0.eq_ignore_ascii_case(&request.token_out)))
                && now.saturating_sub(pool.observed_at_unix_secs) <= MAX_POOL_RESERVE_AGE_SECS
                && pool
                    .liquidity
                    .parse::<u128>()
                    .is_ok_and(|liquidity| liquidity > 0)
        })
        .cloned()
        .collect();
    v3_pools.sort_by_key(|pool| std::cmp::Reverse(pool.observed_at_unix_secs));
    let mut seen_addresses = std::collections::BTreeSet::new();
    v3_pools.retain(|pool| seen_addresses.insert(pool.pool_address.to_ascii_lowercase()));
    v3_pools.truncate(8);
    drop(snapshot);

    if v2_quote.is_none() && v3_pools.len() < 2 {
        return Err((StatusCode::NOT_FOUND,
            "Need either a fresh V2 pool plus a V3 pool, or at least two fresh V3 pools for this token pair".to_owned()));
    }
    if v2_quote.is_some() && v3_pools.is_empty() {
        return Err((StatusCode::NOT_FOUND,
            "Fresh V2 pool found, but no fresh non-zero-liquidity V3 pool was discovered for this token pair".to_owned()));
    }

    let endpoint = crate::network::websocket_url_env()
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or((
            StatusCode::SERVICE_UNAVAILABLE,
            "SEPOLIA_WS_URL is not configured (public Sepolia fallback is available)".to_owned(),
        ))?;
    let (mut socket, _) = connect_async(&endpoint).await.map_err(|error| {
        (
            StatusCode::BAD_GATEWAY,
            format!("RPC WebSocket connection failed: {error}"),
        )
    })?;

    let mut cycles = Vec::with_capacity(v3_pools.len() * 2 + v3_pools.len() * v3_pools.len());
    let mut request_id = 4000_u64;

    if let (Some(_pool), Some((_reserve_in, _reserve_out))) = (v2_pool.as_ref(), v2_quote) {
        let v2_forward_out = quote_v2_exact_input_rpc(
            &mut socket,
            request_id,
            &request.token_in,
            &request.token_out,
            amount_in,
        )
        .await
        .map_err(|error| {
            (
                StatusCode::BAD_GATEWAY,
                format!("Exact V2 forward quote failed: {error}"),
            )
        })?;
        request_id += 1;
        for pool in &v3_pools {
            match quote_v3_exact_input_rpc(
                &mut socket,
                request_id,
                &reverse_path,
                pool.fee_tier,
                v2_forward_out,
            )
            .await
            {
                Ok((returned, gas_estimate)) => cycles.push(CrossVenueCycle {
                    route: "uniswap_v2_then_uniswap_v3",
                    v3_pool_address: pool.pool_address.clone(),
                    v3_fee_tier: pool.fee_tier,
                    first_leg_amount_out: Some(v2_forward_out.to_string()),
                    amount_returned: Some(returned.to_string()),
                    gross_profit: Some(signed_profit(returned, amount_in)),
                    profitable_before_gas: Some(returned > amount_in),
                    v3_gas_estimate: Some(gas_estimate.to_string()),
                    estimated_gas_units: None,
                    gas_cost_eth_wei: None,
                    gas_cost_start_token: None,
                    net_profit_start_token: None,
                    profitable_after_gas: None,
                    gas_conversion_error: None,
                    error: None,
                }),
                Err(error) => cycles.push(CrossVenueCycle {
                    route: "uniswap_v2_then_uniswap_v3",
                    v3_pool_address: pool.pool_address.clone(),
                    v3_fee_tier: pool.fee_tier,
                    first_leg_amount_out: Some(v2_forward_out.to_string()),
                    amount_returned: None,
                    gross_profit: None,
                    profitable_before_gas: None,
                    v3_gas_estimate: None,
                    estimated_gas_units: None,
                    gas_cost_eth_wei: None,
                    gas_cost_start_token: None,
                    net_profit_start_token: None,
                    profitable_after_gas: None,
                    gas_conversion_error: None,
                    error: Some(error),
                }),
            }
            request_id += 1;

            match quote_v3_exact_input_rpc(
                &mut socket,
                request_id,
                &forward_path,
                pool.fee_tier,
                amount_in,
            )
            .await
            {
                Ok((v3_forward_out, gas_estimate)) => {
                    let reverse_out = quote_v2_exact_input_rpc(
                        &mut socket,
                        request_id,
                        &request.token_out,
                        &request.token_in,
                        v3_forward_out,
                    )
                    .await
                    .ok();
                    request_id += 1;
                    cycles.push(match reverse_out {
                        Some(returned) => CrossVenueCycle {
                            route: "uniswap_v3_then_uniswap_v2",
                            v3_pool_address: pool.pool_address.clone(),
                            v3_fee_tier: pool.fee_tier,
                            first_leg_amount_out: Some(v3_forward_out.to_string()),
                            amount_returned: Some(returned.to_string()),
                            gross_profit: Some(signed_profit(returned, amount_in)),
                            profitable_before_gas: Some(returned > amount_in),
                            v3_gas_estimate: Some(gas_estimate.to_string()),
                            estimated_gas_units: None,
                            gas_cost_eth_wei: None,
                            gas_cost_start_token: None,
                            net_profit_start_token: None,
                            profitable_after_gas: None,
                            gas_conversion_error: None,
                            error: None,
                        },
                        None => CrossVenueCycle {
                            route: "uniswap_v3_then_uniswap_v2",
                            v3_pool_address: pool.pool_address.clone(),
                            v3_fee_tier: pool.fee_tier,
                            first_leg_amount_out: Some(v3_forward_out.to_string()),
                            amount_returned: None,
                            gross_profit: None,
                            profitable_before_gas: None,
                            v3_gas_estimate: Some(gas_estimate.to_string()),
                            estimated_gas_units: None,
                            gas_cost_eth_wei: None,
                            gas_cost_start_token: None,
                            net_profit_start_token: None,
                            profitable_after_gas: None,
                            gas_conversion_error: None,
                            error: Some(
                                "V2 reverse quote failed or arithmetic overflowed".to_owned(),
                            ),
                        },
                    });
                }
                Err(error) => cycles.push(CrossVenueCycle {
                    route: "uniswap_v3_then_uniswap_v2",
                    v3_pool_address: pool.pool_address.clone(),
                    v3_fee_tier: pool.fee_tier,
                    first_leg_amount_out: None,
                    amount_returned: None,
                    gross_profit: None,
                    profitable_before_gas: None,
                    v3_gas_estimate: None,
                    estimated_gas_units: None,
                    gas_cost_eth_wei: None,
                    gas_cost_start_token: None,
                    net_profit_start_token: None,
                    profitable_after_gas: None,
                    gas_conversion_error: None,
                    error: Some(error),
                }),
            }
            request_id += 1;
        }
    }

    for i in 0..v3_pools.len() {
        for j in (i + 1)..v3_pools.len() {
            let first = &v3_pools[i];
            let second = &v3_pools[j];
            for (forward_pool, reverse_pool, route_name) in [
                (first, second, "uniswap_v3_pool_a_then_v3_pool_b"),
                (second, first, "uniswap_v3_pool_b_then_v3_pool_a"),
            ] {
                let forward = quote_v3_exact_input_rpc(
                    &mut socket,
                    request_id,
                    &forward_path,
                    forward_pool.fee_tier,
                    amount_in,
                )
                .await;
                request_id += 1;
                match forward {
                    Ok((intermediate, gas_forward)) => {
                        let reverse = quote_v3_exact_input_rpc(
                            &mut socket,
                            request_id,
                            &reverse_path,
                            reverse_pool.fee_tier,
                            intermediate,
                        )
                        .await;
                        request_id += 1;
                        match reverse {
                            Ok((returned, gas_reverse)) => {
                                let total_gas = gas_forward.checked_add(gas_reverse);
                                cycles.push(CrossVenueCycle {
                                    route: route_name,
                                    v3_pool_address: format!(
                                        "{} → {}",
                                        forward_pool.pool_address, reverse_pool.pool_address
                                    ),
                                    v3_fee_tier: forward_pool.fee_tier,
                                    first_leg_amount_out: Some(intermediate.to_string()),
                                    amount_returned: Some(returned.to_string()),
                                    gross_profit: Some(signed_profit(returned, amount_in)),
                                    profitable_before_gas: Some(returned > amount_in),
                                    v3_gas_estimate: total_gas.map(|value| value.to_string()),
                                    estimated_gas_units: None,
                                    gas_cost_eth_wei: None,
                                    gas_cost_start_token: None,
                                    net_profit_start_token: None,
                                    profitable_after_gas: None,
                                    gas_conversion_error: if total_gas.is_none() {
                                        Some("Combined V3 gas estimate overflow".to_owned())
                                    } else {
                                        None
                                    },
                                    error: None,
                                });
                            }
                            Err(error) => cycles.push(CrossVenueCycle {
                                route: route_name,
                                v3_pool_address: format!(
                                    "{} → {}",
                                    forward_pool.pool_address, reverse_pool.pool_address
                                ),
                                v3_fee_tier: forward_pool.fee_tier,
                                first_leg_amount_out: Some(intermediate.to_string()),
                                amount_returned: None,
                                gross_profit: None,
                                profitable_before_gas: None,
                                v3_gas_estimate: Some(gas_forward.to_string()),
                                estimated_gas_units: None,
                                gas_cost_eth_wei: None,
                                gas_cost_start_token: None,
                                net_profit_start_token: None,
                                profitable_after_gas: None,
                                gas_conversion_error: None,
                                error: Some(format!("Reverse V3 quote failed: {error}")),
                            }),
                        }
                    }
                    Err(error) => cycles.push(CrossVenueCycle {
                        route: route_name,
                        v3_pool_address: format!(
                            "{} → {}",
                            forward_pool.pool_address, reverse_pool.pool_address
                        ),
                        v3_fee_tier: forward_pool.fee_tier,
                        first_leg_amount_out: None,
                        amount_returned: None,
                        gross_profit: None,
                        profitable_before_gas: None,
                        v3_gas_estimate: None,
                        estimated_gas_units: None,
                        gas_cost_eth_wei: None,
                        gas_cost_start_token: None,
                        net_profit_start_token: None,
                        profitable_after_gas: None,
                        gas_conversion_error: None,
                        error: Some(error),
                    }),
                }
            }
        }
    }

    const GAS_PRICE_FLOOR_WEI: u128 = 1_000_000_000;
    let rpc_gas_price = rpc_gas_price(&mut socket, 9000).await.ok();
    // Preserve raw/effective fee diagnostics, but do not derive transaction
    // profitability from QuoterV2 gas. That is quote-call gas, not executor gas.
    let gas_price = rpc_gas_price.map(|price| price.max(GAS_PRICE_FLOOR_WEI));
    let gas_price_floor_applied = rpc_gas_price.map(|price| price < GAS_PRICE_FLOOR_WEI);
    for cycle in cycles.iter_mut() {
        cycle.estimated_gas_units = None;
        cycle.gas_cost_eth_wei = None;
        cycle.gas_cost_start_token = None;
        cycle.net_profit_start_token = None;
        cycle.profitable_after_gas = None;
        cycle.gas_conversion_error = Some(
            "Not calculated: QuoterV2 gas is not full executor transaction gas. Use the read-only executor dry-run for an exact route simulation."
                .to_owned(),
        );
    }

    let best_gross_return_index = cycles
        .iter()
        .enumerate()
        .filter_map(|(index, cycle)| {
            cycle
                .amount_returned
                .as_ref()?
                .parse::<u128>()
                .ok()
                .map(|amount| (index, amount))
        })
        .max_by_key(|(_, amount)| *amount)
        .map(|(index, _)| index);

    Ok(Json(CrossVenueArbitrageSimulation {
        token_in: request.token_in,
        token_out: request.token_out,
        amount_in: request.amount_in,
        v2_pool_address: v2_pool.as_ref().map(|pool| pool.pair_address.clone()),
        v2_fee_bps_assumption: request.v2_fee_bps,
        v2_quote_method: "Uniswap V2 Router02 getAmountsOut eth_call (exact router quote)",
        v2_reserve_age_secs: v2_pool.as_ref().map(|pool| now.saturating_sub(pool.observed_at_unix_secs)),
        cycles,
        best_gross_return_index,
        gas_price_wei: gas_price.map(|price| price.to_string()),
        rpc_gas_price_wei: rpc_gas_price.map(|price| price.to_string()),
        gas_price_floor_applied,
        gas_margin_bps: 2000,
        gas_model: "quote_only: QuoterV2 gas is informational and is not used to calculate transaction gas cost or after-gas profitability; use executor eth_estimateGas dry-run",
        model: "two_leg_v2_v3_and_v3_v3_round_trip_quote_screen",
        limitations: "Read-only spot quotes use Uniswap V3 QuoterV2 and exact Uniswap V2 Router02 getAmountsOut eth_call results. V2 reserve snapshots are used only to identify and age-check the pair; the V2 quote itself is obtained from the router. The legacy v2_fee_bps_assumption response field is retained for compatibility and does not affect this exact router quote. QuoterV2 gas is reported only as quote-call diagnostic data and is deliberately NOT converted into transaction gas cost or after-gas profitability. Full executor transaction gas must be measured by the read-only executor eth_estimateGas dry-run. The 1 gwei floor is retained only as a fee diagnostic guardrail, not a live fee oracle or a claim about Sepolia/mainnet pricing. V2 reserve age is reported; V3 quotes are fetched at evaluation time. Excludes block-ordering changes, token taxes, MEV competition, and execution risk. No transaction is signed or sent.",
    }))
}

const MAX_POOL_RESERVE_AGE_SECS: u64 = 120;

async fn quote_from_pool(
    State(state): State<AppState>,
    Json(request): Json<PoolQuoteRequest>,
) -> Result<Json<PoolQuoteResponse>, (StatusCode, String)> {
    let amount_in = request.amount_in.parse::<u128>().map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            "amount_in must be a non-negative integer string".to_owned(),
        )
    })?;
    let snapshot = state.dashboard.read().await;
    let pool = snapshot
        .pools
        .iter()
        .find(|pool| {
            (pool.token_in.eq_ignore_ascii_case(&request.token_in)
                && pool.token_out.eq_ignore_ascii_case(&request.token_out))
                || (pool.token_in.eq_ignore_ascii_case(&request.token_out)
                    && pool.token_out.eq_ignore_ascii_case(&request.token_in))
        })
        .ok_or((
            StatusCode::NOT_FOUND,
            "No discovered Uniswap V2 pool for this token pair".to_owned(),
        ))?;

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let reserve_age = now.saturating_sub(pool.observed_at_unix_secs);
    if reserve_age > MAX_POOL_RESERVE_AGE_SECS {
        return Err((
            StatusCode::CONFLICT,
            format!(
                "Stored pool reserves are stale ({reserve_age}s old); wait for a fresh pool update"
            ),
        ));
    }

    let reserve0 = pool.reserve0.parse::<u128>().map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            "Stored reserve0 is invalid".to_owned(),
        )
    })?;
    let reserve1 = pool.reserve1.parse::<u128>().map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            "Stored reserve1 is invalid".to_owned(),
        )
    })?;
    let (reserve_in, reserve_out, token_in_decimals, token_out_decimals) =
        if request.token_in.eq_ignore_ascii_case(&pool.token0) {
            (
                reserve0,
                reserve1,
                pool.token0_decimals,
                pool.token1_decimals,
            )
        } else if request.token_out.eq_ignore_ascii_case(&pool.token0) {
            (
                reserve1,
                reserve0,
                pool.token1_decimals,
                pool.token0_decimals,
            )
        } else {
            return Err((
                StatusCode::BAD_REQUEST,
                "Token direction does not match the discovered pair".to_owned(),
            ));
        };
    let amount_out =
        constant_product_amount_out(amount_in, reserve_in, reserve_out, request.fee_bps).ok_or(
            (
                StatusCode::BAD_REQUEST,
                "Invalid quote inputs or arithmetic overflow".to_owned(),
            ),
        )?;
    let amount_in_formatted =
        token_in_decimals.map(|decimals| format_token_units(amount_in, decimals));
    let amount_out_formatted =
        token_out_decimals.map(|decimals| format_token_units(amount_out, decimals));

    Ok(Json(PoolQuoteResponse {
        amount_out: amount_out.to_string(),
        fee_bps: request.fee_bps,
        model: "constant_product_v2_live_reserves_estimate",
        pair_address: pool.pair_address.clone(),
        reserve_timestamp: pool.reserve_timestamp,
        token_in_decimals,
        token_out_decimals,
        amount_in_formatted,
        amount_out_formatted,
    }))
}

async fn status(State(state): State<AppState>) -> Json<DashboardSnapshot> {
    Json(state.dashboard.read().await.clone())
}

async fn transactions(State(state): State<AppState>) -> Json<Vec<ObservedTransaction>> {
    Json(state.dashboard.read().await.latest_transactions.clone())
}

async fn opportunities(State(state): State<AppState>) -> Json<Vec<OpportunityCandidate>> {
    Json(state.dashboard.read().await.opportunity_candidates.clone())
}

async fn pools(State(state): State<AppState>) -> Json<Vec<PoolSnapshot>> {
    Json(state.dashboard.read().await.pools.clone())
}

async fn v3_pools(State(state): State<AppState>) -> Json<Vec<V3PoolSnapshot>> {
    Json(state.dashboard.read().await.v3_pools.clone())
}

async fn v4_pools(State(state): State<AppState>) -> Json<Vec<V4PoolSnapshot>> {
    Json(state.dashboard.read().await.v4_pools.clone())
}

#[derive(Deserialize)]
struct V4QuoteRequest {
    token_in: String,
    token_out: String,
    fee: u32,
    amount_in: String,
}

async fn quote_v4_single(
    socket: &mut WebSocketStream<impl AsyncRead + AsyncWrite + Unpin>,
    token_in: &str,
    token_out: &str,
    fee: u32,
    amount_in: &str,
    request_id: u64,
) -> Result<serde_json::Value, String> {
    let amount = amount_in
        .parse::<u128>()
        .map_err(|_| "amount_in must be a positive u128 integer string".to_owned())?;
    if amount == 0 {
        return Err("amount_in must be greater than zero".to_owned());
    }
    let key = standard_pool_key(token_in, token_out, fee)
        .ok_or_else(|| "Invalid token pair or unsupported standard V4 fee tier".to_owned())?;
    let id = v4_pool_id(&key).ok_or_else(|| "Could not derive V4 PoolId".to_owned())?;
    let slot0_raw = rpc_eth_call(
        socket,
        request_id,
        UNISWAP_V4_STATE_VIEW,
        &encode_v4_get_slot0(&id).ok_or_else(|| "Invalid V4 PoolId".to_owned())?,
    )
    .await?;
    let liquidity_raw = rpc_eth_call(
        socket,
        request_id + 1,
        UNISWAP_V4_STATE_VIEW,
        &encode_v4_get_liquidity(&id).ok_or_else(|| "Invalid V4 PoolId".to_owned())?,
    )
    .await?;
    let (sqrt_price_x96, tick, protocol_fee, lp_fee) = decode_v4_slot0(&slot0_raw)
        .ok_or_else(|| "StateView returned malformed V4 slot0 data".to_owned())?;
    let liquidity = decode_v4_liquidity(&liquidity_raw)
        .ok_or_else(|| "StateView returned malformed V4 liquidity data".to_owned())?;
    if sqrt_price_x96
        .trim_start_matches("0x")
        .bytes()
        .all(|b| b == b'0')
        || liquidity == "0"
    {
        return Err(
            "No initialized, active-liquidity V4 pool exists for this standard hookless PoolKey"
                .to_owned(),
        );
    }
    let zero_for_one = key.currency0.eq_ignore_ascii_case(
        &token_in
            .strip_prefix("0x")
            .unwrap_or(token_in)
            .to_ascii_lowercase(),
    );
    let calldata = encode_v4_quote_exact_input_single(&key, zero_for_one, amount)
        .ok_or_else(|| "Could not encode V4 exact-input quote".to_owned())?;
    let quote_raw = rpc_eth_call(socket, request_id + 2, UNISWAP_V4_QUOTER, &calldata).await?;
    let (amount_out, gas_estimate) = decode_v4_quote(&quote_raw)
        .ok_or_else(|| "V4 Quoter returned malformed quote data".to_owned())?;
    Ok(serde_json::json!({
        "pool_id": id,
        "currency0": key.currency0,
        "currency1": key.currency1,
        "fee": fee,
        "tick_spacing": key.tick_spacing,
        "hooks": key.hooks,
        "sqrt_price_x96": sqrt_price_x96,
        "tick": tick,
        "protocol_fee": protocol_fee,
        "lp_fee": lp_fee,
        "liquidity": liquidity,
        "amount_in": amount_in,
        "amount_out": amount_out,
        "gas_estimate": gas_estimate,
        "quoter": UNISWAP_V4_QUOTER,
        "execution": "read_only_eth_call_no_signing_no_submission"
    }))
}

async fn quote_v4(
    Json(request): Json<V4QuoteRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let endpoint = crate::network::websocket_url_env()
        .map_err(|error| (StatusCode::SERVICE_UNAVAILABLE, error.to_string()))?;
    let (mut socket, _) = connect_async(&endpoint).await.map_err(|error| {
        (
            StatusCode::BAD_GATEWAY,
            format!("RPC WebSocket connection failed: {error}"),
        )
    })?;
    quote_v4_single(
        &mut socket,
        &request.token_in,
        &request.token_out,
        request.fee,
        &request.amount_in,
        17000,
    )
    .await
    .map(Json)
    .map_err(|error| (StatusCode::UNPROCESSABLE_ENTITY, error))
}

#[derive(Serialize)]
struct V4CrossVenueCandidate {
    route: &'static str,
    first_pool: String,
    second_pool: String,
    first_fee: u32,
    second_fee: u32,
    intermediate_amount_out: Option<String>,
    final_amount_out: Option<String>,
    gross_profit_start_token: Option<String>,
    profitable_before_gas: Option<bool>,
    quote_gas_estimate_sum: Option<String>,
    error: Option<String>,
}

/// Read-only two-hop V3/V4 evaluator. Quoter gas is reported only as a
/// diagnostic; it is deliberately not treated as executor transaction gas.
async fn evaluate_v4_cross_venue(
    State(state): State<AppState>,
    Json(request): Json<CrossProtocolCompareRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let amount_in = request.amount_in.parse::<u128>().map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            "amount_in must be a positive u128 integer string".to_owned(),
        )
    })?;
    if amount_in == 0 {
        return Err((
            StatusCode::BAD_REQUEST,
            "amount_in must be positive".to_owned(),
        ));
    }
    let forward_path = vec![request.token_in.clone(), request.token_out.clone()];
    let reverse_path = vec![request.token_out.clone(), request.token_in.clone()];
    if encode_quote_exact_input(&forward_path, &[3000], &request.amount_in).is_none() {
        return Err((
            StatusCode::BAD_REQUEST,
            "token_in and token_out must be distinct valid EVM addresses".to_owned(),
        ));
    }

    let snapshot = state.dashboard.read().await;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let mut v3: Vec<V3PoolSnapshot> = snapshot
        .v3_pools
        .iter()
        .filter(|pool| {
            ((pool.token0.eq_ignore_ascii_case(&request.token_in)
                && pool.token1.eq_ignore_ascii_case(&request.token_out))
                || (pool.token1.eq_ignore_ascii_case(&request.token_in)
                    && pool.token0.eq_ignore_ascii_case(&request.token_out)))
                && now.saturating_sub(pool.observed_at_unix_secs) <= MAX_POOL_RESERVE_AGE_SECS
                && pool.liquidity.parse::<u128>().is_ok_and(|value| value > 0)
        })
        .cloned()
        .collect();
    v3.sort_by_key(|pool| std::cmp::Reverse(pool.observed_at_unix_secs));
    let mut seen_v3 = std::collections::BTreeSet::new();
    v3.retain(|pool| seen_v3.insert(pool.pool_address.to_ascii_lowercase()));
    v3.truncate(8);

    let mut v4: Vec<V4PoolSnapshot> = snapshot
        .v4_pools
        .iter()
        .filter(|pool| {
            ((pool.token0.eq_ignore_ascii_case(&request.token_in)
                && pool.token1.eq_ignore_ascii_case(&request.token_out))
                || (pool.token1.eq_ignore_ascii_case(&request.token_in)
                    && pool.token0.eq_ignore_ascii_case(&request.token_out)))
                && now.saturating_sub(pool.observed_at_unix_secs) <= MAX_POOL_RESERVE_AGE_SECS
                && pool.liquidity.parse::<u128>().is_ok_and(|value| value > 0)
                && pool
                    .sqrt_price_x96
                    .trim_start_matches("0x")
                    .bytes()
                    .any(|b| b != b'0')
                && pool
                    .hooks
                    .eq_ignore_ascii_case("0x0000000000000000000000000000000000000000")
        })
        .cloned()
        .collect();
    v4.sort_by_key(|pool| std::cmp::Reverse(pool.observed_at_unix_secs));
    let mut seen_v4 = std::collections::BTreeSet::new();
    v4.retain(|pool| seen_v4.insert(pool.pool_id.to_ascii_lowercase()));
    v4.truncate(8);
    drop(snapshot);

    if v3.is_empty() || v4.is_empty() {
        return Ok(Json(serde_json::json!({
            "token_in": request.token_in,
            "token_out": request.token_out,
            "amount_in": request.amount_in,
            "v3_pool_count": v3.len(),
            "v4_pool_count": v4.len(),
            "candidates": [],
            "status": "insufficient_verified_cross_protocol_pools",
            "execution": "read_only_eth_call_no_signing_no_submission"
        })));
    }

    let endpoint = crate::network::websocket_url_env()
        .map_err(|error| (StatusCode::SERVICE_UNAVAILABLE, error.to_string()))?;
    let (mut socket, _) = connect_async(&endpoint).await.map_err(|error| {
        (
            StatusCode::BAD_GATEWAY,
            format!("RPC WebSocket connection failed: {error}"),
        )
    })?;
    let mut candidates = Vec::new();
    let mut request_id = 25000_u64;

    // Evaluate both directions for every V3/V4 pool combination.
    for v3_pool in &v3 {
        for v4_pool in &v4 {
            for v3_first in [true, false] {
                let (route, first_pool, second_pool, first_fee, second_fee) = if v3_first {
                    (
                        "uniswap_v3_then_uniswap_v4",
                        v3_pool.pool_address.clone(),
                        v4_pool.pool_id.clone(),
                        v3_pool.fee_tier,
                        v4_pool.fee,
                    )
                } else {
                    (
                        "uniswap_v4_then_uniswap_v3",
                        v4_pool.pool_id.clone(),
                        v3_pool.pool_address.clone(),
                        v4_pool.fee,
                        v3_pool.fee_tier,
                    )
                };
                let first = if v3_first {
                    quote_v3_exact_input_rpc(
                        &mut socket,
                        request_id,
                        &forward_path,
                        v3_pool.fee_tier,
                        amount_in,
                    )
                    .await
                    .map(|(out, gas)| (out, gas))
                } else {
                    quote_v4_single(
                        &mut socket,
                        &request.token_in,
                        &request.token_out,
                        v4_pool.fee,
                        &request.amount_in,
                        request_id,
                    )
                    .await
                    .and_then(|value| {
                        let out = value
                            .get("amount_out")
                            .and_then(serde_json::Value::as_str)
                            .ok_or_else(|| "V4 first-leg quote omitted amount_out".to_owned())?
                            .parse::<u128>()
                            .map_err(|_| "Invalid V4 first-leg amount_out".to_owned())?;
                        let gas = value
                            .get("gas_estimate")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or("0")
                            .parse::<u128>()
                            .unwrap_or(0);
                        Ok((out, gas))
                    })
                };
                request_id += 3;
                let candidate = match first {
                    Ok((intermediate, gas_first)) => {
                        let second = if v3_first {
                            quote_v4_single(
                                &mut socket,
                                &request.token_out,
                                &request.token_in,
                                v4_pool.fee,
                                &intermediate.to_string(),
                                request_id,
                            )
                            .await
                            .and_then(|value| {
                                let out = value
                                    .get("amount_out")
                                    .and_then(serde_json::Value::as_str)
                                    .ok_or_else(|| {
                                        "V4 reverse quote omitted amount_out".to_owned()
                                    })?
                                    .parse::<u128>()
                                    .map_err(|_| "Invalid V4 reverse amount_out".to_owned())?;
                                let gas = value
                                    .get("gas_estimate")
                                    .and_then(serde_json::Value::as_str)
                                    .unwrap_or("0")
                                    .parse::<u128>()
                                    .unwrap_or(0);
                                Ok((out, gas))
                            })
                        } else {
                            quote_v3_exact_input_rpc(
                                &mut socket,
                                request_id,
                                &reverse_path,
                                v3_pool.fee_tier,
                                intermediate,
                            )
                            .await
                        };
                        match second {
                            Ok((returned, gas_second)) => V4CrossVenueCandidate {
                                route,
                                first_pool,
                                second_pool,
                                first_fee,
                                second_fee,
                                intermediate_amount_out: Some(intermediate.to_string()),
                                final_amount_out: Some(returned.to_string()),
                                gross_profit_start_token: Some(signed_profit(returned, amount_in)),
                                profitable_before_gas: Some(returned > amount_in),
                                quote_gas_estimate_sum: gas_first
                                    .checked_add(gas_second)
                                    .map(|value| value.to_string()),
                                error: None,
                            },
                            Err(error) => V4CrossVenueCandidate {
                                route,
                                first_pool,
                                second_pool,
                                first_fee,
                                second_fee,
                                intermediate_amount_out: Some(intermediate.to_string()),
                                final_amount_out: None,
                                gross_profit_start_token: None,
                                profitable_before_gas: None,
                                quote_gas_estimate_sum: Some(gas_first.to_string()),
                                error: Some(format!("Second-leg quote failed: {error}")),
                            },
                        }
                    }
                    Err(error) => V4CrossVenueCandidate {
                        route,
                        first_pool,
                        second_pool,
                        first_fee,
                        second_fee,
                        intermediate_amount_out: None,
                        final_amount_out: None,
                        gross_profit_start_token: None,
                        profitable_before_gas: None,
                        quote_gas_estimate_sum: None,
                        error: Some(error),
                    },
                };
                candidates.push(candidate);
                request_id += 3;
            }
        }
    }

    // Also evaluate V4/V4 cycles, preserving each PoolKey and direction.
    for i in 0..v4.len() {
        for j in (i + 1)..v4.len() {
            for (first, second) in [(&v4[i], &v4[j]), (&v4[j], &v4[i])] {
                let first_out = quote_v4_single(
                    &mut socket,
                    &request.token_in,
                    &request.token_out,
                    first.fee,
                    &request.amount_in,
                    request_id,
                )
                .await;
                request_id += 3;
                let candidate = match first_out {
                    Ok(value) => {
                        let intermediate = value
                            .get("amount_out")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or("0")
                            .parse::<u128>()
                            .unwrap_or(0);
                        let gas_first = value
                            .get("gas_estimate")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or("0")
                            .parse::<u128>()
                            .unwrap_or(0);
                        if intermediate == 0 {
                            V4CrossVenueCandidate {
                                route: "uniswap_v4_then_uniswap_v4",
                                first_pool: first.pool_id.clone(),
                                second_pool: second.pool_id.clone(),
                                first_fee: first.fee,
                                second_fee: second.fee,
                                intermediate_amount_out: None,
                                final_amount_out: None,
                                gross_profit_start_token: None,
                                profitable_before_gas: None,
                                quote_gas_estimate_sum: None,
                                error: Some("Invalid first V4 quote".to_owned()),
                            }
                        } else {
                            match quote_v4_single(
                                &mut socket,
                                &request.token_out,
                                &request.token_in,
                                second.fee,
                                &intermediate.to_string(),
                                request_id,
                            )
                            .await
                            {
                                Ok(value) => {
                                    let returned = value
                                        .get("amount_out")
                                        .and_then(serde_json::Value::as_str)
                                        .unwrap_or("0")
                                        .parse::<u128>()
                                        .unwrap_or(0);
                                    let gas_second = value
                                        .get("gas_estimate")
                                        .and_then(serde_json::Value::as_str)
                                        .unwrap_or("0")
                                        .parse::<u128>()
                                        .unwrap_or(0);
                                    V4CrossVenueCandidate {
                                        route: "uniswap_v4_then_uniswap_v4",
                                        first_pool: first.pool_id.clone(),
                                        second_pool: second.pool_id.clone(),
                                        first_fee: first.fee,
                                        second_fee: second.fee,
                                        intermediate_amount_out: Some(intermediate.to_string()),
                                        final_amount_out: Some(returned.to_string()),
                                        gross_profit_start_token: Some(signed_profit(
                                            returned, amount_in,
                                        )),
                                        profitable_before_gas: Some(returned > amount_in),
                                        quote_gas_estimate_sum: gas_first
                                            .checked_add(gas_second)
                                            .map(|v| v.to_string()),
                                        error: None,
                                    }
                                }
                                Err(error) => V4CrossVenueCandidate {
                                    route: "uniswap_v4_then_uniswap_v4",
                                    first_pool: first.pool_id.clone(),
                                    second_pool: second.pool_id.clone(),
                                    first_fee: first.fee,
                                    second_fee: second.fee,
                                    intermediate_amount_out: Some(intermediate.to_string()),
                                    final_amount_out: None,
                                    gross_profit_start_token: None,
                                    profitable_before_gas: None,
                                    quote_gas_estimate_sum: Some(gas_first.to_string()),
                                    error: Some(format!("Second-leg quote failed: {error}")),
                                },
                            }
                        }
                    }
                    Err(error) => V4CrossVenueCandidate {
                        route: "uniswap_v4_then_uniswap_v4",
                        first_pool: first.pool_id.clone(),
                        second_pool: second.pool_id.clone(),
                        first_fee: first.fee,
                        second_fee: second.fee,
                        intermediate_amount_out: None,
                        final_amount_out: None,
                        gross_profit_start_token: None,
                        profitable_before_gas: None,
                        quote_gas_estimate_sum: None,
                        error: Some(error),
                    },
                };
                candidates.push(candidate);
                request_id += 3;
            }
        }
    }

    let best_gross_candidate_index = candidates
        .iter()
        .enumerate()
        .filter_map(|(index, candidate)| {
            candidate
                .final_amount_out
                .as_ref()
                .and_then(|value| value.parse::<u128>().ok())
                .map(|amount| (index, amount))
        })
        .max_by_key(|(_, amount)| *amount)
        .map(|(index, _)| index);
    Ok(Json(serde_json::json!({
        "token_in": request.token_in,
        "token_out": request.token_out,
        "amount_in": request.amount_in,
        "v3_pool_count": v3.len(),
        "v4_pool_count": v4.len(),
        "candidates": candidates,
        "best_gross_candidate_index": best_gross_candidate_index,
        "profitability_status": "gross_only_no_executor_gas_or_net_profit_claim",
        "quote_gas_note": "Quoter gas estimates are diagnostic only and are not full executor transaction gas.",
        "execution": "read_only_eth_call_no_signing_no_submission"
    })))
}

async fn v4_sepolia_diagnostics() -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    const WETH: &str = "0xfff9976782d46cc05630d1f6ebab18b2324d6b14";
    const USDC: &str = "0x1c7d4b196cb0c7b01d743fbc6116a902379c7238";
    const AMOUNT_IN: &str = "1000000000000000";
    let endpoint = crate::network::websocket_url_env()
        .map_err(|error| (StatusCode::SERVICE_UNAVAILABLE, error.to_string()))?;
    let (mut socket, _) = connect_async(&endpoint).await.map_err(|error| {
        (
            StatusCode::BAD_GATEWAY,
            format!("RPC WebSocket connection failed: {error}"),
        )
    })?;
    let mut results = Vec::new();
    for (index, fee) in [100_u32, 500, 3000, 10000].into_iter().enumerate() {
        match quote_v4_single(
            &mut socket,
            WETH,
            USDC,
            fee,
            AMOUNT_IN,
            17100 + index as u64 * 3,
        )
        .await
        {
            Ok(result) => results.push(result),
            Err(error) => results.push(
                serde_json::json!({"fee": fee, "pool_found_and_quoted": false, "error": error}),
            ),
        }
    }
    Ok(Json(serde_json::json!({
        "chain_id": crate::network::CHAIN_ID,
        "chain_name": crate::network::CHAIN_NAME,
        "token_in": WETH,
        "token_out": USDC,
        "amount_in": AMOUNT_IN,
        "amount_in_human": "0.001 Sepolia WETH",
        "checked_fee_tiers": results,
        "execution": "read_only_eth_call_no_signing_no_submission"
    })))
}

async fn v3_markets(State(state): State<AppState>) -> Json<Vec<V3MarketGroup>> {
    let snapshot = state.dashboard.read().await;
    let mut groups: std::collections::BTreeMap<(String, String), Vec<&V3PoolSnapshot>> =
        std::collections::BTreeMap::new();

    for pool in &snapshot.v3_pools {
        let (token0, token1) =
            if pool.token0.to_ascii_lowercase() <= pool.token1.to_ascii_lowercase() {
                (
                    pool.token0.to_ascii_lowercase(),
                    pool.token1.to_ascii_lowercase(),
                )
            } else {
                (
                    pool.token1.to_ascii_lowercase(),
                    pool.token0.to_ascii_lowercase(),
                )
            };
        groups.entry((token0, token1)).or_default().push(pool);
    }

    let markets = groups
        .into_iter()
        .filter_map(|((token0, token1), pools)| {
            let mut distinct: std::collections::BTreeMap<String, &V3PoolSnapshot> =
                std::collections::BTreeMap::new();
            for pool in pools {
                distinct
                    .entry(pool.pool_address.to_ascii_lowercase())
                    .or_insert(pool);
            }
            if distinct.len() < 2 {
                return None;
            }
            let mut fee_tiers: Vec<u32> = distinct.values().map(|pool| pool.fee_tier).collect();
            fee_tiers.sort_unstable();
            fee_tiers.dedup();
            let pool_addresses: Vec<String> = distinct.keys().cloned().collect();
            let latest_observed_at_unix_secs = distinct
                .values()
                .map(|pool| pool.observed_at_unix_secs)
                .max()
                .unwrap_or_default();
            Some(V3MarketGroup {
                token0,
                token1,
                distinct_pool_count: distinct.len(),
                fee_tiers,
                pool_addresses,
                latest_observed_at_unix_secs,
            })
        })
        .collect();

    Json(markets)
}

async fn cross_venue_markets(State(state): State<AppState>) -> Json<Vec<CrossVenueMarket>> {
    let snapshot = state.dashboard.read().await;
    let mut groups: std::collections::BTreeMap<(String, String), Vec<CrossVenuePool>> =
        std::collections::BTreeMap::new();

    for pool in &snapshot.pools {
        let token0 = pool.token0.to_ascii_lowercase();
        let token1 = if pool.token_in.eq_ignore_ascii_case(&pool.token0) {
            pool.token_out.to_ascii_lowercase()
        } else {
            pool.token_in.to_ascii_lowercase()
        };
        let (token0, token1) = if token0 <= token1 {
            (token0, token1)
        } else {
            (token1, token0)
        };
        groups
            .entry((token0, token1))
            .or_default()
            .push(CrossVenuePool {
                protocol: "uniswap_v2",
                pool_address: pool.pair_address.to_ascii_lowercase(),
                fee_tier: None,
                observed_at_unix_secs: pool.observed_at_unix_secs,
            });
    }

    for pool in &snapshot.v3_pools {
        let token0 = pool.token0.to_ascii_lowercase();
        let token1 = pool.token1.to_ascii_lowercase();
        let (token0, token1) = if token0 <= token1 {
            (token0, token1)
        } else {
            (token1, token0)
        };
        groups
            .entry((token0, token1))
            .or_default()
            .push(CrossVenuePool {
                protocol: "uniswap_v3",
                pool_address: pool.pool_address.to_ascii_lowercase(),
                fee_tier: Some(pool.fee_tier),
                observed_at_unix_secs: pool.observed_at_unix_secs,
            });
    }

    let markets = groups
        .into_iter()
        .filter_map(|((token0, token1), venues)| {
            let mut distinct: std::collections::BTreeMap<String, CrossVenuePool> =
                std::collections::BTreeMap::new();
            for venue in venues {
                distinct
                    .entry(venue.pool_address.clone())
                    .and_modify(|existing| {
                        if venue.observed_at_unix_secs > existing.observed_at_unix_secs {
                            *existing = venue.clone();
                        }
                    })
                    .or_insert(venue);
            }
            if distinct.len() < 2 {
                return None;
            }
            let venues: Vec<CrossVenuePool> = distinct.into_values().collect();
            let latest_observed_at_unix_secs = venues
                .iter()
                .map(|venue| venue.observed_at_unix_secs)
                .max()
                .unwrap_or_default();
            Some(CrossVenueMarket {
                token0,
                token1,
                distinct_pool_count: venues.len(),
                venues,
                latest_observed_at_unix_secs,
            })
        })
        .collect();

    Json(markets)
}

pub async fn set_connected(state: &AppState, connected: bool) {
    state.dashboard.write().await.connected = connected;
}

pub async fn record_transaction(
    state: &AppState,
    hash: &str,
    is_new: bool,
    total: u64,
    unique: u64,
    duplicates: u64,
) {
    let mut snapshot = state.dashboard.write().await;
    snapshot.total_notifications = total;
    snapshot.unique_transactions = unique;
    snapshot.duplicate_notifications = duplicates;
    if is_new {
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
}

pub async fn record_v2_swap_decode(
    state: &AppState,
    selector: &str,
    method: &str,
    token_path: &[String],
) {
    let mut snapshot = state.dashboard.write().await;
    let metrics = if let Some(metrics) = snapshot
        .v2_swap_decodes
        .iter_mut()
        .find(|item| item.selector.eq_ignore_ascii_case(selector))
    {
        metrics
    } else {
        snapshot.v2_swap_decodes.push(V2SwapDecodeMetrics {
            selector: selector.to_ascii_lowercase(),
            method: method.to_owned(),
            decoded_count: 0,
            last_token_path: Vec::new(),
        });
        snapshot
            .v2_swap_decodes
            .last_mut()
            .expect("V2 decode metric inserted")
    };
    metrics.method = method.to_owned();
    metrics.decoded_count += 1;
    metrics.last_token_path = token_path.to_vec();
}

pub async fn record_v2_venue_lookup(
    state: &AppState,
    venue: &str,
    factory_address: &str,
    outcome: &str,
    pair_address: Option<&str>,
) {
    let mut snapshot = state.dashboard.write().await;
    let metrics = if let Some(metrics) = snapshot
        .v2_venue_metrics
        .iter_mut()
        .find(|item| item.factory_address.eq_ignore_ascii_case(factory_address))
    {
        metrics
    } else {
        snapshot.v2_venue_metrics.push(V2VenueMetrics {
            venue: venue.to_owned(),
            factory_address: factory_address.to_owned(),
            lookup_attempts: 0,
            pair_not_found: 0,
            pairs_verified: 0,
            rpc_errors: 0,
            invalid_responses: 0,
            last_lookup_unix_secs: None,
            last_pair_address: None,
        });
        snapshot
            .v2_venue_metrics
            .last_mut()
            .expect("venue metric inserted")
    };
    match outcome {
        "attempt" => metrics.lookup_attempts += 1,
        "no_pair" => metrics.pair_not_found += 1,
        "pair_verified" => {
            metrics.pairs_verified += 1;
            metrics.last_pair_address = pair_address.map(str::to_owned);
        }
        "rpc_error" => metrics.rpc_errors += 1,
        "invalid_response" => metrics.invalid_responses += 1,
        _ => {}
    }
    metrics.last_lookup_unix_secs = Some(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
    );
}

pub async fn record_pool(state: &AppState, pool: PoolSnapshot) {
    if let Some(store) = &state.history {
        if let Ok(store) = store.lock() {
            if let Err(error) = store.append(
                "v2_pool_snapshot",
                serde_json::to_value(&pool).unwrap_or_default(),
            ) {
                tracing::warn!(error = %error, "could not persist V2 pool history");
            }
        }
    }
    let mut snapshot = state.dashboard.write().await;
    if snapshot.pools.iter().any(|item| {
        item.transaction_hash == pool.transaction_hash
            && item.pair_address == pool.pair_address
            && item.factory_address == pool.factory_address
    }) {
        return;
    }
    snapshot.pools.insert(0, pool);
    snapshot.pools.truncate(50);
}

pub async fn record_v3_pool(state: &AppState, pool: V3PoolSnapshot) {
    if let Some(store) = &state.history {
        if let Ok(store) = store.lock() {
            if let Err(error) = store.append(
                "uniswap_v3_pool_snapshot",
                serde_json::to_value(&pool).unwrap_or_default(),
            ) {
                tracing::warn!(error = %error, "could not persist V3 pool history");
            }
        }
    }
    let mut snapshot = state.dashboard.write().await;
    // A V3 pool is uniquely identified by its on-chain address, not by the
    // pending transaction that caused discovery. Refresh the existing snapshot
    // instead of retaining duplicate entries from repeated observations.
    if let Some(existing) = snapshot
        .v3_pools
        .iter_mut()
        .find(|item| item.pool_address.eq_ignore_ascii_case(&pool.pool_address))
    {
        *existing = pool;
        return;
    }
    snapshot.v3_pools.insert(0, pool);
    snapshot.v3_pools.truncate(50);
}

pub async fn record_v4_pool(state: &AppState, pool: V4PoolSnapshot) {
    if let Some(store) = &state.history {
        if let Ok(store) = store.lock() {
            if let Err(error) = store.append(
                "uniswap_v4_pool_snapshot",
                serde_json::to_value(&pool).unwrap_or_default(),
            ) {
                tracing::warn!(error = %error, "could not persist V4 pool history");
            }
        }
    }
    let mut snapshot = state.dashboard.write().await;
    if let Some(existing) = snapshot
        .v4_pools
        .iter_mut()
        .find(|item| item.pool_id.eq_ignore_ascii_case(&pool.pool_id))
    {
        *existing = pool;
        return;
    }
    snapshot.v4_pools.insert(0, pool);
    snapshot.v4_pools.truncate(50);
}

pub async fn record_opportunity(state: &AppState, candidate: OpportunityCandidate) {
    let mut snapshot = state.dashboard.write().await;
    if snapshot
        .opportunity_candidates
        .iter()
        .any(|item| item.hash == candidate.hash)
    {
        return;
    }
    snapshot.opportunity_candidates.insert(0, candidate);
    snapshot.opportunity_candidates.truncate(50);
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{to_bytes, Body},
        http::Request,
    };
    use tower::ServiceExt;

    #[tokio::test]
    async fn v2_round_trip_simulation_http_route_returns_cost_adjusted_estimate() {
        let response = app(test_state())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/arbitrage/simulate-v2")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"amount_in":"1000","first_reserve_in":"100000","first_reserve_out":"220000","second_reserve_in":"200000","second_reserve_out":"110000","first_fee_bps":30,"second_fee_bps":30,"gas_cost_start_token":"250","safety_margin_bps":1000,"first_snapshot_age_secs":2,"second_snapshot_age_secs":3,"max_snapshot_age_secs":30}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["amount_in"], "1000");
        assert_eq!(value["intermediate_amount"], "2171");
        assert_eq!(value["amount_returned"], "1177");
        assert_eq!(value["gross_pnl"], "177");
        assert_eq!(value["gas_cost_start_token"], "250");
        assert_eq!(value["padded_gas_cost"], "275");
        assert_eq!(value["net_pnl"], "-98");
        assert_eq!(value["profitable_after_costs"], false);
        assert_eq!(value["first_snapshot_age_secs"], 2);
        assert_eq!(value["second_snapshot_age_secs"], 3);
        assert_eq!(
            value["execution"],
            "simulation_only_no_signing_or_submission"
        );
        assert!(value["limitations"]
            .as_str()
            .unwrap()
            .contains("caller-supplied"));
    }

    #[tokio::test]
    async fn v2_round_trip_simulation_rejects_invalid_amounts() {
        let response = app(test_state())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/arbitrage/simulate-v2")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"amount_in":"bad","first_reserve_in":"1000","first_reserve_out":"2000","second_reserve_in":"2000","second_reserve_out":"1000","first_fee_bps":30,"second_fee_bps":30,"gas_cost_start_token":"0","first_snapshot_age_secs":1,"second_snapshot_age_secs":1}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn v2_round_trip_simulation_rejects_stale_pool_snapshots() {
        let response = app(test_state())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/arbitrage/simulate-v2")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"amount_in":"1000","first_reserve_in":"100000","first_reserve_out":"220000","second_reserve_in":"200000","second_reserve_out":"110000","first_fee_bps":30,"second_fee_bps":30,"gas_cost_start_token":"0","first_snapshot_age_secs":31,"second_snapshot_age_secs":1,"max_snapshot_age_secs":30}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    fn test_state() -> AppState {
        AppState {
            dashboard: Arc::new(RwLock::new(DashboardSnapshot::default())),
            history: None,
        }
    }

    #[test]
    fn proactive_market_pairs_includes_recent_v2_and_v3_pool_pairs() {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let token_a = "0x0000000000000000000000000000000000000001";
        let token_b = "0x0000000000000000000000000000000000000002";
        let token_c = "0x0000000000000000000000000000000000000003";
        let token_d = "0x0000000000000000000000000000000000000004";
        let snapshot = DashboardSnapshot {
            pools: vec![PoolSnapshot {
                transaction_hash: "test".to_owned(),
                venue: "Uniswap V2".to_owned(),
                factory_address: "0x0000000000000000000000000000000000000010".to_owned(),
                token_in: token_a.to_owned(),
                token_out: token_b.to_owned(),
                pair_address: "0x0000000000000000000000000000000000000020".to_owned(),
                token0: token_a.to_owned(),
                token0_decimals: Some(18),
                token1_decimals: Some(6),
                reserve0: "1000".to_owned(),
                reserve1: "2000".to_owned(),
                reserve_timestamp: 1,
                observed_at_unix_secs: now,
            }],
            v3_pools: vec![V3PoolSnapshot {
                transaction_hash: "test".to_owned(),
                token_in: token_c.to_owned(),
                token_out: token_d.to_owned(),
                pool_address: "0x0000000000000000000000000000000000000030".to_owned(),
                token0: token_c.to_owned(),
                token1: token_d.to_owned(),
                token0_decimals: Some(18),
                token1_decimals: Some(18),
                fee_tier: 500,
                sqrt_price_x96: "1".to_owned(),
                tick: 0,
                liquidity: "1000".to_owned(),
                observed_at_unix_secs: now,
            }],
            ..DashboardSnapshot::default()
        };

        let pairs = proactive_market_pairs(&snapshot);
        assert!(pairs.iter().any(|(a, b)| {
            (a.eq_ignore_ascii_case(token_a) && b.eq_ignore_ascii_case(token_b))
                || (a.eq_ignore_ascii_case(token_b) && b.eq_ignore_ascii_case(token_a))
        }));
        assert!(pairs.iter().any(|(a, b)| {
            (a.eq_ignore_ascii_case(token_c) && b.eq_ignore_ascii_case(token_d))
                || (a.eq_ignore_ascii_case(token_d) && b.eq_ignore_ascii_case(token_c))
        }));
        assert!(pairs.len() <= PROACTIVE_MARKET_PAIR_LIMIT);
    }

    #[test]
    fn proactive_market_pairs_prioritizes_recent_swap_paths_over_cached_pools() {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let mut pools = Vec::new();
        for index in 0..12u8 {
            let token_a = format!("0x{:040x}", 0x100u16 + index as u16 * 2);
            let token_b = format!("0x{:040x}", 0x101u16 + index as u16 * 2);
            pools.push(PoolSnapshot {
                transaction_hash: "test".to_owned(),
                venue: "Uniswap V2".to_owned(),
                factory_address: "0x0000000000000000000000000000000000000010".to_owned(),
                token_in: token_a.clone(),
                token_out: token_b.clone(),
                pair_address: format!("0x{:040x}", 0x200u16 + index as u16),
                token0: token_a,
                token0_decimals: Some(18),
                token1_decimals: Some(18),
                reserve0: "1000".to_owned(),
                reserve1: "2000".to_owned(),
                reserve_timestamp: now as u32,
                observed_at_unix_secs: now,
            });
        }
        let hot_a = "0x0000000000000000000000000000000000000a01";
        let hot_b = "0x0000000000000000000000000000000000000a02";
        let snapshot = DashboardSnapshot {
            pools,
            opportunity_candidates: vec![OpportunityCandidate {
                hash: "0xhot".to_owned(),
                classification: "swap_activity".to_owned(),
                protocol_hint: "v2-compatible-router".to_owned(),
                selector: "0x38ed1739".to_owned(),
                detected_at_unix_ms: (now as u128).saturating_mul(1000),
                decoded_swap: Some(crate::opportunity::DecodedSwap {
                    method: "swapExactTokensForTokens".to_owned(),
                    amount_specified: "1".to_owned(),
                    amount_limit: None,
                    amount_semantics: "exact_input".to_owned(),
                    transaction_value: None,
                    token_path: vec![hot_a.to_owned(), hot_b.to_owned()],
                    fee_tiers: Vec::new(),
                }),
            }],
            ..DashboardSnapshot::default()
        };

        let pairs = proactive_market_pairs(&snapshot);
        assert!(pairs.iter().any(|(a, b)| {
            (a.eq_ignore_ascii_case(hot_a) && b.eq_ignore_ascii_case(hot_b))
                || (a.eq_ignore_ascii_case(hot_b) && b.eq_ignore_ascii_case(hot_a))
        }));
        assert_eq!(pairs.len(), PROACTIVE_MARKET_PAIR_LIMIT);
    }

    #[tokio::test]
    async fn history_import_appends_valid_events_and_can_be_read_back() {
        let path = std::env::temp_dir().join(format!(
            "sandstorm-history-import-{}-{}.jsonl",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let store = HistoryStore::new(path.clone()).unwrap();
        let state = AppState {
            dashboard: Arc::new(RwLock::new(DashboardSnapshot::default())),
            history: Some(Arc::new(Mutex::new(store))),
        };
        let response = app(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/history/import")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"events":[{"event_type":"v2_pool_snapshot","recorded_at_unix_secs":123,"data":{"pair_address":"0xabc"}}]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["imported"], 1);

        let duplicate_response = app(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/history/import")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"events":[{"event_type":"v2_pool_snapshot","recorded_at_unix_secs":123,"data":{"pair_address":"0xabc"}}]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(duplicate_response.status(), StatusCode::OK);
        let duplicate_body = to_bytes(duplicate_response.into_body(), usize::MAX)
            .await
            .unwrap();
        let duplicate_value: serde_json::Value = serde_json::from_slice(&duplicate_body).unwrap();
        assert_eq!(duplicate_value["imported"], 0);
        assert_eq!(duplicate_value["skipped_duplicates"], 1);

        let response = app(state)
            .oneshot(
                Request::builder()
                    .uri("/api/history")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["count"], 1);
        assert_eq!(value["events"][0]["recorded_at_unix_secs"], 123);
        let _ = fs::remove_file(path);
    }

    #[tokio::test]
    async fn history_import_rejects_malformed_events_without_appending() {
        let path = std::env::temp_dir().join(format!(
            "sandstorm-history-invalid-import-{}-{}.jsonl",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let store = HistoryStore::new(path.clone()).unwrap();
        let state = AppState {
            dashboard: Arc::new(RwLock::new(DashboardSnapshot::default())),
            history: Some(Arc::new(Mutex::new(store))),
        };
        let response = app(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/history/import")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"events":[{"event_type":"v2_pool_snapshot","recorded_at_unix_secs":"bad","data":{}}]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let response = app(state)
            .oneshot(
                Request::builder()
                    .uri("/api/history")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["count"], 0);
        let _ = fs::remove_file(path);
    }

    #[tokio::test]
    async fn history_route_returns_persisted_pool_observations() {
        let path = std::env::temp_dir().join(format!(
            "sandstorm-history-{}-{}.jsonl",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let store = HistoryStore::new(path.clone()).unwrap();
        let state = AppState {
            dashboard: Arc::new(RwLock::new(DashboardSnapshot::default())),
            history: Some(Arc::new(Mutex::new(store))),
        };
        record_pool(
            &state,
            PoolSnapshot {
                transaction_hash: format!("0x{}", "a".repeat(64)),
                venue: "Uniswap V2".to_owned(),
                factory_address: "0xf62c03e08ada871a0beb309762e260a7a6a880e6".to_owned(),
                token_in: format!("0x{:040x}", 1),
                token_out: format!("0x{:040x}", 2),
                pair_address: format!("0x{:040x}", 3),
                token0: format!("0x{:040x}", 1),
                token0_decimals: Some(18),
                token1_decimals: Some(6),
                reserve0: "1000".to_owned(),
                reserve1: "2000".to_owned(),
                reserve_timestamp: 42,
                observed_at_unix_secs: 100,
            },
        )
        .await;

        let response = app(state)
            .oneshot(
                Request::builder()
                    .uri("/api/history")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["enabled"], true);
        assert_eq!(value["count"], 1);
        assert_eq!(value["events"][0]["event_type"], "v2_pool_snapshot");
        assert_eq!(value["events"][0]["data"]["reserve0"], "1000");
        let _ = fs::remove_file(path);
    }

    #[tokio::test]
    async fn historical_v2_backtest_replays_matching_reserve_snapshots() {
        let path = std::env::temp_dir().join(format!(
            "sandstorm-history-backtest-{}-{}.jsonl",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let store = HistoryStore::new(path.clone()).unwrap();
        let token_in = format!("0x{:040x}", 1);
        let token_out = format!("0x{:040x}", 2);
        let state = AppState {
            dashboard: Arc::new(RwLock::new(DashboardSnapshot::default())),
            history: Some(Arc::new(Mutex::new(store))),
        };
        record_pool(
            &state,
            PoolSnapshot {
                transaction_hash: format!("0x{}", "b".repeat(64)),
                venue: "Uniswap V2".to_owned(),
                factory_address: "0xf62c03e08ada871a0beb309762e260a7a6a880e6".to_owned(),
                token_in: token_in.clone(),
                token_out: token_out.clone(),
                pair_address: format!("0x{:040x}", 3),
                token0: token_in.clone(),
                token0_decimals: Some(18),
                token1_decimals: Some(18),
                reserve0: "1000".to_owned(),
                reserve1: "2000".to_owned(),
                reserve_timestamp: 42,
                observed_at_unix_secs: 100,
            },
        )
        .await;

        let body = serde_json::json!({
            "token_in": token_in,
            "token_out": token_out,
            "amount_in": "100",
            "fee_bps": 30,
            "gas_cost_input_token": "1",
            "safety_margin_bps": 0
        });
        let response = app(state)
            .oneshot(
                Request::post("/api/history/backtest-v2")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["matched_snapshots"], 1);
        assert_eq!(value["result"]["sample_count"], 1);
        assert_eq!(value["result"]["samples"][0]["amount_returned"], "181");
        assert_eq!(value["result"]["samples"][0]["net_pnl"], "80");
        let _ = fs::remove_file(path);
    }

    #[tokio::test]
    async fn backtest_http_route_returns_gas_adjusted_results() {
        let response = app(test_state())
            .oneshot(
                Request::post("/api/backtest")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"safety_margin_bps":1000,"samples":[{"timestamp_unix_secs":1,"amount_in":"1000","amount_returned":"1020","gas_cost_input_token":"15"}]}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let result: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(result["sample_count"], 1);
        assert_eq!(result["total_net_pnl"], "4");
        assert_eq!(result["profitable_samples"], 1);
    }

    #[tokio::test]
    async fn pools_http_route_returns_verified_pool_snapshots() {
        let state = test_state();
        record_pool(
            &state,
            PoolSnapshot {
                transaction_hash: format!("0x{}", "a".repeat(64)),
                venue: "Uniswap V2".to_owned(),
                factory_address: "0xf62c03e08ada871a0beb309762e260a7a6a880e6".to_owned(),
                token_in: format!("0x{:040x}", 1),
                token_out: format!("0x{:040x}", 2),
                pair_address: format!("0x{:040x}", 3),
                token0: format!("0x{:040x}", 1),
                token0_decimals: Some(18),
                token1_decimals: Some(6),
                reserve0: "1000".to_owned(),
                reserve1: "2000".to_owned(),
                reserve_timestamp: 42,
                observed_at_unix_secs: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs(),
            },
        )
        .await;

        let response = app(state)
            .oneshot(
                Request::builder()
                    .uri("/api/pools")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value[0]["reserve0"], "1000");
        assert_eq!(value[0]["reserve1"], "2000");
        assert_eq!(value[0]["reserve_timestamp"], 42);
    }

    #[tokio::test]
    async fn v3_market_index_requires_two_distinct_pools_for_a_pair() {
        let state = test_state();
        let token0 = format!("0x{:040x}", 1);
        let token1 = format!("0x{:040x}", 2);
        let make_pool = |transaction: u8, pool: u8, fee: u32| V3PoolSnapshot {
            transaction_hash: format!("0x{}", transaction.to_string().repeat(64)),
            token_in: token0.clone(),
            token_out: token1.clone(),
            pool_address: format!("0x{:040x}", pool),
            token0: token0.clone(),
            token1: token1.clone(),
            token0_decimals: Some(18),
            token1_decimals: Some(6),
            fee_tier: fee,
            sqrt_price_x96: "0x01".to_owned(),
            tick: 0,
            liquidity: "1000".to_owned(),
            observed_at_unix_secs: 100 + u64::from(transaction),
        };
        record_v3_pool(&state, make_pool(1, 10, 500)).await;
        record_v3_pool(&state, make_pool(2, 10, 500)).await;
        let response = app(state.clone())
            .oneshot(
                Request::builder()
                    .uri("/api/markets/v3")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value.as_array().unwrap().len(), 0);

        record_v3_pool(&state, make_pool(3, 11, 3000)).await;
        let response = app(state)
            .oneshot(
                Request::builder()
                    .uri("/api/markets/v3")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value[0]["distinct_pool_count"], 2);
        assert_eq!(value[0]["fee_tiers"], serde_json::json!([500, 3000]));
    }

    #[tokio::test]
    async fn cross_protocol_comparison_skips_zero_liquidity_v3_pools() {
        let state = test_state();
        let token_in = format!("0x{:040x}", 1);
        let token_out = format!("0x{:040x}", 2);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        record_pool(
            &state,
            PoolSnapshot {
                transaction_hash: format!("0x{}", "a".repeat(64)),
                venue: "Uniswap V2".to_owned(),
                factory_address: "0xf62c03e08ada871a0beb309762e260a7a6a880e6".to_owned(),
                token_in: token_in.clone(),
                token_out: token_out.clone(),
                pair_address: format!("0x{:040x}", 3),
                token0: token_in.clone(),
                token0_decimals: Some(18),
                token1_decimals: Some(18),
                reserve0: "10000".to_owned(),
                reserve1: "20000".to_owned(),
                reserve_timestamp: now as u32,
                observed_at_unix_secs: now,
            },
        )
        .await;
        record_v3_pool(
            &state,
            V3PoolSnapshot {
                transaction_hash: format!("0x{}", "b".repeat(64)),
                token_in: token_in.clone(),
                token_out: token_out.clone(),
                pool_address: format!("0x{:040x}", 4),
                token0: token_in.clone(),
                token1: token_out.clone(),
                token0_decimals: Some(18),
                token1_decimals: Some(18),
                fee_tier: 3000,
                sqrt_price_x96: "0x01".to_owned(),
                tick: 0,
                liquidity: "0".to_owned(),
                observed_at_unix_secs: now,
            },
        )
        .await;

        let Json(response) = compare_cross_protocol(
            State(state),
            Json(CrossProtocolCompareRequest {
                token_in,
                token_out,
                amount_in: "1000".to_owned(),
                v2_fee_bps: 30,
            }),
        )
        .await
        .unwrap();

        assert_eq!(response.v2.amount_out, "1813");
        assert!(response.v3_quotes.is_empty());
        assert_eq!(response.best_v3_index, None);
        assert_eq!(response.best_gross_output_venue, "uniswap_v2");
        assert_eq!(response.best_gross_output_amount, "1813");
    }

    #[tokio::test]
    async fn arbitrage_simulation_requires_fresh_nonzero_liquidity_v3_pool() {
        let state = test_state();
        let token_in = format!("0x{:040x}", 1);
        let token_out = format!("0x{:040x}", 2);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        record_pool(
            &state,
            PoolSnapshot {
                transaction_hash: format!("0x{}", "a".repeat(64)),
                venue: "Uniswap V2".to_owned(),
                factory_address: "0xf62c03e08ada871a0beb309762e260a7a6a880e6".to_owned(),
                token_in: token_in.clone(),
                token_out: token_out.clone(),
                pair_address: format!("0x{:040x}", 3),
                token0: token_in.clone(),
                token0_decimals: Some(18),
                token1_decimals: Some(18),
                reserve0: "10000".to_owned(),
                reserve1: "20000".to_owned(),
                reserve_timestamp: now as u32,
                observed_at_unix_secs: now,
            },
        )
        .await;
        record_v3_pool(
            &state,
            V3PoolSnapshot {
                transaction_hash: format!("0x{}", "b".repeat(64)),
                token_in: token_in.clone(),
                token_out: token_out.clone(),
                pool_address: format!("0x{:040x}", 4),
                token0: token_in.clone(),
                token1: token_out.clone(),
                token0_decimals: Some(18),
                token1_decimals: Some(18),
                fee_tier: 3000,
                sqrt_price_x96: "0x01".to_owned(),
                tick: 0,
                liquidity: "0".to_owned(),
                observed_at_unix_secs: now,
            },
        )
        .await;

        let error = simulate_cross_venue_arbitrage(
            State(state),
            Json(CrossProtocolCompareRequest {
                token_in,
                token_out,
                amount_in: "1000".to_owned(),
                v2_fee_bps: 30,
            }),
        )
        .await
        .unwrap_err();

        assert_eq!(error.0, StatusCode::NOT_FOUND);
        assert!(error.1.contains("non-zero-liquidity V3 pool"));
    }

    #[tokio::test]
    async fn cross_venue_market_index_groups_v2_and_v3_pools() {
        let state = test_state();
        let token0 = format!("0x{:040x}", 1);
        let token1 = format!("0x{:040x}", 2);
        record_pool(
            &state,
            PoolSnapshot {
                transaction_hash: format!("0x{}", "a".repeat(64)),
                venue: "Uniswap V2".to_owned(),
                factory_address: "0xf62c03e08ada871a0beb309762e260a7a6a880e6".to_owned(),
                token_in: token0.clone(),
                token_out: token1.clone(),
                pair_address: format!("0x{:040x}", 3),
                token0: token0.clone(),
                token0_decimals: Some(18),
                token1_decimals: Some(6),
                reserve0: "10000".to_owned(),
                reserve1: "20000".to_owned(),
                reserve_timestamp: 42,
                observed_at_unix_secs: 100,
            },
        )
        .await;
        record_v3_pool(
            &state,
            V3PoolSnapshot {
                transaction_hash: format!("0x{}", "b".repeat(64)),
                token_in: token0.clone(),
                token_out: token1.clone(),
                pool_address: format!("0x{:040x}", 4),
                token0: token0.clone(),
                token1: token1.clone(),
                token0_decimals: Some(18),
                token1_decimals: Some(6),
                fee_tier: 3000,
                sqrt_price_x96: "0x01".to_owned(),
                tick: 0,
                liquidity: "1000".to_owned(),
                observed_at_unix_secs: 101,
            },
        )
        .await;

        let response = app(state)
            .oneshot(
                Request::builder()
                    .uri("/api/markets")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value[0]["distinct_pool_count"], 2);
        assert_eq!(value[0]["venues"][0]["protocol"], "uniswap_v2");
        assert_eq!(value[0]["venues"][1]["protocol"], "uniswap_v3");
    }

    #[tokio::test]
    async fn quote_http_route_returns_constant_product_estimate() {
        let response = app(test_state())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/quote")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"amount_in":"1000","reserve_in":"10000","reserve_out":"20000","fee_bps":30}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["amount_out"], "1813");
        assert_eq!(value["model"], "constant_product_v2");
    }

    #[tokio::test]
    async fn quote_http_route_rejects_invalid_amounts() {
        let response = app(test_state())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/quote")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"amount_in":"not-a-number","reserve_in":"10000","reserve_out":"20000","fee_bps":30}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn pool_quote_uses_latest_discovered_reserves_and_token_direction() {
        let state = test_state();
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as u32;
        record_pool(
            &state,
            PoolSnapshot {
                transaction_hash: format!("0x{}", "a".repeat(64)),
                venue: "Uniswap V2".to_owned(),
                factory_address: "0xf62c03e08ada871a0beb309762e260a7a6a880e6".to_owned(),
                token_in: format!("0x{:040x}", 1),
                token_out: format!("0x{:040x}", 2),
                pair_address: format!("0x{:040x}", 3),
                token0: format!("0x{:040x}", 1),
                token0_decimals: Some(18),
                token1_decimals: Some(6),
                reserve0: "10000".to_owned(),
                reserve1: "20000".to_owned(),
                reserve_timestamp: 42,
                observed_at_unix_secs: timestamp.into(),
            },
        )
        .await;

        let response = app(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/quote/pool")
                    .header("content-type", "application/json")
                    .body(Body::from(format!(
                        r#"{{"token_in":"0x{:040x}","token_out":"0x{:040x}","amount_in":"1000","fee_bps":30}}"#,
                        1, 2
                    )))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["amount_out"], "1813");
        assert_eq!(value["reserve_timestamp"], 42);
        assert_eq!(value["token_in_decimals"], 18);
        assert_eq!(value["token_out_decimals"], 6);
        assert_eq!(value["amount_in_formatted"], "0.000000000000001");
        assert_eq!(value["amount_out_formatted"], "0.001813");
        assert_eq!(value["model"], "constant_product_v2_live_reserves_estimate");
    }

    #[test]
    fn formats_raw_token_units_without_floating_point() {
        assert_eq!(format_token_units(1813, 6), "0.001813");
        assert_eq!(format_token_units(1813, 18), "0.000000000000001813");
        assert_eq!(format_token_units(1000, 3), "1");
        assert_eq!(format_token_units(42, 0), "42");
    }

    #[tokio::test]
    async fn v3_exact_output_route_rejects_get_requests() {
        let response = app(test_state())
            .oneshot(
                Request::builder()
                    .uri("/api/quote/v3/exact-output")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            axum::http::StatusCode::METHOD_NOT_ALLOWED
        );
    }

    #[tokio::test]
    async fn v3_exact_output_route_validates_request_before_rpc_access() {
        let response = app(test_state())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/quote/v3/exact-output")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"token_path":["0x0000000000000000000000000000000000000001","0x0000000000000000000000000000000000000002"],"fee_tiers":[500],"amount_out":"not-an-integer"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn v3_exact_output_route_rejects_invalid_fee_tier() {
        let response = app(test_state())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/quote/v3/exact-output")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"token_path":["0x0000000000000000000000000000000000000001","0x0000000000000000000000000000000000000002"],"fee_tiers":[16777216],"amount_out":"1000"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::BAD_REQUEST);
    }
    #[tokio::test]
    async fn v2_venue_metrics_distinguish_no_pair_verified_and_rpc_failures() {
        let state = test_state();
        let factory = "0xc0aee478e3658e2610c5f7a4a2e1777ce9e4f2ac";
        record_v2_venue_lookup(&state, "SushiSwap V2", factory, "attempt", None).await;
        record_v2_venue_lookup(&state, "SushiSwap V2", factory, "no_pair", None).await;
        record_v2_venue_lookup(&state, "SushiSwap V2", factory, "attempt", None).await;
        record_v2_venue_lookup(
            &state,
            "SushiSwap V2",
            factory,
            "pair_verified",
            Some("0x0000000000000000000000000000000000000001"),
        )
        .await;
        record_v2_venue_lookup(&state, "SushiSwap V2", factory, "attempt", None).await;
        record_v2_venue_lookup(&state, "SushiSwap V2", factory, "rpc_error", None).await;
        record_v2_venue_lookup(&state, "SushiSwap V2", factory, "attempt", None).await;
        record_v2_venue_lookup(&state, "SushiSwap V2", factory, "invalid_response", None).await;

        let Json(snapshot) = status(State(state)).await;
        assert_eq!(snapshot.v2_venue_metrics.len(), 1);
        let metrics = &snapshot.v2_venue_metrics[0];
        assert_eq!(metrics.lookup_attempts, 4);
        assert_eq!(metrics.pair_not_found, 1);
        assert_eq!(metrics.pairs_verified, 1);
        assert_eq!(metrics.rpc_errors, 1);
        assert_eq!(metrics.invalid_responses, 1);
        assert_eq!(
            metrics.last_pair_address.as_deref(),
            Some("0x0000000000000000000000000000000000000001")
        );
    }

    #[tokio::test]
    async fn v2_swap_decode_metrics_track_method_and_last_path() {
        let state = test_state();
        let path = vec![
            "0x0000000000000000000000000000000000000001".to_owned(),
            "0x0000000000000000000000000000000000000002".to_owned(),
        ];
        record_v2_swap_decode(
            &state,
            "0x5c11d795",
            "swapExactTokensForTokensSupportingFeeOnTransferTokens",
            &path,
        )
        .await;
        record_v2_swap_decode(
            &state,
            "0x5c11d795",
            "swapExactTokensForTokensSupportingFeeOnTransferTokens",
            &path,
        )
        .await;
        let Json(snapshot) = status(State(state)).await;
        assert_eq!(snapshot.v2_swap_decodes.len(), 1);
        assert_eq!(snapshot.v2_swap_decodes[0].decoded_count, 2);
        assert_eq!(snapshot.v2_swap_decodes[0].last_token_path, path);
        assert_eq!(snapshot.v2_swap_decodes[0].selector, "0x5c11d795");
    }

    #[tokio::test]
    async fn status_starts_offline_with_zeroed_counters() {
        let state = test_state();
        let Json(snapshot) = status(State(state)).await;
        assert!(!snapshot.connected);
        assert_eq!(snapshot.total_notifications, 0);
        assert_eq!(snapshot.unique_transactions, 0);
        assert!(snapshot.latest_transactions.is_empty());
        assert!(snapshot.v2_venue_metrics.is_empty());
        assert!(snapshot.v2_swap_decodes.is_empty());
    }

    #[tokio::test]
    async fn duplicate_notifications_update_counters_without_duplicating_feed() {
        let state = test_state();
        record_transaction(&state, "0xabc", true, 2, 1, 1).await;
        record_transaction(&state, "0xabc", false, 2, 1, 1).await;

        let Json(items) = transactions(State(state.clone())).await;
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].hash, "0xabc");
        let Json(snapshot) = status(State(state)).await;
        assert_eq!(snapshot.total_notifications, 2);
        assert_eq!(snapshot.unique_transactions, 1);
        assert_eq!(snapshot.duplicate_notifications, 1);
    }

    #[tokio::test]
    async fn transaction_feed_is_capped_at_fifty_entries() {
        let state = test_state();
        for index in 0..55 {
            record_transaction(&state, &format!("0x{index}"), true, index + 1, index + 1, 0).await;
        }

        let Json(items) = transactions(State(state)).await;
        assert_eq!(items.len(), 50);
        assert_eq!(items[0].hash, "0x54");
        assert_eq!(items[49].hash, "0x5");
    }

    #[tokio::test]
    async fn status_http_route_returns_current_snapshot() {
        let state = test_state();
        set_connected(&state, true).await;
        record_transaction(&state, "0xabc", true, 1, 1, 0).await;

        let response = app(state)
            .oneshot(
                Request::builder()
                    .uri("/api/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["connected"], true);
        assert_eq!(value["total_notifications"], 1);
        assert_eq!(value["unique_transactions"], 1);
    }

    #[tokio::test]
    async fn transactions_http_route_returns_observed_hashes() {
        let state = test_state();
        record_transaction(&state, "0xabc", true, 1, 1, 0).await;

        let response = app(state)
            .oneshot(
                Request::builder()
                    .uri("/api/transactions")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value[0]["hash"], "0xabc");
    }
}
