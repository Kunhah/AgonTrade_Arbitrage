use std::sync::Arc;

use anyhow::{Context, Result};
use axum::extract::{Extension, Path, Query, State};
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::middleware;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tower_http::cors::{AllowOrigin, CorsLayer};
use tracing::info;
use uuid::Uuid;

use crate::auto_sweep;
use crate::database::models::StoredAutoSweepSettings;
use crate::database::{
    CarryPositionRow, ConversionFilter, ConversionRow, PgClient, PredictionOpportunityRow,
    RedisStateClient, TradeFilter, TradeRow, now_ms,
};
use crate::dex_cex_screener::DexCexScreener;
use crate::funding_screener::{FundingQuery, FundingScreener};
use crate::latency::LatencyMonitor;
use crate::p2p_screener::{P2pQuery, P2pScreener};
use crate::perp_spread_screener::PerpSpreadScreener;
use crate::quote_feed;
use crate::runtime::UserBotManager;
use crate::security::{
    AuthService, AuthenticatedUser, RateLimit, RateLimiter, UserEntitlement, UserTier,
    auth_middleware,
};
use crate::stablecoin_screener::{StablecoinScreener, VolatileScreener};
use crate::telemetry;
use crate::triangular_screener::TriangularScreener;
use crate::user_profiles::{
    ArbitrageProfileResponse, CreateArbitrageProfileRequest, CreateExchangeAccountRequest,
    DecryptedExchangeAccountResponse, ExchangeAccountResponse, RotateCredentialsRequest,
    UpdateExchangeAccountRequest,
};

#[derive(Clone)]
pub struct ApiState {
    pub pg: PgClient,
    pub redis: RedisStateClient,
    pub auth: Arc<AuthService>,
    pub rate_limiter: RateLimiter,
    pub manager: UserBotManager,
    pub latency: LatencyMonitor,
    pub stablecoin_screener: StablecoinScreener,
    pub volatile_screener: VolatileScreener,
    pub perp_spread_screener: PerpSpreadScreener,
    pub p2p_screener: P2pScreener,
    pub funding_screener: FundingScreener,
    pub triangular_screener: TriangularScreener,
    pub dex_cex_screener: DexCexScreener,
}

#[derive(Debug, Clone, Serialize)]
struct ApiErrorBody {
    error: String,
    message: String,
}

type ApiResponse<T> = std::result::Result<Json<T>, (StatusCode, Json<ApiErrorBody>)>;

#[derive(Debug, Deserialize)]
pub struct ActivationRequest {
    pub is_active: bool,
}

pub async fn serve(state: ApiState, bind_addr: &str) -> Result<()> {
    let protected = Router::new()
        // Exchange accounts are the user's AgonTrade Vault credentials —
        // managed in the main platform and shared with the trading bot — so the
        // arbitrage service only LISTS them (read-only). Create / edit / delete /
        // rotate / reveal all live in the AgonTrade Vault, not here.
        .route("/accounts", get(list_accounts))
        .route("/profiles", get(list_profiles).post(upsert_profile))
        .route("/profiles/:profile_id", delete(delete_profile))
        .route(
            "/profiles/:profile_id/activation",
            post(set_profile_activation),
        )
        .route("/state", get(get_state))
        .route("/latency", get(get_latency))
        .route("/stablecoin-screen", get(get_stablecoin_screen))
        .route("/volatile-screen", get(get_volatile_screen))
        .route("/perp-spread-screen", get(get_perp_spread_screen))
        .route("/p2p-screen", get(get_p2p_screen))
        .route(
            "/p2p/bots",
            get(list_p2p_paper_bots).post(upsert_p2p_paper_bot),
        )
        .route("/p2p/bots/:bot_id", delete(delete_p2p_paper_bot))
        .route(
            "/p2p/bots/:bot_id/activation",
            post(set_p2p_paper_bot_activation),
        )
        .route(
            "/p2p/bots/:bot_id/trades",
            get(list_p2p_paper_trades).delete(reset_p2p_paper_trades),
        )
        // Creates (or resumes) the two safe, paper-only bots used for a
        // side-by-side arbitrage trial.  Keeping this server-side makes the
        // one-click action idempotent and avoids ever exposing a live toggle.
        .route("/paper-tests/quick-start", post(quick_start_paper_tests))
        .route("/funding-screen", get(get_funding_screen))
        .route("/funding-replay", get(get_funding_replay))
        .route("/solana-perps/markets", get(get_solana_perps_markets))
        .route("/terminal", get(get_terminal))
        .route("/terminal/spreads", get(get_terminal_spreads))
        .route("/triangular-screen", get(get_triangular_screen))
        .route("/dex-cex-screen", get(get_dex_cex_screen))
        .route("/dex/verify", post(verify_dex_venue))
        .route("/dex/plan", post(plan_dex_venues))
        .route("/entitlement", get(get_entitlement))
        .route("/metrics", get(get_metrics))
        .route("/observability", get(get_observability))
        .route("/trades", get(list_trades))
        .route(
            "/prediction/opportunities",
            get(list_prediction_opportunities),
        )
        .route("/prediction/edge-summary", get(prediction_edge_summary))
        .route(
            "/prediction/bots",
            get(list_prediction_bots).post(upsert_prediction_bot),
        )
        .route(
            "/prediction/bots/:bot_id/performance",
            get(prediction_bot_performance),
        )
        .route("/prediction/bots/:bot_id", delete(delete_prediction_bot))
        .route("/polymarket/events", get(list_polymarket_events))
        .route("/polymarket/readiness", get(polymarket_readiness))
        .route(
            "/polymarket/delegation",
            get(get_polymarket_delegation)
                .post(upsert_polymarket_delegation)
                .delete(delete_polymarket_delegation),
        )
        .route(
            "/prediction/bots/:bot_id/activation",
            post(set_prediction_bot_activation),
        )
        .route(
            "/auto-sweep/:account_id",
            get(get_auto_sweep).put(upsert_auto_sweep),
        )
        .route("/convert", post(post_convert))
        .route("/conversions", get(list_conversions))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state.auth),
            auth_middleware,
        ));

    let mut app = Router::new()
        .route("/health", get(health))
        .route("/api/v1/exchanges", get(list_exchanges))
        .route("/api/v1/dex/catalog", get(dex_catalog))
        .nest("/api/v1", protected)
        .with_state(state);

    if let Some(cors) = build_cors_layer()? {
        app = app.layer(cors);
    }

    let listener = tokio::net::TcpListener::bind(bind_addr)
        .await
        .with_context(|| format!("failed to bind {bind_addr}"))?;
    info!(bind_addr, "arbitrage API listening");
    axum::serve(listener, app).await?;
    Ok(())
}

/// Latest read-only stablecoin mean-reversion screen. This endpoint never
/// places an order; it only returns the latest public-market snapshot.
async fn get_stablecoin_screen(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> ApiResponse<crate::stablecoin_screener::ScreenSnapshot> {
    enforce_limit(&state, &user, "stablecoin_screen", 120).await?;
    Ok(Json(state.stablecoin_screener.latest().await))
}

/// Latest read-only cross-exchange volatile spot screen. Candidates require a
/// buy ask and sell bid on different venues; this endpoint never places orders.
async fn get_volatile_screen(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> ApiResponse<crate::stablecoin_screener::VolatileScreenSnapshot> {
    enforce_limit(&state, &user, "volatile_screen", 120).await?;
    Ok(Json(state.volatile_screener.latest().await))
}

async fn get_perp_spread_screen(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> ApiResponse<crate::perp_spread_screener::PerpSpreadSnapshot> {
    enforce_limit(&state, &user, "perp_spread_screen", 120).await?;
    Ok(Json(state.perp_spread_screener.latest().await))
}

/// Latest P2P screen, viewed for one fiat, ticket size and payment method.
/// The cycle itself is shared; the query only re-ranks the cached ads, so it
/// costs no outbound request.
async fn get_p2p_screen(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Query(query): Query<P2pQuery>,
) -> ApiResponse<crate::p2p_screener::P2pView> {
    enforce_limit(&state, &user, "p2p_screen", 120).await?;
    Ok(Json(state.p2p_screener.view(&query).await))
}

async fn list_p2p_paper_bots(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> ApiResponse<Vec<crate::p2p_paper::P2pPaperBot>> {
    enforce_limit(&state, &user, "list_p2p_paper_bots", 120).await?;
    let bots = state
        .pg
        .list_p2p_paper_bots(&user.user_id)
        .await
        .map_err(internal_error)?;
    Ok(Json(bots))
}

/// Create or update a P2P paper bot. On update the caller must own it.
async fn upsert_p2p_paper_bot(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Json(req): Json<crate::p2p_paper::P2pPaperBotRequest>,
) -> ApiResponse<crate::p2p_paper::P2pPaperBot> {
    enforce_limit(&state, &user, "upsert_p2p_paper_bot", 60).await?;
    let name = req.name.trim();
    if name.is_empty() {
        return Err(bad_request(anyhow::anyhow!("name is required")));
    }
    let now = now_ms();
    let (bot_id, created_at_ms) = match req.bot_id {
        Some(id) => {
            let existing = state
                .pg
                .get_p2p_paper_bot(id, &user.user_id)
                .await
                .map_err(internal_error)?
                .ok_or_else(|| not_found("p2p paper bot not found"))?;
            (id, existing.created_at_ms)
        }
        None => (Uuid::new_v4(), now),
    };
    let bot = crate::p2p_paper::P2pPaperBot {
        bot_id,
        user_id: user.user_id.clone(),
        name: name.chars().take(80).collect(),
        is_active: req.is_active,
        config: req.config.sanitized(),
        created_at_ms,
        updated_at_ms: now,
    };
    state
        .pg
        .upsert_p2p_paper_bot(&bot)
        .await
        .map_err(internal_error)?;
    Ok(Json(bot))
}

async fn set_p2p_paper_bot_activation(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(bot_id): Path<Uuid>,
    Json(req): Json<ActivationRequest>,
) -> ApiResponse<serde_json::Value> {
    enforce_limit(&state, &user, "p2p_paper_bot_activation", 60).await?;
    let updated = state
        .pg
        .set_p2p_paper_bot_active(bot_id, &user.user_id, req.is_active)
        .await
        .map_err(internal_error)?;
    if !updated {
        return Err(not_found("p2p paper bot not found"));
    }
    Ok(Json(
        json!({ "bot_id": bot_id, "is_active": req.is_active }),
    ))
}

async fn delete_p2p_paper_bot(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(bot_id): Path<Uuid>,
) -> ApiResponse<serde_json::Value> {
    enforce_limit(&state, &user, "delete_p2p_paper_bot", 60).await?;
    let deleted = state
        .pg
        .delete_p2p_paper_bot(bot_id, &user.user_id)
        .await
        .map_err(internal_error)?;
    if !deleted {
        return Err(not_found("p2p paper bot not found"));
    }
    Ok(Json(json!({ "deleted": bot_id })))
}

#[derive(Debug, Deserialize)]
struct P2pTradesQuery {
    limit: Option<i64>,
}

/// A bot's simulated trades, newest first, with a summary over the same set.
async fn list_p2p_paper_trades(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(bot_id): Path<Uuid>,
    Query(query): Query<P2pTradesQuery>,
) -> ApiResponse<serde_json::Value> {
    enforce_limit(&state, &user, "list_p2p_paper_trades", 120).await?;
    let trades = state
        .pg
        .list_p2p_paper_trades(bot_id, &user.user_id, query.limit.unwrap_or(500))
        .await
        .map_err(internal_error)?;
    let summary = crate::p2p_paper::summarize(&trades);
    Ok(Json(json!({ "summary": summary, "trades": trades })))
}

/// Wipe a bot's trade history (owner-scoped) so a new config starts clean.
async fn reset_p2p_paper_trades(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(bot_id): Path<Uuid>,
) -> ApiResponse<serde_json::Value> {
    enforce_limit(&state, &user, "reset_p2p_paper_trades", 30).await?;
    if state
        .pg
        .get_p2p_paper_bot(bot_id, &user.user_id)
        .await
        .map_err(internal_error)?
        .is_none()
    {
        return Err(not_found("p2p paper bot not found"));
    }
    let removed = state
        .pg
        .reset_p2p_paper_trades(bot_id, &user.user_id)
        .await
        .map_err(internal_error)?;
    Ok(Json(json!({ "bot_id": bot_id, "removed": removed })))
}

/// Latest funding-rate arbitrage screen across every perp venue, filtered by
/// route kind and the venues the caller can trade on.
async fn get_funding_screen(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Query(query): Query<FundingQuery>,
) -> ApiResponse<crate::funding_screener::FundingView> {
    enforce_limit(&state, &user, "funding_screen", 120).await?;
    Ok(Json(state.funding_screener.view(&query).await))
}

/// Every Solana perpetual market from the latest funding cycle: price,
/// funding, volume and spread. Read from the cycle's cache, so it costs the
/// venue no extra requests.
async fn get_solana_perps_markets(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> ApiResponse<crate::funding_screener::VenueMarketsView> {
    enforce_limit(&state, &user, "solana_perps_markets", 120).await?;
    Ok(Json(state.funding_screener.solana_markets().await))
}

/// One funding route replayed on its real history under the carry manager's
/// rules, a trailing-average rule and plain holding, after every fee.
async fn get_funding_replay(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Query(query): Query<crate::funding_screener::ReplayQuery>,
) -> ApiResponse<crate::funding_screener::ReplayView> {
    enforce_limit(&state, &user, "funding_replay", 20).await?;
    state
        .funding_screener
        .replay(&query)
        .await
        .map(Json)
        .map_err(|e| bad_request(anyhow::anyhow!(e)))
}

#[derive(Debug, Deserialize)]
struct TerminalQuery {
    /// Assets in the funding matrix, most traded first.
    assets: Option<usize>,
}

/// Arbitrage terminal overview: funding matrix, venue health and every
/// screen's rows in one list. Read-only over the screens' latest cycles.
async fn get_terminal(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Query(query): Query<TerminalQuery>,
) -> ApiResponse<Value> {
    enforce_limit(&state, &user, "terminal", 60).await?;
    let inputs = state.funding_screener.terminal_inputs().await;
    let (latency, volatile, perp, dex) = tokio::join!(
        state.latency.snapshot(),
        state.volatile_screener.latest(),
        state.perp_spread_screener.latest(),
        state.dex_cex_screener.latest(),
    );
    Ok(Json(crate::terminal::overview(
        &inputs,
        &latency,
        &volatile,
        &perp,
        &dex,
        query.assets.unwrap_or(40).clamp(5, 120),
        state.funding_screener.history_days(),
    )))
}

#[derive(Debug, Deserialize)]
struct SpreadQuery {
    asset: String,
    mode: Option<String>,
}

/// Venue x venue spread grid for one asset (spot, perp or basis).
async fn get_terminal_spreads(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Query(query): Query<SpreadQuery>,
) -> ApiResponse<Value> {
    enforce_limit(&state, &user, "terminal_spreads", 60).await?;
    let mode = match query.mode.as_deref() {
        Some("perp") => "perp",
        Some("basis") => "basis",
        _ => "spot",
    };
    let inputs = state.funding_screener.terminal_inputs().await;
    Ok(Json(crate::terminal::spreads(&inputs, &query.asset, mode).await))
}

/// Latest single-venue triangular loops across the spot venues.
async fn get_triangular_screen(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> ApiResponse<crate::triangular_screener::TriangularSnapshot> {
    enforce_limit(&state, &user, "triangular_screen", 120).await?;
    Ok(Json(state.triangular_screener.latest().await))
}

/// Latest DEX-vs-CEX screen: aggregator quotes on seven EVM chains and Solana
/// against the best spot venue.
async fn get_dex_cex_screen(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> ApiResponse<crate::dex_cex_screener::DexCexSnapshot> {
    enforce_limit(&state, &user, "dex_cex_screen", 120).await?;
    Ok(Json(state.dex_cex_screener.latest().await))
}

/// The built-in DEX catalog: which chains, tokens and on-chain venues the
/// frontend can offer as presets.
///
/// Public, like the exchange list - it is static reference data with no user
/// content in it. Served from the bot rather than duplicated in the frontend so
/// that the addresses used to *price* a pool and the addresses shown in the
/// picker cannot drift apart; a catalog that disagrees with the adapter is a
/// venue that silently never quotes.
async fn dex_catalog() -> Json<serde_json::Value> {
    use crate::dex_catalog::{CHAINS, TOKENS, VENUES};
    Json(json!({
        "chains": CHAINS,
        "tokens": TOKENS,
        "venues": VENUES,
    }))
}

#[derive(Debug, Deserialize)]
pub struct DexVerifyRequest {
    #[serde(flatten)]
    pub selection: crate::dex_catalog::DexVenueSelection,
    /// Intended trade size in USD. Only affects the advisory gas-in-bps
    /// figure, never the pass/fail verdict.
    #[serde(default)]
    pub trade_notional_usd: Option<rust_decimal::Decimal>,
}

/// Quote a prospective DEX venue against a live RPC before it is saved.
///
/// Authenticated (unlike the catalog) because it performs outbound RPC calls on
/// the caller's behalf, so it is rate-limited work rather than a static read.
///
/// This is the endpoint that makes preset-driven DEX setup trustworthy. A
/// misconfigured on-chain venue does not error at run time - it just never
/// quotes - so the check has to happen at setup, while the operator is still
/// looking at the form. See [`crate::dex_verify`].
async fn verify_dex_venue(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Json(request): Json<DexVerifyRequest>,
) -> ApiResponse<serde_json::Value> {
    enforce_limit(&state, &user, "dex_verify", 120).await?;
    // Price gas in USD through the chain's gas token so the report shows a real
    // cost rather than the static per-chain estimate.
    let native_price = match crate::dex_catalog::native_price_symbol(request.selection.chain_id) {
        Some(symbol) => crate::gas_oracle::native_price_usd_verifying(symbol).await,
        None => None,
    };
    let report = crate::dex_verify::verify_selection(
        &request.selection,
        request.trade_notional_usd,
        native_price,
    )
    .await;
    Ok(Json(
        serde_json::to_value(report).unwrap_or_else(|_| json!({ "ok": false })),
    ))
}

/// Resolve a chain + venue + pair selection into verified, ready-to-save
/// on-chain venues.
///
/// The bulk endpoint behind the bot form's DEX picker. Same guarantee as
/// `/dex/verify` - nothing comes back with a config unless it quoted against a
/// live RPC - but shaped around what a bot already knows (its pairs, its trade
/// size) instead of one pool at a time. See [`crate::dex_plan`].
///
/// Rate-limited more tightly than the single-venue check because one call can
/// fan out to a dozen live quotes.
async fn plan_dex_venues(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Json(request): Json<crate::dex_plan::DexPlanRequest>,
) -> ApiResponse<crate::dex_plan::DexPlan> {
    enforce_limit(&state, &user, "dex_plan", 60).await?;
    Ok(Json(crate::dex_plan::plan(&request).await))
}

fn build_cors_layer() -> Result<Option<CorsLayer>> {
    let raw = match std::env::var("ARB_CORS_ORIGINS") {
        Ok(value) => value,
        Err(_) => return Ok(None),
    };

    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }

    let layer = CorsLayer::new()
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PATCH,
            Method::DELETE,
            Method::OPTIONS,
        ])
        .allow_headers([header::AUTHORIZATION, header::CONTENT_TYPE])
        .allow_credentials(true);

    let layer = if trimmed == "*" {
        layer
            .allow_origin(AllowOrigin::predicate(|_, _| true))
            .allow_credentials(false)
    } else {
        let origins: Vec<HeaderValue> = trimmed
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| {
                HeaderValue::from_str(value)
                    .with_context(|| format!("invalid CORS origin '{value}'"))
            })
            .collect::<Result<Vec<_>>>()?;
        layer.allow_origin(origins)
    };

    Ok(Some(layer))
}

async fn health() -> Json<serde_json::Value> {
    Json(json!({"status": "ok"}))
}

async fn list_exchanges() -> Json<serde_json::Value> {
    use crate::exchanges::ExchangeFactory;
    let exchanges: Vec<serde_json::Value> = ExchangeFactory::all_exchanges()
        .into_iter()
        .map(|t| {
            let caps = ExchangeFactory::capabilities(&t);
            json!({
                "type": t,
                "capabilities": caps,
                "can_trade": caps.can_trade(),
            })
        })
        .collect();
    Json(json!({
        "exchanges": ExchangeFactory::trading_exchanges(),
        "all": exchanges,
    }))
}

async fn list_accounts(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> ApiResponse<Vec<ExchangeAccountResponse>> {
    enforce_limit(&state, &user, "list_accounts", 120).await?;
    let rows = state
        .pg
        .list_exchange_accounts(&user.user_id)
        .await
        .map_err(internal_error)?;
    let accounts = rows
        .iter()
        .map(|row| row.to_response())
        .collect::<Result<Vec<_>>>()
        .map_err(internal_error)?;
    Ok(Json(accounts))
}

// Account mutation/reveal is no longer routed — exchange keys are managed in the
// AgonTrade Vault and only listed here. Kept for reference / future re-use.
#[allow(dead_code)]
async fn create_account(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Json(request): Json<CreateExchangeAccountRequest>,
) -> ApiResponse<ExchangeAccountResponse> {
    enforce_limit(&state, &user, "create_account", 30).await?;

    // Tier cap: number of connected exchange accounts.
    let ent = entitlement_for(&state, &user).await;
    let existing = state
        .pg
        .list_exchange_accounts(&user.user_id)
        .await
        .map_err(internal_error)?;
    if existing.len() as u32 >= ent.limits.max_exchange_accounts {
        return Err(tier_limited(
            "exchange accounts",
            existing.len(),
            ent.limits.max_exchange_accounts,
            ent.tier,
        ));
    }

    let stored = request.into_stored(&user.user_id).map_err(bad_request)?;
    state
        .pg
        .upsert_exchange_account(&stored)
        .await
        .map_err(internal_error)?;
    Ok(Json(stored.to_response().map_err(internal_error)?))
}

#[allow(dead_code)]
async fn get_account(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(account_id): Path<Uuid>,
) -> ApiResponse<DecryptedExchangeAccountResponse> {
    enforce_limit(&state, &user, "get_account", 60).await?;

    let stored = state
        .pg
        .get_exchange_account(&user.user_id, account_id)
        .await
        .map_err(internal_error)?
        .ok_or_else(|| not_found("account not found"))?;

    let decrypted = stored.decrypt().map_err(internal_error)?;
    Ok(Json(decrypted.to_response()))
}

#[allow(dead_code)]
async fn delete_account(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(account_id): Path<Uuid>,
) -> ApiResponse<Value> {
    enforce_limit(&state, &user, "delete_account", 30).await?;

    let referenced = state
        .pg
        .profiles_referencing_account(&user.user_id, account_id)
        .await
        .map_err(internal_error)?;
    if !referenced.is_empty() {
        return Err(bad_request(anyhow::anyhow!(
            "account is in use by profile(s): {}. Detach the account from those profiles before deleting.",
            referenced.join(", ")
        )));
    }

    let deleted = state
        .pg
        .delete_exchange_account(&user.user_id, account_id)
        .await
        .map_err(internal_error)?;
    if !deleted {
        return Err(not_found("account not found"));
    }
    Ok(Json(json!({ "deleted": true })))
}

#[allow(dead_code)]
async fn rotate_account_credentials(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(account_id): Path<Uuid>,
    Json(request): Json<RotateCredentialsRequest>,
) -> ApiResponse<ExchangeAccountResponse> {
    enforce_limit(&state, &user, "rotate_account", 30).await?;

    if request.api_key.trim().is_empty() || request.secret_key.trim().is_empty() {
        return Err(bad_request(anyhow::anyhow!(
            "api_key and secret_key are required"
        )));
    }

    let credentials = request.encrypt().map_err(bad_request)?;
    let updated = state
        .pg
        .rotate_exchange_account_credentials(
            &user.user_id,
            account_id,
            &credentials.api_key_encrypted,
            &credentials.secret_key_encrypted,
            credentials.passphrase_encrypted.as_deref(),
            now_ms(),
        )
        .await
        .map_err(internal_error)?;
    if !updated {
        return Err(not_found("account not found"));
    }

    let stored = state
        .pg
        .get_exchange_account(&user.user_id, account_id)
        .await
        .map_err(internal_error)?
        .ok_or_else(|| not_found("account not found"))?;
    Ok(Json(stored.to_response().map_err(internal_error)?))
}

#[allow(dead_code)]
async fn update_account(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(account_id): Path<Uuid>,
    Json(request): Json<UpdateExchangeAccountRequest>,
) -> ApiResponse<ExchangeAccountResponse> {
    enforce_limit(&state, &user, "update_account", 30).await?;

    let existing = state
        .pg
        .get_exchange_account(&user.user_id, account_id)
        .await
        .map_err(internal_error)?
        .ok_or_else(|| not_found("account not found"))?;

    let stored = request
        .into_stored(&user.user_id, account_id, existing.created_at_ms)
        .map_err(bad_request)?;
    state
        .pg
        .upsert_exchange_account(&stored)
        .await
        .map_err(internal_error)?;

    Ok(Json(stored.to_response().map_err(internal_error)?))
}

/// The caller's subscription tier, caps, and current usage — drives the
/// "Free plan: 1/1 bots" display in the dashboard panel.
async fn get_entitlement(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> ApiResponse<Value> {
    enforce_limit(&state, &user, "entitlement", 120).await?;
    let ent = entitlement_for(&state, &user).await;
    let profiles = state
        .pg
        .list_arbitrage_profiles(&user.user_id)
        .await
        .map_err(internal_error)?;
    let accounts = state
        .pg
        .list_exchange_accounts(&user.user_id)
        .await
        .map_err(internal_error)?;
    let active = profiles.iter().filter(|p| p.is_active).count();

    Ok(Json(json!({
        "tier": ent.tier.label(),
        "risk_acknowledged": ent.risk_acknowledged,
        "limits": {
            "max_profiles": ent.limits.max_profiles,
            "max_active_profiles": ent.limits.max_active_profiles,
            "max_exchange_accounts": ent.limits.max_exchange_accounts,
            "max_trade_notional_usd": ent.limits.max_trade_notional_usd.to_string(),
            "allow_live": ent.limits.allow_live,
        },
        "usage": {
            "profiles": profiles.len(),
            "active_profiles": active,
            "exchange_accounts": accounts.len(),
        }
    })))
}

async fn list_profiles(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> ApiResponse<Vec<ArbitrageProfileResponse>> {
    enforce_limit(&state, &user, "list_profiles", 120).await?;
    let rows = state
        .pg
        .list_arbitrage_profiles(&user.user_id)
        .await
        .map_err(internal_error)?;
    let profiles = rows
        .iter()
        .map(|row| row.to_response())
        .collect::<Result<Vec<_>>>()
        .map_err(internal_error)?;
    Ok(Json(profiles))
}

async fn upsert_profile(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Json(request): Json<CreateArbitrageProfileRequest>,
) -> ApiResponse<ArbitrageProfileResponse> {
    enforce_limit(&state, &user, "upsert_profile", 30).await?;

    let existing = if let Some(profile_id) = request.profile_id {
        state
            .pg
            .get_arbitrage_profile(&user.user_id, profile_id)
            .await
            .map_err(internal_error)?
    } else {
        None
    };

    // --- Tier enforcement -------------------------------------------------
    let ent = entitlement_for(&state, &user).await;

    // Per-trade notional ceiling (applies to create and update).
    check_notional_within_tier(&request.symbols, &ent)?;

    // Live (real-money) profiles need a live-capable tier + risk ack.
    let is_live = request
        .metadata
        .as_ref()
        .map(metadata_is_live)
        .unwrap_or(false);
    if is_live {
        check_live_allowed(&ent)?;
    }

    // Count caps need the user's current profiles (only when creating or when
    // this upsert would leave the profile active).
    if existing.is_none() || request.is_active {
        let all = state
            .pg
            .list_arbitrage_profiles(&user.user_id)
            .await
            .map_err(internal_error)?;

        if existing.is_none() && all.len() as u32 >= ent.limits.max_profiles {
            return Err(tier_limited(
                "arbitrage bots",
                all.len(),
                ent.limits.max_profiles,
                ent.tier,
            ));
        }

        if request.is_active {
            let active = all
                .iter()
                .filter(|p| p.is_active && Some(p.profile_id) != request.profile_id)
                .count();
            if active as u32 >= ent.limits.max_active_profiles {
                return Err(tier_limited(
                    "active arbitrage bots",
                    active,
                    ent.limits.max_active_profiles,
                    ent.tier,
                ));
            }
        }
    }

    let mut stored = request.into_stored(&user.user_id).map_err(bad_request)?;
    if let Some(existing) = existing {
        stored.created_at_ms = existing.created_at_ms;
    }

    state
        .pg
        .upsert_arbitrage_profile(&stored)
        .await
        .map_err(internal_error)?;
    state
        .manager
        .sync_profile(stored.clone())
        .await
        .map_err(internal_error)?;

    Ok(Json(stored.to_response().map_err(internal_error)?))
}

async fn delete_profile(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(profile_id): Path<Uuid>,
) -> ApiResponse<Value> {
    enforce_limit(&state, &user, "delete_profile", 30).await?;

    // Confirm the profile belongs to this user before tearing anything down.
    let profile = state
        .pg
        .get_arbitrage_profile(&user.user_id, profile_id)
        .await
        .map_err(internal_error)?
        .ok_or_else(|| not_found("profile not found"))?;

    // Stop the running bot first so the runtime task drains cleanly before
    // the underlying row goes away.
    state
        .manager
        .stop_profile(profile.profile_id)
        .await
        .map_err(internal_error)?;

    let deleted = state
        .pg
        .delete_arbitrage_profile(&user.user_id, profile_id)
        .await
        .map_err(internal_error)?;
    if !deleted {
        return Err(not_found("profile not found"));
    }
    Ok(Json(json!({ "deleted": true })))
}

async fn set_profile_activation(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(profile_id): Path<Uuid>,
    Json(request): Json<ActivationRequest>,
) -> ApiResponse<ArbitrageProfileResponse> {
    enforce_limit(&state, &user, "activate_profile", 30).await?;
    let mut profile = state
        .pg
        .get_arbitrage_profile(&user.user_id, profile_id)
        .await
        .map_err(internal_error)?
        .ok_or_else(|| not_found("profile not found"))?;

    // Tier enforcement only matters when turning a profile ON.
    if request.is_active && !profile.is_active {
        let ent = entitlement_for(&state, &user).await;

        // Active-profile cap (this profile isn't active yet, so count the rest).
        let active = state
            .pg
            .list_arbitrage_profiles(&user.user_id)
            .await
            .map_err(internal_error)?
            .iter()
            .filter(|p| p.is_active && p.profile_id != profile_id)
            .count();
        if active as u32 >= ent.limits.max_active_profiles {
            return Err(tier_limited(
                "active arbitrage bots",
                active,
                ent.limits.max_active_profiles,
                ent.tier,
            ));
        }

        // Live profiles need a live-capable tier + risk acknowledgement.
        let is_live = serde_json::from_str::<Value>(&profile.metadata_json)
            .ok()
            .as_ref()
            .map(metadata_is_live)
            .unwrap_or(false);
        if is_live {
            check_live_allowed(&ent)?;
        }
    }

    profile.is_active = request.is_active;
    profile.updated_at_ms = now_ms();
    state
        .pg
        .upsert_arbitrage_profile(&profile)
        .await
        .map_err(internal_error)?;
    state
        .manager
        .sync_profile(profile.clone())
        .await
        .map_err(internal_error)?;

    Ok(Json(profile.to_response().map_err(internal_error)?))
}

#[derive(Debug, Deserialize)]
pub struct TradesQuery {
    pub profile_id: Option<Uuid>,
    pub symbol: Option<String>,
    pub status: Option<String>,
    pub before: Option<i64>,
    pub limit: Option<i64>,
}

#[derive(Debug, Serialize)]
struct TradesPage {
    trades: Vec<TradeRow>,
    next_cursor: Option<i64>,
}

async fn list_trades(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Query(query): Query<TradesQuery>,
) -> ApiResponse<TradesPage> {
    enforce_limit(&state, &user, "list_trades", 120).await?;
    let filter = TradeFilter {
        profile_id: query.profile_id,
        symbol: query.symbol,
        status: query.status,
        before_trade_id: query.before,
        limit: query.limit.unwrap_or(50),
    };
    let trades = state
        .pg
        .list_trades(&user.user_id, filter)
        .await
        .map_err(internal_error)?;
    let next_cursor = trades.last().map(|row| row.trade_id);
    Ok(Json(TradesPage {
        trades,
        next_cursor,
    }))
}

#[derive(Debug, Deserialize)]
pub struct PredictionQuery {
    /// Only return opportunities whose net edge (after fee) clears this many
    /// bps. Defaults to 0 (all recorded).
    pub min_net_edge_bps: Option<rust_decimal::Decimal>,
    pub limit: Option<i64>,
    /// Scope the feed to one of the caller's own bots. Omit for the whole feed
    /// (including the system-wide env scanner's rows).
    pub bot_id: Option<Uuid>,
}

#[derive(Debug, Serialize)]
struct PredictionPage {
    opportunities: Vec<PredictionOpportunityRow>,
}

#[derive(Debug, Deserialize)]
pub struct StrategyEventQuery {
    /// Narrow to one strategy: `dip_arb`, `smart_money` or `trend`.
    pub strategy: Option<String>,
    pub limit: Option<i64>,
}

/// Recent events from the non-arb Polymarket strategies (dip-arb legs,
/// copy-trade decisions, trend entries/exits). Each row carries a `paper` flag
/// — paper and live rows share the table, so any client aggregating PnL must
/// filter on it.
async fn list_polymarket_events(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Query(query): Query<StrategyEventQuery>,
) -> ApiResponse<Vec<serde_json::Value>> {
    enforce_limit(&state, &user, "list_polymarket_events", 120).await?;
    let events = state
        .pg
        .list_polymarket_events(query.strategy.as_deref(), query.limit.unwrap_or(100))
        .await
        .map_err(internal_error)?;
    Ok(Json(events))
}

/// Operator-facing readiness check for the Polymarket live path: balances plus
/// every ERC-20 allowance and ERC-1155 approval the venue needs.
///
/// Worth its own endpoint because the failure it catches is invisible
/// otherwise: without approvals the CLOB accepts orders that then never
/// settle, so the bot looks healthy while trading nothing.
///
/// Opt-in via `POLYMARKET_READINESS_ENDPOINT`. The Polymarket operator wallet
/// is a single server-side account shared by the whole service, not a
/// per-user one, and this service has no admin role to scope the response to —
/// so exposing that wallet's address and balances to every authenticated
/// caller is off unless an operator explicitly turns it on.
async fn polymarket_readiness(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> ApiResponse<serde_json::Value> {
    enforce_limit(&state, &user, "polymarket_readiness", 30).await?;
    let exposed = std::env::var("POLYMARKET_READINESS_ENDPOINT")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false);
    if !exposed {
        return Err((
            StatusCode::NOT_FOUND,
            Json(ApiErrorBody {
                error: "not_found".into(),
                message: "polymarket readiness endpoint disabled \
                          (set POLYMARKET_READINESS_ENDPOINT=true to expose it)"
                    .into(),
            }),
        ));
    }
    let Some(cfg) = crate::exchanges::polymarket_exec::PolymarketLiveConfig::from_env() else {
        return Ok(Json(serde_json::json!({
            "configured": false,
            "reason": "operator credentials not configured (POLYMARKET_OPERATOR_KEY, \
                       POLYMARKET_API_KEY/SECRET/PASSPHRASE, POLYMARKET_RPC_URL)",
        })));
    };
    let live_enabled = cfg.live_enabled;
    let onchain = crate::exchanges::polymarket_onchain::PolymarketOnchain::new(cfg);
    let status = onchain
        .check_ready(rust_decimal::Decimal::from(10u32))
        .await
        .map_err(|e| internal_error(anyhow::anyhow!("{e}")))?;
    let allowances = onchain
        .check_allowances()
        .await
        .map_err(|e| internal_error(anyhow::anyhow!("{e}")))?;
    Ok(Json(serde_json::json!({
        "configured": true,
        "live_enabled": live_enabled,
        "ready": status.ready,
        "issues": status.issues,
        "balances": status.balances,
        "allowances": allowances,
    })))
}

#[derive(Debug, Deserialize)]
pub struct DelegationRequest {
    /// The caller's Polymarket deposit wallet (funder) address.
    pub deposit_wallet: String,
}

/// The user's non-custodial delegation status (custody model D3): which deposit
/// wallet they've delegated, the platform **session-signer address** they must
/// authorize on-chain, and whether the signing path is verified enough to arm.
///
/// This never exposes any key — the deposit wallet and session-signer address
/// are public, and the authorization itself lives on-chain in the user's wallet.
async fn get_polymarket_delegation(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> ApiResponse<serde_json::Value> {
    enforce_limit(&state, &user, "get_polymarket_delegation", 60).await?;
    let delegation = state
        .pg
        .active_polymarket_delegation(&user.user_id)
        .await
        .map_err(internal_error)?;
    let house = crate::exchanges::polymarket_exec::PolymarketLiveConfig::from_env();
    let session_signer = house
        .as_ref()
        .map(|c| format!("0x{}", hex::encode(c.operator_address)));
    Ok(Json(serde_json::json!({
        "delegated": delegation.is_some(),
        "deposit_wallet": delegation.as_ref().map(|(w, _)| w.clone()),
        "signature_type": delegation.as_ref().map(|(_, s)| *s),
        // The address the user authorizes on-chain to trade (never withdraw).
        "session_signer": session_signer,
        // Live arb via this delegation is armed only when all are true.
        "live_enabled": house.as_ref().map(|c| c.live_enabled).unwrap_or(false),
        "delegation_verified": house.as_ref().map(|c| c.delegation_verified).unwrap_or(false),
    })))
}

/// Record (or replace) the caller's non-custodial delegation. The user has
/// authorized the platform session signer on-chain to trade against this
/// deposit wallet; this stores the pointer so the per-user bot runner can
/// resolve their live authority. Placing an order still requires the bot to be
/// non-paper, live enabled, and the signing path verified.
async fn upsert_polymarket_delegation(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Json(req): Json<DelegationRequest>,
) -> ApiResponse<serde_json::Value> {
    enforce_limit(&state, &user, "upsert_polymarket_delegation", 20).await?;
    // Reject anything that isn't a well-formed 20-byte address up front.
    let deposit = crate::exchanges::polymarket_sign::parse_address(req.deposit_wallet.trim())
        .map_err(|e| bad_request(anyhow::anyhow!("invalid deposit wallet: {e}")))?;
    let deposit_hex = format!("0x{}", hex::encode(deposit));
    let house = crate::exchanges::polymarket_exec::PolymarketLiveConfig::from_env();
    let session_signer = house
        .as_ref()
        .map(|c| format!("0x{}", hex::encode(c.operator_address)))
        .unwrap_or_default();
    // POLY_1271 (deposit wallet) is the only supported per-user signature type.
    state
        .pg
        .upsert_polymarket_delegation(&user.user_id, &deposit_hex, &session_signer, 3)
        .await
        .map_err(internal_error)?;
    Ok(Json(serde_json::json!({
        "delegated": true,
        "deposit_wallet": deposit_hex,
        "session_signer": session_signer,
        "note": "Authorize this session_signer on-chain in your deposit wallet (trade-only). \
                 It cannot withdraw your funds.",
    })))
}

/// Soft-revoke the caller's delegation. They should also revoke on-chain.
async fn delete_polymarket_delegation(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> ApiResponse<serde_json::Value> {
    enforce_limit(&state, &user, "delete_polymarket_delegation", 20).await?;
    let revoked = state
        .pg
        .revoke_polymarket_delegation(&user.user_id)
        .await
        .map_err(internal_error)?;
    Ok(Json(serde_json::json!({ "revoked": revoked })))
}

/// Latest Polymarket prediction-arb opportunities found by the background
/// scanner. Market observations, so the unscoped feed is shared; passing
/// `bot_id` narrows it to the caller's own bot (owner-checked in the query).
async fn list_prediction_opportunities(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Query(query): Query<PredictionQuery>,
) -> ApiResponse<PredictionPage> {
    enforce_limit(&state, &user, "list_prediction_opportunities", 120).await?;
    let opportunities = state
        .pg
        .list_prediction_opportunities(
            query.limit.unwrap_or(50),
            query
                .min_net_edge_bps
                .unwrap_or(rust_decimal::Decimal::ZERO),
            query.bot_id,
            query.bot_id.map(|_| user.user_id.as_str()),
        )
        .await
        .map_err(internal_error)?;
    Ok(Json(PredictionPage { opportunities }))
}

#[derive(Debug, Deserialize)]
pub struct EdgeSummaryQuery {
    /// Look-back window in hours (default 168 = 7 days).
    pub hours: Option<i64>,
    /// Net depth edge (bps) an episode must clear to count as profitable
    /// (default 0 — any positive fee-adjusted depth edge).
    pub min_depth_edge_bps: Option<rust_decimal::Decimal>,
}

/// The Phase-0 verdict: does a fillable, fee-clearing arb actually exist in the
/// recorded scanner data, and how often? Aggregates market-wide observations
/// into episodes and reports depth edge (honest, real-sized) vs touch edge
/// (optimistic, first-share) plus how long opportunities persist. Read-only —
/// this is how you decide whether wiring live execution is worth the risk.
async fn prediction_edge_summary(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Query(query): Query<EdgeSummaryQuery>,
) -> ApiResponse<serde_json::Value> {
    enforce_limit(&state, &user, "prediction_edge_summary", 60).await?;
    let summary = state
        .pg
        .prediction_edge_summary(
            query.hours.unwrap_or(168),
            query
                .min_depth_edge_bps
                .unwrap_or(rust_decimal::Decimal::ZERO),
        )
        .await
        .map_err(internal_error)?;
    Ok(Json(summary))
}

/// Start the standard, no-money-down comparison run.  The names are stable so
/// repeated clicks resume the same measurements instead of fragmenting them
/// across a new bot on every click.
async fn quick_start_paper_tests(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> ApiResponse<serde_json::Value> {
    enforce_limit(&state, &user, "quick_start_paper_tests", 20).await?;
    const P2P_NAME: &str = "Quick P2P paper test";
    const POLYMARKET_NAME: &str = "Quick Polymarket paper test";
    let now = now_ms();

    let p2p = state
        .pg
        .list_p2p_paper_bots(&user.user_id)
        .await
        .map_err(internal_error)?
        .into_iter()
        .find(|bot| bot.name == P2P_NAME);
    let p2p = match p2p {
        Some(mut bot) => {
            if !bot.is_active {
                state.pg
                    .set_p2p_paper_bot_active(bot.bot_id, &user.user_id, true)
                    .await
                    .map_err(internal_error)?;
                bot.is_active = true;
            }
            bot
        }
        None => {
            let bot = crate::p2p_paper::P2pPaperBot {
                bot_id: Uuid::new_v4(),
                user_id: user.user_id.clone(),
                name: P2P_NAME.to_string(),
                is_active: true,
                config: crate::p2p_paper::P2pPaperConfig::default(),
                created_at_ms: now,
                updated_at_ms: now,
            };
            state.pg.upsert_p2p_paper_bot(&bot).await.map_err(internal_error)?;
            bot
        }
    };

    let prediction = state
        .pg
        .list_prediction_bots(&user.user_id)
        .await
        .map_err(internal_error)?
        .into_iter()
        .find(|bot| bot.name == POLYMARKET_NAME);
    let prediction = match prediction {
        Some(mut bot) => {
            if !bot.is_active || !bot.paper {
                // A quick test is always detect-only, including when a bot
                // with this stable name had previously been made live.
                bot.is_active = true;
                bot.paper = true;
                bot.updated_at_ms = now;
                state
                    .pg
                    .upsert_prediction_bot(&bot)
                    .await
                    .map_err(internal_error)?;
            }
            bot
        }
        None => {
            let bot = crate::prediction::PredictionBot {
                bot_id: Uuid::new_v4(),
                user_id: user.user_id.clone(),
                name: POLYMARKET_NAME.to_string(),
                is_active: true,
                paper: true,
                config: crate::prediction::PredictionArbConfig::default(),
                created_at_ms: now,
                updated_at_ms: now,
            };
            state.pg.upsert_prediction_bot(&bot).await.map_err(internal_error)?;
            bot
        }
    };

    Ok(Json(json!({
        "p2p_bot_id": p2p.bot_id,
        "prediction_bot_id": prediction.bot_id,
        "paper": true,
    })))
}

/// Paper-performance roll-up for one user-owned prediction bot.  These are
/// expected, fee-adjusted results from recorded fillable opportunities, not
/// realized trade PnL: paper prediction bots intentionally never place orders.
async fn prediction_bot_performance(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(bot_id): Path<Uuid>,
) -> ApiResponse<serde_json::Value> {
    enforce_limit(&state, &user, "prediction_bot_performance", 120).await?;
    let summary = state
        .pg
        .prediction_bot_performance(bot_id, &user.user_id)
        .await
        .map_err(internal_error)?;
    Ok(Json(summary))
}

async fn list_prediction_bots(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> ApiResponse<Vec<crate::prediction::PredictionBot>> {
    enforce_limit(&state, &user, "list_prediction_bots", 120).await?;
    let bots = state
        .pg
        .list_prediction_bots(&user.user_id)
        .await
        .map_err(internal_error)?;
    Ok(Json(bots))
}

/// Create or update a prediction bot. On update the caller must own the bot
/// (guards against overwriting someone else's by guessing its id).
async fn upsert_prediction_bot(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Json(req): Json<crate::prediction::PredictionBotRequest>,
) -> ApiResponse<crate::prediction::PredictionBot> {
    enforce_limit(&state, &user, "upsert_prediction_bot", 60).await?;
    let name = req.name.trim();
    if name.is_empty() {
        return Err(bad_request(anyhow::anyhow!("name is required")));
    }
    let now = now_ms();
    let (bot_id, created_at_ms) = match req.bot_id {
        Some(id) => {
            let existing = state
                .pg
                .get_prediction_bot(id, &user.user_id)
                .await
                .map_err(internal_error)?
                .ok_or_else(|| not_found("prediction bot not found"))?;
            (id, existing.created_at_ms)
        }
        None => (Uuid::new_v4(), now),
    };
    let bot = crate::prediction::PredictionBot {
        bot_id,
        user_id: user.user_id.clone(),
        name: name.to_string(),
        is_active: req.is_active,
        paper: req.paper,
        config: req.config,
        created_at_ms,
        updated_at_ms: now,
    };
    state
        .pg
        .upsert_prediction_bot(&bot)
        .await
        .map_err(internal_error)?;
    Ok(Json(bot))
}

async fn set_prediction_bot_activation(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(bot_id): Path<Uuid>,
    Json(req): Json<ActivationRequest>,
) -> ApiResponse<serde_json::Value> {
    enforce_limit(&state, &user, "prediction_bot_activation", 60).await?;
    let updated = state
        .pg
        .set_prediction_bot_active(bot_id, &user.user_id, req.is_active)
        .await
        .map_err(internal_error)?;
    if !updated {
        return Err(not_found("prediction bot not found"));
    }
    Ok(Json(
        json!({ "bot_id": bot_id, "is_active": req.is_active }),
    ))
}

async fn delete_prediction_bot(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(bot_id): Path<Uuid>,
) -> ApiResponse<serde_json::Value> {
    enforce_limit(&state, &user, "delete_prediction_bot", 60).await?;
    let deleted = state
        .pg
        .delete_prediction_bot(bot_id, &user.user_id)
        .await
        .map_err(internal_error)?;
    if !deleted {
        return Err(not_found("prediction bot not found"));
    }
    Ok(Json(json!({ "deleted": bot_id })))
}

#[derive(Debug, Deserialize)]
pub struct CarryPositionsQuery {
    pub profile_id: Option<Uuid>,
    /// Filter by status: `"open"` or `"closed"`. Omit for both.
    pub status: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Debug, Serialize)]
struct CarryPositionsPage {
    positions: Vec<CarryPositionRow>,
    /// Convenience totals for the dashboard header.
    open_count: usize,
    total_accrued_funding_usd: String,
}

// Cash-and-carry has been removed from the arbitrage product; the endpoint is
// unrouted. Handler retained (unrouted) to avoid churning the carry modules now.
#[allow(dead_code)]
async fn list_carry_positions(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Query(query): Query<CarryPositionsQuery>,
) -> ApiResponse<CarryPositionsPage> {
    enforce_limit(&state, &user, "list_carry_positions", 120).await?;
    let positions = state
        .pg
        .list_carry_positions(
            &user.user_id,
            query.profile_id,
            query.status,
            query.limit.unwrap_or(100),
        )
        .await
        .map_err(internal_error)?;
    let open_count = positions.iter().filter(|p| p.status == "open").count();
    let total_accrued: rust_decimal::Decimal =
        positions.iter().map(|p| p.accrued_funding_usd).sum();
    Ok(Json(CarryPositionsPage {
        positions,
        open_count,
        total_accrued_funding_usd: total_accrued.to_string(),
    }))
}

/// `GET /api/v1/metrics` — account-wide arbitrage performance: realized PnL
/// (instant spread trades + cash-and-carry funding), win rate, profit factor,
/// drawdown, monthly/annual returns, and return-on-capital. JSON shape mirrors
/// the trading-bot service's metrics so the dashboard can combine them.
/// `GET /api/v1/observability` — where this service's network cost is going.
///
/// The traffic incident that motivated these counters was diagnosed by
/// packet-counting on the host, which could say the container pulled tens of GB
/// but not which venue, subsystem, or duplicated stream produced it. This
/// endpoint answers that from inside the process: how many shared feeds are
/// running, how many duplicate connections the registry avoided opening, how
/// many requests and bytes each venue accounted for, how often the metadata
/// caches are actually hitting, and how many scanner cycles have run.
async fn get_observability(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> ApiResponse<Value> {
    enforce_limit(&state, &user, "observability", 60).await?;

    let counters = telemetry::snapshot(quote_feed::active_feeds());
    let (latency_venues, latency_endpoints) = state.latency.catalog_summary();

    Ok(Json(json!({
        "feeds": counters.feeds,
        "caches": counters.caches,
        "venues": counters.venues,
        "scanner_runs": counters.scanner_runs,
        // Which expensive subsystems are actually running. Reading this next to
        // the counters is how an operator confirms a deployment is in the
        // intended production-safe posture rather than inferring it from env.
        "workers": {
            "profiles_enabled": crate::service::profiles_enabled(
                std::env::var("ARB_RUN_PROFILES").ok().as_deref(),
            ),
            "latency_monitor_enabled": !LatencyMonitor::is_disabled(),
            "latency_catalog": { "venues": latency_venues, "endpoints": latency_endpoints },
        },
    })))
}

async fn get_metrics(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> ApiResponse<Value> {
    enforce_limit(&state, &user, "get_metrics", 120).await?;
    let monthly_trades = state
        .pg
        .monthly_trade_metrics(&user.user_id)
        .await
        .map_err(internal_error)?;
    // All carry positions (open + closed) for funding PnL + capital base.
    let carry = state
        .pg
        .list_carry_positions(&user.user_id, None, None, 500)
        .await
        .map_err(internal_error)?;

    let metrics = crate::analytics::compute_arb_metrics(&monthly_trades, &carry, now_ms());
    Ok(Json(json!({
        "user_id": user.user_id,
        "source": "arbitrage",
        "metrics": metrics,
    })))
}

/// Optional scoping for `GET /state`. The dashboard renders one bot at a time,
/// so it names that bot and gets only its near-miss and activity history back
/// instead of every bot's.
#[derive(Debug, Default, Deserialize)]
struct StateQuery {
    profile_id: Option<String>,
}

async fn get_state(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Query(query): Query<StateQuery>,
) -> ApiResponse<Value> {
    enforce_limit(&state, &user, "get_state", 240).await?;
    let profile_filter = query
        .profile_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let snapshot = state
        .redis
        .read_snapshot(&user.user_id, profile_filter)
        .await
        .map_err(internal_error)?;
    match snapshot {
        Some(snapshot) => {
            Ok(Json(serde_json::to_value(snapshot).map_err(|error| {
                internal_error(anyhow::anyhow!(error.to_string()))
            })?))
        }
        None => Ok(Json(Value::Null)),
    }
}

#[derive(Debug, Deserialize)]
pub struct LatencyQuery {
    /// When `true`, run a fresh probe sweep inline before responding instead of
    /// returning the last cached sweep. Heavier — guarded by a tighter rate cap.
    #[serde(default)]
    pub refresh: bool,
}

/// `GET /api/v1/latency` — round-trip latency from the arbitrage service to each
/// supported exchange REST endpoint and blockchain RPC. The service races
/// several candidate endpoints (regional mirrors / alternate RPC providers) per
/// venue and **auto-selects the fastest healthy one**; the response carries the
/// selected endpoint plus every candidate's rolling stats (last / min / avg /
/// p50 / p95 / max, success rate), grouped by `category` (`exchange` vs
/// `blockchain`). Pass `?refresh=true` to force a fresh measurement first.
async fn get_latency(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Query(query): Query<LatencyQuery>,
) -> ApiResponse<Value> {
    // A forced refresh fans out to every venue, so cap it harder than the plain
    // cached read.
    let action = if query.refresh {
        "latency_refresh"
    } else {
        "latency"
    };
    let cap = if query.refresh { 12 } else { 120 };
    enforce_limit(&state, &user, action, cap).await?;

    if query.refresh {
        state.latency.measure_once().await;
    }

    let venues = state.latency.snapshot().await;
    let exchanges: Vec<&_> = venues.iter().filter(|v| v.category == "exchange").collect();
    let blockchains: Vec<&_> = venues
        .iter()
        .filter(|v| v.category == "blockchain")
        .collect();
    let (total_venues, total_endpoints) = state.latency.catalog_summary();
    let optimized = venues.iter().filter(|v| v.selected_url.is_some()).count();

    Ok(Json(json!({
        "generated_at_ms": now_ms(),
        "summary": {
            "venues": total_venues,
            "endpoints": total_endpoints,
            "optimized": optimized,
            "exchanges": exchanges.len(),
            "blockchains": blockchains.len(),
            // When true, on-chain read calls are actively routed through the
            // optimizer's fastest healthy RPC per chain (ARB_AUTO_RPC).
            "auto_rpc": crate::latency::auto_rpc_enabled(),
            // When true, CEX REST adapters adopt the optimizer's fastest
            // measured base URL at construction (ARB_AUTO_CEX_ENDPOINT).
            "auto_cex_endpoint": crate::latency::auto_cex_endpoint_enabled(),
        },
        "exchanges": exchanges,
        "blockchains": blockchains,
    })))
}

#[derive(Debug, Serialize)]
struct AutoSweepSettingsResponse {
    account_id: Uuid,
    enabled: bool,
    target_stable: String,
    threshold_usd: String,
    min_notional_usd: String,
    min_reserves: Value,
    excluded_assets: Value,
    min_sell_prices: Value,
    breakeven_safety_bps: String,
    taker_fee_bps_override: Option<String>,
    sweep_interval_secs: i64,
    min_hold_age_secs: i64,
    convert_style: String,
    maker_ttl_secs: i64,
    updated_at_ms: i64,
}

impl AutoSweepSettingsResponse {
    fn from_stored(stored: &StoredAutoSweepSettings) -> Self {
        Self {
            account_id: stored.account_id,
            enabled: stored.enabled,
            target_stable: stored.target_stable.clone(),
            threshold_usd: stored.threshold_usd.to_string(),
            min_notional_usd: stored.min_notional_usd.to_string(),
            min_reserves: stored.min_reserves.clone(),
            excluded_assets: stored.excluded_assets.clone(),
            min_sell_prices: stored.min_sell_prices.clone(),
            breakeven_safety_bps: stored.breakeven_safety_bps.to_string(),
            taker_fee_bps_override: stored.taker_fee_bps_override.map(|f| f.to_string()),
            sweep_interval_secs: stored.sweep_interval_secs,
            min_hold_age_secs: stored.min_hold_age_secs,
            convert_style: stored.convert_style.clone(),
            maker_ttl_secs: stored.maker_ttl_secs,
            updated_at_ms: stored.updated_at_ms,
        }
    }

    fn default_for(account_id: Uuid) -> Self {
        let stored = StoredAutoSweepSettings {
            account_id,
            ..Default::default()
        };
        Self::from_stored(&stored)
    }
}

#[derive(Debug, Deserialize)]
pub struct AutoSweepUpsertRequest {
    pub enabled: bool,
    #[serde(default)]
    pub target_stable: Option<String>,
    #[serde(default)]
    pub threshold_usd: Option<rust_decimal::Decimal>,
    #[serde(default)]
    pub min_notional_usd: Option<rust_decimal::Decimal>,
    #[serde(default)]
    pub min_reserves: Option<Value>,
    #[serde(default)]
    pub excluded_assets: Option<Value>,
    #[serde(default)]
    pub min_sell_prices: Option<Value>,
    #[serde(default)]
    pub breakeven_safety_bps: Option<rust_decimal::Decimal>,
    /// `Some(value)` sets the override; `Some(negative)` or absent leaves it.
    /// The frontend sends a negative sentinel (-1) to clear back to default.
    #[serde(default)]
    pub taker_fee_bps_override: Option<rust_decimal::Decimal>,
    #[serde(default)]
    pub sweep_interval_secs: Option<i64>,
    #[serde(default)]
    pub min_hold_age_secs: Option<i64>,
    #[serde(default)]
    pub convert_style: Option<String>,
    #[serde(default)]
    pub maker_ttl_secs: Option<i64>,
}

async fn get_auto_sweep(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(account_id): Path<Uuid>,
) -> ApiResponse<AutoSweepSettingsResponse> {
    enforce_limit(&state, &user, "get_auto_sweep", 60).await?;
    state
        .pg
        .get_exchange_account(&user.user_id, account_id)
        .await
        .map_err(internal_error)?
        .ok_or_else(|| not_found("account not found"))?;
    let stored = state
        .pg
        .get_auto_sweep_settings(&user.user_id, account_id)
        .await
        .map_err(internal_error)?;
    Ok(Json(match stored {
        Some(stored) => AutoSweepSettingsResponse::from_stored(&stored),
        None => AutoSweepSettingsResponse::default_for(account_id),
    }))
}

async fn upsert_auto_sweep(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(account_id): Path<Uuid>,
    Json(request): Json<AutoSweepUpsertRequest>,
) -> ApiResponse<AutoSweepSettingsResponse> {
    enforce_limit(&state, &user, "upsert_auto_sweep", 60).await?;
    state
        .pg
        .get_exchange_account(&user.user_id, account_id)
        .await
        .map_err(internal_error)?
        .ok_or_else(|| not_found("account not found"))?;

    let mut stored = state
        .pg
        .get_auto_sweep_settings(&user.user_id, account_id)
        .await
        .map_err(internal_error)?
        .unwrap_or(StoredAutoSweepSettings {
            account_id,
            user_id: user.user_id.clone(),
            ..Default::default()
        });

    stored.account_id = account_id;
    stored.user_id = user.user_id.clone();
    stored.enabled = request.enabled;
    if let Some(target) = request.target_stable {
        let upper = target.trim().to_uppercase();
        if upper.is_empty() {
            return Err(bad_request(anyhow::anyhow!(
                "target_stable cannot be empty"
            )));
        }
        if !auto_sweep::is_stable(&upper) {
            return Err(bad_request(anyhow::anyhow!(
                "target_stable {upper} is not in the supported stablecoin set"
            )));
        }
        stored.target_stable = upper;
    }
    if let Some(threshold) = request.threshold_usd {
        if threshold < rust_decimal::Decimal::ZERO {
            return Err(bad_request(anyhow::anyhow!(
                "threshold_usd cannot be negative"
            )));
        }
        stored.threshold_usd = threshold;
    }
    if let Some(min_notional) = request.min_notional_usd {
        if min_notional < rust_decimal::Decimal::ZERO {
            return Err(bad_request(anyhow::anyhow!(
                "min_notional_usd cannot be negative"
            )));
        }
        stored.min_notional_usd = min_notional;
    }
    if let Some(reserves) = request.min_reserves {
        if !reserves.is_object() {
            return Err(bad_request(anyhow::anyhow!(
                "min_reserves must be an object"
            )));
        }
        stored.min_reserves = reserves;
    }
    if let Some(excluded) = request.excluded_assets {
        if !excluded.is_array() {
            return Err(bad_request(anyhow::anyhow!(
                "excluded_assets must be an array"
            )));
        }
        stored.excluded_assets = excluded;
    }
    if let Some(min_sell_prices) = request.min_sell_prices {
        if !min_sell_prices.is_object() {
            return Err(bad_request(anyhow::anyhow!(
                "min_sell_prices must be an object"
            )));
        }
        stored.min_sell_prices = min_sell_prices;
    }
    if let Some(safety) = request.breakeven_safety_bps {
        if safety < rust_decimal::Decimal::ZERO {
            return Err(bad_request(anyhow::anyhow!(
                "breakeven_safety_bps cannot be negative"
            )));
        }
        stored.breakeven_safety_bps = safety;
    }
    if let Some(fee) = request.taker_fee_bps_override {
        // Negative is the "clear back to default" sentinel.
        stored.taker_fee_bps_override = if fee < rust_decimal::Decimal::ZERO {
            None
        } else {
            Some(fee)
        };
    }
    if let Some(interval) = request.sweep_interval_secs {
        if interval < 0 {
            return Err(bad_request(anyhow::anyhow!(
                "sweep_interval_secs cannot be negative"
            )));
        }
        stored.sweep_interval_secs = interval;
    }
    if let Some(age) = request.min_hold_age_secs {
        if age < 0 {
            return Err(bad_request(anyhow::anyhow!(
                "min_hold_age_secs cannot be negative"
            )));
        }
        stored.min_hold_age_secs = age;
    }
    if let Some(style) = request.convert_style {
        let lower = style.trim().to_ascii_lowercase();
        if lower != "market" && lower != "maker" {
            return Err(bad_request(anyhow::anyhow!(
                "convert_style must be 'market' or 'maker'"
            )));
        }
        stored.convert_style = lower;
    }
    if let Some(ttl) = request.maker_ttl_secs {
        if ttl < 0 {
            return Err(bad_request(anyhow::anyhow!(
                "maker_ttl_secs cannot be negative"
            )));
        }
        stored.maker_ttl_secs = ttl;
    }
    stored.updated_at_ms = now_ms();

    state
        .pg
        .upsert_auto_sweep_settings(&stored)
        .await
        .map_err(internal_error)?;
    Ok(Json(AutoSweepSettingsResponse::from_stored(&stored)))
}

#[derive(Debug, Deserialize)]
pub struct ConvertRequest {
    pub account_id: Uuid,
    pub from_asset: String,
    pub amount: rust_decimal::Decimal,
    #[serde(default)]
    pub target_stable: Option<String>,
    /// Bypass the break-even guard and convert even if it locks in a loss.
    /// Set by the dashboard's "convert anyway" confirmation.
    #[serde(default)]
    pub force: bool,
}

#[derive(Debug, Serialize)]
struct ConversionsPage {
    conversions: Vec<ConversionRow>,
    next_cursor: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct ConversionsQuery {
    pub account_id: Option<Uuid>,
    pub source: Option<String>,
    pub status: Option<String>,
    pub before: Option<i64>,
    pub limit: Option<i64>,
}

async fn post_convert(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Json(request): Json<ConvertRequest>,
) -> ApiResponse<Value> {
    enforce_limit(&state, &user, "post_convert", 30).await?;
    if request.amount <= rust_decimal::Decimal::ZERO {
        return Err(bad_request(anyhow::anyhow!("amount must be positive")));
    }
    if request.from_asset.trim().is_empty() {
        return Err(bad_request(anyhow::anyhow!("from_asset cannot be empty")));
    }
    let target = request
        .target_stable
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("USDT")
        .to_uppercase();
    if !auto_sweep::is_stable(&target) {
        return Err(bad_request(anyhow::anyhow!(
            "target_stable {target} is not in the supported stablecoin set"
        )));
    }
    if request.from_asset.to_uppercase() == target {
        return Err(bad_request(anyhow::anyhow!(
            "from_asset and target_stable cannot be the same"
        )));
    }

    let result = auto_sweep::manual_convert(
        &state.pg,
        &user.user_id,
        request.account_id,
        request.from_asset.trim(),
        request.amount,
        &target,
        request.force,
    )
    .await
    .map_err(internal_error)?;
    Ok(Json(json!({
        "conversion_id": result.conversion_id,
        "status": result.status,
        "failure_reason": result.failure_reason,
    })))
}

async fn list_conversions(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Query(query): Query<ConversionsQuery>,
) -> ApiResponse<ConversionsPage> {
    enforce_limit(&state, &user, "list_conversions", 120).await?;
    let filter = ConversionFilter {
        account_id: query.account_id,
        source: query.source,
        status: query.status,
        before_conversion_id: query.before,
        limit: query.limit.unwrap_or(50),
    };
    let conversions = state
        .pg
        .list_conversions(&user.user_id, filter)
        .await
        .map_err(internal_error)?;
    let next_cursor = conversions.last().map(|row| row.conversion_id);
    Ok(Json(ConversionsPage {
        conversions,
        next_cursor,
    }))
}

async fn enforce_limit(
    state: &ApiState,
    user: &AuthenticatedUser,
    action: &str,
    requests_per_minute: u32,
) -> std::result::Result<(), (StatusCode, Json<ApiErrorBody>)> {
    let key = format!("{}:{action}", user.user_id);
    if state
        .rate_limiter
        .check(&key, RateLimit::per_minute(requests_per_minute))
        .await
    {
        Ok(())
    } else {
        Err((
            StatusCode::TOO_MANY_REQUESTS,
            Json(ApiErrorBody {
                error: "rate_limited".to_string(),
                message: "request rate exceeded".to_string(),
            }),
        ))
    }
}

fn bad_request(error: anyhow::Error) -> (StatusCode, Json<ApiErrorBody>) {
    (
        StatusCode::BAD_REQUEST,
        Json(ApiErrorBody {
            error: "bad_request".to_string(),
            message: error.to_string(),
        }),
    )
}

fn not_found(message: &str) -> (StatusCode, Json<ApiErrorBody>) {
    (
        StatusCode::NOT_FOUND,
        Json(ApiErrorBody {
            error: "not_found".to_string(),
            message: message.to_string(),
        }),
    )
}

fn internal_error(error: anyhow::Error) -> (StatusCode, Json<ApiErrorBody>) {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(ApiErrorBody {
            error: "internal_error".to_string(),
            message: error.to_string(),
        }),
    )
}

// --- Subscription-tier enforcement ------------------------------------------

/// Resolve the caller's authoritative entitlement (DB-backed tier + live-risk
/// acknowledgement), falling back to the JWT `tier` claim if the row is missing.
async fn entitlement_for(state: &ApiState, user: &AuthenticatedUser) -> UserEntitlement {
    let fallback = UserTier::from_str_lenient(&user.tier);
    state.pg.lookup_entitlement(&user.user_id, fallback).await
}

/// 403 with the count + cap, surfaced to the dashboard panel.
fn tier_limited(
    resource: &str,
    current: usize,
    limit: u32,
    tier: UserTier,
) -> (StatusCode, Json<ApiErrorBody>) {
    (
        StatusCode::FORBIDDEN,
        Json(ApiErrorBody {
            error: "tier_limit_reached".to_string(),
            message: format!(
                "Your {} plan allows up to {} {} (you have {}). Upgrade your AgonTrade plan to add more.",
                tier.label(),
                limit,
                resource,
                current
            ),
        }),
    )
}

/// 403 for a tier-gated capability (e.g. live trading not allowed on this plan).
fn tier_forbidden(message: impl Into<String>) -> (StatusCode, Json<ApiErrorBody>) {
    (
        StatusCode::FORBIDDEN,
        Json(ApiErrorBody {
            error: "tier_forbidden".to_string(),
            message: message.into(),
        }),
    )
}

/// A profile is "live" (real money) when its metadata says `mode=live` and it
/// is NOT in paper mode. Missing metadata → paper (safe default).
fn metadata_is_live(meta: &Value) -> bool {
    let mode_live = meta.get("mode").and_then(Value::as_str) == Some("live");
    let paper = meta
        .get("paper_trading")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    mode_live && !paper
}

/// Gate a live (real-money) profile on tier + the durable risk acknowledgement
/// (set in the main AgonTrade dashboard, shared via `public.users`).
fn check_live_allowed(
    ent: &UserEntitlement,
) -> std::result::Result<(), (StatusCode, Json<ApiErrorBody>)> {
    if !ent.limits.allow_live {
        return Err(tier_forbidden(format!(
            "Live (real-money) arbitrage isn't available on the {} plan — it runs in paper mode. Upgrade to trade live.",
            ent.tier.label()
        )));
    }
    if !ent.risk_acknowledged {
        return Err(tier_forbidden(
            "Acknowledge the live-trading risk disclosure in your AgonTrade dashboard before running a live arbitrage bot.",
        ));
    }
    Ok(())
}

/// Reject any configured per-trade notional above the tier's ceiling.
fn check_notional_within_tier(
    symbols: &[crate::user_profiles::ProfileSymbolRequest],
    ent: &UserEntitlement,
) -> std::result::Result<(), (StatusCode, Json<ApiErrorBody>)> {
    if let Some(max) = symbols.iter().filter_map(|s| s.trade_notional_usd).max() {
        if max > ent.limits.max_trade_notional_usd {
            return Err(tier_forbidden(format!(
                "A configured trade notional of ${} exceeds your {} plan cap of ${}. Lower the size or upgrade.",
                max,
                ent.tier.label(),
                ent.limits.max_trade_notional_usd
            )));
        }
    }
    Ok(())
}
