//! Latency monitor **and optimizer** for exchange REST endpoints and
//! blockchain RPCs.
//!
//! Arbitrage is a latency game: the edge on a cross-venue spread is only
//! capturable if we can *reach* both legs fast enough, and on-chain legs are
//! gated by how quickly the configured RPC answers. Measuring latency isn't
//! enough — we actively try to *reduce* it:
//!
//!   1. **Endpoint racing.** Every venue/chain carries several candidate
//!      endpoints (regional mirrors, alternate RPC providers). We race all of
//!      them once, then periodically check the winner against one rotating
//!      challenger and **auto-select the fastest healthy one** per venue, with
//!      hysteresis so the choice doesn't flap between near-ties. Other code
//!      consults [`LatencyMonitor::best_url`] to route through the winner.
//!   2. **Efficient connection revalidation.** Probing reuses the shared
//!      low-latency client's per-host pool, while the selected endpoint is kept
//!      fresh without continuously generating traffic to every alternate.
//!   3. **Low-latency transport.** The shared reqwest client ([`build_low_latency_client`])
//!      is tuned for TCP_NODELAY, TCP keep-alive, and HTTP/2 keep-alive.
//!
//! The probe measures **time-to-first-response** (until the response headers
//! arrive), not the body download. A candidate counts as *healthy* (eligible for
//! selection) only on a 2xx — and, for RPC, only when the block height decodes —
//! so a mirror that answers but 404s, or a node that's down, is measured for
//! visibility yet never routed to.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use reqwest::Client;
use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::RwLock;
use tokio::task::JoinSet;

use crate::database::now_ms;
use crate::exchanges::http_client::build_low_latency_client;

/// How many recent samples we keep per endpoint for the rolling stats.
const MAX_SAMPLES: usize = 30;
/// Default seconds between background checks. A live market-data feed already
/// keeps the selected venue warm; continuously re-probing every alternative is
/// pure egress and can dwarf the traffic needed for trading itself.
const DEFAULT_INTERVAL_SECS: u64 = 300;
/// Floor so a misconfigured env var cannot turn the monitor into a request
/// storm. Operators can still request a faster (but bounded) revalidation.
const MIN_INTERVAL_SECS: u64 = 60;
/// A challenger endpoint must be at least this much faster (p50 ratio) than the
/// currently-selected one before we switch — prevents flapping between ties.
const SWITCH_IMPROVEMENT: f64 = 0.85;
/// An endpoint needs at least this fraction of recent samples healthy to be
/// eligible for selection.
const MIN_HEALTH_RATE: f64 = 0.5;

/// What kind of probe an endpoint needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProbeKind {
    /// A plain `GET` against a public CEX endpoint (ping / server-time).
    Cex,
    /// A JSON-RPC `eth_blockNumber` `POST` against an EVM node.
    Rpc,
}

/// One candidate endpoint for a venue (a regional mirror or alternate provider).
#[derive(Debug, Clone)]
pub struct Endpoint {
    /// The probe URL (full path we measure against).
    pub url: String,
    /// The dial root the *trading* path uses for this endpoint — i.e. what the
    /// optimizer publishes for consumers to route through. For RPC this equals
    /// `url` (we POST to the root); for CEX it's the host without the ping path.
    pub base_url: String,
    /// Short provider/region label, e.g. `global`, `gcp`, `publicnode`, `drpc`.
    pub region: String,
}

/// A logical venue (one exchange or one chain) with its candidate endpoints.
#[derive(Debug, Clone)]
pub struct Venue {
    /// Stable machine key, e.g. `binance_spot` or `ethereum`.
    pub id: String,
    /// Human label for the dashboard, e.g. `Binance (Spot)` or `Ethereum`.
    pub label: String,
    /// `exchange` or `blockchain` — drives the two dashboard sections.
    pub category: &'static str,
    pub kind: ProbeKind,
    /// EVM chain id for an RPC venue; `None` for an exchange. Carried so the
    /// selection pass can publish this chain's winner into the shared endpoint
    /// registry (`crate::exchanges::endpoints`), which is what the on-chain
    /// adapters actually dial through.
    pub chain_id: Option<u64>,
    pub endpoints: Vec<Endpoint>,
}

/// One latency measurement of a single endpoint.
#[derive(Debug, Clone)]
pub struct Sample {
    pub latency_ms: f64,
    /// `true` only when the endpoint is *usable*: a 2xx response (and, for RPC, a
    /// decodable block height). A reachable-but-erroring endpoint is `false`.
    pub ok: bool,
    pub http_status: Option<u16>,
    /// Decoded block height for healthy RPC probes (liveness signal).
    pub block_height: Option<u64>,
    pub error: Option<String>,
    pub checked_at_ms: i64,
}

/// Numeric latency stats folded from an endpoint's recent samples.
#[derive(Debug, Clone, Default)]
struct Stats {
    samples: usize,
    last_ms: Option<f64>,
    min_ms: Option<f64>,
    avg_ms: Option<f64>,
    p50_ms: Option<f64>,
    p95_ms: Option<f64>,
    max_ms: Option<f64>,
    success_rate: f64,
    last_ok: bool,
    last_http_status: Option<u16>,
    last_block_height: Option<u64>,
    last_error: Option<String>,
    last_checked_ms: Option<i64>,
}

/// Per-endpoint view returned by the API.
#[derive(Debug, Clone, Serialize)]
pub struct EndpointSnapshot {
    pub url: String,
    pub region: String,
    /// `true` for the endpoint currently routed to for this venue.
    pub selected: bool,
    pub samples: usize,
    pub last_ms: Option<f64>,
    pub min_ms: Option<f64>,
    pub avg_ms: Option<f64>,
    pub p50_ms: Option<f64>,
    pub p95_ms: Option<f64>,
    pub max_ms: Option<f64>,
    pub success_rate: f64,
    pub last_ok: bool,
    pub last_http_status: Option<u16>,
    pub last_block_height: Option<u64>,
    pub last_error: Option<String>,
    pub last_checked_ms: Option<i64>,
}

/// Per-venue view returned by the API: the auto-selected fastest endpoint plus
/// every candidate's stats.
#[derive(Debug, Clone, Serialize)]
pub struct VenueSnapshot {
    pub id: String,
    pub label: String,
    pub category: &'static str,
    pub kind: ProbeKind,
    /// URL/region of the endpoint currently routed to (the optimizer's pick).
    pub selected_url: Option<String>,
    pub selected_region: Option<String>,
    /// p50 (else last) latency of the selected endpoint — the venue's headline.
    pub best_ms: Option<f64>,
    /// The selected endpoint's full stats, for the dashboard's main row.
    pub selected: Option<EndpointSnapshot>,
    /// All candidates, fastest-first.
    pub endpoints: Vec<EndpointSnapshot>,
}

/// Continuously probes a catalog of CEX + RPC endpoints, caches rolling latency
/// stats, and auto-selects the fastest healthy endpoint per venue. Cheap to
/// clone (everything behind `Arc`).
#[derive(Clone)]
pub struct LatencyMonitor {
    venues: Arc<Vec<Venue>>,
    client: Client,
    /// endpoint url -> rolling sample window.
    store: Arc<RwLock<HashMap<String, VecDeque<Sample>>>>,
    /// venue id -> currently selected endpoint url.
    selected: Arc<RwLock<HashMap<String, String>>>,
    /// venue id -> next alternate candidate to revalidate. Once a venue has a
    /// winner, each background cycle probes only that winner plus one rotating
    /// challenger instead of racing the entire endpoint catalog.
    next_challenger: Arc<RwLock<HashMap<String, usize>>>,
    interval: Duration,
}

impl LatencyMonitor {
    /// Build a monitor from the default catalog, applying env overrides:
    ///   * `ARB_LATENCY_RPCS` — replace the default RPC set, comma-separated
    ///     `Label|url1;url2;...` entries (multiple `;`-separated URLs race as
    ///     candidates for that chain; id + regions derived from label/host).
    ///   * `ARB_LATENCY_INTERVAL_SECS` — sweep cadence (default 300, floor 60).
    pub fn from_env() -> Self {
        let mut venues = default_cex_venues();
        venues.extend(rpc_venues_from_env());

        let interval_secs = std::env::var("ARB_LATENCY_INTERVAL_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_INTERVAL_SECS)
            .max(MIN_INTERVAL_SECS);

        Self {
            venues: Arc::new(venues),
            client: build_low_latency_client(),
            store: Arc::new(RwLock::new(HashMap::new())),
            selected: Arc::new(RwLock::new(HashMap::new())),
            next_challenger: Arc::new(RwLock::new(HashMap::new())),
            interval: Duration::from_secs(interval_secs),
        }
    }

    /// `true` when the operator disabled the monitor via `ARB_LATENCY_DISABLED`.
    pub fn is_disabled() -> bool {
        std::env::var("ARB_LATENCY_DISABLED")
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false)
    }

    /// Probe the endpoint set needed for a useful decision, fold the results
    /// into the rolling window, then recompute selections. The first pass for a
    /// venue races all candidates; later passes sample the incumbent and only
    /// one rotating challenger, which bounds background traffic to two probes
    /// per venue per interval.
    pub async fn measure_once(&self) {
        let mut set: JoinSet<(String, Sample)> = JoinSet::new();
        let mut rpc_urls: std::collections::HashSet<String> = std::collections::HashSet::new();
        let scheduled = {
            let selected = self.selected.read().await.clone();
            let mut next_challenger = self.next_challenger.write().await;
            self.venues
                .iter()
                .map(|venue| {
                    (
                        venue,
                        scheduled_endpoints(
                            venue,
                            selected.get(&venue.id).map(String::as_str),
                            next_challenger.entry(venue.id.clone()).or_insert(0),
                        ),
                    )
                })
                .collect::<Vec<_>>()
        };
        for (venue, endpoints) in scheduled {
            for endpoint in endpoints {
                if venue.kind == ProbeKind::Rpc {
                    rpc_urls.insert(endpoint.url.clone());
                }
                let client = self.client.clone();
                let url = endpoint.url.clone();
                let kind = venue.kind;
                set.spawn(async move {
                    let sample = probe(&client, &url, kind).await;
                    (url, sample)
                });
            }
        }

        let mut results = Vec::new();
        while let Some(joined) = set.join_next().await {
            if let Ok(pair) = joined {
                results.push(pair);
            }
        }

        // Teach the shared RPC pool what this sweep just learned. The on-chain
        // adapters walk their fallback list in latency order and skip recently
        // failed nodes, and the only measurements they would otherwise have are
        // the ones their own calls happen to produce - which is nothing at all
        // for an endpoint they never reach because a slower one sorts ahead of
        // it. The race times every candidate on every chain anyway, so handing
        // the numbers over costs nothing and is the whole reason a pool is
        // ordered rather than fixed.
        for (url, sample) in &results {
            if !rpc_urls.contains(url) {
                continue;
            }
            if sample.ok {
                crate::exchanges::endpoints::unbench_rpc_endpoint(url);
                crate::exchanges::endpoints::record_rpc_latency(
                    url,
                    Duration::from_micros((sample.latency_ms * 1000.0).max(0.0) as u64),
                );
            } else {
                crate::exchanges::endpoints::bench_rpc_endpoint(url);
            }
        }

        {
            let mut store = self.store.write().await;
            for (url, sample) in results {
                let window = store.entry(url).or_default();
                if window.len() >= MAX_SAMPLES {
                    window.pop_front();
                }
                window.push_back(sample);
            }
        }

        self.recompute_selections().await;
    }

    /// Re-run the optimizer: for each venue pick the fastest healthy endpoint,
    /// keeping the incumbent unless a challenger is meaningfully faster.
    async fn recompute_selections(&self) {
        let store = self.store.read().await;
        let mut selected = self.selected.write().await;
        // Winners are also published to `crate::exchanges::endpoints`, which is
        // what the CEX adapters and the on-chain RPC caller read at
        // construction time. Rebuilt whole each pass rather than patched, so a
        // venue whose alternate degraded reverts to its canonical host instead
        // of being pinned to a stale winner.
        let mut cex_winners: HashMap<crate::exchanges::traits::ExchangeType, String> =
            HashMap::new();
        let mut rpc_winners: HashMap<u64, String> = HashMap::new();
        for venue in self.venues.iter() {
            let current = selected.get(&venue.id).map(String::as_str);
            if let Some(choice) = select_endpoint(&venue.endpoints, &store, current) {
                // Publish the chosen endpoint's dial root to the process-global
                // registry every pass (not just on change) so consumers always
                // see a current winner. Trading code reads `best_endpoint`.
                if let Some(base) = venue
                    .endpoints
                    .iter()
                    .find(|e| e.url == choice)
                    .map(|e| e.base_url.as_str())
                {
                    publish_base(&venue.id, base);
                    match (venue.chain_id, exchange_type_for_venue(&venue.id)) {
                        (Some(chain_id), _) => {
                            rpc_winners.insert(chain_id, base.to_string());
                        }
                        (None, Some(exchange_type)) => {
                            cex_winners.insert(exchange_type, base.to_string());
                        }
                        (None, None) => {}
                    }
                }
                if current != Some(choice.as_str()) {
                    tracing::info!(
                        venue = %venue.id,
                        from = current.unwrap_or("none"),
                        to = %choice,
                        "latency optimizer routed to a faster endpoint"
                    );
                    selected.insert(venue.id.clone(), choice);
                }
            }
        }
        crate::exchanges::endpoints::store_resolved_cex(cex_winners);
        crate::exchanges::endpoints::store_resolved_rpc(rpc_winners);
    }

    /// The endpoint URL currently routed to for `venue_id` — the fastest healthy
    /// candidate. Falls back to the venue's first configured endpoint when no
    /// selection has been made yet (e.g. before the first sweep). Returns `None`
    /// for an unknown venue. Other modules call this to dial the optimal host.
    pub async fn best_url(&self, venue_id: &str) -> Option<String> {
        if let Some(url) = self.selected.read().await.get(venue_id) {
            return Some(url.clone());
        }
        self.venues
            .iter()
            .find(|v| v.id == venue_id)
            .and_then(|v| v.endpoints.first())
            .map(|e| e.url.clone())
    }

    /// Snapshot the current stats for every venue + candidate, fastest-first.
    pub async fn snapshot(&self) -> Vec<VenueSnapshot> {
        let store = self.store.read().await;
        let selected = self.selected.read().await;
        self.venues
            .iter()
            .map(|venue| {
                build_venue_snapshot(venue, &store, selected.get(&venue.id).map(String::as_str))
            })
            .collect()
    }

    /// Catalog totals for the dashboard summary strip.
    pub fn catalog_summary(&self) -> (usize, usize) {
        let venues = self.venues.len();
        let endpoints = self.venues.iter().map(|v| v.endpoints.len()).sum();
        (venues, endpoints)
    }

    /// Spawn the background sweep loop. Does an immediate measurement so the
    /// first API read isn't empty, then ticks on the configured interval.
    pub fn spawn(self) {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(self.interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                self.measure_once().await;
            }
        });
    }
}

/// Build the bounded background probe plan for one logical venue. Before an
/// endpoint has won we need one full race to make an informed choice. Once it
/// has, keep validating that endpoint and rotate through exactly one alternate
/// per pass so a large fallback pool cannot multiply background traffic.
fn scheduled_endpoints<'a>(
    venue: &'a Venue,
    selected_url: Option<&str>,
    next_challenger: &mut usize,
) -> Vec<&'a Endpoint> {
    let Some(selected_url) = selected_url else {
        return venue.endpoints.iter().collect();
    };
    let Some(selected_index) = venue
        .endpoints
        .iter()
        .position(|endpoint| endpoint.url == selected_url)
    else {
        // Configuration changed since the last pass; take one full race and
        // let selection self-heal instead of silently measuring nothing.
        return venue.endpoints.iter().collect();
    };

    let mut plan = vec![&venue.endpoints[selected_index]];
    if venue.endpoints.len() < 2 {
        return plan;
    }

    for _ in 0..venue.endpoints.len() {
        let candidate_index = *next_challenger % venue.endpoints.len();
        *next_challenger = (candidate_index + 1) % venue.endpoints.len();
        if candidate_index != selected_index {
            plan.push(&venue.endpoints[candidate_index]);
            break;
        }
    }
    plan
}

/// Probe one endpoint and time the round trip to the first response.
async fn probe(client: &Client, url: &str, kind: ProbeKind) -> Sample {
    let started = Instant::now();
    let outcome = match kind {
        ProbeKind::Cex => client.get(url).send().await,
        ProbeKind::Rpc => {
            client
                .post(url)
                .json(&json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "eth_blockNumber",
                    "params": [],
                }))
                .send()
                .await
        }
    };
    // Latency = time until the response headers landed, captured before we
    // touch the body so body download never inflates the number.
    let latency_ms = started.elapsed().as_secs_f64() * 1000.0;

    match outcome {
        Ok(response) => {
            let status = response.status();
            let http_status = Some(status.as_u16());
            if !status.is_success() {
                // Reachable but erroring (e.g. a 404 mirror or 401 node): measured
                // for visibility, but not healthy — the optimizer won't route here.
                return Sample {
                    latency_ms,
                    ok: false,
                    http_status,
                    block_height: None,
                    error: Some(format!("http {}", status.as_u16())),
                    checked_at_ms: now_ms(),
                };
            }
            // For RPC, a healthy node must return a decodable block height. The
            // body read happens *after* the latency clock has stopped.
            if kind == ProbeKind::Rpc {
                let block_height = response.json::<Value>().await.ok().and_then(|body| {
                    body.get("result")
                        .and_then(Value::as_str)
                        .and_then(|hex| u64::from_str_radix(hex.trim_start_matches("0x"), 16).ok())
                });
                return match block_height {
                    Some(height) => Sample {
                        latency_ms,
                        ok: true,
                        http_status,
                        block_height: Some(height),
                        error: None,
                        checked_at_ms: now_ms(),
                    },
                    None => Sample {
                        latency_ms,
                        ok: false,
                        http_status,
                        block_height: None,
                        error: Some("bad rpc response".to_string()),
                        checked_at_ms: now_ms(),
                    },
                };
            }
            Sample {
                latency_ms,
                ok: true,
                http_status,
                block_height: None,
                error: None,
                checked_at_ms: now_ms(),
            }
        }
        Err(error) => Sample {
            latency_ms,
            ok: false,
            http_status: None,
            block_height: None,
            error: Some(short_error(&error)),
            checked_at_ms: now_ms(),
        },
    }
}

/// Compress a reqwest error into a short, stable reason for the dashboard.
fn short_error(error: &reqwest::Error) -> String {
    if error.is_timeout() {
        "timeout".to_string()
    } else if error.is_connect() {
        "connect failed".to_string()
    } else if error.is_request() {
        "request error".to_string()
    } else {
        "unreachable".to_string()
    }
}

/// Fold an endpoint's recent samples into numeric stats. Latency percentiles are
/// computed over *healthy* samples only — an unreachable/erroring probe records
/// the (timeout-capped) elapsed time, which would otherwise drag the percentiles
/// toward the ceiling and hide the real round-trip when the host is up.
fn fold_stats(samples: Option<&VecDeque<Sample>>) -> Stats {
    let Some(samples) = samples.filter(|s| !s.is_empty()) else {
        return Stats::default();
    };

    let last = samples.back().expect("non-empty checked above");
    let ok_count = samples.iter().filter(|s| s.ok).count();
    let success_rate = ok_count as f64 / samples.len() as f64;

    let mut oks: Vec<f64> = samples
        .iter()
        .filter(|s| s.ok)
        .map(|s| s.latency_ms)
        .collect();

    let (min_ms, avg_ms, p50_ms, p95_ms, max_ms) = if oks.is_empty() {
        (None, None, None, None, None)
    } else {
        oks.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let sum: f64 = oks.iter().sum();
        (
            oks.first().copied(),
            Some(sum / oks.len() as f64),
            Some(percentile(&oks, 0.50)),
            Some(percentile(&oks, 0.95)),
            oks.last().copied(),
        )
    };

    Stats {
        samples: samples.len(),
        last_ms: Some(last.latency_ms),
        min_ms,
        avg_ms,
        p50_ms,
        p95_ms,
        max_ms,
        success_rate,
        last_ok: last.ok,
        last_http_status: last.http_status,
        last_block_height: last.block_height,
        last_error: last.error.clone(),
        last_checked_ms: Some(last.checked_at_ms),
    }
}

/// The score used to rank endpoints: p50 when available, else last sample.
/// Lower is better.
fn rank_score(stats: &Stats) -> Option<f64> {
    stats.p50_ms.or(stats.last_ms)
}

/// Choose the endpoint to route to for a venue. Picks the fastest healthy
/// candidate, but keeps the `current` selection unless a challenger beats it by
/// [`SWITCH_IMPROVEMENT`] (avoids flapping between near-ties). Returns the chosen
/// URL, or `None` only when the venue has no endpoints at all.
fn select_endpoint(
    endpoints: &[Endpoint],
    store: &HashMap<String, VecDeque<Sample>>,
    current: Option<&str>,
) -> Option<String> {
    if endpoints.is_empty() {
        return None;
    }

    // Healthy candidates with a usable score, fastest-first.
    let mut healthy: Vec<(&Endpoint, f64)> = endpoints
        .iter()
        .filter_map(|e| {
            let stats = fold_stats(store.get(&e.url));
            if stats.success_rate >= MIN_HEALTH_RATE {
                rank_score(&stats).map(|score| (e, score))
            } else {
                None
            }
        })
        .collect();
    healthy.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));

    let Some((best_ep, best_score)) = healthy.first().copied() else {
        // Nothing healthy yet: keep the incumbent if set, else default to the
        // first configured endpoint so `best_url` always resolves.
        return current
            .map(str::to_string)
            .or_else(|| endpoints.first().map(|e| e.url.clone()));
    };

    // If the incumbent is still healthy, only switch for a real improvement.
    if let Some(cur_url) = current {
        if let Some((_, cur_score)) = healthy.iter().find(|(e, _)| e.url == cur_url) {
            if best_score < cur_score * SWITCH_IMPROVEMENT {
                return Some(best_ep.url.clone());
            }
            return Some(cur_url.to_string());
        }
    }
    Some(best_ep.url.clone())
}

/// Build the API view for one venue, ordering candidates fastest-first.
fn build_venue_snapshot(
    venue: &Venue,
    store: &HashMap<String, VecDeque<Sample>>,
    selected_url: Option<&str>,
) -> VenueSnapshot {
    let mut endpoints: Vec<EndpointSnapshot> = venue
        .endpoints
        .iter()
        .map(|e| {
            let stats = fold_stats(store.get(&e.url));
            let is_selected = selected_url == Some(e.url.as_str());
            EndpointSnapshot {
                url: e.url.clone(),
                region: e.region.clone(),
                selected: is_selected,
                samples: stats.samples,
                last_ms: stats.last_ms,
                min_ms: stats.min_ms,
                avg_ms: stats.avg_ms,
                p50_ms: stats.p50_ms,
                p95_ms: stats.p95_ms,
                max_ms: stats.max_ms,
                success_rate: stats.success_rate,
                last_ok: stats.last_ok,
                last_http_status: stats.last_http_status,
                last_block_height: stats.last_block_height,
                last_error: stats.last_error,
                last_checked_ms: stats.last_checked_ms,
            }
        })
        .collect();

    // Sort fastest-first: healthy by score, then everything else.
    endpoints.sort_by(|a, b| {
        let key = |e: &EndpointSnapshot| -> f64 {
            if e.last_ok || e.success_rate >= MIN_HEALTH_RATE {
                e.p50_ms.or(e.last_ms).unwrap_or(f64::MAX)
            } else {
                f64::MAX
            }
        };
        key(a)
            .partial_cmp(&key(b))
            .unwrap_or(std::cmp::Ordering::Equal)
    });

    let selected = endpoints.iter().find(|e| e.selected).cloned();
    let best_ms = selected.as_ref().and_then(|e| e.p50_ms.or(e.last_ms));

    VenueSnapshot {
        id: venue.id.clone(),
        label: venue.label.clone(),
        category: venue.category,
        kind: venue.kind,
        selected_url: selected.as_ref().map(|e| e.url.clone()),
        selected_region: selected.as_ref().map(|e| e.region.clone()),
        best_ms,
        selected,
        endpoints,
    }
}

/// Nearest-rank percentile over an already-sorted ascending slice.
fn percentile(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    if sorted.len() == 1 {
        return sorted[0];
    }
    let rank = (q * (sorted.len() as f64 - 1.0)).round() as usize;
    sorted[rank.min(sorted.len() - 1)]
}

// --- Process-global endpoint registry ---------------------------------------
//
// The optimizer (which lives in `ApiState`) and the trading clients (built deep
// in the runtime) never share a struct reference, so the monitor publishes its
// per-venue winners into this process-global map and consumers read from it.
// Same decoupling pattern as the shared HTTP client. parking_lot's lock is used
// (already a dep) for cheap, poison-free reads on the RPC hot path.

fn selected_bases() -> &'static parking_lot::RwLock<HashMap<String, String>> {
    static SELECTED: OnceLock<parking_lot::RwLock<HashMap<String, String>>> = OnceLock::new();
    SELECTED.get_or_init(|| parking_lot::RwLock::new(HashMap::new()))
}

/// Record the optimizer's chosen dial root for a venue. Called by the monitor
/// after each selection pass; a no-op write when unchanged keeps churn down.
fn publish_base(venue_id: &str, base_url: &str) {
    let needs_write = selected_bases()
        .read()
        .get(venue_id)
        .map(|cur| cur != base_url)
        .unwrap_or(true);
    if needs_write {
        selected_bases()
            .write()
            .insert(venue_id.to_string(), base_url.to_string());
    }
}

/// The optimizer's current best dial root for a venue (process-global), or
/// `None` if nothing has been selected yet. Trading code consults this to route
/// through the fastest healthy endpoint.
pub fn best_endpoint(venue_id: &str) -> Option<String> {
    selected_bases().read().get(venue_id).cloned()
}

/// Map a latency-monitor venue id back to the `ExchangeType` its adapter is
/// built as, so a raced winner can be published where the adapter looks for it
/// ([`crate::exchanges::endpoints::resolve_base_url`]). `None` for a venue with
/// no adapter (or one whose host is not raced), which simply means it is
/// measured for the dashboard and never adopted.
fn exchange_type_for_venue(venue_id: &str) -> Option<crate::exchanges::traits::ExchangeType> {
    use crate::exchanges::traits::ExchangeType;
    Some(match venue_id {
        "binance_spot" => ExchangeType::BinanceSpot,
        "binance_futures" => ExchangeType::BinanceFutures,
        "bybit" => ExchangeType::Bybit,
        "bybit_futures" => ExchangeType::BybitFutures,
        "pacifica" => ExchangeType::Pacifica,
        "coinbase" => ExchangeType::Coinbase,
        "mexc" => ExchangeType::MEXC,
        "mexc_futures" => ExchangeType::MEXCFutures,
        "okx" => ExchangeType::OKX,
        "blofin" => ExchangeType::BloFin,
        "kraken" => ExchangeType::Kraken,
        "kraken_futures" => ExchangeType::KrakenFutures,
        "kucoin" => ExchangeType::KuCoin,
        "coinex" => ExchangeType::CoinEx,
        "coinw" => ExchangeType::CoinW,
        "gate" => ExchangeType::Gate,
        "bitget" => ExchangeType::Bitget,
        "htx" => ExchangeType::HTX,
        "bitfinex" => ExchangeType::Bitfinex,
        "bitstamp" => ExchangeType::Bitstamp,
        "gemini" => ExchangeType::Gemini,
        "cryptocom" => ExchangeType::CryptoCom,
        "bingx" => ExchangeType::BingX,
        "bitmart" => ExchangeType::BitMart,
        "poloniex" => ExchangeType::Poloniex,
        "xt" => ExchangeType::XT,
        "whitebit" => ExchangeType::WhiteBIT,
        _ => return None,
    })
}

/// Race every endpoint once, publish the winners, and return - before any
/// trading adapter is constructed.
///
/// Adapters read the shared registry at construction time, so a worker started
/// before the first sweep lands is pinned to its canonical host for the life of
/// that adapter no matter how much faster a mirror turns out to be. One bounded
/// sweep up front is what makes adoption apply to the profiles that start at
/// boot rather than only to ones created later. Bounded by the probe timeouts;
/// a no-op when the operator disabled the monitor.
pub async fn prime_endpoints() {
    if LatencyMonitor::is_disabled() {
        return;
    }
    LatencyMonitor::from_env().measure_once().await;
}

/// Map an EVM chain id to the latency-monitor venue id that races its RPCs.
/// `None` for a chain we don't track (caller falls back to the configured node).
pub fn venue_id_for_chain(chain_id: u64) -> Option<&'static str> {
    Some(match chain_id {
        1 => "ethereum",
        42161 => "arbitrum",
        10 => "optimism",
        8453 => "base",
        137 => "polygon",
        56 => "bsc",
        43114 => "avalanche",
        _ => return None,
    })
}

/// The fastest healthy RPC URL the optimizer has measured for `chain_id`, if
/// any. `None` for an untracked chain or before the first sweep populates it.
pub fn best_rpc_for_chain(chain_id: u64) -> Option<String> {
    venue_id_for_chain(chain_id).and_then(best_endpoint)
}

/// Whether on-chain *read* calls should auto-route through the optimizer's
/// fastest endpoint (`ARB_AUTO_RPC=1|true|yes`). Off by default — when off the
/// trading path is byte-for-byte unchanged. Cached: the env is read once.
pub fn auto_rpc_enabled() -> bool {
    static FLAG: OnceLock<bool> = OnceLock::new();
    *FLAG.get_or_init(|| {
        std::env::var("ARB_AUTO_RPC")
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false)
    })
}

/// Whether CEX REST adapters should adopt the optimizer's fastest measured base
/// URL at construction (`ARB_AUTO_CEX_ENDPOINT=1|true|yes`). Off by default —
/// when off, every adapter keeps its canonical hardcoded host, so the trading
/// path is byte-for-byte unchanged. Kept a *separate* flag from
/// [`auto_rpc_enabled`] because swapping a signed-request host is a different
/// risk profile than an RPC read node. Cached: the env is read once.
pub fn auto_cex_endpoint_enabled() -> bool {
    static FLAG: OnceLock<bool> = OnceLock::new();
    *FLAG.get_or_init(|| {
        std::env::var("ARB_AUTO_CEX_ENDPOINT")
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false)
    })
}

/// The base URL a CEX REST adapter should dial for `venue_id`: the optimizer's
/// fastest measured healthy endpoint when CEX auto-adoption is enabled *and* a
/// winner has been selected, else the caller's canonical `default`. Conservative
/// and sticky by construction — before the first sweep populates the registry
/// (e.g. at startup) `best_endpoint` returns `None`, so the adapter stays on its
/// canonical host until a clearly-faster mirror is actually measured.
pub fn resolve_cex_base_url(venue_id: &str, default: &str) -> String {
    if auto_cex_endpoint_enabled() {
        if let Some(url) = best_endpoint(venue_id) {
            return url;
        }
    }
    default.to_string()
}

// --- Catalog -----------------------------------------------------------------

/// An endpoint whose probe URL is also its dial root (RPC nodes: we POST to the
/// same root used for every call).
fn ep(url: &str, region: &str) -> Endpoint {
    Endpoint {
        url: url.to_string(),
        base_url: url.to_string(),
        region: region.to_string(),
    }
}

/// A CEX endpoint: `base` is the host root the trading client dials, `path` is
/// the public ping/time route we probe latency against.
fn ep_cex(base: &str, path: &str, region: &str) -> Endpoint {
    Endpoint {
        url: format!("{base}{path}"),
        base_url: base.to_string(),
        region: region.to_string(),
    }
}

/// Curated public CEX endpoints, each with regional mirrors to race where the
/// venue offers them. These are unauthenticated ping / server-time routes.
fn default_cex_venues() -> Vec<Venue> {
    let cex = |id: &str, label: &str, endpoints: Vec<Endpoint>| Venue {
        id: id.to_string(),
        label: label.to_string(),
        category: "exchange",
        kind: ProbeKind::Cex,
        chain_id: None,
        endpoints,
    };
    vec![
        cex(
            "binance_spot",
            "Binance (Spot)",
            vec![
                ep_cex("https://api.binance.com", "/api/v3/ping", "global"),
                ep_cex("https://api-gcp.binance.com", "/api/v3/ping", "gcp"),
                ep_cex("https://api1.binance.com", "/api/v3/ping", "mirror-1"),
                ep_cex("https://api2.binance.com", "/api/v3/ping", "mirror-2"),
                ep_cex("https://api3.binance.com", "/api/v3/ping", "mirror-3"),
            ],
        ),
        cex(
            "binance_futures",
            "Binance (Futures)",
            vec![ep_cex(
                "https://fapi.binance.com",
                "/fapi/v1/ping",
                "global",
            )],
        ),
        cex(
            "bybit",
            "Bybit",
            vec![
                ep_cex("https://api.bybit.com", "/v5/market/time", "global"),
                ep_cex("https://api.bytick.com", "/v5/market/time", "bytick"),
            ],
        ),
        cex(
            "coinbase",
            "Coinbase",
            vec![ep_cex(
                "https://api.exchange.coinbase.com",
                "/time",
                "global",
            )],
        ),
        cex(
            "okx",
            "OKX",
            vec![
                ep_cex("https://www.okx.com", "/api/v5/public/time", "global"),
                ep_cex("https://aws.okx.com", "/api/v5/public/time", "aws"),
            ],
        ),
        cex(
            "kraken",
            "Kraken",
            vec![ep_cex("https://api.kraken.com", "/0/public/Time", "global")],
        ),
        cex(
            "kraken_futures",
            "Kraken (Futures)",
            vec![ep_cex(
                "https://futures.kraken.com",
                "/derivatives/api/v3/tickers",
                "global",
            )],
        ),
        cex(
            "kucoin",
            "KuCoin",
            vec![ep_cex(
                "https://api.kucoin.com",
                "/api/v1/timestamp",
                "global",
            )],
        ),
        cex(
            "mexc",
            "MEXC",
            vec![ep_cex("https://api.mexc.com", "/api/v3/ping", "global")],
        ),
        cex(
            "coinex",
            "CoinEx",
            vec![ep_cex("https://api.coinex.com", "/v2/time", "global")],
        ),
        cex(
            "coinw",
            "CoinW",
            vec![ep_cex(
                "https://api.coinw.com",
                "/api/v1/public?command=returnTicker",
                "global",
            )],
        ),
        cex(
            "gate",
            "Gate",
            vec![ep_cex("https://api.gateio.ws", "/api/v4/spot/time", "global")],
        ),
        cex(
            "bitget",
            "Bitget",
            vec![ep_cex("https://api.bitget.com", "/api/v2/public/time", "global")],
        ),
        cex(
            "htx",
            "HTX",
            vec![
                ep_cex("https://api.huobi.pro", "/v1/common/timestamp", "global"),
                ep_cex("https://api-aws.huobi.pro", "/v1/common/timestamp", "aws"),
            ],
        ),
        cex(
            "bitfinex",
            "Bitfinex",
            vec![ep_cex(
                "https://api-pub.bitfinex.com",
                "/v2/platform/status",
                "global",
            )],
        ),
        cex(
            "bitstamp",
            "Bitstamp",
            vec![ep_cex(
                "https://www.bitstamp.net",
                "/api/v2/ticker/btcusd/",
                "global",
            )],
        ),
        cex(
            "gemini",
            "Gemini",
            vec![ep_cex("https://api.gemini.com", "/v1/pubticker/btcusd", "global")],
        ),
        cex(
            "cryptocom",
            "Crypto.com",
            vec![ep_cex(
                "https://api.crypto.com/exchange/v1",
                "/public/get-tickers?instrument_name=BTC_USDT",
                "global",
            )],
        ),
        cex(
            "bingx",
            "BingX",
            vec![ep_cex(
                "https://open-api.bingx.com",
                "/openApi/spot/v1/server/time",
                "global",
            )],
        ),
        cex(
            "bitmart",
            "BitMart",
            vec![ep_cex("https://api-cloud.bitmart.com", "/system/time", "global")],
        ),
        cex(
            "poloniex",
            "Poloniex",
            vec![ep_cex("https://api.poloniex.com", "/timestamp", "global")],
        ),
        cex(
            "xt",
            "XT",
            vec![ep_cex("https://sapi.xt.com", "/v4/public/time", "global")],
        ),
        cex(
            "whitebit",
            "WhiteBIT",
            vec![ep_cex("https://whitebit.com", "/api/v4/public/time", "global")],
        ),
        cex(
            "blofin",
            "BloFin",
            vec![ep_cex(
                "https://openapi.blofin.com",
                "/api/v1/market/tickers?instId=BTC-USDT",
                "global",
            )],
        ),
    ]
}

/// Default EVM RPC venues, built from the shared pool in
/// [`crate::exchanges::endpoints`] rather than a second hand-maintained list.
///
/// The pools there are what the on-chain adapters actually fall back across,
/// and they are deeper and periodically re-verified. Racing a *different*,
/// shallower list here would report latency for endpoints nothing dials and
/// stay silent about the ones that matter - and it is how the two lists drift
/// apart. Replaced wholesale when `ARB_LATENCY_RPCS` is set.
fn default_rpc_venues() -> Vec<Venue> {
    crate::exchanges::endpoints::default_rpc_chains()
        .into_iter()
        .filter_map(|chain_id| {
            let endpoints: Vec<Endpoint> = crate::exchanges::endpoints::rpc_pool(chain_id)
                .iter()
                .map(|url| ep(url, &region_from_url(url)))
                .collect();
            if endpoints.is_empty() {
                return None;
            }
            Some(Venue {
                id: venue_id_for_chain(chain_id)
                    .map(str::to_string)
                    .unwrap_or_else(|| format!("chain_{chain_id}")),
                label: chain_label(chain_id),
                category: "blockchain",
                kind: ProbeKind::Rpc,
                chain_id: Some(chain_id),
                endpoints,
            })
        })
        .collect()
}

/// Human label for an EVM chain id. Falls back to the bare id so a chain added
/// through `ARB_RPC_CHAINS` still renders rather than disappearing.
fn chain_label(chain_id: u64) -> String {
    match chain_id {
        1 => "Ethereum".to_string(),
        10 => "Optimism".to_string(),
        56 => "BNB Smart Chain".to_string(),
        137 => "Polygon".to_string(),
        8453 => "Base".to_string(),
        42161 => "Arbitrum One".to_string(),
        43114 => "Avalanche C-Chain".to_string(),
        59144 => "Linea".to_string(),
        534352 => "Scroll".to_string(),
        other => format!("Chain {other}"),
    }
}

/// Parse `ARB_LATENCY_RPCS` (`Label|url1;url2,Label2|url3`) into RPC venues,
/// falling back to the default chain set when unset or empty.
fn rpc_venues_from_env() -> Vec<Venue> {
    let Ok(raw) = std::env::var("ARB_LATENCY_RPCS") else {
        return default_rpc_venues();
    };
    let parsed: Vec<Venue> = raw
        .split(',')
        .filter_map(|entry| {
            let (label, urls) = entry.split_once('|')?;
            let label = label.trim();
            if label.is_empty() {
                return None;
            }
            let endpoints: Vec<Endpoint> = urls
                .split(';')
                .map(str::trim)
                .filter(|u| !u.is_empty())
                .map(|u| ep(u, &region_from_url(u)))
                .collect();
            if endpoints.is_empty() {
                return None;
            }
            Some(Venue {
                id: slugify(label),
                label: label.to_string(),
                category: "blockchain",
                kind: ProbeKind::Rpc,
                // An operator-named chain carries no id, so its winner is shown
                // in the dashboard but not adopted by the on-chain adapters -
                // which is the safe direction for a hand-written override.
                chain_id: None,
                endpoints,
            })
        })
        .collect();
    if parsed.is_empty() {
        default_rpc_venues()
    } else {
        parsed
    }
}

/// Derive a short region label from a URL host (its second-level domain), e.g.
/// `https://ethereum-rpc.publicnode.com` → `publicnode`.
fn region_from_url(url: &str) -> String {
    let host = url
        .split("://")
        .nth(1)
        .unwrap_or(url)
        .split('/')
        .next()
        .unwrap_or("")
        .split(':')
        .next()
        .unwrap_or("");
    let labels: Vec<&str> = host.split('.').filter(|l| !l.is_empty()).collect();
    if labels.len() >= 2 {
        labels[labels.len() - 2].to_string()
    } else {
        host.to_string()
    }
}

/// Lowercase, replace any non-alphanumeric run with a single underscore.
fn slugify(label: &str) -> String {
    let mut out = String::with_capacity(label.len());
    let mut prev_us = false;
    for ch in label.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            prev_us = false;
        } else if !prev_us {
            out.push('_');
            prev_us = true;
        }
    }
    out.trim_matches('_').to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(latency_ms: f64, ok: bool) -> Sample {
        Sample {
            latency_ms,
            ok,
            http_status: Some(if ok { 200 } else { 404 }),
            block_height: None,
            error: (!ok).then(|| "http 404".to_string()),
            checked_at_ms: 0,
        }
    }

    fn window(latencies: &[(f64, bool)]) -> VecDeque<Sample> {
        latencies.iter().map(|(l, ok)| sample(*l, *ok)).collect()
    }

    #[test]
    fn percentile_picks_nearest_rank() {
        let sorted = vec![10.0, 20.0, 30.0, 40.0, 50.0];
        assert_eq!(percentile(&sorted, 0.50), 30.0);
        assert_eq!(percentile(&sorted, 0.95), 50.0);
        assert_eq!(percentile(&sorted, 0.0), 10.0);
    }

    #[test]
    fn fold_stats_ignores_failed_samples_in_latency() {
        let w = window(&[(10.0, true), (2000.0, false), (30.0, true)]);
        let s = fold_stats(Some(&w));
        assert_eq!(s.samples, 3);
        assert!((s.success_rate - 2.0 / 3.0).abs() < 1e-9);
        assert_eq!(s.min_ms, Some(10.0));
        assert_eq!(s.max_ms, Some(30.0));
        assert_eq!(s.avg_ms, Some(20.0));
        assert_eq!(s.last_ms, Some(30.0));
        assert!(s.last_ok);
    }

    #[test]
    fn selects_fastest_healthy_endpoint() {
        let endpoints = vec![ep("a", "ra"), ep("b", "rb"), ep("c", "rc")];
        let mut store = HashMap::new();
        store.insert("a".to_string(), window(&[(200.0, true), (200.0, true)]));
        store.insert("b".to_string(), window(&[(50.0, true), (50.0, true)])); // fastest
        store.insert("c".to_string(), window(&[(30.0, false), (30.0, false)])); // unhealthy
        let pick = select_endpoint(&endpoints, &store, None);
        assert_eq!(pick.as_deref(), Some("b"));
    }

    #[test]
    fn hysteresis_keeps_incumbent_on_near_tie() {
        let endpoints = vec![ep("a", "ra"), ep("b", "rb")];
        let mut store = HashMap::new();
        // Incumbent 'a' at 100ms, challenger 'b' at 90ms — only 10% better,
        // under the 15% switch threshold, so we keep 'a'.
        store.insert("a".to_string(), window(&[(100.0, true), (100.0, true)]));
        store.insert("b".to_string(), window(&[(90.0, true), (90.0, true)]));
        let pick = select_endpoint(&endpoints, &store, Some("a"));
        assert_eq!(pick.as_deref(), Some("a"));
    }

    #[test]
    fn switches_for_meaningful_improvement() {
        let endpoints = vec![ep("a", "ra"), ep("b", "rb")];
        let mut store = HashMap::new();
        // Challenger 'b' at 50ms is half of incumbent 'a' at 100ms → switch.
        store.insert("a".to_string(), window(&[(100.0, true), (100.0, true)]));
        store.insert("b".to_string(), window(&[(50.0, true), (50.0, true)]));
        let pick = select_endpoint(&endpoints, &store, Some("a"));
        assert_eq!(pick.as_deref(), Some("b"));
    }

    #[test]
    fn switches_off_unhealthy_incumbent() {
        let endpoints = vec![ep("a", "ra"), ep("b", "rb")];
        let mut store = HashMap::new();
        // Incumbent 'a' went unhealthy → switch to healthy 'b' even though it's
        // slower than 'a' ever was.
        store.insert("a".to_string(), window(&[(50.0, false), (50.0, false)]));
        store.insert("b".to_string(), window(&[(300.0, true), (300.0, true)]));
        let pick = select_endpoint(&endpoints, &store, Some("a"));
        assert_eq!(pick.as_deref(), Some("b"));
    }

    #[test]
    fn falls_back_to_first_endpoint_before_any_samples() {
        let endpoints = vec![ep("a", "ra"), ep("b", "rb")];
        let store = HashMap::new();
        let pick = select_endpoint(&endpoints, &store, None);
        assert_eq!(pick.as_deref(), Some("a"));
    }

    #[test]
    fn background_probe_plan_keeps_incumbent_and_rotates_one_challenger() {
        let venue = Venue {
            id: "test".to_string(),
            label: "Test".to_string(),
            category: "exchange",
            kind: ProbeKind::Cex,
            chain_id: None,
            endpoints: vec![ep("a", "a"), ep("b", "b"), ep("c", "c")],
        };
        let mut next = 0;

        let first: Vec<_> = scheduled_endpoints(&venue, Some("a"), &mut next)
            .into_iter()
            .map(|endpoint| endpoint.url.as_str())
            .collect();
        let second: Vec<_> = scheduled_endpoints(&venue, Some("a"), &mut next)
            .into_iter()
            .map(|endpoint| endpoint.url.as_str())
            .collect();

        assert_eq!(first, ["a", "b"]);
        assert_eq!(second, ["a", "c"]);
    }

    #[test]
    fn first_probe_plan_races_all_candidates() {
        let venue = Venue {
            id: "test".to_string(),
            label: "Test".to_string(),
            category: "exchange",
            kind: ProbeKind::Cex,
            chain_id: None,
            endpoints: vec![ep("a", "a"), ep("b", "b"), ep("c", "c")],
        };
        let mut next = 0;
        let plan: Vec<_> = scheduled_endpoints(&venue, None, &mut next)
            .into_iter()
            .map(|endpoint| endpoint.url.as_str())
            .collect();
        assert_eq!(plan, ["a", "b", "c"]);
    }

    #[test]
    fn region_from_url_extracts_sld() {
        assert_eq!(
            region_from_url("https://ethereum-rpc.publicnode.com"),
            "publicnode"
        );
        assert_eq!(region_from_url("https://arb1.arbitrum.io/rpc"), "arbitrum");
        assert_eq!(region_from_url("https://api.coinex.com/v2/time"), "coinex");
    }

    #[test]
    fn slugify_normalizes_labels() {
        assert_eq!(slugify("Arbitrum One"), "arbitrum_one");
        assert_eq!(slugify("BNB Smart Chain!!"), "bnb_smart_chain");
        assert_eq!(slugify("  Base  "), "base");
    }

    #[test]
    fn ep_cex_splits_base_from_probe_path() {
        let e = ep_cex("https://api.binance.com", "/api/v3/ping", "global");
        assert_eq!(e.base_url, "https://api.binance.com");
        assert_eq!(e.url, "https://api.binance.com/api/v3/ping");
        // RPC-style ep: base == url.
        let r = ep("https://eth.drpc.org", "drpc");
        assert_eq!(r.base_url, r.url);
    }

    #[test]
    fn venue_id_for_chain_maps_known_chains() {
        assert_eq!(venue_id_for_chain(1), Some("ethereum"));
        assert_eq!(venue_id_for_chain(42161), Some("arbitrum"));
        assert_eq!(venue_id_for_chain(8453), Some("base"));
        assert_eq!(venue_id_for_chain(999_999), None);
    }

    #[test]
    fn registry_publish_then_resolve_roundtrips() {
        // Unique venue id so the shared process-global map can't collide with
        // other tests running in the same binary.
        let vid = "test_chain_zzz";
        assert_eq!(best_endpoint(vid), None);
        publish_base(vid, "https://fast.example");
        assert_eq!(best_endpoint(vid).as_deref(), Some("https://fast.example"));
        // Re-publishing a new winner overwrites.
        publish_base(vid, "https://faster.example");
        assert_eq!(
            best_endpoint(vid).as_deref(),
            Some("https://faster.example")
        );
    }

    #[test]
    fn best_rpc_for_chain_reads_published_base() {
        // Publish under a real chain's venue id and resolve by chain id.
        publish_base("optimism", "https://op.example");
        assert_eq!(
            best_rpc_for_chain(10).as_deref(),
            Some("https://op.example")
        );
        // Untracked chain never resolves.
        assert_eq!(best_rpc_for_chain(123_456), None);
    }

    #[test]
    fn default_catalog_has_multi_endpoint_venues() {
        let cex = default_cex_venues();
        let rpc = default_rpc_venues();
        // Binance spot races several mirrors; every chain has >1 provider.
        assert!(
            cex.iter()
                .find(|v| v.id == "binance_spot")
                .unwrap()
                .endpoints
                .len()
                >= 3
        );
        assert!(rpc.iter().all(|v| !v.endpoints.is_empty()));
        assert!(rpc.iter().any(|v| v.endpoints.len() >= 3));
    }
}
