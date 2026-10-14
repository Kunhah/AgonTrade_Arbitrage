//! Venue adapters for the P2P screener: one request shape and one parser per
//! venue, plus the small lookup tables some of them need (payment-method
//! names, currency ids).
//!
//! Every parser is a pure function over the venue's JSON so the field mapping
//! is tested against captured payloads, not the live network. All endpoints
//! are the public ones the venues' own P2P pages call; none authenticates.
//!
//! Every venue names sides from a different point of view. The adapters
//! translate to the user's side: an [`Side::Ask`] is an advertiser *selling*
//! USDT (the user buys), a [`Side::Bid`] an advertiser *buying* it.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tokio::sync::{RwLock, Semaphore};
use tracing::warn;

use crate::exchanges::http_client::{apply_egress_policy, json_decimal, json_or_status};
use crate::p2p_screener::{ASSET, P2pAd, Side};

pub type FetchResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Venues the scanner reads, in display order.
pub const VENUES: &[&str] = &["binance", "bybit", "okx", "bitget", "kucoin", "htx", "mexc"];

/// Ads read per (venue, fiat, side). One page; the useful prices are at the
/// top of the book and a deeper read only multiplies requests.
pub const ADS_PER_SIDE: usize = 20;

/// Requests in flight per venue at once.
const PER_VENUE_CONCURRENCY: usize = 2;

/// Pause before the single retry after an HTTP 429.
const RATE_LIMIT_BACKOFF: Duration = Duration::from_millis(1500);

/// MEXC addresses coins by an opaque id rather than a ticker. This is USDT's.
const MEXC_USDT_COIN_ID: &str = "128f589271cb4951b03e71e6323eb7be";

/// A side a venue does not publish without a login. Reported on the venue row
/// instead of as an error, so a one-sided venue still serves the side it has.
pub fn unpublished_side(venue: &str, side: Side) -> Option<&'static str> {
    match (venue, side) {
        ("bitget", Side::Ask) => Some("Bitget does not publish its sell ads without a login"),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Field helpers.
// ---------------------------------------------------------------------------

fn dec_at(value: &Value, key: &str) -> Decimal {
    value
        .get(key)
        .and_then(json_decimal)
        .unwrap_or(Decimal::ZERO)
}

/// A rate a venue may send as `0.98`, `"0.98"`, `98` or `"99.51%"`, as 0..=1.
fn rate_at(value: &Value, key: &str) -> Decimal {
    let Some(raw) = value.get(key) else {
        return Decimal::ZERO;
    };
    let parsed = match raw {
        Value::String(s) => {
            let trimmed = s.trim();
            match trimmed.strip_suffix('%') {
                Some(pct) => pct
                    .trim()
                    .parse::<Decimal>()
                    .map(|v| v / dec!(100))
                    .unwrap_or_default(),
                None => trimmed.parse::<Decimal>().unwrap_or_default(),
            }
        }
        other => json_decimal(other).unwrap_or_default(),
    };
    if parsed > Decimal::ONE {
        parsed / dec!(100)
    } else {
        parsed
    }
}

fn u64_at(value: &Value, key: &str) -> u64 {
    value
        .get(key)
        .and_then(|v| {
            v.as_u64()
                .or_else(|| v.as_f64().map(|f| f.max(0.0) as u64))
                .or_else(|| v.as_str()?.trim().parse().ok())
        })
        .unwrap_or(0)
}

fn str_at(value: &Value, key: &str) -> String {
    value
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn bool_at(value: &Value, key: &str) -> bool {
    value.get(key).and_then(Value::as_bool).unwrap_or(false)
}

fn names_at(value: &Value, list: &str, field: &str) -> Vec<String> {
    value
        .get(list)
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.get(field).and_then(Value::as_str))
                .filter(|name| !name.is_empty())
                .map(String::from)
                .collect()
        })
        .unwrap_or_default()
}

fn named_ids(
    ids: impl Iterator<Item = String>,
    names: &HashMap<String, String>,
    venue: &str,
) -> Vec<String> {
    ids.filter(|id| !id.is_empty())
        .map(|id| {
            names
                .get(&id)
                .cloned()
                .unwrap_or_else(|| format!("{venue} #{id}"))
        })
        .collect()
}

fn finish(mut ads: Vec<P2pAd>) -> Vec<P2pAd> {
    ads.retain(|ad| ad.price > Decimal::ZERO);
    ads
}

// ---------------------------------------------------------------------------
// Parsers.
// ---------------------------------------------------------------------------

/// Binance `adv/search` response -> ads. `side` is the user side the request
/// asked for; the payload's own `tradeType` is the advertiser's.
pub fn parse_binance(payload: &Value, side: Side) -> FetchResult<Vec<P2pAd>> {
    let code = str_at(payload, "code");
    if code != "000000" {
        return Err(format!("binance p2p returned code {code}: {}", payload["message"]).into());
    }
    let Some(rows) = payload.get("data").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    Ok(finish(
        rows.iter()
            .filter_map(|row| {
                let adv = row.get("adv")?;
                let advertiser = row.get("advertiser")?;
                let max = adv
                    .get("dynamicMaxSingleTransAmount")
                    .and_then(json_decimal)
                    .unwrap_or_else(|| dec_at(adv, "maxSingleTransAmount"));
                let methods = adv
                    .get("tradeMethods")
                    .and_then(Value::as_array)
                    .map(|methods| {
                        methods
                            .iter()
                            .filter_map(|m| {
                                m.get("tradeMethodName")
                                    .and_then(Value::as_str)
                                    .filter(|s| !s.is_empty())
                                    .or_else(|| m.get("identifier").and_then(Value::as_str))
                                    .map(String::from)
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                Some(P2pAd {
                    venue: "binance".to_string(),
                    side,
                    price: dec_at(adv, "price"),
                    available_usdt: dec_at(adv, "surplusAmount"),
                    min_fiat: dec_at(adv, "minSingleTransAmount"),
                    max_fiat: max,
                    payment_methods: methods,
                    merchant: str_at(advertiser, "nickName"),
                    orders: u64_at(advertiser, "monthOrderCount"),
                    completion_rate: rate_at(advertiser, "monthFinishRate"),
                    restrictions: binance_restrictions(adv),
                })
            })
            .collect(),
    ))
}

fn binance_restrictions(adv: &Value) -> Vec<String> {
    let mut out = Vec::new();
    let days = u64_at(adv, "buyerRegDaysLimit");
    if days > 0 {
        out.push(format!("account at least {days} days old"));
    }
    let orders = u64_at(adv, "userTradeCompleteCountMin").max(u64_at(adv, "userAllTradeCountMin"));
    if orders > 0 {
        out.push(format!("at least {orders} completed orders"));
    }
    let rate = rate_at(adv, "userTradeCompleteRateMin");
    if rate > Decimal::ZERO {
        out.push(format!(
            "completion at least {}%",
            (rate * dec!(100)).round_dp(0)
        ));
    }
    let btc = dec_at(adv, "buyerBtcPositionLimit");
    if btc > Decimal::ZERO {
        out.push(format!("holds at least {} BTC", btc.normalize()));
    }
    if bool_at(adv, "takerAdditionalKycRequired") {
        out.push("extra KYC".to_string());
    }
    out
}

/// Bybit `item/online` response -> ads. Payment methods arrive as numeric ids
/// and are named through `payment_names` (Bybit's own payment list).
pub fn parse_bybit(
    payload: &Value,
    side: Side,
    payment_names: &HashMap<String, String>,
) -> FetchResult<Vec<P2pAd>> {
    let code = u64_at(payload, "ret_code");
    if code != 0 {
        return Err(format!("bybit p2p returned ret_code {code}: {}", payload["ret_msg"]).into());
    }
    let Some(rows) = payload
        .get("result")
        .and_then(|r| r.get("items"))
        .and_then(Value::as_array)
    else {
        return Ok(Vec::new());
    };
    Ok(finish(
        rows.iter()
            .map(|row| P2pAd {
                venue: "bybit".to_string(),
                side,
                price: dec_at(row, "price"),
                available_usdt: dec_at(row, "lastQuantity"),
                min_fiat: dec_at(row, "minAmount"),
                max_fiat: dec_at(row, "maxAmount"),
                payment_methods: named_ids(
                    row.get("payments")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter_map(|id| {
                            id.as_str()
                                .map(String::from)
                                .or_else(|| id.as_u64().map(|n| n.to_string()))
                        }),
                    payment_names,
                    "bybit",
                ),
                merchant: str_at(row, "nickName"),
                orders: u64_at(row, "recentOrderNum"),
                completion_rate: rate_at(row, "recentExecuteRate"),
                restrictions: Vec::new(),
            })
            .collect(),
    ))
}

/// Bybit `queryAllPaymentList` response -> id -> display name.
pub fn parse_bybit_payment_names(payload: &Value) -> HashMap<String, String> {
    payload
        .get("result")
        .and_then(|r| r.get("paymentConfigVo"))
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter_map(|row| {
                    let id = str_at(row, "paymentType");
                    let name = str_at(row, "paymentName");
                    (!id.is_empty() && !name.is_empty()).then_some((id, name))
                })
                .collect()
        })
        .unwrap_or_default()
}

/// OKX `tradingOrders/books` response -> ads. OKX keys the list by the
/// advertiser's side, which for a `side=sell` request is the user's ask.
pub fn parse_okx(payload: &Value, side: Side) -> FetchResult<Vec<P2pAd>> {
    let code = u64_at(payload, "code");
    if code != 0 {
        return Err(format!("okx p2p returned code {code}: {}", payload["msg"]).into());
    }
    let key = match side {
        Side::Ask => "sell",
        Side::Bid => "buy",
    };
    let Some(rows) = payload
        .get("data")
        .and_then(|d| d.get(key))
        .and_then(Value::as_array)
    else {
        return Ok(Vec::new());
    };
    Ok(finish(
        rows.iter()
            .take(ADS_PER_SIDE)
            .map(|row| P2pAd {
                venue: "okx".to_string(),
                side,
                price: dec_at(row, "price"),
                available_usdt: dec_at(row, "availableAmount"),
                min_fiat: dec_at(row, "quoteMinAmountPerOrder"),
                max_fiat: dec_at(row, "quoteMaxAmountPerOrder"),
                payment_methods: row
                    .get("paymentMethods")
                    .and_then(Value::as_array)
                    .map(|m| {
                        m.iter()
                            .filter_map(Value::as_str)
                            .map(String::from)
                            .collect()
                    })
                    .unwrap_or_default(),
                merchant: str_at(row, "nickName"),
                orders: u64_at(row, "completedOrderQuantity"),
                completion_rate: rate_at(row, "completedRate"),
                restrictions: okx_restrictions(row),
            })
            .collect(),
    ))
}

fn okx_restrictions(row: &Value) -> Vec<String> {
    let mut out = Vec::new();
    let orders = u64_at(row, "minCompletedOrderQuantity");
    if orders > 0 {
        out.push(format!("at least {orders} completed orders"));
    }
    let sells = u64_at(row, "minSellOrders");
    if sells > 0 {
        out.push(format!("at least {sells} sell orders"));
    }
    let rate = rate_at(row, "minCompletionRate");
    if rate > Decimal::ZERO {
        out.push(format!(
            "completion at least {}%",
            (rate * dec!(100)).round_dp(0)
        ));
    }
    let kyc = u64_at(row, "minKycLevel");
    if kyc > 1 {
        out.push(format!("KYC level {kyc}"));
    }
    let created_before = row
        .get("maxUserCreatedDate")
        .and_then(Value::as_i64)
        .filter(|ms| *ms > 0);
    if let Some(ms) = created_before
        && let Some(date) = chrono::DateTime::from_timestamp_millis(ms)
    {
        out.push(format!(
            "account created before {}",
            date.format("%Y-%m-%d")
        ));
    }
    if bool_at(row, "verificationRequired") {
        out.push("extra verification".to_string());
    }
    let countries: Vec<String> = row
        .get("whitelistedCountries")
        .and_then(Value::as_array)
        .map(|c| {
            c.iter()
                .filter_map(Value::as_str)
                .map(String::from)
                .collect()
        })
        .unwrap_or_default();
    if !countries.is_empty() && !countries.iter().any(|c| c == "ALL_COUNTRIES") {
        out.push(format!("residents of {}", countries.join(", ")));
    }
    out
}

/// Bitget `queryAdvList` response -> ads. Only the advertiser-buys list is
/// public, see [`unpublished_side`].
pub fn parse_bitget(payload: &Value, side: Side) -> FetchResult<Vec<P2pAd>> {
    let code = str_at(payload, "code");
    if code != "00000" {
        return Err(format!("bitget p2p returned code {code}: {}", payload["msg"]).into());
    }
    let Some(rows) = payload
        .get("data")
        .and_then(|d| d.get("dataList"))
        .and_then(Value::as_array)
    else {
        return Ok(Vec::new());
    };
    Ok(finish(
        rows.iter()
            .map(|row| {
                let thirty = u64_at(row, "thirtyTunoverNum");
                P2pAd {
                    venue: "bitget".to_string(),
                    side,
                    price: dec_at(row, "price"),
                    available_usdt: dec_at(row, "lastAmount"),
                    min_fiat: dec_at(row, "minAmount"),
                    max_fiat: dec_at(row, "maxAmount"),
                    payment_methods: names_at(row, "paymethodInfo", "paymethodName"),
                    merchant: str_at(row, "nickName"),
                    orders: if thirty > 0 {
                        thirty
                    } else {
                        u64_at(row, "turnoverNum")
                    },
                    completion_rate: rate_at(row, "thirtyCompletionRate"),
                    restrictions: Vec::new(),
                }
            })
            .collect(),
    ))
}

/// KuCoin `otc/ad/list` response -> ads. Unsorted on the wire.
pub fn parse_kucoin(payload: &Value, side: Side) -> FetchResult<Vec<P2pAd>> {
    if !payload
        .get("success")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return Err(format!("kucoin p2p returned an error: {}", payload["msg"]).into());
    }
    let Some(rows) = payload.get("items").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    Ok(finish(
        rows.iter()
            .map(|row| {
                // Fixed-price ads carry `limitPrice`; floating ones `floatPrice`.
                let price = row
                    .get("limitPrice")
                    .and_then(json_decimal)
                    .filter(|p| *p > Decimal::ZERO)
                    .unwrap_or_else(|| dec_at(row, "floatPrice"));
                let mut restrictions = Vec::new();
                if bool_at(row, "needKyc") {
                    restrictions.push("KYC required".to_string());
                }
                P2pAd {
                    venue: "kucoin".to_string(),
                    side,
                    price,
                    available_usdt: dec_at(row, "currencyBalanceQuantity"),
                    min_fiat: dec_at(row, "limitMinQuote"),
                    max_fiat: dec_at(row, "limitMaxQuote"),
                    payment_methods: names_at(row, "adPayTypes", "payTypeNameEn"),
                    merchant: str_at(row, "nickName"),
                    orders: u64_at(row, "dealOrderNum"),
                    completion_rate: rate_at(row, "dealOrderRate"),
                    restrictions,
                }
            })
            .collect(),
    ))
}

/// HTX `trade-market` response -> ads.
pub fn parse_htx(payload: &Value, side: Side) -> FetchResult<Vec<P2pAd>> {
    let code = u64_at(payload, "code");
    if code != 200 {
        return Err(format!("htx p2p returned code {code}: {}", payload["message"]).into());
    }
    let Some(rows) = payload.get("data").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    Ok(finish(
        rows.iter()
            .map(|row| P2pAd {
                venue: "htx".to_string(),
                side,
                price: dec_at(row, "price"),
                available_usdt: dec_at(row, "tradeCount"),
                min_fiat: dec_at(row, "minTradeLimit"),
                max_fiat: dec_at(row, "maxTradeLimit"),
                payment_methods: names_at(row, "payMethods", "name"),
                merchant: str_at(row, "userName"),
                orders: u64_at(row, "tradeMonthTimes"),
                completion_rate: rate_at(row, "orderCompleteRate"),
                restrictions: Vec::new(),
            })
            .collect(),
    ))
}

/// HTX `config-list?type=currency` response -> fiat code -> currency id.
pub fn parse_htx_currencies(payload: &Value) -> HashMap<String, u64> {
    payload
        .get("data")
        .and_then(|d| d.get("currency"))
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter_map(|row| {
                    let code = str_at(row, "nameShort").to_ascii_uppercase();
                    let id = row.get("currencyId").and_then(Value::as_u64)?;
                    (!code.is_empty()).then_some((code, id))
                })
                .collect()
        })
        .unwrap_or_default()
}

/// MEXC `api/market` response -> ads.
pub fn parse_mexc(
    payload: &Value,
    side: Side,
    payment_names: &HashMap<String, String>,
) -> FetchResult<Vec<P2pAd>> {
    let code = u64_at(payload, "code");
    if code != 0 {
        return Err(format!("mexc p2p returned code {code}: {}", payload["msg"]).into());
    }
    let Some(rows) = payload.get("data").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    Ok(finish(
        rows.iter()
            .map(|row| {
                let stats = row
                    .get("merchantStatistics")
                    .cloned()
                    .unwrap_or(Value::Null);
                let merchant = row.get("merchant").cloned().unwrap_or(Value::Null);
                P2pAd {
                    venue: "mexc".to_string(),
                    side,
                    price: dec_at(row, "price"),
                    available_usdt: dec_at(row, "availableQuantity"),
                    min_fiat: dec_at(row, "minTradeLimit"),
                    max_fiat: dec_at(row, "maxTradeLimit"),
                    payment_methods: named_ids(
                        str_at(row, "payMethod")
                            .split(',')
                            .map(|id| id.trim().to_string()),
                        payment_names,
                        "mexc",
                    ),
                    merchant: str_at(&merchant, "nickName"),
                    orders: u64_at(&stats, "doneLastMonthCount"),
                    completion_rate: rate_at(&stats, "lastMonthCompleteRate"),
                    restrictions: mexc_restrictions(row),
                }
            })
            .collect(),
    ))
}

fn mexc_restrictions(row: &Value) -> Vec<String> {
    let mut out = Vec::new();
    let days = u64_at(row, "minRegisterDate");
    if days > 0 {
        out.push(format!("account at least {days} days old"));
    }
    let country = str_at(row, "supportKycCountry");
    if !country.is_empty() {
        out.push(format!("KYC from {country}"));
    }
    if bool_at(row, "requireMobile") {
        out.push("verified phone".to_string());
    }
    out
}

/// MEXC `api/payment/method` response -> id -> display name.
pub fn parse_mexc_payment_names(payload: &Value) -> HashMap<String, String> {
    payload
        .get("data")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter_map(|row| {
                    let id = row.get("id").and_then(|v| {
                        v.as_u64()
                            .map(|n| n.to_string())
                            .or_else(|| v.as_str().map(String::from))
                    })?;
                    let name = str_at(row, "name");
                    (!name.is_empty()).then_some((id, name))
                })
                .collect()
        })
        .unwrap_or_default()
}

// ---------------------------------------------------------------------------
// Fetching.
// ---------------------------------------------------------------------------

/// HTTP client plus the per-venue lookup tables, loaded lazily and retried on
/// the next cycle when a load fails. Ads parse without them - an unnamed
/// payment shows as `venue #id` - except HTX, which cannot be queried for a
/// fiat whose id is unknown.
pub struct VenueClients {
    client: Client,
    /// One small permit pool per venue. The cycle's global concurrency would
    /// otherwise let one venue take every slot at once - Bitget answers that
    /// with HTTP 429.
    pacing: HashMap<&'static str, Arc<Semaphore>>,
    bybit_payments: RwLock<HashMap<String, String>>,
    htx_currencies: RwLock<HashMap<String, u64>>,
    mexc_payments: RwLock<HashMap<String, HashMap<String, String>>>,
}

impl Default for VenueClients {
    fn default() -> Self {
        Self::new()
    }
}

impl VenueClients {
    pub fn new() -> Self {
        let client = apply_egress_policy(
            Client::builder()
                .timeout(Duration::from_secs(10))
                .connect_timeout(Duration::from_secs(4))
                // Some of these endpoints serve their web app and turn away
                // clients that do not look like a browser.
                .user_agent(
                    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) \
                     Chrome/128.0 Safari/537.36",
                ),
            None,
        )
        .build()
        .unwrap_or_default();
        Self {
            client,
            pacing: VENUES
                .iter()
                .map(|venue| (*venue, Arc::new(Semaphore::new(PER_VENUE_CONCURRENCY))))
                .collect(),
            bybit_payments: RwLock::new(HashMap::new()),
            htx_currencies: RwLock::new(HashMap::new()),
            mexc_payments: RwLock::new(HashMap::new()),
        }
    }

    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Load whichever lookup tables are still missing.
    pub async fn prepare(&self, fiats: &[String]) {
        if self.bybit_payments.read().await.is_empty() {
            match self
                .post_json(
                    "https://api2.bybit.com/fiat/otc/configuration/queryAllPaymentList",
                    &json!({}),
                )
                .await
            {
                Ok(payload) => {
                    let names = parse_bybit_payment_names(&payload);
                    if !names.is_empty() {
                        *self.bybit_payments.write().await = names;
                    }
                }
                Err(error) => warn!(%error, "bybit payment list unavailable"),
            }
        }
        if self.htx_currencies.read().await.is_empty() {
            match self
                .get_json("https://www.htx.com/-/x/otc/v1/data/config-list?type=currency")
                .await
            {
                Ok(payload) => {
                    let ids = parse_htx_currencies(&payload);
                    if !ids.is_empty() {
                        *self.htx_currencies.write().await = ids;
                    }
                }
                Err(error) => warn!(%error, "htx currency list unavailable"),
            }
        }
        for fiat in fiats {
            if self.mexc_payments.read().await.contains_key(fiat) {
                continue;
            }
            let url = format!("https://p2p.mexc.com/api/payment/method?currency={fiat}");
            match self.get_json(&url).await {
                Ok(payload) => {
                    self.mexc_payments
                        .write()
                        .await
                        .insert(fiat.clone(), parse_mexc_payment_names(&payload));
                }
                Err(error) => warn!(%error, fiat, "mexc payment list unavailable"),
            }
        }
    }

    async fn get_json(&self, url: &str) -> FetchResult<Value> {
        self.send(|| self.client.get(url)).await
    }

    async fn post_json(&self, url: &str, body: &Value) -> FetchResult<Value> {
        self.send(|| self.client.post(url).json(body)).await
    }

    /// Send once, and once more after a pause if the venue answers 429. The
    /// per-venue permit in [`Self::fetch_side`] keeps that rare; the retry
    /// covers a burst from another client sharing the egress address.
    async fn send(&self, request: impl Fn() -> reqwest::RequestBuilder) -> FetchResult<Value> {
        let response = request().send().await?;
        if response.status() != reqwest::StatusCode::TOO_MANY_REQUESTS {
            return json_or_status(response).await;
        }
        tokio::time::sleep(RATE_LIMIT_BACKOFF).await;
        json_or_status(request().send().await?).await
    }

    /// One side of one venue's book for one fiat. A side the venue does not
    /// publish comes back empty, not as an error.
    pub async fn fetch_side(&self, venue: &str, fiat: &str, side: Side) -> FetchResult<Vec<P2pAd>> {
        if unpublished_side(venue, side).is_some() {
            return Ok(Vec::new());
        }
        let _permit = match self.pacing.get(venue) {
            Some(pool) => Some(Arc::clone(pool).acquire_owned().await?),
            None => None,
        };
        let ask = side == Side::Ask;
        match venue {
            "binance" => {
                let body = json!({
                    "fiat": fiat,
                    "asset": ASSET,
                    "page": 1,
                    "rows": ADS_PER_SIDE,
                    // Binance names the side from the user's point of view.
                    "tradeType": if ask { "BUY" } else { "SELL" },
                    "payTypes": [],
                    "publisherType": null,
                });
                parse_binance(
                    &self
                        .post_json(
                            "https://p2p.binance.com/bapi/c2c/v2/friendly/c2c/adv/search",
                            &body,
                        )
                        .await?,
                    side,
                )
            }
            "bybit" => {
                let body = json!({
                    "userId": "",
                    "tokenId": ASSET,
                    "currencyId": fiat,
                    "payment": [],
                    // "1" lists sell ads, i.e. the user's asks.
                    "side": if ask { "1" } else { "0" },
                    "size": ADS_PER_SIDE.to_string(),
                    "page": "1",
                    "amount": "",
                });
                let payload = self
                    .post_json("https://api2.bybit.com/fiat/otc/item/online", &body)
                    .await?;
                parse_bybit(&payload, side, &*self.bybit_payments.read().await)
            }
            "okx" => {
                let url = format!(
                    "https://www.okx.com/v3/c2c/tradingOrders/books?quoteCurrency={fiat}\
                     &baseCurrency={ASSET}&side={}&paymentMethod=all&userType=all",
                    if ask { "sell" } else { "buy" }
                );
                parse_okx(&self.get_json(&url).await?, side)
            }
            "bitget" => {
                let body = json!({
                    // 2 lists advertisers buying, i.e. the user's bids.
                    "side": 2,
                    "pageNo": 1,
                    "pageSize": ADS_PER_SIDE,
                    "coinCode": ASSET,
                    "fiatCode": fiat,
                    "languageType": 0,
                });
                parse_bitget(
                    &self
                        .post_json("https://www.bitget.com/v1/p2p/pub/adv/queryAdvList", &body)
                        .await?,
                    side,
                )
            }
            "kucoin" => {
                let url = format!(
                    "https://www.kucoin.com/_api/otc/ad/list?currency={ASSET}&side={}&legal={fiat}\
                     &page=1&pageSize={ADS_PER_SIDE}&status=PUTUP&lang=en_US",
                    if ask { "SELL" } else { "BUY" }
                );
                parse_kucoin(&self.get_json(&url).await?, side)
            }
            "htx" => {
                let Some(id) = self.htx_currencies.read().await.get(fiat).copied() else {
                    // Either the table has not loaded or HTX does not list
                    // this fiat; both read as "no ads" rather than an outage.
                    return Ok(Vec::new());
                };
                // coinId 2 is USDT.
                let url = format!(
                    "https://www.htx.com/-/x/otc/v1/data/trade-market?coinId=2&currency={id}\
                     &tradeType={}&currPage=1&payMethod=0&acceptOrder=0&blockType=general\
                     &online=1&range=0&onlyTradable=false",
                    if ask { "sell" } else { "buy" }
                );
                parse_htx(&self.get_json(&url).await?, side)
            }
            "mexc" => {
                let url = format!(
                    "https://p2p.mexc.com/api/market?allowTrade=false&amount=&blockTrade=false\
                     &coinId={MEXC_USDT_COIN_ID}&countryCode=&currency={fiat}&follow=false\
                     &haveTrade=false&page=1&payMethod=&tradeType={}",
                    if ask { "SELL" } else { "BUY" }
                );
                let payload = self.get_json(&url).await?;
                let names = self
                    .mexc_payments
                    .read()
                    .await
                    .get(fiat)
                    .cloned()
                    .unwrap_or_default();
                parse_mexc(&payload, side, &names)
            }
            other => Err(format!("unknown p2p venue {other}").into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rates_normalize_from_every_wire_form() {
        let v = json!({"a": "99.51%", "b": 98, "c": "0.9946", "d": 1.0, "e": "1"});
        assert_eq!(rate_at(&v, "a"), dec!(0.9951));
        assert_eq!(rate_at(&v, "b"), dec!(0.98));
        assert_eq!(rate_at(&v, "c"), dec!(0.9946));
        assert_eq!(rate_at(&v, "d"), dec!(1));
        assert_eq!(rate_at(&v, "e"), dec!(1));
        assert_eq!(rate_at(&v, "missing"), Decimal::ZERO);
    }

    #[test]
    fn parses_binance_payload_and_restrictions() {
        let payload = json!({
            "code": "000000",
            "data": [{
                "adv": {
                    "price": "1604.00", "surplusAmount": "163.82",
                    "minSingleTransAmount": "262000", "maxSingleTransAmount": "300000",
                    "dynamicMaxSingleTransAmount": "262242",
                    "buyerRegDaysLimit": 30, "userTradeCompleteCountMin": 10,
                    "takerAdditionalKycRequired": true,
                    "tradeMethods": [{"identifier": "BankArgentina", "tradeMethodName": "Bank Transfer (Argentina)"}]
                },
                "advertiser": {"nickName": "m1", "monthOrderCount": 12, "monthFinishRate": 1.0}
            }]
        });
        let ads = parse_binance(&payload, Side::Ask).unwrap();
        assert_eq!(ads.len(), 1);
        assert_eq!(ads[0].max_fiat, dec!(262242));
        assert_eq!(ads[0].payment_methods, vec!["Bank Transfer (Argentina)"]);
        assert_eq!(ads[0].completion_rate, dec!(1));
        assert_eq!(
            ads[0].restrictions,
            vec![
                "account at least 30 days old",
                "at least 10 completed orders",
                "extra KYC"
            ]
        );
    }

    #[test]
    fn binance_error_code_is_an_error() {
        assert!(parse_binance(&json!({"code": "100001", "message": "x"}), Side::Ask).is_err());
    }

    #[test]
    fn parses_bybit_payload_with_named_payments() {
        let payload = json!({
            "ret_code": 0,
            "result": {"items": [{
                "price": "5.203", "lastQuantity": "40450.2116", "minAmount": "300.00",
                "maxAmount": "120000.00", "payments": ["252", "999"], "nickName": "Silver",
                "recentOrderNum": 4615, "recentExecuteRate": 98
            }]}
        });
        let names = HashMap::from([("252".to_string(), "Pix".to_string())]);
        let ads = parse_bybit(&payload, Side::Bid, &names).unwrap();
        assert_eq!(ads[0].payment_methods, vec!["Pix", "bybit #999"]);
        assert_eq!(ads[0].completion_rate, dec!(0.98));
    }

    #[test]
    fn parses_bybit_payment_list() {
        let payload = json!({"result": {"paymentConfigVo": [
            {"paymentType": "252", "paymentName": "Pix"},
            {"paymentType": "696", "paymentName": ""}
        ]}});
        let names = parse_bybit_payment_names(&payload);
        assert_eq!(names.len(), 1);
        assert_eq!(names["252"], "Pix");
    }

    #[test]
    fn parses_okx_payload_side_and_restrictions() {
        let payload = json!({"code": 0, "data": {
            "sell": [{"price": "5.25", "availableAmount": "500.00",
                      "quoteMinAmountPerOrder": "1000.00", "quoteMaxAmountPerOrder": "2625.00",
                      "paymentMethods": ["PIX"], "nickName": "a",
                      "completedOrderQuantity": 185, "completedRate": "0.9946",
                      "minCompletedOrderQuantity": 50, "minCompletionRate": "0.98",
                      "minKycLevel": 1, "maxUserCreatedDate": 0,
                      "whitelistedCountries": ["AR"]}],
            "buy": []
        }});
        let asks = parse_okx(&payload, Side::Ask).unwrap();
        assert_eq!(asks[0].completion_rate, dec!(0.9946));
        assert_eq!(
            asks[0].restrictions,
            vec![
                "at least 50 completed orders",
                "completion at least 98%",
                "residents of AR"
            ]
        );
        assert!(parse_okx(&payload, Side::Bid).unwrap().is_empty());
    }

    #[test]
    fn parses_bitget_payload() {
        let payload = json!({"code": "00000", "data": {"dataList": [{
            "adType": 1, "price": "5.18", "lastAmount": "20229.24", "minAmount": "1000",
            "maxAmount": "100000", "nickName": "KELVIN", "thirtyTunoverNum": "147",
            "turnoverNum": "1224", "thirtyCompletionRate": "1",
            "paymethodInfo": [{"paymethodId": "9", "paymethodName": "Pix"}]
        }]}});
        let ads = parse_bitget(&payload, Side::Bid).unwrap();
        assert_eq!(ads[0].orders, 147);
        assert_eq!(ads[0].completion_rate, dec!(1));
        assert_eq!(ads[0].payment_methods, vec!["Pix"]);
        assert!(unpublished_side("bitget", Side::Ask).is_some());
        assert!(unpublished_side("bitget", Side::Bid).is_none());
    }

    #[test]
    fn parses_kucoin_payload_with_fixed_and_float_prices() {
        let payload = json!({"success": true, "items": [
            {"floatPrice": "5.25", "limitPrice": null, "currencyBalanceQuantity": "5242.67",
             "limitMinQuote": "500", "limitMaxQuote": "60000", "nickName": "JT",
             "dealOrderNum": 16549, "dealOrderRate": "99.51%", "needKyc": true,
             "adPayTypes": [{"payTypeNameEn": "Pix Pay"}]},
            {"floatPrice": "5.10", "limitPrice": "5.30", "currencyBalanceQuantity": "100",
             "limitMinQuote": "50", "limitMaxQuote": "500", "nickName": "x",
             "dealOrderNum": 3, "dealOrderRate": "100.00%", "adPayTypes": []}
        ]});
        let ads = parse_kucoin(&payload, Side::Ask).unwrap();
        assert_eq!(ads[0].price, dec!(5.25));
        assert_eq!(ads[0].completion_rate, dec!(0.9951));
        assert_eq!(ads[0].restrictions, vec!["KYC required"]);
        assert_eq!(ads[1].price, dec!(5.30), "fixed price wins over float");
    }

    #[test]
    fn parses_htx_payload_and_currency_table() {
        let payload = json!({"code": 200, "data": [{
            "price": "5.28", "tradeCount": "1837.78", "minTradeLimit": "300.00",
            "maxTradeLimit": "9000.00", "userName": "p", "tradeMonthTimes": 64,
            "orderCompleteRate": "98", "payMethods": [{"payMethodId": 1, "name": "PIX"}]
        }]});
        let ads = parse_htx(&payload, Side::Ask).unwrap();
        assert_eq!(ads[0].completion_rate, dec!(0.98));
        assert_eq!(ads[0].payment_methods, vec!["PIX"]);
        let table = parse_htx_currencies(&json!({"data": {"currency": [
            {"currencyId": 19, "nameShort": "BRL"}, {"currencyId": 30, "nameShort": "ars"}
        ]}}));
        assert_eq!(table["BRL"], 19);
        assert_eq!(table["ARS"], 30);
    }

    #[test]
    fn parses_mexc_payload_with_restrictions() {
        let payload = json!({"code": 0, "data": [{
            "price": 1399.5, "availableQuantity": 200.0, "minTradeLimit": 30000.0,
            "maxTradeLimit": 280000.0, "payMethod": "207,999",
            "minRegisterDate": 200, "supportKycCountry": "KR", "requireMobile": false,
            "merchant": {"nickName": "w"},
            "merchantStatistics": {"doneLastMonthCount": 45, "lastMonthCompleteRate": "1.0000"}
        }]});
        let names = HashMap::from([("207".to_string(), "Mercadopago".to_string())]);
        let ads = parse_mexc(&payload, Side::Ask, &names).unwrap();
        assert_eq!(ads[0].payment_methods, vec!["Mercadopago", "mexc #999"]);
        assert_eq!(ads[0].orders, 45);
        assert_eq!(
            ads[0].restrictions,
            vec!["account at least 200 days old", "KYC from KR"]
        );
        let list = parse_mexc_payment_names(&json!({"data": [{"id": 207, "name": "Mercadopago"}]}));
        assert_eq!(list["207"], "Mercadopago");
    }
}
