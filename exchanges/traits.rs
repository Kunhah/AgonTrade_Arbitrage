use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::sync::broadcast;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderRequest {
    pub symbol: String,
    pub side: OrderSide,
    pub order_type: OrderType,
    pub quantity: Decimal,
    pub price: Option<Decimal>,
    pub stop_price: Option<Decimal>,
    pub time_in_force: Option<TimeInForce>,
    pub leverage: Option<u32>, // For futures trading
    /// Contract surface - defaults to Spot so existing CEX callers don't need to
    /// populate this. Derivative venues (GMX V2, futures) read it to route the order.
    #[serde(default)]
    pub contract_type: ContractType,
    /// Optional margin mode for derivatives. Default isolated when needed.
    #[serde(default)]
    pub margin_mode: Option<MarginMode>,
    /// On-chain perps determine size from `collateral x leverage` rather than
    /// `quantity`; CEX exchanges ignore this field.
    #[serde(default)]
    pub collateral: Option<Decimal>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ContractType {
    #[default]
    #[serde(alias = "SPOT", alias = "spot")]
    Spot,
    #[serde(
        alias = "PERP",
        alias = "perp",
        alias = "PERPETUAL",
        alias = "perpetual",
        alias = "LINEAR",
        alias = "linear"
    )]
    LinearPerpetual,
    #[serde(alias = "FUTURES", alias = "futures", alias = "LINEAR_FUTURES")]
    LinearFutures,
}

impl ContractType {
    pub fn is_derivative(self) -> bool {
        !matches!(self, ContractType::Spot)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarginMode {
    #[serde(alias = "ISOLATED", alias = "isolated")]
    Isolated,
    #[serde(alias = "CROSS", alias = "CROSSED", alias = "cross")]
    Cross,
}

impl Default for MarginMode {
    fn default() -> Self {
        MarginMode::Isolated
    }
}

/// Unsigned EVM transaction payload returned to the frontend for wallet signing.
/// Used by on-chain exchanges that delegate signing to the user's MetaMask /
/// WalletConnect - the backend never sees the user's private key.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnsignedEvmOrder {
    pub chain_id: u64,
    pub to: String,
    /// Hex-encoded calldata (with 0x prefix).
    pub data: String,
    /// Decimal-string wei amount to send with the call (0 if none).
    pub value: String,
    /// Optional gas hint; wallets typically estimate.
    pub gas_limit: Option<u64>,
    /// Human-readable description of the order - surfaced in the wallet UI.
    pub description: String,
    /// Echo of the order intent so the UI can confirm details before signing.
    pub intent: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderResponse {
    pub id: String,
    pub symbol: String,
    pub side: OrderSide,
    pub quantity: Decimal,
    pub filled_quantity: Decimal,
    pub price: Decimal,
    pub status: OrderStatus,
    pub created_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum OrderSide {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum OrderType {
    Market,
    Limit,
    StopLoss,
    TakeProfit,
    StopLossLimit,
    TakeProfitLimit,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum OrderStatus {
    New,
    PartiallyFilled,
    Filled,
    Canceled,
    Rejected,
    Expired,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum TimeInForce {
    GTC, // Good Till Canceled
    IOC, // Immediate Or Cancel
    FOK, // Fill Or Kill
    /// Post-only: the order must be a maker. If it would cross the spread,
    /// the venue rejects (or never matches) it. Used by the executor to make
    /// the first leg as a maker so it earns the maker rebate / lower fee.
    PostOnly,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketData {
    pub symbol: String,
    pub price: Decimal,
    pub bid_price: Decimal,
    pub ask_price: Decimal,
    pub volume: Decimal,
    pub timestamp: chrono::DateTime<chrono::Utc>,
}

/// Raw L2 order-book depth as returned by a venue's public REST depth
/// endpoint. Each entry is `(price, quantity)` in the venue's own units;
/// `bids` are best-first (descending price) and `asks` best-first
/// (ascending price). The adapter maps this into the bot's
/// [`crate::domain::OrderBookSnapshot`]. Kept separate from `MarketData`
/// (top-of-book only) because the fill simulator needs full depth to model
/// slippage honestly.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderBookData {
    pub symbol: String,
    pub bids: Vec<(Decimal, Decimal)>,
    pub asks: Vec<(Decimal, Decimal)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountBalance {
    pub asset: String,
    pub free: Decimal,
    pub locked: Decimal,
}

/// Outcome of `Exchange::convert_to_stable`. `executed_amount` is in units of
/// `from_asset` actually consumed; `executed_price` is the realized
/// `to_asset / from_asset` rate (i.e. how many stablecoins one unit of the
/// volatile asset became).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConversionResult {
    pub from_asset: String,
    pub to_asset: String,
    pub executed_amount: Decimal,
    pub executed_price: Decimal,
    /// Echoed from the exchange - order id, convert quote id, etc. Empty when
    /// the venue doesn't return an identifier.
    pub exchange_ref: String,
}

/// Raw funding-rate reading from a perpetual venue's public endpoint. The
/// exchange-layer analogue of [`crate::domain::FundingRate`]; the venue
/// adapter maps this into the engine type. `rate` is a fraction per
/// `interval_hours` (e.g. `0.0001` = 1 bp). Spot adapters never return this -
/// the default [`Exchange::get_funding_rate`] errors.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FundingInfo {
    pub symbol: String,
    pub rate: Decimal,
    pub interval_hours: u32,
    pub mark_price: Decimal,
    pub index_price: Decimal,
    pub next_funding_time_ms: i64,
}

/// One perpetual contract's full scanner-relevant state, as returned by a
/// venue's whole-universe ticker endpoint: top of book *and* funding in a
/// single row.
///
/// Exists because the perp-spread scanner needs both for hundreds of contracts
/// at once, and both Bybit's `tickers` and MEXC's `contract/ticker` already
/// carry them together - asking for quotes and funding separately would double
/// the request count for data the venue hands over in one response.
/// `bid_size`/`ask_size` are `None` on venues that publish no top-of-book size.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerpTicker {
    pub symbol: String,
    pub bid_price: Decimal,
    pub ask_price: Decimal,
    pub bid_size: Option<Decimal>,
    pub ask_size: Option<Decimal>,
    pub funding_rate: Decimal,
    pub interval_hours: u32,
    pub mark_price: Decimal,
    pub index_price: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Position {
    pub symbol: String,
    pub side: OrderSide,
    pub size: Decimal,
    pub entry_price: Decimal,
    pub mark_price: Decimal,
    pub unrealized_pnl: Decimal,
    pub leverage: Option<u32>,
}

/// Static description of which trait methods a exchange actually implements.
/// Used to gate the dashboard so users don't see exchanges whose trading path
/// silently returns "not implemented" at runtime.
///
/// Source of truth lives in `ExchangeFactory::capabilities`; keep it in sync
/// when implementing or removing a exchange method.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExchangeCapabilities {
    pub place_order: bool,
    pub cancel_order: bool,
    pub get_order: bool,
    pub get_balances: bool,
    pub get_positions: bool,
    pub klines: bool,
    pub kline_websocket: bool,
    pub quote_websocket: bool,
    pub futures: bool,
    pub leverage: bool,
    /// True when the exchange can swap a volatile asset balance into a
    /// stablecoin on the same venue (used by the auto-sweep worker).
    pub can_convert: bool,
}

impl ExchangeCapabilities {
    /// True when the exchange can actually run a live trading loop -
    /// place an order, cancel it, and read balances.
    pub fn can_trade(&self) -> bool {
        self.place_order && self.cancel_order && self.get_balances
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Hash, Eq, PartialEq)]
pub enum ExchangeType {
    BinanceSpot,
    BinanceFutures,
    Bybit,
    /// Bybit USDT-perpetuals (V5 `category=linear`). A separate venue from
    /// `Bybit` spot, not a mode of it: different book, funding, and positions.
    BybitFutures,
    /// Perpetuals on Pacifica (Solana), shown as "Solana Perps". Orders are
    /// signed by an agent key bound to the user's wallet.
    Pacifica,
    Coinbase,
    MEXC,
    /// MEXC USDT-perpetual contracts. Public data only - MEXC restricts
    /// contract order placement to approved accounts, so the adapter serves
    /// quotes and funding for the perp-spread scanner and refuses orders.
    MEXCFutures,
    OKX,
    /// BloFin USDT-margined perpetual swaps. Perps only - no spot market.
    BloFin,
    Kraken,
    KrakenFutures,
    KuCoin,
    CoinEx,
    CoinW,
    /// Gate (gate.io) spot, API v4.
    Gate,
    /// Bitget spot, API v2.
    Bitget,
    /// HTX (formerly Huobi) spot.
    HTX,
    /// Bitfinex spot ("exchange" wallet). Lists USDT as `UST`.
    Bitfinex,
    /// Bitstamp spot, API v2.
    Bitstamp,
    /// Gemini spot. Limit orders only - Gemini has no market order type.
    Gemini,
    /// Crypto.com Exchange spot, API v1.
    CryptoCom,
    /// BingX spot.
    BingX,
    /// BitMart spot.
    BitMart,
    /// Poloniex spot, API v3.
    Poloniex,
    /// XT.com spot, API v4.
    XT,
    /// WhiteBIT spot, API v4.
    WhiteBIT,
    PancakeSwap,
    SushiSwap,
    OnChain,
    GmxV2,
    /// Polymarket prediction-market CLOB (Polygon). Read-only in the arbitrage
    /// engine today - used as the data source for the prediction-arb scanner.
    Polymarket,
}

impl ExchangeType {
    /// True for venues whose market is a **derivative** (perpetual/dated
    /// futures) rather than spot. Consumed by the arb layer to keep derivative
    /// legs out of instant cross-venue pairing - their gap vs spot is basis,
    /// not capturable-now edge. Keep in sync when adding venue variants.
    pub fn is_derivative(&self) -> bool {
        matches!(
            self,
            ExchangeType::BinanceFutures
                | ExchangeType::BybitFutures
                | ExchangeType::Pacifica
                | ExchangeType::MEXCFutures
                | ExchangeType::KrakenFutures
                | ExchangeType::GmxV2
                | ExchangeType::BloFin
        )
    }

    /// True for venues that are **automated market makers** - a liquidity pool
    /// priced by a curve - rather than an order book.
    ///
    /// One fact about a venue, and the arb layer has to know it for two
    /// separate reasons.
    ///
    /// **A pool cannot hold a resting order.** There is no queue and no passive
    /// side: every interaction is a swap that executes against the curve
    /// immediately, at whatever price the curve gives. There is no post-only,
    /// and nothing to cancel. This matters because the maker-then-hedge path
    /// resolves its resting leg by *side* (buy or sell), not by venue kind, so
    /// left unchecked it will choose a pool to rest on - and the swap that
    /// follows fills instantly at the taker price while the bot books it as a
    /// maker fill at the maker rate, fabricating the fee saving that made the
    /// opportunity clear its gate. A pool is a perfectly good *hedge*, which is
    /// a taker action; it just cannot be the passive one.
    ///
    /// **A pool's unchanged price is not a stale feed.** The staleness rule that
    /// rejects a leg whose price has sat still for a few seconds exists to catch
    /// one venue's dead feed being compared against another's live one. A pool
    /// has no feed to die: its price is computed from on-chain reserves, so an
    /// unchanged price means nobody has swapped, and that is the price it will
    /// quote to anyone who asks right now. Measured on Base, the USDC/USDT
    /// 0.01% pool held one price for two minutes straight - against a three
    /// second bar, applying the rule there rejects every on-chain leg
    /// permanently. Liveness is still enforced, by the quote's observation time
    /// against `max_quote_age`, which advances on every poll whether or not the
    /// price moved - the timestamp that actually distinguishes a live quote from
    /// a dead one.
    ///
    /// Keep in sync when adding venue variants.
    pub fn is_amm(&self) -> bool {
        matches!(
            self,
            ExchangeType::OnChain | ExchangeType::PancakeSwap | ExchangeType::SushiSwap
        )
    }
}

#[async_trait]
pub trait Exchange: Send + Sync {
    /// Get exchange type
    fn get_type(&self) -> ExchangeType;

    /// Get supported trading pairs
    async fn get_symbols(&self) -> Result<Vec<String>, Box<dyn std::error::Error + Send + Sync>>;

    /// Fetch the venue's live trading filters for `symbol` (LOT_SIZE,
    /// PRICE_FILTER, MIN_NOTIONAL, etc.). Used at startup to replace the
    /// hardcoded family-based caps in `crate::config` with values from
    /// the venue itself. Default impl returns `Err` so unsupported
    /// venues fall back to the family defaults automatically.
    async fn get_symbol_filters(
        &self,
        _symbol: &str,
    ) -> Result<crate::venue_filters::SymbolFilters, Box<dyn std::error::Error + Send + Sync>> {
        Err("filter fetch not implemented for this exchange".into())
    }

    /// Get current market data for a symbol
    async fn get_market_data(
        &self,
        symbol: &str,
    ) -> Result<MarketData, Box<dyn std::error::Error + Send + Sync>>;

    /// True when [`Exchange::get_market_data_batch`] is a real path that fetches
    /// many symbols in fewer requests than calling `get_market_data` N times.
    /// The quote polling loop uses one batched request per tick instead of one
    /// REST call per symbol - this is what keeps a wide symbol universe from
    /// tripping Binance's request-weight IP ban (`-1003`). Defaults to false so
    /// every other venue keeps its existing per-symbol polling untouched.
    fn supports_batch_quotes(&self) -> bool {
        false
    }

    /// Fetch top-of-book for many symbols in a single request, for venues that
    /// expose a batch endpoint (e.g. Binance's array-form `bookTicker`). Returns
    /// a map keyed by the venue-native symbol; callers look up their own
    /// symbols and treat a missing key as "not quoted this tick". The default
    /// errors so the polling loop falls back to per-symbol `get_market_data` -
    /// only venues that override `supports_batch_quotes` to true are asked.
    async fn get_market_data_batch(
        &self,
        _symbols: &[String],
    ) -> Result<HashMap<String, MarketData>, Box<dyn std::error::Error + Send + Sync>> {
        Err("batch market data not implemented for this exchange".into())
    }

    /// Fetch the top `depth` levels of the venue's L2 order book for
    /// `symbol`. Used by the shadow / backtest fill simulator to walk the
    /// book and model realistic slippage and partial fills. Default impl
    /// returns `Err` so venues without depth support are simply unavailable
    /// for shadow mode (the adapter falls back to top-of-book).
    async fn get_order_book(
        &self,
        _symbol: &str,
        _depth: u32,
    ) -> Result<OrderBookData, Box<dyn std::error::Error + Send + Sync>> {
        Err("order book depth not implemented for this exchange".into())
    }

    /// Whether this adapter implements [`Self::get_order_book`] at all.
    ///
    /// `get_order_book` returning `Err` is ambiguous: it covers both "this
    /// venue was rate-limited for a second" and "no one ever wrote the depth
    /// endpoint for this exchange". Only the second is permanent, and only
    /// the second means a depth-dependent strategy can *never* run here -
    /// which the operator needs told once and loudly, not as an endless
    /// stream of routine no-fill rows. Any adapter that overrides
    /// `get_order_book` must override this to `true`.
    fn supports_order_book(&self) -> bool {
        false
    }

    /// Place a new order
    async fn place_order(
        &self,
        order: OrderRequest,
    ) -> Result<OrderResponse, Box<dyn std::error::Error + Send + Sync>>;

    /// Place an order through the fastest exchange-specific path available.
    async fn place_order_fast(
        &self,
        order: OrderRequest,
    ) -> Result<OrderResponse, Box<dyn std::error::Error + Send + Sync>> {
        self.place_order(order).await
    }

    /// Cancel an existing order
    async fn cancel_order(
        &self,
        symbol: &str,
        order_id: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;

    /// Get order status
    async fn get_order(
        &self,
        symbol: &str,
        order_id: &str,
    ) -> Result<OrderResponse, Box<dyn std::error::Error + Send + Sync>>;

    /// Get account balances
    async fn get_balances(
        &self,
    ) -> Result<Vec<AccountBalance>, Box<dyn std::error::Error + Send + Sync>>;

    /// Get open positions (for futures trading)
    async fn get_positions(
        &self,
    ) -> Result<Vec<Position>, Box<dyn std::error::Error + Send + Sync>>;

    /// Fetch the current funding rate, mark/index price, and next-funding
    /// time for a perpetual `symbol`. Only perp venues (Binance Futures,
    /// Kraken Futures, GMX) implement this; the default errors so spot
    /// adapters are simply treated as having no funding data. Used by the
    /// cash-and-carry strategy's funding poller.
    async fn get_funding_rate(
        &self,
        _symbol: &str,
    ) -> Result<FundingInfo, Box<dyn std::error::Error + Send + Sync>> {
        Err("funding rate not implemented for this exchange".into())
    }

    /// Fetch top-of-book **and** funding for every perpetual contract this
    /// venue lists, in as few requests as possible. Only perp venues whose
    /// ticker endpoint carries both implement this; the default errors so the
    /// caller can skip the venue. Consumed by the perp-spread scanner, which
    /// needs the whole universe each cycle and cannot afford per-symbol calls.
    async fn get_perp_tickers(
        &self,
    ) -> Result<Vec<PerpTicker>, Box<dyn std::error::Error + Send + Sync>> {
        Err("perp ticker batch not implemented for this exchange".into())
    }

    /// Set leverage for a symbol (futures only)
    async fn set_leverage(
        &self,
        symbol: &str,
        leverage: u32,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;

    /// Get historical kline data
    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> Result<Vec<Kline>, Box<dyn std::error::Error + Send + Sync>>;

    /// Start WebSocket stream for real-time kline data
    async fn start_kline_websocket(
        &self,
        symbol: &str,
        timeframe: &str,
        bot_id: Uuid,
        signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;

    /// Start WebSocket stream for real-time quote data.
    async fn start_quote_websocket(
        &self,
        _symbol: &str,
        _signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Err("quote websocket not implemented for this exchange".into())
    }

    /// Start quote streams for the whole symbol universe over as few
    /// connections as possible (e.g. Binance combined streams: one socket for
    /// many symbols). Returns `Ok(true)` if the venue handled the batch - the
    /// caller must then NOT also open per-symbol sockets. The default returns
    /// `Ok(false)`, meaning "unsupported": the caller falls back to opening one
    /// `start_quote_websocket` per symbol. This keeps the wide-universe
    /// connection-rate footprint flat instead of growing one socket per symbol.
    async fn start_quote_websocket_batch(
        &self,
        _symbols: &[String],
        _signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        Ok(false)
    }

    /// Stop WebSocket stream for a bot
    async fn stop_kline_websocket(
        &self,
        bot_id: Uuid,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;

    /// Set margin mode (isolated / cross) for a symbol on derivatives venues.
    /// Default no-op so spot exchanges don't need to override it.
    async fn set_margin_mode(
        &self,
        _symbol: &str,
        _margin_mode: MarginMode,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }

    /// On-chain exchanges that defer signing to the user's wallet (e.g. GMX V2 via
    /// MetaMask/WalletConnect on the frontend) build an unsigned transaction here.
    /// The frontend then asks the wallet to sign and broadcast it.
    /// Default is "not supported" for CEX exchanges.
    async fn prepare_evm_order(
        &self,
        _order: OrderRequest,
        _wallet_address: &str,
    ) -> Result<UnsignedEvmOrder, Box<dyn std::error::Error + Send + Sync>> {
        Err("This exchange does not support unsigned EVM order preparation".into())
    }

    /// Convert `amount` of `from_asset` into `target_stable` on this venue -
    /// the auto-sweep / "lock in profits" path.
    ///
    /// Default implementation: market-sell on the `{from_asset}/{target_stable}`
    /// pair via `place_order_fast`. Works for any spot CEX whose `place_order`
    /// is implemented and whose symbol format is known to `ExchangeFactory`.
    /// Exchanges can override to use a native /convert endpoint (lower fees,
    /// no order-book slippage) - Binance Spot, OKX, and Coinbase all expose
    /// one.
    ///
    /// The auto-sweep worker only invokes this on exchanges whose
    /// `ExchangeCapabilities::can_convert` is true; that flag is the source of
    /// truth for which venues participate in sweeping.
    async fn convert_to_stable(
        &self,
        from_asset: &str,
        amount: Decimal,
        target_stable: &str,
    ) -> Result<ConversionResult, Box<dyn std::error::Error + Send + Sync>> {
        let exchange_type = self.get_type();
        let canonical = format!(
            "{}/{}",
            from_asset.to_uppercase(),
            target_stable.to_uppercase()
        );
        let symbol = crate::exchanges::factory::ExchangeFactory::canonical_exchange_symbol(
            &exchange_type,
            &canonical,
        );
        let response = self
            .place_order_fast(OrderRequest {
                symbol: symbol.clone(),
                side: OrderSide::Sell,
                order_type: OrderType::Market,
                quantity: amount,
                price: None,
                stop_price: None,
                time_in_force: None,
                leverage: None,
                contract_type: ContractType::Spot,
                margin_mode: None,
                collateral: None,
            })
            .await?;

        let executed_amount = if response.filled_quantity > Decimal::ZERO {
            response.filled_quantity
        } else {
            amount
        };
        let executed_price = response.price;
        Ok(ConversionResult {
            from_asset: from_asset.to_uppercase(),
            to_asset: target_stable.to_uppercase(),
            executed_amount,
            executed_price,
            exchange_ref: response.id,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Kline {
    pub open_time: i64,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: Decimal,
    pub close_time: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebSocketSignal {
    pub bot_id: Uuid,
    pub symbol: String,
    pub timeframe: String,
    pub kline: Kline,
    pub exchange_type: ExchangeType,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuoteSignal {
    pub symbol: String,
    pub bid_price: Decimal,
    pub ask_price: Decimal,
    pub bid_size: Decimal,
    pub ask_size: Decimal,
    pub timestamp: chrono::DateTime<chrono::Utc>,
    pub exchange_type: ExchangeType,
}

pub type ExchangeResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
