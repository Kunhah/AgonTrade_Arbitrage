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
    /// Contract surface — defaults to Spot so existing CEX callers don't need to
    /// populate this. Derivative venues (GMX V2, futures) read it to route the order.
    #[serde(default)]
    pub contract_type: ContractType,
    /// Optional margin mode for derivatives. Default isolated when needed.
    #[serde(default)]
    pub margin_mode: Option<MarginMode>,
    /// On-chain perps determine size from `collateral × leverage` rather than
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
/// WalletConnect — the backend never sees the user's private key.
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
    /// Human-readable description of the order — surfaced in the wallet UI.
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
    /// Echoed from the exchange — order id, convert quote id, etc. Empty when
    /// the venue doesn't return an identifier.
    pub exchange_ref: String,
}

/// Raw funding-rate reading from a perpetual venue's public endpoint. The
/// exchange-layer analogue of [`crate::domain::FundingRate`]; the venue
/// adapter maps this into the engine type. `rate` is a fraction per
/// `interval_hours` (e.g. `0.0001` = 1 bp). Spot adapters never return this —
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
    /// True when the exchange can actually run a live trading loop —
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
    Coinbase,
    MEXC,
    OKX,
    /// BloFin USDT-margined perpetual swaps. Perps only — no spot market.
    BloFin,
    Kraken,
    KrakenFutures,
    KuCoin,
    CoinEx,
    CoinW,
    PancakeSwap,
    SushiSwap,
    OnChain,
    GmxV2,
    /// Polymarket prediction-market CLOB (Polygon). Read-only in the arbitrage
    /// engine today — used as the data source for the prediction-arb scanner.
    Polymarket,
}

impl ExchangeType {
    /// True for venues whose market is a **derivative** (perpetual/dated
    /// futures) rather than spot. Consumed by the arb layer to keep derivative
    /// legs out of instant cross-venue pairing — their gap vs spot is basis
    /// (funding-compensated, realized only at convergence), not
    /// capturable-now edge. Keep in sync when adding venue variants.
    pub fn is_derivative(&self) -> bool {
        matches!(
            self,
            ExchangeType::BinanceFutures
                | ExchangeType::KrakenFutures
                | ExchangeType::GmxV2
                | ExchangeType::BloFin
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

    /// True when the venue can return many symbols' top-of-book in a single
    /// REST call (see [`Exchange::get_market_data_batch`]). The polling loop
    /// uses this to issue one batched request per tick instead of one call
    /// per symbol — the root-cause fix for Binance Futures `-1003` ("too many
    /// requests / IP banned") when polling a wide universe. Default `false`
    /// so the ~15 non-batch adapters fall back to per-symbol polling.
    fn supports_batch_quotes(&self) -> bool {
        false
    }

    /// Batched form of [`Exchange::get_market_data`]: fetch top-of-book for
    /// `symbols` in as few requests as possible and return a `symbol → MarketData`
    /// map. The returned keys are the venue's own symbol strings (same form as
    /// passed in). Symbols the venue doesn't answer for are simply absent from
    /// the map; the caller treats a missing symbol as a per-symbol failure.
    ///
    /// Default impl errors so only venues that override
    /// [`Exchange::supports_batch_quotes`] use this path.
    async fn get_market_data_batch(
        &self,
        _symbols: &[String],
    ) -> Result<HashMap<String, MarketData>, Box<dyn std::error::Error + Send + Sync>> {
        Err("batched market data not implemented for this exchange".into())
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

    /// Start quote streaming for the WHOLE symbol list at once, if the venue
    /// supports a combined/multiplexed stream (Binance). Returns `Ok(true)` when
    /// it handled the batch — the caller then skips the one-connection-per-symbol
    /// path; `Ok(false)` (the default) means unsupported and the caller falls
    /// back to per-symbol `start_quote_websocket`. Collapsing a wide universe
    /// onto a few combined sockets keeps the connection-rate footprint flat and
    /// avoids the N-way handshake storm that re-trips Binance's limits.
    async fn start_quote_websocket_batch(
        &self,
        _exchange_symbols: &[String],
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

    /// Convert `amount` of `from_asset` into `target_stable` on this venue —
    /// the auto-sweep / "lock in profits" path.
    ///
    /// Default implementation: market-sell on the `{from_asset}/{target_stable}`
    /// pair via `place_order_fast`. Works for any spot CEX whose `place_order`
    /// is implemented and whose symbol format is known to `ExchangeFactory`.
    /// Exchanges can override to use a native /convert endpoint (lower fees,
    /// no order-book slippage) — Binance Spot, OKX, and Coinbase all expose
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
