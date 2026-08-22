use crate::exchanges::traits::*;
use async_trait::async_trait;
use rust_decimal::Decimal;
use serde_json::json;
use tokio::sync::broadcast;
use uuid::Uuid;

/// GMX V2 (on-chain perpetuals) exchange.
///
/// Signing happens on the user's wallet via MetaMask / WalletConnect on the
/// frontend. The bot's role is to prepare an order *intent* that the frontend
/// passes to the GMX V2 TypeScript SDK / wagmi to ABI-encode and broadcast.
///
/// The backend never sees the user's secret material. Standard CEX-style
/// methods (place_order, cancel, balances) are unsupported; use
/// `prepare_evm_order` instead.
pub struct GmxV2Exchange {
    chain_id: u64,
}

impl GmxV2Exchange {
    pub fn new(chain_id: u64) -> Self {
        Self { chain_id }
    }

    /// GMX V2 ExchangeRouter contract addresses, as of the GMX V2 deployment.
    /// These are the canonical addresses used by gmx.io and the gmx-io/sdk.
    fn exchange_router(&self) -> Option<&'static str> {
        match self.chain_id {
            42161 => Some("0x900173A66dbD345006C51fA35fA3aB760FcD843b"), // Arbitrum
            43114 => Some("0x11E590f6092D557bF71BaDEd50D81521674F8275"), // Avalanche
            _ => None,
        }
    }

    /// 30-decimal USD scaling used throughout GMX V2 contract calls.
    fn usd_scale() -> Decimal {
        // 1e30 - too large for Decimal::new directly; build via successive
        // multiplication, then normalize the final product.
        let mut value = Decimal::ONE;
        for _ in 0..30 {
            value *= Decimal::TEN;
        }
        value
    }
}

#[async_trait]
impl Exchange for GmxV2Exchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::GmxV2
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        // GMX V2 markets are addressed by GM token address rather than ticker.
        // The frontend resolves user-friendly tickers via the GMX SDK's market
        // index - surface a representative list here for routing.
        Ok(vec![
            "BTC-USD".to_string(),
            "ETH-USD".to_string(),
            "SOL-USD".to_string(),
            "ARB-USD".to_string(),
            "AVAX-USD".to_string(),
        ])
    }

    async fn get_market_data(&self, _symbol: &str) -> ExchangeResult<MarketData> {
        Err(
            "GMX V2 market data must be queried via the chainlink/GMX oracle on the frontend"
                .into(),
        )
    }

    async fn place_order(&self, _order: OrderRequest) -> ExchangeResult<OrderResponse> {
        Err(
            "GMX V2 orders are signed on the user's wallet - call prepare_evm_order \
             and submit the returned tx through the frontend wallet"
                .into(),
        )
    }

    async fn cancel_order(&self, _symbol: &str, _order_id: &str) -> ExchangeResult<()> {
        Err("GMX V2 cancellations are signed by the user's wallet on the frontend".into())
    }

    async fn get_order(&self, _symbol: &str, _order_id: &str) -> ExchangeResult<OrderResponse> {
        Err("GMX V2 order status must be queried from the chain by the frontend".into())
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        Err("GMX V2 balances live in the user's on-chain wallet - read on the frontend".into())
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Ok(vec![])
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        // GMX V2 has no per-symbol leverage register - the position's effective
        // leverage = sizeDeltaUsd / collateralUsd at order-creation time.
        Ok(())
    }

    async fn set_margin_mode(&self, _symbol: &str, _margin_mode: MarginMode) -> ExchangeResult<()> {
        // GMX V2 markets are isolated by construction (each position has its own
        // collateral). Cross-margining is not a contract-level concept.
        Ok(())
    }

    async fn prepare_evm_order(
        &self,
        order: OrderRequest,
        wallet_address: &str,
    ) -> ExchangeResult<UnsignedEvmOrder> {
        if wallet_address.is_empty() || !wallet_address.starts_with("0x") {
            return Err(
                "Missing or malformed wallet address (expected 0x-prefixed EVM address)".into(),
            );
        }
        if !order.contract_type.is_derivative() {
            return Err("GMX V2 only supports perpetual / futures contracts".into());
        }
        let leverage = order.leverage.unwrap_or(1).max(1);
        let collateral = order.collateral.ok_or(
            "GMX V2 requires a collateral amount (quote-asset USD value posted as margin)",
        )?;
        if collateral <= Decimal::ZERO {
            return Err("GMX V2 collateral must be > 0".into());
        }
        let position_size_usd = collateral * Decimal::from(leverage);
        let size_delta_usd_scaled = position_size_usd * Self::usd_scale();

        let router = self
            .exchange_router()
            .ok_or_else(|| format!("Unsupported GMX V2 chain_id: {}", self.chain_id))?;

        // GMX V2 distinguishes Increase / Decrease; the bot only emits
        // `Increase` orders here - closes/decreases are issued by the frontend
        // SDK directly. Map the local OrderType taxonomy onto GMX's.
        let gmx_order_type = match order.order_type {
            OrderType::Market => "MarketIncrease",
            OrderType::Limit => "LimitIncrease",
            OrderType::StopLoss
            | OrderType::TakeProfit
            | OrderType::StopLossLimit
            | OrderType::TakeProfitLimit => "StopIncrease",
        };

        let intent = json!({
            "protocol": "gmx_v2",
            "chain_id": self.chain_id,
            "market_symbol": order.symbol,
            "is_long": matches!(order.side, OrderSide::Buy),
            "leverage": leverage,
            "collateral_quote_usd": collateral.to_string(),
            "position_size_usd": position_size_usd.to_string(),
            // GMX V2 contract expects `sizeDeltaUsd` scaled by 1e30.
            "size_delta_usd_30dp": size_delta_usd_scaled.normalize().to_string(),
            "order_type": gmx_order_type,
            "acceptable_price_30dp": order
                .price
                .map(|p| (p * Self::usd_scale()).normalize().to_string()),
            "wallet_address": wallet_address,
            "exchange_router": router,
            "instructions": "Frontend uses the GMX V2 SDK (or wagmi-encoded ExchangeRouter.multicall) \
                             to build calldata from this intent and ask the wallet to sign + broadcast.",
        });

        let description = format!(
            "GMX V2 {} {} @ {}x leverage, {} USD collateral",
            if matches!(order.side, OrderSide::Buy) {
                "long"
            } else {
                "short"
            },
            order.symbol,
            leverage,
            collateral,
        );

        Ok(UnsignedEvmOrder {
            chain_id: self.chain_id,
            to: router.to_string(),
            // Calldata is constructed on the frontend by the GMX SDK from `intent`;
            // we leave it empty here so the wallet UI shows the wallet's own preview
            // rather than a stale backend-generated payload.
            data: "0x".to_string(),
            value: "0".to_string(),
            gas_limit: Some(2_500_000),
            description,
            intent,
        })
    }

    async fn get_klines(
        &self,
        _symbol: &str,
        _interval: &str,
        _limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        Err(
            "GMX V2 klines should be sourced from a price oracle (Chainlink / GMX feeds) on the frontend"
                .into(),
        )
    }

    async fn start_kline_websocket(
        &self,
        _symbol: &str,
        _timeframe: &str,
        _bot_id: Uuid,
        _signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> ExchangeResult<()> {
        Err("GMX V2 has no websocket; subscribe to oracle feeds on the frontend".into())
    }

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> ExchangeResult<()> {
        Ok(())
    }
}
