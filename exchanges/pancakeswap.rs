use crate::exchanges::onchain::{OnChainConfig, OnChainDexExchange};
use crate::exchanges::traits::*;
use async_trait::async_trait;
use tokio::sync::broadcast;
use uuid::Uuid;

pub struct PancakeSwapExchange {
    inner: OnChainDexExchange,
}

impl PancakeSwapExchange {
    pub fn new(config: OnChainConfig) -> ExchangeResult<Self> {
        Ok(Self {
            inner: OnChainDexExchange::new("PancakeSwap", ExchangeType::PancakeSwap, config)?,
        })
    }
}

#[async_trait]
impl Exchange for PancakeSwapExchange {
    fn get_type(&self) -> ExchangeType {
        self.inner.get_type()
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        self.inner.get_symbols().await
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        self.inner.get_market_data(symbol).await
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        self.inner.place_order(order).await
    }

    async fn place_order_fast(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        self.inner.place_order_fast(order).await
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<()> {
        self.inner.cancel_order(symbol, order_id).await
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        self.inner.get_order(symbol, order_id).await
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        self.inner.get_balances().await
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        self.inner.get_positions().await
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        self.inner.set_leverage(symbol, leverage).await
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        self.inner.get_klines(symbol, interval, limit).await
    }

    async fn start_kline_websocket(
        &self,
        symbol: &str,
        timeframe: &str,
        bot_id: Uuid,
        signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> ExchangeResult<()> {
        self.inner
            .start_kline_websocket(symbol, timeframe, bot_id, signal_sender)
            .await
    }

    async fn stop_kline_websocket(&self, bot_id: Uuid) -> ExchangeResult<()> {
        self.inner.stop_kline_websocket(bot_id).await
    }
}
