use crate::config::MockExchangeConfig;
use crate::domain::{
    Balance, ExchangeId, MarketEvent, OrderAck, OrderRequest, Quote, Side, Symbol, TradingFees,
};
use crate::venue::Venue;
use anyhow::Result;
use async_trait::async_trait;
use rust_decimal_macros::dec;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;
use tokio::time::{MissedTickBehavior, interval, sleep};

pub struct MockExchange {
    id: ExchangeId,
    fees: TradingFees,
    symbols: Vec<Symbol>,
    bid: rust_decimal::Decimal,
    ask: rust_decimal::Decimal,
    liquidity: rust_decimal::Decimal,
    update_every: std::time::Duration,
}

impl MockExchange {
    pub fn from_config(config: &MockExchangeConfig) -> Arc<dyn Venue> {
        Arc::new(Self {
            id: config.id.clone(),
            fees: config.fees(),
            symbols: config.symbols.clone(),
            bid: config.simulated_bid,
            ask: config.simulated_ask,
            liquidity: config.simulated_liquidity,
            update_every: config.update_every,
        })
    }
}

#[async_trait]
impl Venue for MockExchange {
    fn id(&self) -> &ExchangeId {
        &self.id
    }

    fn fees(&self) -> &TradingFees {
        &self.fees
    }

    fn symbols(&self) -> &[Symbol] {
        &self.symbols
    }

    async fn stream_quotes(&self, tx: mpsc::Sender<MarketEvent>) -> Result<()> {
        let mut ticker = interval(self.update_every);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut tick_count: i64 = 0;

        loop {
            ticker.tick().await;
            tick_count += 1;

            for symbol in &self.symbols {
                let micro_drift = rust_decimal::Decimal::new((tick_count % 3) - 1, 0) * dec!(0.5);
                let quote = Quote {
                    exchange: self.id.clone(),
                    symbol: symbol.clone(),
                    best_bid: self.bid + micro_drift,
                    best_ask: self.ask + micro_drift,
                    bid_size: self.liquidity,
                    ask_size: self.liquidity,
                    observed_at: Instant::now(),
                };

                match tx.try_send(MarketEvent { quote }) {
                    Ok(()) => {}
                    Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {}
                    Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => return Ok(()),
                }
            }
        }
    }

    async fn place_order(&self, order: OrderRequest) -> Result<OrderAck> {
        sleep(std::time::Duration::from_millis(20)).await;

        let executed_price = match order.side {
            Side::Buy => order.limit_price + dec!(0.2),
            Side::Sell => order.limit_price - dec!(0.2),
        };

        Ok(OrderAck {
            exchange: self.id.clone(),
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            executed_price,
        })
    }

    async fn balances(&self) -> Result<Vec<Balance>> {
        Ok(vec![
            Balance {
                asset: "USDT".to_string(),
                free: dec!(25000),
            },
            Balance {
                asset: "BTC".to_string(),
                free: dec!(1.5),
            },
        ])
    }
}
