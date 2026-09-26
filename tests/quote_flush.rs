//! The quote snapshot must reach Redis as batched flushes, not one write per
//! market event.
//!
//! Per-tick writes cost two round trips inside the market-event hot path. On a
//! 120-pair, 13-venue bot that measured 6.7k commands a second into a single
//! hash - enough to hold a Valkey container at ~40% of a core, and to delay
//! every tick behind two round trips before the strategy saw it.
//!
//! Needs a real Redis/Valkey: the thing under test is how many writes the
//! server actually receives, which a mock cannot tell us. Set `TEST_REDIS_URL`
//! (for example the local stack's `redis://:<password>@127.0.0.1:47344/0`);
//! the test skips when it is unset so a keyless checkout still passes.
//!
//! Writes are counted with keyspace notifications on this test's own key rather
//! than `INFO commandstats`: those counters are server-wide, so a bot pointed at
//! the same dev instance gets counted as if it were ours.

use std::time::Duration;

use epochalquant_arbitrage::database::RedisStateClient;
use epochalquant_arbitrage::domain::{ExchangeId, Quote, Symbol};
use futures_util::StreamExt;
use rust_decimal::Decimal;

fn quote(exchange: &str, symbol: &str, bid: i64) -> Quote {
    Quote {
        exchange: ExchangeId(exchange.to_string()),
        symbol: Symbol(symbol.to_string()),
        best_bid: Decimal::from(bid),
        best_ask: Decimal::from(bid + 1),
        bid_size: Decimal::from(1),
        ask_size: Decimal::from(1),
        observed_at: std::time::Instant::now(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn quotes_are_batched_into_periodic_flushes() {
    let Ok(url) = std::env::var("TEST_REDIS_URL") else {
        eprintln!("skipping: TEST_REDIS_URL not set");
        return;
    };
    unsafe { std::env::set_var("REDIS_URL", &url) };

    let client = redis::Client::open(url).expect("open redis");
    let mut conn = client.get_connection_manager().await.expect("connect redis");

    // Keyspace events are off by default. Restored before the test returns.
    let previous_events = redis::cmd("CONFIG")
        .arg("GET")
        .arg("notify-keyspace-events")
        .query_async::<(String, String)>(&mut conn)
        .await
        .expect("read notify-keyspace-events")
        .1;
    let _: () = redis::cmd("CONFIG")
        .arg("SET")
        .arg("notify-keyspace-events")
        .arg("KA")
        .query_async(&mut conn)
        .await
        .expect("enable keyspace events");

    let user = format!("test-quote-flush-{}", std::process::id());
    let key = format!("state:{user}:quotes");

    let mut pubsub = client.get_async_pubsub().await.expect("pubsub connection");
    pubsub
        .subscribe(format!("__keyspace@0__:{key}"))
        .await
        .expect("subscribe to key events");
    let (events_tx, mut events_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let collector = tokio::spawn(async move {
        let mut stream = pubsub.on_message();
        while let Some(message) = stream.next().await {
            if events_tx
                .send(message.get_payload().unwrap_or_default())
                .is_err()
            {
                break;
            }
        }
    });

    let state = RedisStateClient::from_env().await.expect("state client");

    // Two pairs, 500 updates each: the shape of a busy stream, where the same
    // field is rewritten far faster than any dashboard could render it.
    for tick in 0..500 {
        state
            .record_quote(&user, &quote("binancespot", "BTC/USDT", 100 + tick))
            .await
            .expect("record quote");
        state
            .record_quote(&user, &quote("bybit", "BTC/USDT", 200 + tick))
            .await
            .expect("record quote");
    }

    // Long enough for several flush intervals to elapse.
    tokio::time::sleep(Duration::from_millis(900)).await;

    let mut writes = 0usize;
    let mut ttl_refreshes = 0usize;
    while let Ok(event) = events_rx.try_recv() {
        match event.as_str() {
            "hset" => writes += 1,
            "expire" => ttl_refreshes += 1,
            _ => {}
        }
    }
    collector.abort();
    eprintln!("1000 quotes -> {writes} writes + {ttl_refreshes} TTL refreshes");

    // 1000 quotes used to mean 1000 HSETs and 1000 EXPIREs. Now each flush
    // writes whatever accumulated, so the count tracks elapsed intervals (a
    // handful over ~900ms), never the tick count.
    assert!(
        (1..=20).contains(&writes),
        "expected a few batched writes, got {writes} for 1000 quotes"
    );
    assert!(
        ttl_refreshes <= 20,
        "expected one TTL refresh per flush, got {ttl_refreshes}"
    );

    // Batching must not lose the newest quote for any pair.
    let stored: std::collections::HashMap<String, String> = redis::cmd("HGETALL")
        .arg(&key)
        .query_async(&mut conn)
        .await
        .expect("hgetall");
    assert_eq!(stored.len(), 2, "one entry per exchange/symbol");
    for (field, expected_bid) in [("binancespot:BTC/USDT", 599), ("bybit:BTC/USDT", 699)] {
        let entry = stored.get(field).unwrap_or_else(|| panic!("missing {field}"));
        let parsed: serde_json::Value = serde_json::from_str(entry).expect("quote json");
        assert_eq!(
            parsed["best_bid"].as_str().map(str::to_string),
            Some(expected_bid.to_string()),
            "{field} should hold the latest quote, not an earlier tick"
        );
    }

    let _: () = redis::cmd("DEL")
        .arg(&key)
        .query_async(&mut conn)
        .await
        .expect("cleanup");
    let _: () = redis::cmd("CONFIG")
        .arg("SET")
        .arg("notify-keyspace-events")
        .arg(previous_events)
        .query_async(&mut conn)
        .await
        .expect("restore notify-keyspace-events");
}
