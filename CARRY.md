# Cash-and-Carry (Spot-Perp Funding) Strategy

This document describes the cash-and-carry strategy engine and its validation
tooling: what each piece does, how they connect at runtime, how to run it
safely, and what still needs real-world proof.

## Why this strategy

Cross-venue taker arbitrage on liquid majors is a latency race against
colocated firms — paper trading proved a retail-latency bot can't win it (a
~12 bps edge doesn't survive 50 ms of price drift). Cash-and-carry is
different: it collects **funding**, which settles on a fixed schedule, so the
position is held for hours-to-days and a 50 ms round trip is irrelevant. It's
the durable edge for a non-colocated player.

**The trade:** hold **long spot + short perp** of equal notional. Net price
exposure ≈ 0 (delta-neutral). When perpetual funding is positive (longs pay
shorts), the short-perp leg *collects* funding every interval. Profit =
funding accrued − round-trip taker fees on both legs − adverse entry basis.

**Main risks** (these replace latency risk):
- Funding flips negative → you start paying. The manager monitors and exits.
- Liquidation on the short-perp leg: margin is per-venue, so the perp can be
  liquidated on an up-move even though the position is delta-neutral. Mitigated
  by conservative leverage (default 3× cap) and a margin buffer.
- Capital is tied up on both legs for the whole hold.
- Counterparty/exchange risk while balances sit on CEXs for days.

## Runtime data flow

```
market data → funding poller → FundingCache
                                    │
                  carry detector (score signals)
                                    │
                  carry manager (open → accrue → exit)
                                    │
                  leg executor → venues  (ShadowVenue simulates in paper)
                                    │
                  Postgres (carry_positions table)
                                    │
          API /carry-positions → Next route → dashboard panel
```

All carry tasks are spawned in `run_inner` ([src/app.rs](src/app.rs)) and
aborted on shutdown.

## Components

### 1. Funding-rate data layer

The foundation: perp venues publish a funding rate; nothing fetched it before.

| Piece | Location | Purpose |
|---|---|---|
| `FundingRate` + `apr()` / `apr_pct()` / `basis_bps()` | [src/domain.rs](src/domain.rs) | Engine-side funding reading; annualizes the rate and measures mark-vs-index basis |
| `Exchange::get_funding_rate` → `FundingInfo` | [exchanges/traits.rs](exchanges/traits.rs) | Trait method; default errors so spot adapters are "no funding" |
| Binance impl (`/fapi/v1/premiumIndex`) | [exchanges/binance_futures.rs](exchanges/binance_futures.rs) | Real funding/mark/index |
| Kraken impl (`/tickers`) | [exchanges/kraken_futures.rs](exchanges/kraken_futures.rs) | Real funding; normalization flagged VERIFY |
| `Venue::funding_rate` | [src/venue.rs](src/venue.rs) | Engine abstraction; wired through [src/exchange_adapter.rs](src/exchange_adapter.rs) + [src/shadow.rs](src/shadow.rs) |
| `FundingCache` + `spawn_funding_poller` | [src/funding.rs](src/funding.rs) | Latest reading per `(venue, symbol)`; polls every 60s, logs live APR%/basis |

### 2. Validation tooling

**Wide paper profile** ([src/config.rs](src/config.rs)) — `ARB_PROFILE=wide`
(`wide_arb_example` / `wide_from_env`, `wide_alts_pairs`): ~18 Tier-1/2 alt
USDT pairs across Binance + MEXC + KuCoin + CoinEx + Bybit. Second-tier venues
converge with majors more slowly, so gaps stay open longer. `paper_trading:
true` by default.

**Survival / net-edge report** ([src/survival.rs](src/survival.rs)) — a
`SurvivalTracker` folds every execution outcome into a per-route (`buy→sell`,
pair) tally: attempts, fills, skips, hedges, **clear%**, and **avg realized
net-edge bps**. Logs every 120s + a final snapshot on shutdown. Answers "which
routes actually clear after latency + fees?" — fed by `survival.record(&feedback)`
in the feedback loop.

### 3. Carry model + scoring

[src/carry.rs](src/carry.rs):

- `ExecutionStyle::Carry` — enum variant (handled in every match site; the
  aggregator returns `None` for it since carry isn't an instant two-leg arb).
- `CarryConfig` — `min_net_apr_pct`, `assumed_hold_days`, `max_abs_basis_bps`,
  `target_leverage`, `per_position_notional_usd`, `max_concurrent_positions`.
- `score_carry()` — **net APR = funding APR − amortized round-trip fees −
  adverse basis.** Round-trip fees = `2 × (spot_taker + perp_taker)` bps (open
  + close, both legs) amortized over the assumed hold. Adverse basis only
  counts when the perp sits below spot. **Positive funding only**; negative
  funding is rejected (would require shorting spot).
- `detect_carries()` — pairs each cached funding reading with the cheapest spot
  venue quoting that symbol, scores it, returns all candidates with reasons.

### 4 & 5. Position lifecycle + margin/risk

[src/carry_position.rs](src/carry_position.rs) — the `CarryManager`:

- `CarryPosition` — symbol, spot/perp venues, notional, quantity, entry prices,
  leverage, accrued funding, timestamps, status, `db_id`.
- **Risk gate** (`risk_refusal`) — the margin/liquidation control: rejects opens
  exceeding `max_leverage` (default 3×), the total-notional collateral cap, the
  concurrency cap, or duplicating an existing carry.
- `accrue()` — adds funding income per open position using the *current* rate:
  `notional × rate × (elapsed / interval)`.
- `evaluate_exits()` — closes on funding flip, APR decay below the exit floor,
  basis blowout, or max-hold elapsed (hysteresis: open high, exit low).

`MarginLimits` defaults: `max_leverage: 3`, `min_margin_buffer_pct: 40`,
`max_total_notional_usd: 1000`. `CarryManagerConfig` defaults:
`exit_net_apr_pct: 2`, `max_hold_days: 30`, `entry_slippage_bps: 10`.

### Live execution + persistence

**Order path** ([src/carry_position.rs](src/carry_position.rs)):
- `Venue::set_leverage` (trait default + adapter + shadow no-op).
- `open_carry_legs` — set perp leverage → spot buy IOC → perp short IOC matched
  to the spot fill. Unwinds the spot leg if the perp can't be established;
  sells excess spot on a partial perp fill to stay delta-neutral.
- `close_carry_legs` — spot sell + perp buy-to-close, best-effort, reporting
  residual exposure if a leg fails.

**Paper safety:** these call `Venue` handles, which in paper mode are
`ShadowVenue`s — the same code path runs with fills simulated against the live
book. No testnet needed.

**Persistence:** migration [migrations/0007_carry_positions.sql](migrations/0007_carry_positions.sql)
+ PgClient `insert_carry_position` / `update_carry_position` /
`load_open_carry_positions` ([database/postgres.rs](database/postgres.rs)). On
restart the manager reloads open positions so it never loses track of exposure.

### Dashboard read

| Layer | Location |
|---|---|
| API `GET /api/v1/carry-positions` | [src/api.rs](src/api.rs) → `list_carry_positions` + `CarryPositionRow` ([database/postgres.rs](database/postgres.rs)) |
| Next proxy route | `../Arbitrage_Fullstack/arbitrage/app/api/carry-positions/route.ts` |
| Service fetch + types | `../Arbitrage_Fullstack/arbitrage/lib/arbitrage-service.ts` (`fetchServiceCarryPositions`) |
| UI panel | `../Arbitrage_Fullstack/arbitrage/components/dashboard/carry-positions.tsx`, mounted in `dashboard-console.tsx` |

### 6. Replay: the exit rule on real history

[src/carry_replay.rs](src/carry_replay.rs) answers "what would this route have
kept?" on the route's real settled funding, after every fee, under three exit
rules on the same window:

| Rule | Enters | Exits |
|---|---|---|
| `manager` (the live defaults above) | latest funding APR minus the round trip spread over 7 days clears 5% | latest rate <= 0, under 2% APR, or 30 days old |
| `trailing` | the same bar on the trailing 7-day average | only when that average turns negative |
| `hold` | at the start | never |

Costs are the screener's: four taker fills plus both spreads per round trip,
half in and half out; an open position is closed at the end. Capital is spot
plus perp margin at the chosen leverage. Price drift between the legs,
liquidation and borrow costs are not modelled. The first 7 days only feed the
trailing average.

- API: `GET /api/v1/funding-replay?long_venue&long_symbol&long_market&short_venue&short_symbol&days&leverage`
  (14-365 days, leverage 1-5, 20 requests/min per user). History is paged on
  Binance, Hyperliquid and Bybit; other venues return one page (OKX about a
  month), and the report gives the window it actually covered.
- UI: the **Replay** button on each route in the dashboard's Funding tab.
- CLI: `cargo run --example funding_replay_probe -- binance BTCUSDT spot binance BTCUSDT 365`

First live probe (2026-12-04, fee-table costs, 1x). These are descriptive only:
the six alts were picked by today's funding, so this is a demonstration, not
evidence.

- BTC, ETH, DOGE spot/perp over 1 year: holding earned +1.0 to +1.5% a year on
  capital, and the manager never entered. With a ~50 bp round trip its bar
  works out to about 31% funding APR.
- The six highest Binance funders, over 180 days: the manager re-entered 7-31
  times. Trailing matched or beat it on 6/6, and holding beat it on 5/6. On BX
  the manager paid 7.75% of capital in costs to collect 0.18% in funding.

This repeats docs/STRATEGIES_VS_BUY_AND_HOLD.md section 25: the exit rule, not
route choice, decides most of the result. Changing the manager's live defaults
is a separate decision; test any change with this replay across many routes
first.

### 7. Solana Perps: Pacifica's markets (perpetuals and spot on one venue)

Added 2026-12-08. [Pacifica](https://pacifica.fi) is an order-book perpetuals
DEX on Solana with hourly funding. It is the first Solana venue in the funding
universe, and the first on-chain venue here with a spot market next to its
perps, so a cash-and-carry can sit on one venue under one Solana wallet.

- **Perps** (`pacifica` in `PERP_VENUES`, `ONCHAIN_PERP_VENUES` and the new
  `SOLANA_PERP_VENUES`): `info` + `info/prices` give every perpetual's hourly
  funding, mid and 24h volume. The bulk feed has no bid/ask, so the reader
  fetches the real top of book (`book?symbol=`) for the 12 most-traded markets
  above $250k a day; the rest are priced at the mid with the screener's
  assumed spread.
- **Spot** (`ONCHAIN_SPOT_VENUES`, read by the funding screen only): USDC-quoted
  markets from the same feeds, kept only when the book reads. Today that is
  `SOL-USDC`. The centralized `SPOT_VENUES` list is unchanged, so the
  triangular and DEX/CEX screens don't see it.
- **History**: `funding_rate/history`, one point per hour, up to 4,000 per call
  (about 166 days), snapped to the hour.
- **Rate limit**: 100 credits per 60 seconds for an address with no API
  config key (docs.pacifica.fi/api-documentation/api/rate-limits). The
  `ratelimit` response header counts tenths of a credit, so it reads 1000. A
  funding-history call costs 9 to 13 credits and any other read 1, so ten
  histories in a minute return HTTP 429. The reader paces every request from a
  bucket (in header units: 700, refilling at 4 a second), and a screener batch
  reads at most 2 histories from this venue (`history_reads_per_batch`); the
  rest fill in over later cycles and stay cached for the history TTL.
- **Fees**: tier 1, 4 bps taker / 1.5 bps maker, spot and perp
  (docs.pacifica.fi/trading-on-pacifica/trading-fees, read 2026-12-08).
- **API/UI**: the screen's view carries `venues_solana`; the Funding tab has a
  **Solana only** filter next to "On-chain DEXes only".
- Not added: Drift (its data API no longer resolves), Jupiter Perps (borrow
  fees, not funding, so it doesn't fit this model).

First live probe (2026-12-08, fee-table costs, 1x, 153 days of history).
Descriptive only, one window:

| Route | Rule | Net on capital | Funding | Costs | Entries |
|---|---|---|---|---|---|
| SOL spot + short SOL perp, both on Pacifica | hold | +1.43% (3.4% APR) | 1.61% | 0.18% | 1 |
| | manager, trailing | 0 | 0 | 0 | 0 (bar never cleared) |
| BTC long Hyperliquid / short Pacifica | hold | -0.14% | 0.05% | 0.19% | 1 |
| | manager | -1.10% | 0.01% | 1.11% | 6 |

On the day it was added no Pacifica route cleared the screen (10 bps net over
7 days): its liquid markets (BTC, ETH, HYPE, ZEC, SOL) sat near the venue's
baseline rate, and `SOL-USDC` spot trades about $105k a day, under the $1M
floor, so the carry shows as rejected for a thin market. The manager's churn
on the BTC pair is the same finding as section 6.

```text
cargo run --release --example funding_screen_probe -- pacifica,hyperliquid,lighter,aster,paradex,dydx all
cargo run --release --example funding_replay_probe -- pacifica SOL-USDC spot pacifica SOL 160
cargo test --lib pacifica
cargo test --lib perp_dex_live -- --ignored --nocapture
```

**Order adapter (added 2026-12-08).** `exchanges/pacifica.rs`
(`ExchangeType::Pacifica`) lets the carry manager use this venue as its
perpetual leg: limit IOC and market orders, cancel, order status, balances,
positions, leverage, order book and candles. Requests are signed with the
user's agent key from the bot's vault (slug `pacifica`). It follows the same
gates as every venue: paper unless `ARB_CARRY_LIVE=1` and `ARB_ALLOW_LIVE_MODE`
are set.

- Perpetuals only. The venue's SOL-USDC spot market is not wired as a leg, so
  the one-venue SOL carry replayed above cannot be executed yet; a carry here
  pairs a spot leg on another venue with the short perpetual on this one.
- Tested on the venue's test network on 2026-12-08: an IOC limit under the
  market filled nothing and did not rest; an IOC short and its cover filled.
  Rerun: `cargo test --lib pacifica_exchange_testnet -- --ignored --nocapture`
  with `PACIFICA_TEST_ACCOUNT` and `PACIFICA_TEST_AGENT_KEY` set. Nothing has
  been placed on the main network.
- The test network uses the patient HTTP client: its server takes longer to
  connect to than the fast client's 500 ms budget.
- Vault credentials are always treated as main network
  (`vault_row_to_account` sets `is_testnet: false`).

## Safety model

Real perp orders fire **only** when `shadow_mode` (paper — fills simulated) OR
the operator sets `ARB_CARRY_LIVE=1`. In live mode without the opt-in the
manager is observe-only (logs recommendations, places nothing). Going live
prints a loud warning.

| Mode | `shadow_mode` | `ARB_CARRY_LIVE` | Behavior |
|---|---|---|---|
| Paper | true | (ignored) | Books + simulates fills via ShadowVenue; persists |
| Live, no opt-in | false | unset | Observe-only: logs recommendations, no orders |
| Live | false | `1` | Places REAL spot + perp orders |

## Running it (paper — the validation path)

Testnet is worthless here (fake books). Validate in **paper**, which runs the
full open/close path through ShadowVenue and persists positions, so the
dashboard populates with zero real/testnet orders.

1. Configure a profile with at least one **futures venue** (Binance or Kraken
   futures) plus a spot venue quoting the same symbols, with `paper_trading:
   true` and a Postgres sink.
2. Start the bot. Watch the logs:
   - `funding poller: live funding data flowing` — funding is being read.
   - `carry_signal` / `carry_manager` lines — `CARRY recommended …` with net
     APR, then `carry OPENED` / `carry book` / `carry CLOSED`.
3. Open the dashboard → the **Carry positions** panel shows open positions
   accruing funding, with closed ones flipping status + reason.

If recommendations are consistently positive net APR and the simulated
positions accrue, the edge is real. Only then consider live.

## What's tested

Backend: 68 lib tests (`cargo test --lib`), including funding APR/basis math,
carry scoring gates, accrual, all three risk-gate refusals, funding-flip exit,
and the slippage limit-price direction. `cargo check --all-targets` clean.
Frontend: `tsc --noEmit` clean.

## Remaining before trusting live carry

1. **Verify Kraken funding-rate normalization** against their docs (flagged in
   [exchanges/kraken_futures.rs](exchanges/kraken_futures.rs)).
2. **Binance 4h-interval symbols** are hardcoded to 8h (over-states their APR);
   refine via `/fapi/v1/fundingInfo` when the scorer needs that precision.
3. **Partial-fill reconciliation** in `open_carry_legs` is best-effort — review
   under real partial fills.
4. **First live run** (`ARB_CARRY_LIVE=1`) needs care — the leg orchestration
   has only run through shadow simulation + unit tests, never a real perp
   matching engine. Start with tiny notional.

None of these block paper validation.
