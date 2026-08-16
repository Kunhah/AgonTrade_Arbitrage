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
