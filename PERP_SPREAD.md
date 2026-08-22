# Perp-to-Perp Spread Convergence

This document describes the cross-venue perpetual spread strategy: what it
trades, why the obvious version of it doesn't work, what is built today, and
what is deliberately not built yet.

## The trade

The same perpetual contract trades at different prices on two venues. Go
**long the cheap venue and short the rich one** in equal notional, hold the
delta-neutral pair while the gap closes, then unwind both legs. Net price
exposure ≈ 0, so the asset's direction is irrelevant; the bet is that the two
venues' quotes come back together.

This is the "futures + futures" strategy every arbitrage-scanner tutorial
demonstrates. It is a real trade. The tutorials just leave out the part that
decides whether it makes money.

## Why the naive version loses

A raw cross-venue perp spread is mostly **not** a dislocation. Two venues
routinely quote the same contract at a persistent offset — different funding
regimes, different dominant flow, a listing one venue got weeks earlier, a
different index composition. That offset does not converge. It *is* where the
pair lives.

Scoring the raw spread as profit is the derivatives version of the mistake the
[cross-venue outlier gate](src/aggregator.rs) already polices on spot. It is
why a scanner table full of "7% spreads" is mostly untradeable: you enter at
7%, wait for a convergence that was never coming, and pay funding the whole
time.

Two smaller omissions compound it:

- **Four taker fills, not two.** Opening costs two crossings and closing costs
  two more. At Bybit's 5.5 bps that alone is 15 bps of round trip before MEXC's
  side is counted.
- **Funding is signed and can dominate.** The long leg *pays* its venue's
  funding while the short leg *collects* its own venue's, at each venue's own
  cadence — MEXC settles some contracts hourly while Bybit settles the same
  contract every 8h. An 8h print on a second-tier alt perp is routinely larger
  than the spread being traded.

## What this repo implements

`score_perp_spread` measures each pair against **its own baseline**: a slow
EWMA of the two venues' mid-to-mid offset. Capturable edge is the *deviation
from that baseline*, because the position exits when the pair returns to
normal, not when the spread hits zero.

```text
net = |deviation from baseline|      gross, mid-to-mid
      - round-trip taker fees        4 fills: open + close, both legs
      - each venue's own bid/ask     crossed once entering, once exiting
      - slippage cushion
      + net funding carried          short leg collects, long leg pays
```

Rejection gates, in the order they fire:

| Gate | Refuses |
|---|---|
| stale quote | either leg's quote older than `max_quote_age` |
| baseline not warm | fewer than `baseline_warmup_samples` observations for this pair |
| persistent offset | `\|baseline\|` above `max_baseline_bps` — the venues price this contract differently, not temporarily apart |
| local spread | either venue's own bid/ask wider than `max_local_spread_bps` |
| thin top of book | either leg's top-of-book notional below `min_top_notional_usd` |
| no funding reading | either leg missing funding — the hold spans a settlement of unknown size |
| below floor | net edge under `min_net_edge_bps` |

Every term is carried on the emitted `PerpSpreadOpportunity`, so a rejected
route says which number killed it rather than just disappearing.

## Two surfaces, one scorer

The same economics are reached two ways, so the dashboard table and the bot log
can never disagree:

```
bot profile venues ─┐
market data ────────┼→ perp-spread detector ──→ signal log
funding poller ─────┘        (src/perp_spread.rs)
                                   ▲
                        score_perp_spread + SpreadBaselines
                                   ▼
public venue sweep ──→ perp-spread screener ──→ /api/v1/perp-spread-screen → dashboard panel
                          (src/perp_spread_screener.rs)
```

- **Detector** — spawned in `run_inner` ([src/app.rs](src/app.rs)) beside the
  carry tasks, aborted on shutdown. Scores the venues *a profile is configured
  with*, from the live quote cache. Idles with a log line unless at least two
  derivative venues are present.
- **Screener** — spawned in [src/service.rs](src/service.rs) next to the other
  screeners. Needs no profile, credentials, or database: it sweeps every
  contract both venues list from public endpoints and publishes a ranked
  snapshot. A full sweep of ~530 shared contracts takes about 1.3 s.

The screener carries two problems the detector doesn't have, because it
discovers symbols instead of being handed them:

- **Ticker collisions.** A live sweep found `ON` at $84.93 on Bybit and $0.35
  on MEXC — different assets, same name, which a naive table ranks as a 19,800
  bps opportunity. Anything beyond `max_collision_bps` is excluded and counted.
  Size-scaled listings (`1000BTT`) keep their prefix in the canonical name so
  they can't join to the plain contract either.
- **Depth.** MEXC's contract ticker publishes no top-of-book size, so the sweep
  scores everything with the depth gate off, then spends a bounded number of
  order-book requests on the best candidates and re-scores those with the gate
  on. A row that was never probed reports exactly that rather than qualifying.

That second point also shapes the detector: when a venue publishes no size, the
scorer says *"top-of-book size not published"* rather than *"too thin"*. The
two send an operator in completely different directions, and on MEXC the first
one is always the truth.

## Components

| Piece | Location | Purpose |
|---|---|---|
| `PerpSpreadConfig` (+ `from_env`) | [src/perp_spread.rs](src/perp_spread.rs) | Gates and cost assumptions; every knob has an `ARB_PERP_SPREAD_*` override |
| `SpreadBaselines` | [src/perp_spread.rs](src/perp_spread.rs) | Per-`(symbol, venue, venue)` EWMA of the mid-to-mid offset, keyed in lexical venue order so the sign is stable |
| `score_perp_spread` | [src/perp_spread.rs](src/perp_spread.rs) | The economics above, with the rejection cascade |
| `detect_perp_spreads` | [src/perp_spread.rs](src/perp_spread.rs) | Walks every derivative-venue pair over their shared symbols, updates baselines, scores both orientations |
| `spawn_perp_spread_detector` | [src/perp_spread.rs](src/perp_spread.rs) | The 15s signal loop |
| Bybit linear adapter | [exchanges/bybit_futures.rs](exchanges/bybit_futures.rs) | V5 `category=linear`: whole-universe tickers in one request, funding, depth, orders, positions, leverage |
| MEXC contract adapter | [exchanges/mexc_futures.rs](exchanges/mexc_futures.rs) | `contract.mexc.com` public data and funding — **data only**, see below |
| `PerpSpreadScreener` | [src/perp_spread_screener.rs](src/perp_spread_screener.rs) | Public-data sweep of both venues' whole universe, collision guard, bounded depth probes, ranked snapshot |
| `get_perp_tickers` | [exchanges/traits.rs](exchanges/traits.rs) | One request per venue returning top-of-book **and** funding for every contract — what makes a whole-universe sweep affordable |
| `/perp-spread-screen` | [src/api.rs](src/api.rs) | Serves the snapshot; consumed by the dashboard's perp convergence panel |
| `perp` profile | [src/config.rs](src/config.rs) | `ARB_PROFILE=perp`: the alt basket across both perp venues, paper-only |
| Live probe | [examples/perp_spread_probe.rs](examples/perp_spread_probe.rs) | Snapshot of what the two venues are actually quoting right now |

### The baseline is deliberately slow

Default half-life is one hour, and smoothing is time-based rather than
per-sample so the scan cadence can change without changing how much history the
baseline remembers. A fast baseline chases the dislocation and erases the very
deviation being measured — `baseline_barely_moves_within_one_scan_tick` pins
that property.

The cost is a real warm-up: 30 observations at a 15s cadence is ~8 minutes
before any pair is trusted, and a freshly listed contract is refused until then
rather than guessed at.

## Venue coverage

| Venue | Quotes | Funding | Orders |
|---|---|---|---|
| Bybit linear (`BybitFutures`) | ✅ batch + WS | ✅ | ✅ implemented |
| MEXC contracts (`MEXCFutures`) | ✅ batch + WS | ✅ | ❌ refused |
| Binance USDⓈ-M (`BinanceFutures`) | ✅ | ✅ | ✅ (pre-existing) |
| Kraken Futures (`KrakenFutures`) | ✅ | ✅ | ✅ (pre-existing) |

**MEXC futures is data-only on purpose.** MEXC restricts contract order
placement to approved accounts, so an ordinary API key can read every public
contract endpoint but cannot submit, cancel, or query an order. Rather than
ship trading methods that would fail at the venue *after* one leg is already
open, they return an explicit error and `ExchangeFactory::capabilities` reports
the venue as non-trading, keeping it out of the dashboard's trading targets.
For the signal layer this costs nothing — MEXC's slower-converging book is
exactly the counterparty that makes cross-venue spreads visible.

Binance-vs-Kraken perps on majors converge in seconds at a few bps, which is
why the second-tier venues were the ones worth adding.

## Running it

```bash
# One-shot look at what the two venues are quoting, and how wide the raw
# (pre-baseline) gaps are. No credentials, no state.
cargo run --example perp_spread_probe -- 20

# One screener cycle as JSON, exactly what the dashboard panel renders.
# Nothing can qualify on a single cycle - every baseline starts cold.
ARB_RUN_MODE=screen-perp-spread cargo run

# The signal loop against live books. Paper-only; places nothing.
ARB_PROFILE=perp ARB_RUN_MODE=single-run \
  RUST_LOG=warn,perp_spread_signal=debug cargo run
```

In the normal service the screener runs on its own timer and the dashboard's
**Perp convergence scanner** panel polls `/api/perp-spread-screen`.

The signal task logs on its own tracing target, `perp_spread_signal`, which the
default `arbitrage=info` filter does **not** match — name it explicitly in
`RUST_LOG` as above, or nothing will appear. Recommended candidates log at
info; every rejection with its reason logs at debug.

Each tick also emits a summary line with `widest_raw_spread_bps` next to
`recommended`. That contrast is the point of the whole module: the raw number
is what a scanner would advertise, and the recommended count is what survives
the baseline.

### Tuning

| Variable | Default | Meaning |
|---|---|---|
| `ARB_PERP_SPREAD_MIN_NET_BPS` | 15 | Net edge floor |
| `ARB_PERP_SPREAD_HOLD_HOURS` | 8 | Hold horizon used to price funding carry |
| `ARB_PERP_SPREAD_MAX_BASELINE_BPS` | 150 | Reject structurally divergent pairs |
| `ARB_PERP_SPREAD_MAX_LOCAL_SPREAD_BPS` | 20 | Reject wide-book legs |
| `ARB_PERP_SPREAD_MAX_QUOTE_AGE_MS` | 5000 | Staleness bound |
| `ARB_PERP_SPREAD_MIN_TOP_NOTIONAL_USD` | 200 | Depth floor per leg |
| `ARB_PERP_SPREAD_NOTIONAL_USD` | 100 | Notional per side |
| `ARB_PERP_SPREAD_SLIPPAGE_BPS` | 5 | Fill-quality cushion |
| `ARB_PERP_SPREAD_WARMUP_SAMPLES` | 30 | Observations before a pair is trusted |
| `ARB_PERP_SPREAD_BASELINE_HALF_LIFE_SECS` | 3600 | Baseline memory |
| `ARB_PERP_SPREAD_REQUIRE_FUNDING` | true | Refuse legs with no funding reading |

The screener reads all of the above (so both surfaces score identically) plus:

| Variable | Default | Meaning |
|---|---|---|
| `PERP_SPREAD_SCREENER_ENABLED` | true | Turn the sweep off entirely |
| `PERP_SPREAD_SCREENER_INTERVAL_SECS` | 60 | Sweep cadence |
| `PERP_SPREAD_SCREENER_MAX_RESULTS` | 25 | Rows in the qualified table |
| `PERP_SPREAD_SCREENER_DEPTH_PROBES` | 10 | Order-book requests per cycle |

## What is NOT built

This is the **signal and scoring layer only**. It opens no positions and places
no orders — the same order [CARRY.md](CARRY.md) describes the carry strategy
being validated in: prove the edge exists on live venues before building the
machinery that spends money on it.

Not implemented, and what each would need:

- **Position manager.** The sibling of `CarryManager`: leg execution, a
  margin/liquidation gate, convergence/stop/max-hold exits, DB persistence, a
  dashboard panel. Note that one leg of the flagship venue pair (MEXC) cannot
  place orders at all, so a live version needs either a third perp venue with
  working order access or an approved MEXC contract account.
- **Contract multipliers.** MEXC quotes contracts whose size is not one unit of
  the base asset. Prices are per-unit so the *signal* math is unaffected, but
  any sizing code must read `contractSize` from `/api/v1/contract/detail`.
- **Symbol identity checks.** The detector pairs symbols from the profile's
  canonical list, so it never joins on a bare ticker. A scanner that does join
  that way gets garbage: the live probe found `ON` quoted at $84.93 on Bybit
  and $0.35 on MEXC — two different assets sharing a ticker, which a naive
  table would rank as a 19,800 bps opportunity.
- **Spot↔perp cross-venue basis and pure funding-differential screens.** Both
  are adjacent trades the same machinery could score; neither is wired.
