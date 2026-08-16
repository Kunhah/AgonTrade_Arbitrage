# EpochalQuant_Arbitrage

Standalone Rust microservice (its own Dokploy container) that runs EpochalQuant's
arbitrage strategies: cross-venue spot arbitrage, maker-rebate ("maker-then-hedge")
arbitrage, and the fused **cash-and-carry** (spot-perp funding) strategy. It was
incorporated from the former `Arbitrage_Bot` project and rebranded into the
EpochalQuant stack.

## How it fits the stack

- **Container**: `arbitrage` service in `docker-compose.dokploy.yml`, Axum API on
  `:8090`, `ARB_RUN_MODE=service` (multi-tenant, leader-elected).
- **Auth**: validates the *same* Ed25519 (EdDSA) session token the EpochalQuant
  backend issues — `JWT_PUBLIC_SECRET` / `JWT_ISSUER` / `JWT_AUDIENCE`. Reads the
  token from the `Authorization: Bearer` header or the `access_token` cookie. See
  `security/auth.rs`.
- **Persistence**: the shared EpochalQuant Postgres instance, in a dedicated
  `arbitrage` schema (`ARB_PG_SCHEMA`, default `arbitrage`) so its tables never
  collide with the backend's `public` tables. Migrations are embedded and
  idempotent (`database/postgres.rs`). State cache uses Valkey via `REDIS_URL`
  (Redis-protocol compatible).
- **Frontend**: the dashboard's **Arbitrage** panel (`/arbitrage`, page
  `frontend/src/pages/arbitrage.rs`) calls `/api/arbitrage/...` same-origin; the
  frontend server reverse-proxies those to this container with the caller's token
  (`backend/src/arbitrage_proxy.rs`). API surface lives under `/api/v1/...` plus
  `/health`.

## Cash-and-carry: the fused engine

The two prior cash-and-carry implementations were fused into one best-of-both
(`src/carry.rs`, `src/carry_position.rs`):

- **Lifecycle + scoring** (from this service): net-APR scoring with fee
  amortization and basis penalty, margin/leverage/collateral risk gate, funding
  accrual, and exits on funding flip / APR decay / basis blowout / max hold, with
  restart-safe persistence (`carry_positions` table).
- **Portfolio allocator** (fused from EpochalQuant_Bot's `funding_yield`):
  `select_carry_portfolio` adds a raw min-funding coin-selection gate, top-funder
  ranking, a held-set cap (`max_symbols`), and equal-share budget deployment
  (`total_budget_usd`).

Allocator + lifecycle knobs are reachable via `ARB_CARRY_*` env (see
`CarryManagerConfig::from_env`). Live execution is **off by default**
(`ARB_CARRY_LIVE=0`) — paper/shadow fills against the live book until opted in.

## Polymarket prediction-market arbitrage

A third engine (`src/prediction.rs` + `exchanges/polymarket*.rs`), surfaced in
the dashboard's Arbitrage → Prediction tab. It trades one fact: a full set of a
Polymarket market's outcome shares always redeems for exactly $1. Two shapes —
a binary market whose YES+NO asks sum under $1 (buy the set and merge it) or
whose bids sum over $1 (split $1 and sell the legs), and a "neg-risk"
multi-candidate event whose group of YES legs sums under $1.

Two leader-only workers, both opt-in and paper by default:

- `POLYMARKET_SCANNER_ENABLED=true` — service-wide detector. Records to
  `prediction_opportunities` with a NULL `bot_id`.
- `POLYMARKET_BOTS_ENABLED=true` — per-user bots (`prediction_bots`, managed
  from the dashboard). One shared market snapshot per cycle feeds every active
  bot's own engine; rows are stamped with the finding bot + owner, and
  `GET /prediction/opportunities?bot_id=…` is owner-checked so a user only ever
  reads their own bot's feed.

The env thresholds (`POLYMARKET_MIN_EDGE_BPS`, `_FEE_BPS`, `_GAS_CUSHION_USD`,
`_MAX_NOTIONAL_USD`, `_MIN_LIQUIDITY_USD`, `_UNIVERSE_LIMIT`) configure the
service-wide scanner only; each bot carries its own copy. `MIN_EDGE_BPS` is the
edge required *after* the ~2% winner fee, so it must stay comfortably positive.

Live execution is hard-gated behind `POLYMARKET_LIVE_ENABLED=true` **plus** the
full operator credential set (`POLYMARKET_OPERATOR_KEY`, `_API_KEY`,
`_API_SECRET`, `_API_PASSPHRASE`, `_RPC_URL`); miss any one and a bot marked
live silently stays paper. `POLYMARKET_AUTO_EXECUTE=true` additionally arms the
service-wide scanner. The EIP-712 signing path has never been verified against a
real fill — validate with a tiny live order first. `cargo run --release
--example polymarket_probe` checks live connectivity and prints the current edge
distribution without touching the database.

## Subscription tier limits

The API enforces EpochalQuant subscription tiers (`security/tiers.rs`). The tier
is read **authoritatively** from the shared `public.users` row (`tier`,
`risk_acknowledged`, `enterprise_config`, `tier_expires_at`) via
`PgClient::lookup_entitlement` — the JWT `tier` claim is only a fail-safe
fallback (with live disabled). Expired paid tiers fall back to Free.

| Tier | bots | active | accounts | max trade notional | live |
|------|------|--------|----------|--------------------|------|
| Free | 1 | 1 | 1 | $10,000 | no (paper only) |
| Basic | 3 | 3 | 2 | $25,000 | yes |
| Pro | 10 | 10 | 3 | $100,000 | yes |
| Advanced | 25 | 25 | 5 | $250,000 | yes |
| VIP | 50 | 50 | 8 | $750,000 | yes |
| Fund | 100 | 100 | 15 | $2,000,000 | yes |
| Enterprise | ∞ | ∞ | ∞ | $9,999,999 | yes |

Gates (all 403 on breach):
- **create_account** → `max_exchange_accounts`
- **upsert_profile** (create) → `max_profiles`; per-trade notional ceiling; live
  profiles require a live-capable tier + risk acknowledgement
- **set_profile_activation** / activating via upsert → `max_active_profiles`;
  live profiles require tier + risk ack

Live (real-money) trading additionally requires the durable risk acknowledgement
the user sets in the main EpochalQuant dashboard (shared `users.risk_acknowledged`).
Enterprise per-org overrides come from `users.enterprise_config`. `GET
/api/v1/entitlement` returns the tier, caps, and current usage (drives the plan
banner in the dashboard panel).

## Run modes

`ARB_RUN_MODE` ∈ `service` (default) · `single-run` · `record` · `backtest` ·
`import`. See `src/main.rs`.
