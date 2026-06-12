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
