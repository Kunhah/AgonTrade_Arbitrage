# Network cost: where the bytes go, and how they are bounded

This service's operating cost is inbound market data, not user traffic. A
deployment measured **33.2 GB inbound in ~10 hours** while the public frontend
of the same stack took 26 MB. Nothing about that is visible in request logs,
which is why this document and `GET /api/v1/observability` exist.

## The three cost multipliers

**1. Duplicated streams.** Every profile built its own exchange adapter, and
every adapter opened its own sockets. Two profiles trading BTC/USDT on Binance
held two identical top-of-book streams carrying byte-for-byte the same payload;
a scanner alongside them added a third. The per-stream volume was never the
problem — the multiplication was.

`src/quote_feed.rs` makes a stream a shared resource keyed by
`(venue, symbol, feed kind)`. The first subscriber opens the connection; later
subscribers attach to the running one, so connection count stays flat as
profiles are added. Sharing is arranged so it cannot become leaking: the
registry holds only `Weak` handles and so does the bridge task that pumps the
socket, so when the last subscriber drops, the bridge returns and dropping its
upstream receiver takes the venue's socket task with it — each of those loops
already exits once its `receiver_count()` reaches zero. The bridge re-checks
liveness on a 30 s timer as well as after each message, so a venue that has gone
silent still gets torn down rather than pinning a dead socket until a quote that
never arrives.

Websocket streams were the visible half of that multiplication. The REST half is
the per-profile background refreshers - the funding poller, the L2 depth
refresher - which are also spawned once per active profile and each walk the
full `(venue, symbol)` list on their own timer. `src/shared_poll.rs` collapses
them: a funding rate and an order book are global facts about a market, not
per-profile ones, so the first profile to fetch one publishes it and the rest
read it. Entries carry a TTL just under the caller's own poll interval, so a hit
can only ever suppress a redundant fetch and never serves a reading staler than
that caller already tolerated. N profiles cost one request per key per interval
instead of N.

**2. Universe sweeps on a timer.** The volatile screener downloads the complete
ticker universe from five exchanges every cycle. At its old 30 s default that is
a dashboard discovery job running 2,880 times a day. It now defaults to 300 s
(floor 30 s, ceiling 1 h) and is disabled unless
`VOLATILE_SCREENER_ENABLED=true`. A measured five-exchange scan is ~1.85 MB in
and ~130 KB out, so the 300 s cadence costs about 22 MB/hour.

Metadata is separated from prices: listings, fee tables and symbol universes are
cached (`STABLECOIN_METADATA_CACHE_SECS`, default 6 h;
`STABLECOIN_CATALOG_CACHE_SECS`, default 5 min) because they change slowly, and
they used to be re-downloaded and re-parsed alongside every quote sweep. Live
tickers are never cached.

**3. Endpoint probing.** The latency monitor used to probe *every* candidate
endpoint for *every* venue and chain every 20 s, on the theory that this kept
TLS sockets warm. For a large fallback pool that is a request storm whose
traffic can exceed the trading path it exists to accelerate. It now races all
candidates once to make an informed first choice, then samples the incumbent
plus exactly one rotating challenger per pass, with the cadence defaulting to
300 s and floored at 60 s. Background probes per venue per interval are
therefore bounded at two regardless of pool size.

A separate and larger fix lives in `src/exchange_adapter.rs`: the REST quote
fallback no longer uses Binance's batch endpoint. That endpoint returns every
listed market (~424 KB when this was found), so a single stale or unlisted
symbol caused the full payload to be pulled every 200–300 ms indefinitely. A
quote fallback is narrow by definition and now stays narrow on the wire. Batch
endpoints remain available to the low-frequency universe screeners.

## Defaults are off

Every expensive worker is explicitly opt-in, and a missing or malformed value
means off. `ARB_RUN_PROFILES` in particular used to treat anything other than
`false`/`0`/`no` as enabled, so a blank Dokploy value silently started every
active profile after a deploy. See `dokploy/WIRING.md` in the umbrella repo for
the flag table and for the stale environment values that must be deleted rather
than set to `false`.

## Measuring it

`GET /api/v1/observability` reports:

| Field | Meaning |
|---|---|
| `feeds.active` | shared streams currently running |
| `feeds.reused` | duplicate connections *not* opened because a stream already existed — the dedup payoff |
| `feeds.started` / `feeds.stopped` | upstream connections opened and torn down |
| `venues.<host>.requests` / `.bytes_in` | REST/RPC requests and response bytes per venue |
| `venues.<venue>.connections_opened` | market-data connections opened per venue |
| `caches.hit_rate` | metadata cache effectiveness; `null` until first use, so an unused cache does not read as a broken one |
| `scanner_runs` | completed cycles per scanner |
| `workers` | which expensive subsystems are actually enabled |

Counters are only touched on events that already involve a syscall — opening a
feed, issuing a REST request, consulting a cache — never per websocket message,
so the bookkeeping cannot itself become a cost. Websocket frame bytes are
consequently not counted; per-venue connection counts are the proxy for them.
