# Polymarket custody model (Phase 2)

**The question:** when a user's prediction bot places a live order, *whose money
moves, and who holds the key that moves it?* This is the fork that decides
whether the per-user "PREDICTION BOTS" form can ever be a real product — and it
is a legal decision as much as a technical one. Get it wrong and the platform
is an unregistered money transmitter or a pooled investment vehicle.

Phases 0 and 1 answer "is the edge real?" and "does the trade work?". This
answers "may we let users trade it, and how?"

---

## The constraint that rules out the easy answer

The obvious non-custodial idea — "the user's wallet signs each order in their
browser" — does not work for **auto-arb**. The edge lasts seconds; a human
clicking *Sign* per order forfeits it. So any product where *the bot trades for
the user automatically* needs either delegated authority or a held key. A
"we surface signals, you click to trade" mode sidesteps custody entirely but is
a different, manual product.

## Where the code is today

`PolymarketLiveConfig::from_env()` loads **one** operator key + API creds for
the whole service. That is a house account with a config UI, hardcoded. Every
model below requires the same first change:

> **Make the live credential source per-user.** `PolymarketLiveConfig` must be
> loadable *per `user_id`* — from an encrypted store or a delegation record —
> instead of a single global env set. This refactor is model-agnostic and
> unblocks all of them; see "The refactor" below.

---

## The four models

### A. House account (what exists now)
One operator wallet, the operator's own capital. "User bots" are config
profiles on that capital.
- **Custody:** none of *users'* funds — but users can't deploy their own money
  or profit individually.
- **Legal:** fine as *your* trading with a config UI. If users pay expecting to
  trade *their* money, it's misleading; if you pool user deposits into it, it's
  an unregistered fund (worse than money transmission).
- **Verdict:** only honest as "this is our house bot; you get the research /
  signals," not as "trade your capital."

### B. Custodial per-user wallets  ❌ avoid
Platform generates and holds a wallet per user; user deposits USDC.e; the
platform's key signs their trades.
- **Custody:** full custody of user funds.
- **Legal:** money transmitter + likely commodities/derivatives exposure.
  Directly contradicts the platform's software-tool / MoR positioning.
- **Verdict:** do not build.

### C. Bring-your-own-key, held in the Vault  (interim)
The user provides *their own* Polygon key (or Polymarket proxy setup); it's
stored per-tenant-encrypted in the existing Vault (per-tenant DEKs, master-key
rotation), used server-side, and revocable by deletion.
- **Custody:** you hold a key that can move the user's Polymarket funds. Unlike
  a CEX API key, a raw Polygon key has **no "trade-only, no-withdraw" scope** —
  it's all-or-nothing. That is the crux: holding it *is* custody of a
  fund-moving credential.
- **Legal:** better than B (no pooling, user's own capital, revocable) but still
  arguably custody. This is roughly the 3Commas/Cryptohopper CEX-key model — but
  those keys can be withdrawal-disabled and a Polygon key cannot.
- **Verdict:** shippable interim IF paired with honest disclosure ("you are
  trusting us with a key that can move your Polymarket funds") and the existing
  Vault controls. Leverages infra that already exists.

### D. Non-custodial delegated signing  ✅ target
The user's funds stay in **their own** Polymarket proxy wallet. They authorize
the platform's operator address as a **scoped, revocable trading delegate** —
authority to place orders that settle against their proxy's balance and
approvals, with **no ability to withdraw** funds elsewhere.
- **Custody:** none. The platform never holds the user's key or funds; it holds
  a delegation the user granted and can revoke on-chain.
- **Legal:** the clean SaaS answer — a pure software tool. Matches the
  platform's positioning.
- **Verdict:** the target model. Requires validating Polymarket's actual
  delegation / proxy-wallet / signature-type semantics (see below) before
  committing — this sketch asserts the *shape*, not the confirmed mechanism.

---

## Recommendation

Updated after the research spike below (the newer deposit-wallet session-signer
model *does* give withdraw-safe "approve once" delegation):

1. **D3 (session signer / "approve once")** as the target — non-custodial,
   automated, and one user approval. Blocked only by immature SDK tooling, which
   we can work around by implementing the EIP-1271/ERC-7739 wrapping ourselves.
   **Verify the "cannot withdraw" scope guarantee against Polymarket's own docs
   first** — it's the whole legal argument.
2. **D1 (user runs the signer)** as the zero-custody fallback if D3's tooling
   proves too raw — the platform stays a research/signal tool; the user's own
   signer executes. Ships soonest, but not hands-off.
3. **D2 (scoped Safe module)** only if we need hands-off for *old* Safe-model
   users who can't use deposit wallets — a multi-week contract build + audit.
4. **C (BYO-key in the Vault)** only as a disclosed-custody interim.
5. **Keep A** available, honestly labelled as the house/research bot.
6. **Never B.**

Whichever we pick, the platform stays paper until Phase 1 (the signing
verification) passes and Phase 0 (the edge summary) shows an edge worth trading.

---

## Verified findings (research spike, 2026-07)

Checked against Polymarket's CTF-Exchange contracts, py-clob-client, and docs.
**Result: native withdraw-safe third-party delegation does NOT exist.**

- An order is an EIP-712 message; the exchange only accepts it if the `signer`
  is **authorized for the maker/funder (proxy) address**. For a **Polymarket
  Proxy** (Magic/email) only the controlling email address can execute; for a
  **Polymarket Safe** (browser wallet) the signer must be an **owner** of the
  1-of-1 Gnosis Safe. There is no "add a trade-only delegate" primitive.
- The CTF Exchange's **`onlyOperator`** role is **Polymarket's own matching
  engine** (it calls `matchOrders` to settle already-signed orders and stop
  MEV). It is *not* a per-user trading delegate we could become.
- Consequence: to auto-sign a user's orders server-side, the platform would have
  to be an **owner of the user's Safe** — which can also transfer funds out.
  That is **not withdraw-safe → it collapses into custody (B/C)**.

So D-as-originally-sketched (platform as a scoped trade-only delegate on the
**old** Proxy/Safe-owner model) is off the table. But the **newer deposit-wallet
model changes the answer** — and three genuinely non-custodial forms of D exist:

### D3 — session signer / "approve once" (the target — but see the open pivot)
Polymarket's newer **deposit wallets** (signer type 3, POLY_1271) point toward a
"sign once, the bot trades hands-off, non-custodial" flow. After a deeper spike
(2026-07) here is exactly what is **confirmed** vs. **still open**:

**Confirmed (from Polymarket's repos + on-chain):**
- A deposit wallet is a **standard `GnosisSafeProxy`** (verified on-chain), created
  via a relayer/factory (`0x00000000000Fb5C9ADea0298D729A0CB3823Cc07`), holding
  collateral and approving the CLOB.
- Orders for it use **EIP-1271** (`isValidSignature` on the Safe) with an
  **ERC-7739 `TypedDataSign`** wrapper under a **custom domain
  `name="DepositWallet"`** — i.e. a **custom fallback handler**, not the stock
  Safe one. Signature validity is therefore *programmable*.
- CTF-Exchange v2 explicitly **separates "can produce a valid order signature"
  from "can move funds"** — third parties can submit signatures the wallet's
  `isValidSignature` accepts *without* withdrawal access. This is the design
  intent that makes withdraw-safe delegation *possible*.
- We can produce the wrapped signature ourselves (our signer is already custom
  EIP-712), so implementing it is feasible.

**The open pivot (decides everything):** does the deposit-wallet's
`isValidSignature` authorize a **non-owner** order-signer (→ can sign orders,
cannot execute transfers = **withdraw-safe**), or must the order-signer be a
**Safe owner** (→ can also withdraw = **custody**, collapses to C)?

**Deeper research (2026-07) now leans toward OWNER-validated (not withdraw-safe
for a third-party non-owner):** Polymarket's deposit wallets are reported to use
the **stock Safe `CompatibilityFallbackHandler`**, whose `isValidSignature`
validates against the Safe's **owners** (via `checkSignatures`). If that is the
handler in production, then a signature is only accepted from a Safe **owner** —
and a Safe owner can also execute transfers, so a hands-off *platform* session
signer would have to be an owner = custody, not a scoped trade-only delegate.
The "session signer that cannot withdraw" language most plausibly refers to
Polymarket's *own* relayer/session model for the wallet's real owner, not a
third-party like us. **Not yet definitive** — one source describes an ERC-7739
custom wrapping (which the stock handler doesn't do), so the exact production
handler still needs reading on-chain or Polymarket confirmation — but the
balance of evidence now points at D1, not D3, for a *third-party* platform.

Also confirmed and now implemented correctly: for POLY_1271 the order's `maker`
AND `signer` fields are both the **deposit wallet** (the CLOB rejects "signer
has to be the address of the API KEY" otherwise, py-clob-client-v2 #77); the
ECDSA inside the ERC-7739 wrapper is the session key's.

**And it's not usable today regardless:** the official SDKs do **not** correctly
EIP-1271-wrap L1 auth for deposit wallets — programmatic order placement for them
is **broken** (`clob-client-v2` #64/#65/#66, `py-clob-client-v2` #70/#75; error
"order signer address has to be the address of the API KEY"). The only working
path now is the Magic/`POLY_PROXY` owner key — which **can** withdraw.

**How to close the pivot (cheap, definitive):** an **on-chain empirical test**,
same spirit as the Phase-1 verifier — deploy a throwaway deposit wallet, register
a *non-owner* key as its order signer, then confirm (a) that key's wrapped
signature is accepted by `isValidSignature` for an order, and (b) a fund-transfer
attempt from that key **reverts**. If both hold, D3 is real and withdraw-safe.
If the signer must be an owner, D3 is not withdraw-safe today → use D1.

**Step one of that test is built** — a read-only forensics probe
(`src/polymarket_deposit_probe.rs`, `ARB_RUN_MODE=probe-deposit-wallet`). Given a
deposit wallet address + a Polygon RPC, it reads the Safe's **singleton**,
**fallback handler**, **guard**, **owners** and **threshold** and prints a
verdict. It needs no funds. Its job is to hand you the **fallback-handler
address** — the custom `isValidSignature` contract — so the pivot narrows from
"unknown contract" to "read THIS verified source":

```bash
export POLYMARKET_RPC_URL=<polygon rpc>
export POLYMARKET_PROBE_WALLET=<a real deposit wallet address>
# optional: the non-owner key you'd want to delegate to
export POLYMARKET_PROBE_CANDIDATE_SIGNER=<address>
ARB_RUN_MODE=probe-deposit-wallet <run the bot binary>
```

Reads it produces and what they mean:
- **fallback handler is a known stock Safe handler** → `isValidSignature` is
  owner-only; non-owner delegation isn't supported through it → prefer D1 (or a
  guard, if one is set, may still restrict owners to trade-only).
- **fallback handler is custom** (expected, given the `"DepositWallet"` domain)
  → read its verified source for a settable non-owner signer role that cannot
  transfer funds. If present, D3 is real; confirm with the register-then-attempt-
  transfer test above.
- **your candidate signer is already a Safe owner** → that's custody, not a
  scoped session signer; pick a non-owner key.

The two owner-model forms remain as fallbacks:

### D1 — user runs the signer (recommended non-custodial path)
The platform runs the scanner and exposes trade **intents** over an
authenticated feed; a thin **signer the user runs** (browser or their own
container) holds *their* key, pulls intents, and signs+submits. The platform
never touches the key or funds. This is exactly the reference bot's model
("clone it, put your key in `.env`, run it") and keeps the platform a pure
research/signal tool — the cleanest fit for the software-tool / MoR posture.
- **Cost:** the user must run something; server-side "hands-off" auto-trading
  isn't possible without giving up a key.

### D2 — custom scoped Gnosis Safe module (high-assurance, big build)
Deploy a **Safe module** that can *only* call the Exchange's order entry points
and nothing else; the user enables it on their Safe with the platform operator
as the module's caller. Withdraw-safe **by construction** — the module can't
move funds out. Enables hands-off server-side trading without custody.
- **Cost:** a real smart-contract build **+ audit**, Polymarket's UI doesn't
  provision custom modules (users add it manually — friction + a scary approval),
  and it's novel enough to carry real security risk. Multi-week effort.

If neither D1 nor D2 is acceptable, the only remaining live-auto option is
**C (BYO-key in the Vault) = custody, with disclosure**, or **A** (house bot).

Sources: Polymarket `ctf-exchange` / `ctf-exchange-v2` (the `onlyOperator`
matcher + POLY_PROXY / POLY_GNOSIS_SAFE / POLY_1271 signer types), py-clob-client
(signer-vs-funder separation for Safe owners).

---

## The refactor (needed for C and D alike)

Regardless of model, the live path must source credentials per-user. Sketch:

```rust
/// Where a live order's signing authority comes from, for one user.
enum LiveAuthority {
    /// Model A: the shared house operator (today's from_env path).
    House,
    /// Model C: the user's own key, decrypted from the Vault at use time.
    VaultKey { user_id: String },
    /// Model D: the platform operator signing as the user's authorized
    /// trading delegate; funds never leave the user's proxy wallet.
    Delegated { user_id: String, proxy_wallet: String },
}

/// Resolve a per-user live config. Returns None (stay paper) unless the user
/// has completed the setup for their model. Never falls back to House for a
/// user who intended C/D — a silent fallback would trade the wrong wallet.
async fn live_config_for(user_id: &str, pg: &PgClient) -> Option<PolymarketLiveConfig>;
```

The per-user bot runner (`spawn_bot_manager`) already loops active bots by
`user_id`; today a non-paper bot uses the single global config. The change is to
resolve `live_config_for(bot.user_id)` per bot and skip (staying paper) when the
user hasn't set up custody — so one user's bot can never sign with another
user's authority, and an unconfigured user simply doesn't trade live.

Gating stays layered: a bot trades live only if it's non-paper **and**
`live_config_for` resolves **and** `POLYMARKET_LIVE_ENABLED` **and** Phase-1
verification passed for that authority.

---

## What this sketch is not

It does not pick the model — that's a business/legal call. It does not build the
refactor. It lays out the options, the recommendation, and the one thing
(withdraw-safety of delegation) that decides whether the clean model is even
available. Decide the model, verify D's mechanism, then the refactor above is
the first build.
