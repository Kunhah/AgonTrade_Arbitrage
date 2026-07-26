# Polymarket live-path verification (Phase 1)

**Goal:** prove the Polymarket live path — EIP-712 order signing, L2 HMAC auth,
and on-chain CTF settlement — actually works against the real venue, with a
throwaway wallet and ~$2, **before** any real money rides the tested code.

Everything in `polymarket_sign.rs` / `polymarket_exec.rs` is unit-tested for
*encoding*, but nothing has confirmed the venue **accepts** our signatures or
that a `2xx` from the CLOB actually settled on-chain. This runbook closes that
gap empirically. Until it passes, treat live trading as unproven — keep
`POLYMARKET_LIVE_ENABLED=false`.

Run it only after the Phase-0 edge summary says an edge is worth pursuing.

---

## What it does

`ARB_RUN_MODE=verify-polymarket` runs seven staged checks, cheap/reversible
first, stopping at the first failure:

| # | Stage | Cost | Proves |
|---|-------|------|--------|
| 1 | Digest KAT | free, offline | our EIP-712 order digest matches py-clob-client |
| 2 | L1 auth | free | the ClobAuth signature is accepted (`sign_clob_auth`) |
| 3 | L2 auth | free | the HMAC headers are accepted (`L2Headers`) |
| 4 | On-chain preflight | free | balances + every ERC-20/1155 approval are in place |
| 5 | Approvals | cents of gas | grants any missing approval |
| 6 | Order + balance delta | ~$2 | a FOK buy **settled on-chain** (not just `2xx`) |
| 7 | Unwind | ~$2 back | sells the test position so the wallet ends flat |

Stage 6 is the crux: a `matched` flag from the CLOB is necessary but **not
sufficient**. The tool reads the ERC-1155 balance before and after and only
passes if the balance actually increased — this is what would have caught the
phantom-fill class of bug where a killed FOK still returns `2xx`.

---

## Prerequisites

1. **A throwaway Polygon wallet.** Do not use a wallet that holds funds you care
   about. Fund it with a few dollars of **USDC.e** (bridged USDC — *not* native
   USDC, which Polymarket does not accept as collateral) and ~1 MATIC for gas.
2. **Operator credentials** in the environment (the same set the live path uses):
   - `POLYMARKET_OPERATOR_KEY` — the throwaway wallet's Polygon private key
   - `POLYMARKET_API_KEY` / `POLYMARKET_API_SECRET` / `POLYMARKET_API_PASSPHRASE`
   - `POLYMARKET_RPC_URL` — a Polygon RPC endpoint
3. **A test market token id.** Pick a deep, liquid **YES** token (e.g. from a
   popular active market on the dashboard's Polymarket tab or the Gamma catalog)
   so a marketable FOK fills instantly. Set `POLYMARKET_VERIFY_TOKEN_ID`.

`POLYMARKET_LIVE_ENABLED` does **not** need to be set — verification is
deliberately independent of the production live switch, so you verify *before*
arming production.

---

## Step 1 — capture the reference digest (do this first, it's free)

The strongest correctness check is offline. Run py-clob-client against the
**exact** canonical order the tool hashes (`canonical_order()` in
`polymarket_verify.rs`):

```
salt          = 0
maker         = 0x000000000000000000000000000000000000dEaD
signer        = 0x000000000000000000000000000000000000dEaD
taker         = 0x0000000000000000000000000000000000000000
tokenId       = 1
makerAmount   = 1000000
takerAmount   = 2000000
expiration    = 0
nonce         = 0
feeRateBps    = 0
side          = BUY
signatureType = 0
domain        = binary CTF Exchange (chainId 137)
```

Compute that order's EIP-712 signing digest with py-clob-client (the
`0x19 0x01 || domainSeparator || structHash` keccak). Set it:

```bash
export POLYMARKET_VERIFY_EXPECT_DIGEST=0x<the digest py-clob-client produced>
```

If the tool's stage-1 digest doesn't match this, **stop** — the struct/domain
hash is wrong and no signature will ever be accepted. Fix it before spending a
cent. (Without this env var, stage 1 prints our digest and SKIPs.)

---

## Step 2 — free dry run (no money)

Verify auth and the digest without placing any order:

```bash
export POLYMARKET_VERIFY_LIVE=true
export POLYMARKET_VERIFY_ACK="I ACCEPT REAL FUNDS ON A THROWAWAY WALLET"
export POLYMARKET_VERIFY_DRY=true
ARB_RUN_MODE=verify-polymarket <run the bot binary>
```

Expect stages 1-4 to PASS (or stage 1 SKIP if you didn't set the reference).
Stages 5-7 are skipped in dry mode. If L1 or L2 auth fails, the signature or
HMAC is wrong — fix before proceeding.

---

## Step 3 — the real, tiny order

Drop `POLYMARKET_VERIFY_DRY` and set the test token. Keep the size tiny; the
tool hard-caps it at $25 regardless.

```bash
export POLYMARKET_VERIFY_LIVE=true
export POLYMARKET_VERIFY_ACK="I ACCEPT REAL FUNDS ON A THROWAWAY WALLET"
export POLYMARKET_VERIFY_TOKEN_ID=<a deep, liquid YES token id>
export POLYMARKET_VERIFY_MAX_USD=2          # default 2, cap 25
export POLYMARKET_VERIFY_PRICE=0.99         # marketable; set near the ask
ARB_RUN_MODE=verify-polymarket <run the bot binary>
```

A full **PASS** verdict means: signatures accepted, approvals in place, a real
order **settled on-chain** (balance moved), and the position was sold back so
the wallet is flat. Only then is it reasonable to consider arming live trading.

### If a stage fails

- **Order stage says UNFILLED** — the FOK didn't cross. Raise
  `POLYMARKET_VERIFY_PRICE` toward the current ask and retry.
- **Order stage says PHANTOM FILL** — the venue reported `matched` but the
  on-chain balance didn't move. This is the dangerous case; do **not** arm live.
  Investigate the settlement path before anything else.
- **Unwind fails** — you still hold the ~$2 test position; sell it manually from
  the wallet. Not dangerous (it redeems at resolution regardless), just untidy.

---

## After a PASS

1. Unset all `POLYMARKET_VERIFY_*` vars.
2. The signing path is now verified end-to-end for the tested market shape
   (binary). Neg-risk settlement (the NegRiskAdapter merge) is a separate,
   still-unwired path — verify it before trading neg-risk baskets live.
3. Arming production is now a **policy** decision (custody model — Phase 2), not
   a correctness one.

> One tiny order proves the mechanics, not the profitability. Phase 0 (the edge
> summary) decides *whether* to trade; this decides whether the trade *works*.
> Both must be green before real size.
