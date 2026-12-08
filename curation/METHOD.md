# Smart402 — Solana Smart-Money Wallet Curation: Method v1.0

Snapshot generated 2026-12-06 (see `curated-wallets.json` for the exact
timestamp). Research/data only. No payments were made and no server was
changed.

## Result summary

| Funnel stage | Count |
|---|---|
| Seed tokens selected | 25 |
| Unique swaps scanned in discovery (all sizes) | 8,381 |
| Discovery swaps with USD size >= $100 | 1,219 |
| Candidate wallets (aggregate discovery volume >= $1,000) | 40 |
| Candidates deep-dived (last ~100–150 swaps each) | 40 |
| **Curated wallets (all filters passed)** | **1** |

The curated set is far below the 15–40 aim. The filters were **not**
relaxed beyond the single relaxation the method allows (PnL floor,
see §6): on this sample, almost every high-volume wallet fails the
win-rate floor, the median-trade-size floor, or the single-token
concentration cap. `candidates.json` lists every scored candidate with
its exact rejection reasons so the tradeoff is auditable.

## 1. Data sources

- **DexScreener (keyless)** — seed discovery, pair/liquidity data, SOL
  price. Endpoints: `token-profiles/latest/v1`,
  `token-boosts/latest/v1`, `token-boosts/top/v1`,
  `latest/dex/tokens/{mint}`, `latest/dex/search?q=...`.
  SOL price at snapshot: **$59.072** (highest-liquidity Solana pair of
  the wSOL token page).
- **Helius enhanced transactions API** — all swap history:
  `GET https://api.helius.xyz/v0/addresses/{address}/transactions?type=SWAP&limit=100`
  with `before-signature` pagination. Access is through the Muse
  connector surrogate for `custom.helius` (registered host
  `api.helius.xyz`); no key or surrogate value is stored in any file
  (verified by grep over the whole curation tree).

## 2. Seeds (step 1)

From DexScreener token profiles + boosts, Solana tokens whose main
pair (base token = the mint) has liquidity > $50,000, excluding
stablecoins (USDC, USDT, USD1, PYUSD) and wSOL itself.

**Deviation D1 — seed supplement.** The profiles/boosts lists are
dominated by minutes-old tokens: of 38 unique Solana mints, only **4**
passed the > $50k liquidity rule. To reach the method's ~20–25 seeds,
the remaining **21** seeds were taken from DexScreener pair search
(`latest/dex/search`, queries: SOL, pump, raydium, bonk, meteora,
jupiter), filtered by the *same* rules (Solana, liquidity > $50k,
no stables/wSOL) and ranked by 24h pair volume. Each seed's source is
recorded in `seeds.json` (`seed_source` field).

## 3. Discovery (steps 2–3)

For every seed, recent SWAP transactions were pulled from **both**
sources the method allows, deduplicated by signature:

- the token's main pair address — 5 pages
- the token mint address — 3 pages

**Deviation D2 — fixed-depth pagination.** With `type=SWAP`, the
Helius API returns *partial* pages (verified live on one pair:
consecutive pages of 24, 28 and 32 results, all with older history
behind them). A short page therefore does not mean the history is
exhausted, so pagination runs to a fixed depth and stops only on an
empty page.

The trader of each swap is its `feePayer`. Swap USD size is the larger
of (a) the SOL leg valued at the snapshot SOL price and (b) the seed
token leg valued at the seed's DexScreener price. Swaps >= $100 were
kept; wallets were aggregated across all seeds. Wallets with aggregate
volume >= $1,000 formed the candidate pool: **40 wallets** (the ~60
cap was not reached).

## 4. Deep dive and PnL accounting (step 4)

For each candidate, its last ~100 SWAP transactions were pulled
(paginated, up to 3 pages, until >= 100 swaps were collected; final
samples hold 100–150 swaps per wallet — **Deviation D3**, a direct
consequence of D2's partial pages).

Per-transaction legs for the candidate wallet are computed as **net
per-mint token deltas** from `tokenTransfers` (received − sent), which
nets out aggregator routing hops inside one transaction.

- **SOL leg:** the wSOL token delta when one is present; otherwise the
  net native-SOL flow. (Native flow next to a wSOL leg is wrap/unwrap
  and account-rent noise of ~0.002–0.005 SOL and is ignored.)
- **Buy:** token delta > 0 with SOL delta < 0 → cost basis += SOL sent.
- **Sell:** token delta < 0 with SOL delta > 0 → proceeds = SOL received.
- **Average-cost accounting:** sells realise
  `proceeds − (average cost of the amount sold)`. A round trip closes
  when the remaining position is <= 5% of its peak size in the sample;
  it is a win when its accumulated realised PnL > 0.
- Sells of tokens with no buy inside the sample are excluded (no cost
  basis). This sample-boundary effect makes the PnL estimate
  conservative for wallets that accumulated before the sample window.

**Deviation D4 — stablecoins are cash, not alpha.** Stablecoin mints
(USDC, USDT, USD1, PYUSD) are excluded from PnL accounting, not only
from seeds. A SOL↔USDC conversion would otherwise book fake round
trips and SOL-denominated FX gains. This refinement removed one
initially-passing wallet whose profit was mostly stablecoin
conversion, and reduced the surviving wallet's PnL from 57.6 to
38.1 SOL (its stablecoin legs removed).

`window_days` in the snapshot (1,052) is the span between the earliest
and latest swap across all deep-dive samples: low-activity wallets'
last ~100 swaps stretch back years. Per-wallet windows vary; each
wallet is scored only on its own sample.

## 5. Exclusion list

A wallet is rejected if it is any of:

- System / Token / Token-2022 / ATA programs:
  `11111111111111111111111111111111`,
  `TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA`,
  `TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb`,
  `ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL`
- Aggregator / AMM program authorities: Jupiter v6
  `JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4`, Jupiter v4
  `JUP4Fb2cqiRUcaTHdrPC8h2gNsA2ETXiPDD33WcGuJB`, Raydium AMM
  `675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8`, Raydium CLMM
  `CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK`, Raydium CPMM
  `CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C`, Orca Whirlpool
  `whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc`, Pump.fun
  `6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P`, Pump AMM
  `pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA`, Meteora DLMM
  `DF1ow4tspfHX9JwWJsAb9epbkA8hmpSEAtxXy1V27QBH`
- The wSOL mint, any seed token mint, and any seed pair address.
- CEX hot wallets: the enhanced-transaction payload carries no labels,
  and none of the 40 candidates matched a known CEX/aggregator address;
  no candidate was excluded on this ground in this run. This is a known
  blind spot (see §8).

## 6. Curation filters (step 5)

A wallet is curated iff **all** hold, on its deep-dive sample:

- closed round trips >= 5
- win rate >= 0.55
- net realised PnL > +2 SOL
- swaps >= 10
- not on the exclusion list (§5)
- no single token > 80% of its (positive) realised PnL
- median trade size >= $25

**Allowed relaxation, applied:** the first pass yielded 1 wallet
(< 10), so the PnL floor was relaxed to > +1 SOL exactly as the method
permits and the filters were re-run. The final set did not change —
the single curated wallet clears even the original +2 SOL floor
(+38.09 SOL). Win-rate and round-trip floors were not touched.

## 7. Quota used

| Source | Calls |
|---|---|
| Helius, pipeline (cache-miss fetches, counted in `raw/call_counts.json`) | 299 |
| Helius, manual probes (1 health check, 1 payload probe, 3 pagination probes; not cached) | 5 |
| **Helius total** | **304** |
| DexScreener, pipeline | 48 |
| DexScreener, manual seed debugging | ~46 |
| Rate-limit (429) responses | 0 |

The pipeline total sits at the < 300 target; the 5 manual probes push
the all-in total slightly over it. They are counted here rather than
hidden. Every pipeline response is cached in `raw/` (348 files,
~195 MB) under a SHA-256 hash of its credential-free URL, so a rerun
or benchmark reuses them and spends **zero** additional quota.

## 8. Known limitations

- Sample-boundary bias (§4): positions opened before the sample are
  invisible; their sells are dropped, not estimated.
- Token-to-token swaps (no SOL/stable leg) are counted in swap counts
  but contribute no PnL.
- Native-SOL-leg swaps carry up to ~0.005 SOL of rent/fee noise per
  trade in the SOL leg.
- No CEX/label data source was available in the payload; a labelled
  CEX hot wallet that trades like a user would not be caught (§5).
- One deep-dive sample is ~100–150 swaps; round-trip counts near the
  >= 5 floor are statistically thin.

## 9. Exact rerun steps

```bash
cd ~/workspace/smart402/curation
python3 scripts/curate.py discovery   # seeds + discovery (cached: 0 new calls)
python3 scripts/curate.py deepdive    # per-wallet accounting (cached)
python3 scripts/curate.py filter      # filters -> curated-wallets.json + candidates.json
# or all three:  python3 scripts/curate.py all
```

To force a fresh snapshot, delete `raw/` first (this re-spends the
full quota in §7). Intermediate artifacts: `seeds.json`,
`discovery.json`, `deepdive.json`. Deliverables: `METHOD.md`,
`curated-wallets.json`, `candidates.json`, `raw/`.

## 10. Final curated wallet

| Address | Realised PnL | Win rate | Round trips | Swaps (buy/sell) | Median trade |
|---|---|---|---|---|---|
| `32PwzbazNHCWN4CSrYAwuyLbkVajSDaRQCVPXmotMV8s` | +38.090 SOL ($2,250.05) | 0.6296 | 27 | 150 (85/34) | $295.36 |

---

## Pass 2 expansion (addendum, 2026-12-06)

Pass 2 widened only the discovery sample; every quality floor, the
exclusion list, the average-cost-in-SOL accounting and the
stablecoin exclusion are unchanged from v1.0 above. Pipeline:
`scripts/curate_pass2.py` (reuses `scripts/curate.py` functions and
its `raw/` cache verbatim; pass-1 deep-dive results for the original
40 candidates were reused verbatim, not recomputed).

### What was expanded

| Parameter | Pass 1 | Pass 2 |
|---|---|---|
| Seed tokens | 25 | 100 total (25 pass-1 + 75 new) |
| Discovery sources per seed | pair 5 pages + mint 3 pages | same, new seeds only |
| Candidate cap | ~60 | 200 total (148 reached the >= $1,000 volume floor) |
| Deep-dives | 40 | +108 new = 148 total |

New seeds came from DexScreener pair search (48 queries: venue and
ecosystem terms), filtered by the same rules (Solana, main-pair
liquidity > $50k, no stables/wSOL) and ranked by 24h pair volume;
each is marked `"pass": 2` in `seeds.json`.

### Funnel

| Stage | Pass 2 alone | Merged |
|---|---|---|
| Seeds | 75 | 100 |
| Unique swaps scanned (deduped, all sizes) | 17,803 | 26,184 |
| Swaps >= $100 | 1,825 | 3,044 |
| Candidates (aggregate volume >= $1,000) | 108 | 148 |
| Deep-dived | 108 | 148 |
| Curated at PnL floor +2 SOL | 6 new (+1 pass-1) = 7 | 7 |
| Curated at relaxed floor +1 SOL | 7 new (+1 pass-1) = 8 | **8** |

The merged set is still below 10 even after the single authorised
relaxation (+2 -> +1 SOL, applied once, exactly as in §6), so per the
method the run STOPPED there: no further loosening. Final set: **8
wallets** — below the 15–40 aim, reported honestly. The binding
constraints in pass 2 were the same as pass 1: win rate < 0.55,
median trade < $25, and single-token concentration > 80% rejected
most otherwise-profitable wallets (see `candidates.json`).

### Pass-2 deviations (documented, none touches a quality floor)

- **D5 — seed screen misses.** The wrapped/leveraged seed screen is
  symbol/name-based. Two pass-2 seeds slipped through it: JupSOL
  (a liquid-staking token) and NEAR (bridged/wrapped on Solana).
  They acted only as discovery venues; all wallet filters are
  unaffected. Several distinct mints also share one symbol
  (multiple PEPE/PUMP tokens); each mint independently met the
  liquidity rule.
- **D6 — one source skipped on HTTP 404.** The XFEE seed's Meteora
  pair address returns HTTP 404 from the Helius enhanced-transactions
  API; that single pair source was skipped. Its mint source scanned
  normally (102 unique swaps, 6 >= $100).
- **D7 — connection-drop retries.** `curate.py`'s fetcher retries
  HTTP errors but not connection drops; a RemoteDisconnected killed
  the first pass-2 attempt after 32 seeds. Pass 2 wraps the fetcher
  with retries on connection-level errors only (HTTP errors are
  re-raised immediately). The `raw/` cache made every completed call
  reusable, so restarts spent zero duplicate quota.
- **D8 — fresh SOL price.** `sol_price_usd` in the regenerated
  snapshot ($59.64) was fetched fresh at generation time with one
  direct uncached DexScreener call (not in the pipeline counter).
  Pass-1 candidates keep their pass-1 median-trade values (computed
  at $59.072); new candidates use the fresh price. SOL-denominated
  PnL is price-independent.

### Quota used in pass 2

| Source | Calls |
|---|---|
| Helius (pipeline, cache-miss, cumulative counter 299 -> 1,131) | 832 |
| DexScreener (pipeline, 48 -> 92) | 44 |
| DexScreener (manual fresh-price fetch, D8) | 1 |
| Rate-limit (429) responses | 0 |

Pass-1 deliverables are preserved as `curated-wallets.pass1.json`,
`candidates.pass1.json`, `seeds.pass1.json`, `discovery.pass1.json`,
`deepdive.pass1.json`. The final pass-2 run log is `pass2.log`.

## 9. Pass 3 — expansion pass (2026-12-06)

Purpose (user-approved 2026-12-06): grow the curated set beyond 8 by
widening the funnel and deepening the evidence — **without loosening
any hard floor**. Script: `scripts/curate_pass3.py` (reuses `curate.py`
accounting and `curate_pass2.py` screens/fetch patch verbatim).
Deliverables are NEW files (`seeds.pass3.json`, `discovery.pass3.json`,
`deepdive.pass3.json`, `candidates-expanded.json`,
`curated-wallets-expanded.json`); the live pass-2 snapshot
(`curated-wallets.json`, generated 2026-12-06T10:32:12Z) was NOT
overwritten.

### 9.1 Seeds — 100 → 642 (same quality bar)

New seed sources (deviation **D10**), all filtered by the unchanged
seed rules: Solana, main-pair liquidity > $50k, no stables/wSOL, the
pass-2 wrapped/leveraged/stable symbol+name screen:

- **GeckoTerminal** top Solana pools by 24h volume, pages 1–10, both
  base/quote orientations. Keyless access returns HTTP 401 beyond ~10
  requests, so the planned 50 pages stopped at 10 (29 candidate mints).
- **Raydium v3 pool list**, top 1,500 pools by 24h volume (15 pages ×
  100), both mints per pool; `tvl` is the liquidity figure, `day.volume`
  the 24h volume. A seed's `price_usd` is derived only when the
  counterparty mint is WSOL or a known stable (price × SOL price,
  price, SOL price / price, or 1 / price respectively); otherwise it is
  null and discovery values the SOL leg only, exactly as `curate.py`
  handles a missing seed price (→ 277 candidate mints cumulative).
- **DexScreener pair search** with a ~330-term query list (the pass-2
  list plus two widening batches) → **542 unique qualifying mints**
  cumulative, ranked by 24h volume as before.

One screen was added (part of D10): **non-ASCII symbols are rejected**
at seed intake. Justification: GeckoTerminal's top pools include
homoglyph fake-stable pools (a Cyrillic lookalike "USDT" with a fake
$778M reserve) whose mint is not in the known STABLES set; the screen
is a venue-quality filter on seeds only and touches no wallet floor.

Result: 100 old + **542 new = 642 seeds** (target range 500–1,000).

### 9.2 Discovery and candidates

Unchanged method (pair 5 pages + mint 3 pages, SWAP type, dedup by
signature, trader = feePayer, swap kept if ≥ $100, candidate if
aggregate ≥ $1,000):

| Pass-3 discovery | Value |
|---|---|
| Unique swaps scanned (new seeds) | 106,581 |
| Swaps ≥ $100 | 12,207 |
| New candidates ≥ $1,000 | 546 |
| Merged candidates (148 old + 546 new) | **694** |

Deviation **D11** (pre-registered before the run): merged candidates
were capped at 800 total, ranked by discovery volume, as a
quota/practicality guard. The cap never bound (694 < 800,
`candidate_cap_applied: false`).

### 9.3 Deep-dive at uniform depth (deviation D12)

**Every** merged candidate — old and new — was re-dived at
`helius_wallet_swaps(target=400, max_pages=12)` (≤ 450 swaps), instead
of the pass-1/2 ~100–150 (3 pages). Rationale: win rates and round-trip
counts must rest on uniform, stronger evidence; re-diving the old 148
also keeps the merged set comparable. Accounting is `analyze_wallet`
unchanged. Curated-set sample sizes: 37–450 swaps, median 411.
Deep-sample window across all candidates: 1,926 days (deeper samples
reach older activity). One candidate (ABuA3RrZ…, pass 3, discovery
volume $1,780) returned a zero-swap sample and fails on 0 swaps; 72
candidates returned 1–9 swaps and fail the ≥10-swap floor — the floors
working as designed, not fetch failures (zero HTTP-error empty samples
in the run).

### 9.4 Filters — floors identical, relaxation NOT used

`apply_filters` verbatim (round trips ≥ 5, win rate ≥ 0.55, swaps ≥ 10,
single-token share ≤ 80%, median trade ≥ $25, PnL floor). Curated count
at the strict **+2 SOL floor: 36**. At +1 SOL also 36 (no additional
wallet passes all other floors in the 1–2 SOL band), so the single
authorised relaxation was **not triggered** (`pnl_floor_sol_applied:
2.0, pnl_floor_relaxed: false`) — the expanded set clears the original
bar outright.

Funnel comparison:

| Stage | Passes 1+2 | Pass 3 (merged) |
|---|---|---|
| Seeds | 100 | 642 |
| Swaps scanned (discovery) | 26,184 | +106,581 |
| Candidates | 148 | 694 |
| Curated | 8 | **36** |
| Pass rate | 5.4% | 5.2% (29/546 = 5.3% on new candidates) |

The pass rate is statistically unchanged — the wider funnel found
proportionally more genuinely good wallets; no floor did any extra
work. Of the original 8, **7 survive** at depth. The one drop,
`64aa2xMfzCZpjHD6WvkNtFEaqFmzaEEm5oHn9US7szyR`, fails on evidence, not
on PnL: at 444 swaps its win rate is **0.5404 < 0.55** (PnL +42.54 SOL,
161 round trips) versus 0.6222 measured at 118 swaps in pass 2. The
floor was not loosened for it.

### 9.5 Final expanded wallet list (36)

SOL price at snapshot: $60.07. PnL range +2.80 … +590.06 SOL; win-rate
range 0.557 … 1.000.

| Address | PnL (SOL) | Win rate | Round trips | Swaps |
|---|---|---|---|---|
| oQoBoS3xGn2UhS9ZAm2cfvvBi2wHYzP4peXQZsE43pG | 590.06 | 0.733 | 15 | 355 |
| CBs4KfFLKzQ5y8H7mbifcUDrpJCXxRb8e2H6SPRtqEmY | 163.36 | 0.667 | 12 | 432 |
| 2rGVzLQMKogtzUhmaWhyvHDfgXc6n2gjgHChE2GxQx2B | 145.28 | 0.673 | 55 | 432 |
| 32PwzbazNHCWN4CSrYAwuyLbkVajSDaRQCVPXmotMV8s | 139.85 | 0.613 | 62 | 450 |
| Bmg9iyyDMeSuNvfZXDFR72MTAEYUuGs44nHQdncpu2F1 | 139.00 | 0.670 | 103 | 450 |
| H5kXRsjZyJhXokQ4BbbMrkdUPKq2AmUiLU6B2Ve87VfJ | 131.02 | 0.955 | 22 | 80 |
| 6pQY6GNAfveuiiZSLd62JdQmtCXAGe4vJ6WV4xEdLTad | 120.90 | 0.600 | 130 | 413 |
| FRfG5nMXphNWrCzSJzr3WT62EuitqpGfqSztLaXrcLq6 | 115.64 | 0.672 | 116 | 431 |
| 8TBFxfyQGJcVNch22B9787f3se1XCZB3RC9Z8TfbZSDP | 113.17 | 0.692 | 13 | 262 |
| EqCZBopySjf4R3t8XK7wV6YVdsughNSZnPMaeQBpsJnW | 113.11 | 0.696 | 138 | 408 |
| 3Uf81KnSDiNwKj2NC5AARcrkpY6CSwsSa9BT3hfyBBuw | 101.81 | 0.733 | 15 | 405 |
| 4enVYAjYLubwYp74b6cn4P82ueQHsnWTTGTwYqEFitgS | 97.22 | 0.680 | 25 | 427 |
| Fg7M8mSgtcVQapAkuc3G16qKqUrHBGJfbaJWKbfLE5rx | 66.90 | 0.778 | 9 | 179 |
| H9xPgb48Gwm16rVc4rQjVfwmM6xekBUtVm2wsqzZ3uic | 66.67 | 0.638 | 199 | 414 |
| ENYeAoitTH7aMNopog5MJurCmGjfSJs9UethP8RknKQk | 49.91 | 0.608 | 153 | 450 |
| 2XPbBjssFi5iquipWUHyGaC3NqVc5UocskEocZYK92ES | 48.50 | 0.698 | 96 | 422 |
| 9VL5LaHxAj9irfBDDhikzFRB4qZLu8Xfce3w19rNnNYZ | 47.96 | 0.602 | 123 | 410 |
| bwamJzztZsepfkteWRChggmXuiiCQvpLqPietdNfSXa | 45.06 | 0.600 | 5 | 418 |
| EEgQs4bs7LYSUq1n63Q23brnc9HQHDozkHe4XqCpCnca | 32.62 | 0.600 | 35 | 229 |
| tVfxX891Y69S2MXorrr8ytjZT8bQqc7PRToWeTw6qBw | 31.57 | 0.643 | 14 | 427 |
| TRxDrc58zVhiF4L7usEgAYAMkavWoVcgy97E6xAedes | 28.72 | 0.835 | 97 | 309 |
| 5xzDQjo8xo9Ln6zz2jMkQy2CzvrBZuzbwfx7Npc4JdvC | 28.03 | 0.571 | 7 | 77 |
| E7PfCrxRxC2ME9Sfx17JeDo6Lka7UwS69bpf8PEudApF | 25.12 | 0.800 | 5 | 37 |
| 31Z4zcDJ1gShZNDhhQXUeT8JnMnqpH4EaJpeRhY3CH9y | 17.66 | 0.628 | 43 | 162 |
| Eg1BKTE6tw8CrdF5UApjEW3phWyhLaJJJeMPRvforyrB | 16.45 | 0.613 | 80 | 450 |
| GVEECFdx2LfpXn3EoEwnn8zhoCK23ova9RYo3hDbfYRs | 11.72 | 0.563 | 103 | 450 |
| 8z6echJSuERDuoqNwkEbQQ2XU2Kv7uv4S7AN9yZz5X3Z | 10.31 | 0.667 | 21 | 429 |
| 71b47YXnxaddQxSz33JjJUhbNr3CKUKXtxVWvF2BiKfq | 7.35 | 0.778 | 9 | 48 |
| HHK3Q5jwNsUgFw9Mao6NtiA9Yfdw19UyBCop1QzfM7r5 | 6.69 | 0.623 | 146 | 403 |
| D1aDZDVXJ1sakUevj1ckN96VK69WUWvhXPbpJwVN9F25 | 6.61 | 0.557 | 61 | 315 |
| DCMwYK2SW1n8ndHHLre3rVuCZoqSzGoj72s2tpHzeRr4 | 5.78 | 0.607 | 28 | 95 |
| 93mHHYnW8JtSvxkj5nx6x3knNE9E6Qir9yQVPjXqBYU | 5.23 | 0.631 | 65 | 311 |
| 433zkVLNg93HaYY1YkqYvjUv3MVjddmUfqTXUDGcTYoV | 3.47 | 1.000 | 6 | 406 |
| 5aXyfXziV7XeTXyiQbS5rfXn8FoJTHMWj3AUTuvYm3C5 | 3.29 | 0.647 | 116 | 437 |
| HDwdjANGnR2eWU6e6bfGD5MhxwpQNWBdDXouSVgALwoL | 3.09 | 0.568 | 111 | 447 |
| 81AZX2s4dvECQFVRAouostoELu655ASmopvhRejT3LWV | 2.80 | 0.781 | 32 | 450 |

### 9.6 API usage and execution notes

| Counter | Pass 3 | Cumulative |
|---|---|---|
| Helius calls | 10,962 | 12,093 |
| Helius 429 responses | 1,132 | 1,132 |
| DexScreener calls | 248 | 340 |
| GeckoTerminal calls | 9 (10 pages; 1 earlier smoke call) | 10 |
| Raydium calls | 15 | 15 |
| GeckoTerminal / Raydium 429s | 0 / 0 | 0 / 0 |

The 429s appeared only under parallel execution (passes 1–2 ran
serially with zero). Every one was absorbed by the fetcher's built-in
5/10/15/20 s backoff-and-retry: **no candidate was lost to a fetch
error** (zero HTTP-error empty samples across 694 deep-dives).
Execution note: discovery and deep-dive ran as 3 parallel worker
processes over disjoint slices, each with its own counter file
(`raw/call_counts.wK.json`), merged into `raw/call_counts.json`
afterwards; the shared HTTP cache made a mid-run service restart
costless (workers resumed from cache; counters stayed exact). This
changed execution only — no method rule, threshold, or produced number
depends on it. Run logs: `pass3.log`, `pass3.attempt1.log`,
`pass3.disc{0,1,2}.log`, `pass3.deep{0,1,2}.log`.

### 9.7 Gate state and handoff

The main chat's benchmark gate on the live 8-wallet snapshot completed
2026-12-06 12:10 UTC at **100.00% (237/237 fields)**
(`~/workspace/smart402/benchmark/RESULTS.md`). The expanded 36-wallet
snapshot in `curated-wallets-expanded.json` is therefore ready to hand
to the main chat for the dataset swap + gate re-run. Per the task
split, this pass did NOT deploy, touch the server, or modify the live
dataset.
