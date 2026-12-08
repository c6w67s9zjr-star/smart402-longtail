# Smart402 — Solana smart-money tracking, pay per call via x402

Follow a curated set of proven profitable Solana wallets: their live
trade feed, any wallet's realized PnL + 0–100 score, and what the smart
set is buying, selling and holding in any token — one composed answer
per call, no accounts, no API keys.

The wallet set is **derived from on-chain evidence by a published
method** (`curation/METHOD.md`): seed tokens with real liquidity →
candidate wallets by traded volume → deep-dive average-cost PnL over
each candidate's recent swaps → hard floors (≥5 closed round-trips,
win rate ≥0.55, net realized PnL > +2 SOL, ≥10 swaps, ≤80% of PnL from
one token, median trade ≥$25). The dated dataset snapshot ships in the
repo (`curation/curated-wallets.json`) and on the server, so the set is
reproducible and auditable.

Rust (axum + tokio), single binary, no database. The payment stack is
the proven Radar402/RPC402 dual-stack, cloned: v1 `X-PAYMENT` body for
PayAI + v2 `PAYMENT-REQUIRED` header; Base v2 settles via Coinbase CDP
(per-request EdDSA JWT — the production CDP secret key is Ed25519) when
a CDP key is configured, else PayAI; Solana/Polygon v2 via PayAI. Same
payTo wallets as Radar402/RPC402. **GET-with-query and POST are both
supported on every paid route** (the PayAPI lesson, applied from day
one).

## Endpoints

All five settle on base / solana / polygon at **$0.02 / $0.01 / $0.01**
USDC per call. Unpaid calls return the 402 challenge (v1 body + v2
header). Input validation runs *before* payment verification, so a
malformed request is a 400, never a charge. A paid call that fails
after settlement (502) mints a single-use compensating credit for the
identical request, valid 24h.

| Endpoint | Body | Returns |
|---|---|---|
| `POST /api/smart-money-feed` | `{limit?, minUsd?}` | The curated set's recent priced swaps merged newest-first (wallet, side, token + symbol, amounts, USD value, timestamp, signature). Cached 120s. Each entry also carries a `market` object (CoinGecko price; the 24h change field is present but null — the batch price endpoint reports no 24h change) — see Market Context below. |
| `POST /api/wallet-score` | `{wallet}` | Any wallet's realized PnL (SOL + USD), win rate, closed round-trips, 0–100 score, top tokens by PnL, open positions with cost basis. Average-cost over the most recent 100 swaps. |
| `POST /api/token-smart-money` | `{token}` | Per curated wallet: buys/sells, SOL in/out, net flow, current holding; plus the set-wide aggregate. Cached 300s. Also carries a full `market` object (CoinGecko market context) — see below. |
| `POST /api/smart-wallets` | `{}` | The curated set with its selection snapshot (PnL, win rate, round-trips, score), best first. **Free trial: 10 free calls/IP/day.** |
| `POST /api/smart-money-verdict` | `{token}` | **New (Dec 2026).** One composed answer: the token-smart-money view + CoinGecko market context + a Smart402-computed verdict — `ACCUMULATING` / `DISTRIBUTING` / `QUIET` / `ILLIQUID` — with the full numeric `basis`. No free trial. |

## Smart402 Market Context (built from 1 December 2026)

A feature added in December 2026 for the Superteam × CoinGecko
"Long Tail" hackathon, on top of the existing product:

- **Option A — market enrichment.** `token-smart-money` responses
  and every `smart-money-feed` entry gain a `market` object sourced
  from the CoinGecko API: price, 24h change, market cap, FDV, 24h
  volume, top-pool liquidity (reserve, pool address, DEX), GT
  Score, holder count, name/symbol/logo. One extra field is ours:
  `liquidity_band` (`deep` / `tradable` / `thin` / `dust`), computed
  by Smart402 from CoinGecko's reserve + volume and labelled
  `computed_by: "Smart402"`. CoinGecko data is attributed in every
  response as `market_data_by: "CoinGecko API"`. Results are cached
  in-process for 60–120s (`COINGECKO_CACHE_TTL_SECS`, default 90).
  If CoinGecko is unreachable or has no data for a mint, `market`
  is `null` and the rest of the response is exactly as before.
- **Option B — `/api/smart-money-verdict`.** A pure function over
  the two grounded halves: net flow share ≥ 20% on ≥ 3 trades →
  `ACCUMULATING` (mirror → `DISTRIBUTING`); a top pool under
  $50k reserve (or under $10k 24h volume when no reserve is
  reported) → `ILLIQUID`, which **overrides** any flow signal;
  otherwise `QUIET`. The response carries the `basis` (the exact
  smart-money and market numbers used, plus the thresholds), is
  labelled `computed_by: "Smart402"`, and returns `verdict: null`
  with a note when market data is unavailable — never a fabricated
  label.

## How CoinGecko API is used

Smart402 calls the CoinGecko API (Solana onchain endpoints, keyed by
mint address — no CoinGecko coin-id mapping needed):

- `GET /onchain/networks/solana/tokens/{mint}` — name, symbol,
  logo, price, market cap, FDV, 24h volume, 24h price change, and
  the token's top pools (with `include=top_pools`).
- `GET /onchain/networks/solana/tokens/{mint}/info` — GT Score and
  holder count.
- `GET /onchain/simple/networks/solana/token_price/{mints}` —
  batch prices for the feed (one call for all mints on a page).

The API key is read from `COINGECKO_API_KEY` at runtime (see
`.env.example`); it is never committed. With no key, the client
uses the keyless public API host (`https://api.coingecko.com/api/v3`)
and sends no auth header. With a key, the client defaults to the
Pro host (`https://pro-api.coingecko.com/api/v3`) and sends the key
as `x-cg-pro-api-key`; when `COINGECKO_API_BASE` points at the
public host, the key is sent as `x-cg-demo-api-key` instead — an
explicit `COINGECKO_API_BASE` always wins over these defaults.
All endpoints used are available on every CoinGecko plan, so the
feature keeps working on a free Demo key. CoinGecko data is attributed wherever it is shown
(`market_data_by: "CoinGecko API"` in API responses). Fields
Smart402 computes itself (the liquidity band, the verdict) are
labelled `computed_by: "Smart402"` and are never presented as
CoinGecko data.

## How Solana is used

Solana is the product's native chain, end to end:

- The curated wallet set is selected from **Solana on-chain
  evidence** (swap histories via Helius enhanced transactions, with
  a public Solana RPC fallback that reconstructs swaps from raw
  transactions); every feed entry, wallet score and token view is
  computed from live Solana data at serve time.
- CoinGecko lookups are keyed by **Solana mint addresses** on
  CoinGecko's Solana onchain endpoints.
- Payments settle in USDC via x402 on three networks, including
  **Solana** ($0.01/call; SPL USDC, `exact` scheme) alongside Base
  and Polygon.

PnL accounting, stated plainly: average-cost in SOL over the sampled
window, under the governing curation method (METHOD.md §4; see
SPEC.md). Sells of positions opened before the window are excluded
(no cost basis in the window); a round trip closes at <= 5% of its
peak quantity. Token-to-token swaps with no SOL/stable leg count as
activity but are excluded from PnL.
Score: PnL 40 (full at +50 SOL) + win rate 35 + activity 15 + recency
10; wallets with no closed round-trip cap at 55.

## Screenshots

Live captures from the Market Context build, 2026-12-08 (demo mode:
payment simulated, all data live). Market data by the CoinGecko API;
the liquidity band and the verdicts are computed by Smart402.

**The smart-money feed, enriched** — every entry carries a CoinGecko price:

![Smart-money feed with CoinGecko prices](screenshots/01-smart-money-feed.png)

**Market context on `token-smart-money`** (BONK):

![Token smart money with CoinGecko market context](screenshots/02-token-smart-money-market-context.png)

**`smart-money-verdict`: ACCUMULATING** (HAROLD — with the full numeric basis):

![Verdict ACCUMULATING with basis](screenshots/03-verdict-accumulating.png)

**`smart-money-verdict`: DISTRIBUTING and ILLIQUID** (the ILLIQUID label overrides a 34-buy signal on an $11k pool):

![Verdict DISTRIBUTING and ILLIQUID](screenshots/04-verdict-distributing-illiquid.png)

## Data sources & capacity

Helius enhanced transactions API first when `HELIUS_API_KEY` is set
(one call per wallet history); otherwise swap histories are
reconstructed from public Solana RPC (mainnet-beta + publicnode,
sampled at 40 txs). DexScreener provides prices and token metadata.
CoinGecko provides market context (see above) behind its own
60–120s TTL cache, so a burst of calls for one token costs at most
a few CoinGecko requests.
Live endpoints fan out per wallet involved and cache aggressively
(feed 120s, token view 300s, histories 120–600s): a cold token view
over the current 36-wallet set costs ~36 upstream calls. Built for agent-scale
query volume; poll the feed, not the token view.

## Verification

`benchmark/run_benchmark.py` independently recomputes wallet PnL,
scores, feed entries and token-view aggregates from raw
`getTransaction` data (a different extraction path from the product's
enhanced-transactions pipeline) and compares field-by-field with
counts. Results are published at
https://smart.zero-orbit.online/benchmark/.

## Run

```
cargo build --release
PORT=3002 DEMO_MODE=1 ./target/release/smart402   # local demo (no payments)
node test.mjs                                     # integration suite (100+ checks)
cargo test                                        # unit + offline integration tests
```

Configuration is via environment variables — see `.env.example`
(all values empty; copy to `.env` and fill in). The Market Context
feature needs `COINGECKO_API_KEY` (any CoinGecko plan; a free Demo
key suffices), optionally `COINGECKO_API_BASE` and
`COINGECKO_CACHE_TTL_SECS`.

Production runs as a systemd unit behind Caddy on the product
server (deployment assets are operator-side and not part of this
repo). The feature in this repo is live in production at
https://smart.zero-orbit.online.
