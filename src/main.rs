//! Smart402 — pay-per-call Solana smart-money tracker for agents
//! (x402, Rust/axum).
//!
//! Paid endpoints (prices per settlement network: Base $0.02, Solana
//! $0.01, Polygon $0.01 USDC — see Config):
//!   POST /api/smart-money-feed   {limit?, minUsd?}
//!   POST /api/wallet-score       {wallet}
//!   POST /api/token-smart-money  {token}
//!   POST /api/smart-wallets      {}
//!   POST /api/smart-money-verdict {token}  (Long Tail, 2026-12-08:
//!   the token view composed with CoinGecko market context into a
//!   Smart402-computed verdict — ACCUMULATING / DISTRIBUTING /
//!   QUIET / ILLIQUID. Token-smart-money and smart-money-feed also
//!   gained an additive CoinGecko `market` object; on any CoinGecko
//!   failure it is null and the rest of the response is unchanged.)
//! Every paid path also accepts GET with the same input as query
//! parameters, feeding the identical payment pipeline (the PayAPI
//! lesson from Radar402/RPC402: GET support from day one).
//! Free trials: POST /api/smart-wallets allows
//! FREE_TRIAL_SMART_WALLETS_PER_DAY (default 10, 0 disables) free
//! calls per client IP per UTC day before the normal 402 challenge
//! resumes; free serves carry `freeTrial: true` + `freeRemaining`.
//! Counters are in-process and reset on restart. No other endpoint
//! has a free trial (the leaderboard is snapshot data with zero
//! upstream cost, which is why it carries the trial).
//! Item-15 opt-in trial (2026-12-07): GET /api/smart-money-feed ALSO
//! carries a trial, but ONLY on explicit opt-in — a GET request with
//! header `X-Free-Trial: 1` and NO payment header. A plain unpaid
//! GET/POST still returns the 402 challenge, and any request carrying
//! a payment header always takes the paid path, so PayAPI's funded
//! verification (GET + query + v1 X-PAYMENT header) and its unpaid
//! 402 probe are both unaffected. Cap: FREE_TRIAL_SMART_FEED_PER_DAY
//! (default 5) per client IP per UTC day; trial serves are truncated
//! to 5 feed entries and carry `freeTrial: true` + `freeRemaining`.
//! Free endpoints: GET /service.json (the JSON service document — the
//! app's `/` route returns the same document on the origin; publicly
//! Caddy serves the HTML landing page at `/`), GET /health,
//! GET /openapi.json.
//! GET/HEAD on the paid paths never return 405: an unpaid GET with no
//! query string returns the same 402 challenge as an unpaid POST
//! (discovery probes); a GET with query parameters runs the full
//! pipeline (free trial on smart-wallets, payment gate on the rest).
//!
//! Parity controls (inherited from RPC402): if a payment settles and
//! the serve then fails (502, or a post-settlement 400), the error
//! body carries a single-use compensating credit bound to (endpoint +
//! hash of the exact validated input), valid 24h. Paid serves run
//! under a per-endpoint total deadline, global + per-endpoint
//! concurrency semaphores and in-flight coalescing of identical
//! concurrent requests; free paths are rate limited (429 +
//! Retry-After when saturated).
//!
//! Data: Solana only. Helius enhanced transactions (keyed) with a
//! public-RPC fallback, DexScreener prices, and a curated
//! smart-wallet dataset produced by the documented off-line curation
//! pipeline (curation/METHOD.md). PnL accounting is average-cost in
//! SOL over each wallet's sampled swap window — see lib.rs.
//!
//! Settlement networks (x402, scheme "exact"): base, solana,
//! polygon — USDC per call. Read-only by construction: the lib
//! exposes no generic method passthrough.
//!
//! Payment stack is the proven Radar402/RPC402 dual-stack: every 402
//! keeps the v1 JSON body (PayAI v1 flow) and carries a v2
//! `PaymentRequired` object in the `PAYMENT-REQUIRED` header. v1
//! `X-PAYMENT` verify/settle goes to FACILITATOR_URL (PayAI); v2
//! `PAYMENT-SIGNATURE` is routed per network — Base -> Coinbase CDP
//! when CDP_API_KEY_ID + CDP_API_KEY_SECRET are configured
//! (per-request JWT), otherwise PayAI; Solana + Polygon -> PayAI by default, or the item-19 per-network facilitator selected by FACILITATOR_SOLANA / FACILITATOR_POLYGON ("cdp" or a facilitator URL). A
//! successful v2 settlement is echoed in a `PAYMENT-RESPONSE` header.
//!
//! DEMO_MODE=1 accepts `X-PAYMENT: demo` / `PAYMENT-SIGNATURE: demo`
//! (no money moves, paidVia "demo") — the data served is still live;
//! "demo" only simulates the payment. DEMO_MODE=0 requires a
//! facilitator-verified payment (paidVia "x402").

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::{
    body::Bytes,
    extract::{ConnectInfo, RawQuery, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Json, Response},
    routing::{get, post},
    Router,
};
use serde::Serialize;
use serde_json::{json, Value};
use tokio::sync::{Mutex, Semaphore};

use smart402::{
    base64_decode, base64_encode, build_smart_feed, build_smart_money_verdict,
    build_smart_wallets, build_token_smart_money, build_wallet_score, coingecko::CoinGeckoClient,
    is_solana_address, load_dataset, CuratedDataset, DataSources, TtlCache,
};

// ---------------------------------------------------------------------------
// .env loader (mirrors Radar402: KEY=VALUE lines, real env vars win)
// ---------------------------------------------------------------------------
fn load_dotenv() {
    let mut candidates: Vec<PathBuf> = Vec::new();
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            candidates.push(dir.join(".env"));
        }
    }
    candidates.push(PathBuf::from(".env"));
    candidates.push(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".env"));
    for file in candidates {
        if let Ok(content) = std::fs::read_to_string(&file) {
            for line in content.lines() {
                let line = line.trim();
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }
                if let Some(eq) = line.find('=') {
                    let key = line[..eq].trim().to_string();
                    let val = line[eq + 1..].trim().to_string();
                    if std::env::var_os(&key).is_none() {
                        std::env::set_var(&key, val);
                    }
                }
            }
            return;
        }
    }
}

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

/// Convert a decimal USDC price string ("0.002") to atomic units ("2000").
fn price_to_atomic(price: &str) -> String {
    let price = price.trim();
    let (int_part, frac_part) = match price.split_once('.') {
        Some((i, f)) => (i, f),
        None => (price, ""),
    };
    let int_val: u64 = int_part.parse().unwrap_or(0);
    let mut frac = frac_part.to_string();
    frac.truncate(6);
    while frac.len() < 6 {
        frac.push('0');
    }
    let frac_val: u64 = frac.parse().unwrap_or(0);
    (int_val * 1_000_000 + frac_val).to_string()
}

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------
struct Config {
    port: u16,
    pay_to_evm: String,
    pay_to_solana: String,
    facilitator_url: String,
    /// Optional override for the Base-network facilitator (v2 path).
    facilitator_url_base: Option<String>,
    /// Item-19 second-facilitator selectors for the v2 path (env
    /// FACILITATOR_SOLANA / FACILITATOR_POLYGON). `None` (unset/empty)
    /// keeps the default facilitator (PayAI). Accepted values: "payai",
    /// "cdp", or a full facilitator base URL (keyless facilitator).
    facilitator_solana: Option<String>,
    facilitator_polygon: Option<String>,
    /// Coinbase CDP Secret API key id (ECDSA key). `None` unless BOTH
    /// CDP_API_KEY_ID and CDP_API_KEY_SECRET are set and non-empty.
    cdp_api_key_id: Option<String>,
    /// Coinbase CDP Secret API key secret (EC private key: PEM, possibly
    /// with literal `\n` escapes, or base64 of PEM/DER).
    cdp_api_key_secret: Option<String>,
    demo_mode: bool,
    price_base_atomic: String,
    price_solana_atomic: String,
    price_polygon_atomic: String,
    price_base_usd: String,
    price_solana_usd: String,
    price_polygon_usd: String,
    /// Free trial: free calls per client IP per UTC day on
    /// /api/smart-wallets ONLY (env FREE_TRIAL_SMART_WALLETS_PER_DAY,
    /// default 10; 0 disables the trial entirely).
    free_trial_per_day: u32,
    /// Item-15 opt-in trial: free GET calls per client IP per UTC day
    /// on /api/smart-money-feed ONLY, and only when the caller sends
    /// `X-Free-Trial: 1` (env FREE_TRIAL_SMART_FEED_PER_DAY, default 5;
    /// 0 disables). Separate counter map from the smart-wallets trial.
    free_trial_feed_per_day: u32,
    /// Item 18 Phase 1: internal service-auth shared secret (env
    /// INTERNAL_SERVICE_SECRET). When set, a request carrying the
    /// `X-Internal-Service-Auth` header with this exact value is
    /// served without an x402 payment (internal bundle composition
    /// only, logged). `None` disables the path entirely. The existing
    /// x402 paths are untouched either way.
    internal_service_secret: Option<String>,
    /// Item 18 Phase 3: append-only credit-pack ledger file (env
    /// CREDIT_LEDGER_PATH, default "credit-ledger.jsonl" in the
    /// service working directory — inside the backup discipline).
    credit_ledger_path: String,
}

const BASE_USDC: &str = "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913";
const SOLANA_USDC: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
const POLYGON_USDC: &str = "0x3c499c542cEF5E3811e1192ce70d8cC03d5c3359";
/// Coinbase CDP facilitator (x402 v2) — used for Base settlements when a
/// CDP API key is configured.
const CDP_FACILITATOR_URL: &str = "https://api.cdp.coinbase.com/platform/v2/x402";
/// CAIP-2 network ids used by the x402 v2 wire format.
const CAIP2_BASE: &str = "eip155:8453";
const CAIP2_POLYGON: &str = "eip155:137";
const CAIP2_SOLANA: &str = "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp";
const DEFAULT_PAY_TO_EVM: &str = "0xAF7d3eAc06bEd94ACAdcab68c55Ea626d82D9915";
const DEFAULT_SOLANA_PAY_TO: &str = "AfRirTZ1gpb8W6Vfgx8vifFTovQhTLkUq7z1s8QsfNZg";
/// Smart402's per-network prices (portfolio decision 2026-12-06:
/// the smart-money band is $0.02–0.10 with sniperx at $0.02; the plan
/// assumes the bottom third, $0.01–0.02 — Base at the sniperx-parity
/// $0.02, Solana $0.01, Polygon $0.01, mirroring Radar402's
/// network-split pattern).
const DEFAULT_PRICE_BASE_USD: &str = "0.02";
const DEFAULT_PRICE_SOLANA_USD: &str = "0.01";
const DEFAULT_PRICE_POLYGON_USD: &str = "0.01";
pub const CONTACT_EMAIL: &str = "hello@zero-orbit.online";
pub const PUBLIC_URL: &str = "https://smart.zero-orbit.online";

impl Config {
    fn from_env() -> Self {
        let shared = std::env::var("PRICE_USDC").ok();
        let price_for = |key: &str, default: &str| -> String {
            if let Ok(v) = std::env::var(key) {
                return v;
            }
            if let Some(s) = &shared {
                return s.clone();
            }
            default.to_string()
        };
        let pb = price_for("PRICE_BASE_USDC", DEFAULT_PRICE_BASE_USD);
        let ps = price_for("PRICE_SOLANA_USDC", DEFAULT_PRICE_SOLANA_USD);
        let pp = price_for("PRICE_POLYGON_USDC", DEFAULT_PRICE_POLYGON_USD);
        // CDP is configured only when BOTH values are present and
        // non-empty; an empty/pasted-placeholder value means "not
        // configured" and the Base v2 path falls back to PayAI.
        let nonempty = |key: &str| -> Option<String> {
            std::env::var(key)
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let cdp_api_key_id = nonempty("CDP_API_KEY_ID");
        let cdp_api_key_secret = nonempty("CDP_API_KEY_SECRET");
        let (cdp_api_key_id, cdp_api_key_secret) = match (cdp_api_key_id, cdp_api_key_secret) {
            (Some(id), Some(secret)) => (Some(id), Some(secret)),
            _ => (None, None),
        };
        Config {
            port: env_or("PORT", "3000").parse().unwrap_or(3000),
            pay_to_evm: env_or("PAY_TO_ADDRESS", DEFAULT_PAY_TO_EVM),
            pay_to_solana: env_or("SOLANA_PAY_TO_ADDRESS", DEFAULT_SOLANA_PAY_TO),
            facilitator_url: env_or("FACILITATOR_URL", "https://x402.org/facilitator")
                .trim_end_matches('/')
                .to_string(),
            facilitator_url_base: nonempty("FACILITATOR_URL_BASE")
                .map(|u| u.trim_end_matches('/').to_string()),
            facilitator_solana: nonempty("FACILITATOR_SOLANA"),
            facilitator_polygon: nonempty("FACILITATOR_POLYGON"),
            cdp_api_key_id,
            cdp_api_key_secret,
            demo_mode: env_or("DEMO_MODE", "1") == "1",
            price_base_atomic: price_to_atomic(&pb),
            price_solana_atomic: price_to_atomic(&ps),
            price_polygon_atomic: price_to_atomic(&pp),
            price_base_usd: pb,
            price_solana_usd: ps,
            price_polygon_usd: pp,
            free_trial_per_day: std::env::var("FREE_TRIAL_SMART_WALLETS_PER_DAY")
                .ok()
                .and_then(|v| v.trim().parse::<u32>().ok())
                .unwrap_or(10),
            free_trial_feed_per_day: std::env::var("FREE_TRIAL_SMART_FEED_PER_DAY")
                .ok()
                .and_then(|v| v.trim().parse::<u32>().ok())
                .unwrap_or(5),
            internal_service_secret: nonempty("INTERNAL_SERVICE_SECRET"),
            credit_ledger_path: env_or("CREDIT_LEDGER_PATH", "credit-ledger.jsonl"),
        }
    }

    /// True when a complete CDP Secret API key (id + secret) is configured.
    fn cdp_configured(&self) -> bool {
        self.cdp_api_key_id.is_some() && self.cdp_api_key_secret.is_some()
    }

    /// Facilitator for the BASE network on the v2 path:
    /// (url, use_cdp_jwt_auth). FACILITATOR_URL_BASE overrides the URL;
    /// with CDP keys configured the default Base facilitator is Coinbase
    /// CDP; without keys Base falls back to the default (PayAI).
    fn base_facilitator(&self) -> (String, bool) {
        if let Some(u) = &self.facilitator_url_base {
            return (u.clone(), self.cdp_configured());
        }
        if self.cdp_configured() {
            return (CDP_FACILITATOR_URL.to_string(), true);
        }
        (self.facilitator_url.clone(), false)
    }

    /// Resolve an item-19 per-network facilitator selector to
    /// (url, use_cdp_jwt_auth): "cdp" -> Coinbase CDP with per-request
    /// JWT when CDP keys are configured, else the default facilitator
    /// (the same fallback rule as Base); an http(s) URL -> that keyless
    /// facilitator with no auth; anything else (incl. "payai") -> the
    /// default facilitator (PayAI), no auth.
    fn selected_facilitator(&self, selector: Option<&str>) -> (String, bool) {
        match selector.map(str::trim) {
            Some("cdp") => {
                if self.cdp_configured() {
                    (CDP_FACILITATOR_URL.to_string(), true)
                } else {
                    (self.facilitator_url.clone(), false)
                }
            }
            Some(u) if u.starts_with("https://") || u.starts_with("http://") => {
                (u.trim_end_matches('/').to_string(), false)
            }
            _ => (self.facilitator_url.clone(), false),
        }
    }

    /// Facilitator for the SOLANA network on the v2 path (item 19).
    fn solana_facilitator(&self) -> (String, bool) {
        self.selected_facilitator(self.facilitator_solana.as_deref())
    }

    /// Facilitator for the POLYGON network on the v2 path (item 19).
    fn polygon_facilitator(&self) -> (String, bool) {
        self.selected_facilitator(self.facilitator_polygon.as_deref())
    }

    /// Per-network facilitator selection for x402 v2 verify/settle.
    /// Base keeps its CDP routing; Solana and Polygon route via their
    /// item-19 selectors (default: the default facilitator, PayAI).
    /// The v1 X-PAYMENT flow is unaffected — it always uses
    /// `facilitator_url`, exactly as before.
    fn facilitator_for(&self, network: &str) -> (String, bool) {
        match network {
            "base" => self.base_facilitator(),
            "solana" => self.solana_facilitator(),
            "polygon" => self.polygon_facilitator(),
            _ => (self.facilitator_url.clone(), false),
        }
    }
}

/// A settled payment whose read then failed records ONE free
/// compensating re-call for the same endpoint + exact input, valid
/// 24h (in-memory; resets on restart) — Radar402's credit terms.
const CREDIT_TTL: Duration = Duration::from_secs(24 * 3600);
/// Hard cap on stored credits — the map must never grow without bound.
const CREDIT_MAX_ENTRIES: usize = 1_000;
/// Gap 2: global cap on concurrently serving paid calls.
const GLOBAL_MAX_CONCURRENT: usize = 32;
/// Gap 2: free-path rate limit (global fixed window — the app sits
/// behind Caddy/Cloudflare, so per-client IPs are not meaningful here).
const FREE_RATE_LIMIT: u32 = 600;
const FREE_RATE_WINDOW: Duration = Duration::from_secs(60);

/// One issued compensating credit (gap 1). The map key binds it to
/// (endpoint path, sha256 of the canonical validated input); the `id`
/// is the bearer value the buyer presents to redeem it, exactly once.
#[derive(Clone)]
struct CreditEntry {
    id: String,
    issued: Instant,
    expires_unix: u64,
}

struct AppState {
    cfg: Arc<Config>,
    /// Solana fee payer for the v2 SVM `exact` requirements, learned
    /// best-effort from the facilitator's GET /supported at startup
    /// (PayAI publishes it there). `None` until/unless learned — the v2
    /// Solana entry then simply omits `extra.feePayer`.
    solana_fee_payer: Mutex<Option<String>>,
    /// Gap 1 make-good credits, keyed by (endpoint path, input hash).
    credits: Mutex<HashMap<(String, String), CreditEntry>>,
    /// Gap 2 in-flight coalescing: identical concurrent reads share one
    /// upstream fan-out through a shared OnceCell per (endpoint, input).
    inflight: Mutex<HashMap<String, Arc<tokio::sync::OnceCell<Result<Value, String>>>>>,
    /// Gap 2 concurrency caps: one global semaphore plus one per
    /// endpoint (sized by each spec's `max_concurrent`).
    global_sem: Arc<Semaphore>,
    endpoint_sems: HashMap<&'static str, Arc<Semaphore>>,
    /// Gap 2 free-path rate limiter state: (window start, count).
    free_rate: Mutex<(Instant, u32)>,
    /// Free-trial counters, keyed by (client IP, UTC date
    /// "YYYY-MM-DD"). In-process only: counters reset on restart
    /// (documented, accepted for this bounded trial).
    free_trial: Mutex<HashMap<(String, String), u32>>,
    /// Item-15: separate counters for the opt-in smart-money-feed trial.
    free_trial_feed: Mutex<HashMap<(String, String), u32>>,
    /// Smart402 data layer: Helius/RPC/DexScreener access.
    ds: Arc<DataSources>,
    /// Long Tail: CoinGecko market-context client (own TTL cache;
    /// key from COINGECKO_API_KEY when configured).
    cg: Arc<CoinGeckoClient>,
    /// TTL cache shielding upstream quota (see lib.rs CAPACITY notes).
    cache: Arc<TtlCache>,
    /// The curated smart-wallet dataset loaded at startup.
    dataset: Arc<CuratedDataset>,
    /// Item 18 Phase 3: persistent wallet-bound credit-pack ledger.
    pack_ledger: Arc<PackLedger>,
    /// Item 18 Phase 3: outstanding credit-access nonces, keyed by
    /// lowercase wallet address -> (nonce, expiry unix seconds).
    credit_nonces: Mutex<HashMap<String, (String, u64)>>,
}

// ---------------------------------------------------------------------------
// Endpoint specs: one row per paid endpoint drives the 402 builders, the
// OpenAPI document and the index page, so they cannot drift apart.
// ---------------------------------------------------------------------------
struct EndpointSpec {
    path: &'static str,
    summary: &'static str,
    /// Short product description used in 402 accepts / resource blocks.
    blurb: &'static str,
    input_schema: fn() -> Value,
    input_example: fn() -> Value,
    output_example: fn() -> Value,
    /// Gap 2: total serve deadline for this endpoint (seconds). On
    /// expiry the call fails honestly (502 + compensating credit) —
    /// data is never fabricated to meet the deadline; endpoints whose
    /// builders degrade per-entry (wallet-balances) keep returning
    /// their marked `partial: true` answers inside the budget.
    budget_secs: u64,
    /// Gap 2: per-endpoint concurrency cap (semaphore permits).
    max_concurrent: usize,
}

fn wallet_prop(what: &str) -> Value {
    json!({
        "type": "string",
        "description": format!("{}: a Solana wallet address (base58, 32-byte public key).", what)
    })
}

const SMART_FEED: EndpointSpec = EndpointSpec {
    path: "/api/smart-money-feed",
    summary: "Live feed of recent significant trades by curated profitable Solana wallets.",
    blurb: "Smart402 smart-money feed — the most recent significant swaps by a curated set of proven profitable Solana wallets (data-driven curation, published method), merged newest-first with each wallet's score.",
    budget_secs: 45,
    max_concurrent: 8,
    input_schema: || {
        json!({
            "type": "object",
            "properties": {
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 50,
                    "description": "Max feed entries to return (default 25)."
                },
                "minUsd": {
                    "type": "number",
                    "minimum": 0,
                    "description": "Minimum trade size in USD to include (default 100)."
                }
            }
        })
    },
    input_example: || {
        json!({ "limit": 25, "minUsd": 100 })
    },
    output_example: || {
        json!({
            "demo": false,
            "paidVia": "x402",
            "feed": [
                {
                    "wallet": "9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin",
                    "walletScore": 78.5,
                    "side": "buy",
                    "token": "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263",
                    "symbol": "BONK",
                    "tokenAmount": 12500000.0,
                    "solAmount": 2.41,
                    "usdAmount": 482.10,
                    "timestamp": 1796600000,
                    "signature": "4Nd1mPz…"
                }
            ],
            "returned": 1,
            "walletsTracked": 24,
            "walletsServed": 24,
            "minUsd": 100,
            "solPriceUsd": 200.10,
            "curationSnapshotAt": "2026-12-06T00:00:00Z",
            "method": "Each curated wallet's 15 most recent swaps, priced trades only (SOL or USD-stable leg), filtered at the minUsd floor, merged newest-first."
        })
    },
};

const WALLET_SCORE: EndpointSpec = EndpointSpec {
    path: "/api/wallet-score",
    summary: "PnL + 0-100 score for any Solana wallet from its recent swap history.",
    blurb: "Smart402 wallet score — realized PnL, win rate over closed round-trips and a documented 0-100 score for any Solana wallet, computed live from its most recent swaps with average-cost accounting, plus open positions with known cost basis.",
    budget_secs: 45,
    max_concurrent: 8,
    input_schema: || {
        json!({
            "type": "object",
            "required": ["wallet"],
            "properties": { "wallet": wallet_prop("Wallet to score") }
        })
    },
    input_example: || {
        json!({ "wallet": "9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin" })
    },
    output_example: || {
        json!({
            "demo": false,
            "paidVia": "x402",
            "wallet": "9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin",
            "windowSwaps": 100,
            "pricedTrades": 87,
            "buys": 45,
            "sells": 42,
            "realizedPnlSol": 23.418,
            "realizedPnlUsd": 4688.20,
            "winRate": 0.68,
            "closedRoundTrips": 25,
            "score": 74.3,
            "lastActiveUnix": 1796600000,
            "firstActiveUnix": 1794000000,
            "solPriceUsd": 200.10,
            "topTokensByRealizedPnl": [],
            "openPositions": []
        })
    },
};

const TOKEN_SMART_MONEY: EndpointSpec = EndpointSpec {
    path: "/api/token-smart-money",
    summary: "What curated smart wallets are doing in one token: flows + holders.",
    blurb: "Smart402 token smart-money view — aggregate buys/sells and live holdings of the curated profitable-wallet set for one Solana token, with a per-wallet breakdown.",
    budget_secs: 60,
    max_concurrent: 6,
    input_schema: || {
        json!({
            "type": "object",
            "required": ["token"],
            "properties": { "token": wallet_prop("Token mint") }
        })
    },
    input_example: || {
        json!({ "token": "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263" })
    },
    output_example: || {
        json!({
            "demo": false,
            "paidVia": "x402",
            "token": "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263",
            "symbol": "BONK",
            "priceUsd": 0.00003859,
            "walletsTracked": 24,
            "walletsActive": 3,
            "holdersAmongCurated": 2,
            "aggregate": { "buys": 5, "sells": 1, "buySol": 12.4, "sellSol": 2.0, "netSol": 10.4, "netUsd": 2081.04 },
            "wallets": []
        })
    },
};

const SMART_WALLETS: EndpointSpec = EndpointSpec {
    path: "/api/smart-wallets",
    summary: "The curated smart-wallet leaderboard: addresses, scores, PnL, win rates.",
    blurb: "Smart402 smart-wallet leaderboard — the full curated set of proven profitable Solana wallets with snapshot scores, realized PnL and win rates (the set behind the feed and the token view). Snapshot data; carries the free trial.",
    budget_secs: 10,
    max_concurrent: 16,
    input_schema: || {
        json!({ "type": "object", "properties": {} })
    },
    input_example: || {
        json!({})
    },
    output_example: || {
        json!({
            "demo": false,
            "paidVia": "x402",
            "wallets": [
                {
                    "wallet": "9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin",
                    "score": 78.5,
                    "realizedPnlSol": 61.22,
                    "realizedPnlUsd": 12250.10,
                    "winRate": 0.71,
                    "closedRoundTrips": 31,
                    "swaps": 100,
                    "lastActiveUnix": 1796600000
                }
            ],
            "count": 1,
            "snapshotAt": "2026-12-06T00:00:00Z",
            "windowDays": 30
        })
    },
};

const SMART_MONEY_VERDICT: EndpointSpec = EndpointSpec {
    path: "/api/smart-money-verdict",
    summary: "One-call verdict for a token: smart-money flow + CoinGecko market context.",
    blurb: "Smart402 smart-money verdict — for one Solana token: what the curated profitable wallets are doing (buys, sells, net flow, holders) combined with CoinGecko market context (price, market cap, volume, top-pool liquidity) into a Smart402-computed verdict: ACCUMULATING, DISTRIBUTING, QUIET or ILLIQUID (signal not actionable). Market data by CoinGecko API; the verdict is computed by Smart402.",
    budget_secs: 60,
    max_concurrent: 6,
    input_schema: || {
        json!({
            "type": "object",
            "required": ["token"],
            "properties": { "token": wallet_prop("Token mint") }
        })
    },
    input_example: || {
        json!({ "token": "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263" })
    },
    output_example: || {
        json!({
            "demo": false,
            "paidVia": "x402",
            "token": "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263",
            "symbol": "BONK",
            "smartMoney": {
                "walletsTracked": 24,
                "walletsActive": 3,
                "holdersAmongCurated": 2,
                "aggregate": { "buys": 5, "sells": 1, "buySol": 12.4, "sellSol": 2.0, "netSol": 10.4, "netUsd": 2081.04 },
                "wallets": [],
                "dataSource": "helius-enhanced"
            },
            "market": {
                "mint": "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263",
                "name": "Bonk",
                "symbol": "BONK",
                "logoUrl": "https://assets.coingecko.com/coins/images/28600/large/bonk.jpg",
                "priceUsd": 0.00003859,
                "priceChange24hPct": -3.25,
                "marketCapUsd": 2540000.25,
                "fdvUsd": 2890000.5,
                "volume24hUsd": 950000.75,
                "liquidity": { "topPoolReserveUsd": 812345.5, "topPoolAddress": "POOL1ADDR", "topPoolDex": "raydium" },
                "liquidity_band": { "value": "tradable", "computed_by": "Smart402" },
                "gtScore": 71.23,
                "holders": 812345,
                "market_data_by": "CoinGecko API"
            },
            "verdict": "ACCUMULATING",
            "computed_by": "Smart402",
            "basis": {
                "smartMoney": { "buys": 5, "sells": 1, "buySol": 12.4, "sellSol": 2.0, "netSol": 10.4, "netUsd": 2081.04, "walletsActive": 3, "holdersAmongCurated": 2 },
                "market": { "priceUsd": 0.00003859, "priceChange24hPct": -3.25, "marketCapUsd": 2540000.25, "volume24hUsd": 950000.75, "topPoolReserveUsd": 812345.5, "liquidityBand": "tradable" },
                "thresholds": { "minLiquidReserveUsd": 50000, "minLiquidVolumeUsd": 10000, "minSignalTrades": 3, "netFlowShare": 0.2 }
            },
            "curationSnapshotAt": "2026-12-06T00:00:00Z",
            "method": "Verdict computed by Smart402 from the curated set's live flows/holdings and CoinGecko market context; ILLIQUID overrides any flow signal."
        })
    },
};

const ENDPOINTS: &[&EndpointSpec] = &[
    &SMART_FEED,
    &WALLET_SCORE,
    &TOKEN_SMART_MONEY,
    &SMART_WALLETS,
    &SMART_MONEY_VERDICT,
];

// ---------------------------------------------------------------------------
// x402 payment requirements (built by hand with serde — no x402 crate)
// ---------------------------------------------------------------------------
#[derive(Serialize)]
struct PaymentRequirements {
    scheme: &'static str,
    network: &'static str,
    #[serde(rename = "maxAmountRequired")]
    max_amount_required: String,
    resource: String,
    description: String,
    #[serde(rename = "mimeType")]
    mime_type: &'static str,
    #[serde(rename = "payTo")]
    pay_to: String,
    #[serde(rename = "maxTimeoutSeconds")]
    max_timeout_seconds: u32,
    asset: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    extra: Option<Value>,
    /// Discovery declaration: PayAI's v1 catalog reads
    /// `outputSchema.input` off the accepts entries themselves.
    #[serde(rename = "outputSchema", skip_serializing_if = "Option::is_none")]
    output_schema: Option<Value>,
}

/// PayAI v1 discovery declaration carried on every accepts entry.
/// Both call forms are advertised: POST with a JSON body, and GET with
/// the same fields as query parameters (the routes accept both since
/// the 2026-12-06 GET-support change — see `query_input`).
fn output_schema(spec: &EndpointSpec) -> Value {
    let schema = (spec.input_schema)();
    let body = schema.get("properties").cloned().unwrap_or(json!({}));
    json!({
        "input": {
            "type": "http",
            "method": "POST",
            "bodyType": "json",
            "body": body.clone(),
            "queryParams": body
        },
        "output": { "type": "object" }
    })
}

/// The endpoint's input example rendered as query parameters (every
/// value a string, arrays comma-joined) — the GET form of
/// `input_example`, used in the v2 bazaar declaration.
fn query_params_example(spec: &EndpointSpec) -> Value {
    let example = (spec.input_example)();
    let mut out = serde_json::Map::new();
    if let Some(obj) = example.as_object() {
        for (k, v) in obj {
            let s = match v {
                Value::String(s) => s.clone(),
                Value::Array(items) => items
                    .iter()
                    .map(|i| match i {
                        Value::String(s) => s.clone(),
                        other => other.to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join(","),
                Value::Null => continue,
                other => other.to_string(),
            };
            out.insert(k.clone(), Value::String(s));
        }
    }
    Value::Object(out)
}

fn requirements(cfg: &Config, host: &str, spec: &EndpointSpec) -> Vec<PaymentRequirements> {
    let resource = format!("https://{}{}", host, spec.path);
    let mk = |network: &'static str,
              asset: &'static str,
              pay_to: String,
              atomic: &String,
              usd: &String,
              extra: Option<Value>| PaymentRequirements {
        scheme: "exact",
        network,
        max_amount_required: atomic.clone(),
        resource: resource.clone(),
        description: format!("{} ${} USDC per call.", spec.blurb, usd),
        mime_type: "application/json",
        pay_to,
        max_timeout_seconds: 60,
        asset,
        extra,
        output_schema: Some(output_schema(spec)),
    };
    vec![
        mk(
            "base",
            BASE_USDC,
            cfg.pay_to_evm.clone(),
            &cfg.price_base_atomic,
            &cfg.price_base_usd,
            Some(json!({ "name": "USD Coin", "version": "2" })),
        ),
        mk(
            "solana",
            SOLANA_USDC,
            cfg.pay_to_solana.clone(),
            &cfg.price_solana_atomic,
            &cfg.price_solana_usd,
            None,
        ),
        mk(
            "polygon",
            POLYGON_USDC,
            cfg.pay_to_evm.clone(),
            &cfg.price_polygon_atomic,
            &cfg.price_polygon_usd,
            Some(json!({ "name": "USD Coin", "version": "2" })),
        ),
    ]
}

/// CDP Bazaar discovery declaration (v1 body form): a top-level
/// `extensions.bazaar` block. `info` describes the POST contract and
/// shows a realistic sample output; `resource` carries service metadata.
fn bazaar_extension(spec: &EndpointSpec) -> Value {
    json!({
        "bazaar": {
            "info": {
                "input": {
                    "method": "POST",
                    "body": (spec.input_schema)(),
                    "queryParams": (spec.input_schema)()
                },
                "output": {
                    "type": "json",
                    "example": (spec.output_example)()
                }
            },
            "resource": {
                "serviceName": "Smart402",
                "tags": ["smart-money", "solana", "wallet-pnl", "onchain-data", "trading-signals"]
            }
        }
    })
}

fn payment_required_body(cfg: &Config, host: &str, spec: &EndpointSpec) -> Value {
    json!({
        "x402Version": 1,
        "error": "X-PAYMENT header is required",
        "accepts": requirements(cfg, host, spec),
        "extensions": bazaar_extension(spec),
    })
}

// ---------------------------------------------------------------------------
// x402 v2 wire format (dual-stack alongside v1)
// ---------------------------------------------------------------------------
/// v2 `PaymentRequirements`: CAIP-2 `network`, `amount` (not
/// `maxAmountRequired`), no per-entry resource/description (those live
/// on the top-level `resource` object in v2).
#[derive(Serialize)]
struct PaymentRequirementsV2 {
    scheme: &'static str,
    network: &'static str,
    amount: String,
    asset: &'static str,
    #[serde(rename = "payTo")]
    pay_to: String,
    #[serde(rename = "maxTimeoutSeconds")]
    max_timeout_seconds: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    extra: Option<Value>,
}

/// Map a CAIP-2 network id from a v2 payload back to our internal
/// network name (used for facilitator selection).
fn caip2_to_network(caip2: &str) -> Option<&'static str> {
    match caip2 {
        CAIP2_BASE => Some("base"),
        CAIP2_POLYGON => Some("polygon"),
        CAIP2_SOLANA => Some("solana"),
        _ => None,
    }
}

fn solana_v2_extra(fee_payer: Option<&str>) -> Option<Value> {
    fee_payer.map(|fp| json!({ "feePayer": fp }))
}

fn requirements_v2(cfg: &Config, fee_payer: Option<&str>) -> Vec<PaymentRequirementsV2> {
    vec![
        PaymentRequirementsV2 {
            scheme: "exact",
            network: CAIP2_BASE,
            amount: cfg.price_base_atomic.clone(),
            asset: BASE_USDC,
            pay_to: cfg.pay_to_evm.clone(),
            max_timeout_seconds: 60,
            extra: Some(json!({ "name": "USD Coin", "version": "2" })),
        },
        PaymentRequirementsV2 {
            scheme: "exact",
            network: CAIP2_SOLANA,
            amount: cfg.price_solana_atomic.clone(),
            asset: SOLANA_USDC,
            pay_to: cfg.pay_to_solana.clone(),
            max_timeout_seconds: 60,
            extra: solana_v2_extra(fee_payer),
        },
        PaymentRequirementsV2 {
            scheme: "exact",
            network: CAIP2_POLYGON,
            amount: cfg.price_polygon_atomic.clone(),
            asset: POLYGON_USDC,
            pay_to: cfg.pay_to_evm.clone(),
            max_timeout_seconds: 60,
            extra: Some(json!({ "name": "USD Coin", "version": "2" })),
        },
    ]
}

/// Bazaar discovery extension in x402 v2 form: `info` (with the
/// discriminated `input.type: "http"` shape) plus the JSON Schema that
/// validates it — the shape the CDP Bazaar expects in v2 responses.
fn bazaar_extension_v2(spec: &EndpointSpec) -> Value {
    json!({
        "bazaar": {
            "info": {
                "input": {
                    "type": "http",
                    "method": "POST",
                    "bodyType": "json",
                    "body": (spec.input_example)(),
                    "queryParams": query_params_example(spec)
                },
                "output": {
                    "type": "json",
                    "example": (spec.output_example)()
                }
            },
            "schema": {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "properties": {
                    "input": {
                        "type": "object",
                        "properties": {
                            "type": { "type": "string", "const": "http" },
                            "method": { "type": "string", "enum": ["POST", "PUT", "PATCH"] },
                            "bodyType": { "type": "string", "enum": ["json", "form-data", "text"] },
                            "body": { "type": "object" },
                            "queryParams": {
                                "type": "object",
                                "additionalProperties": { "type": "string" }
                            },
                            "headers": {
                                "type": "object",
                                "additionalProperties": { "type": "string" }
                            }
                        },
                        "required": ["type", "method", "bodyType", "body"],
                        "additionalProperties": false
                    },
                    "output": {
                        "type": "object",
                        "properties": {
                            "type": { "type": "string" },
                            "example": { "type": "object" }
                        },
                        "required": ["type"]
                    }
                },
                "required": ["input"]
            }
        }
    })
}

/// v2 `PaymentRequired` object — carried in the `PAYMENT-REQUIRED`
/// header (the canonical v2 location). The HTTP body stays the v1
/// document so PayAI's v1 flow is untouched.
fn payment_required_body_v2(
    cfg: &Config,
    host: &str,
    spec: &EndpointSpec,
    fee_payer: Option<&str>,
) -> Value {
    json!({
        "x402Version": 2,
        "error": "PAYMENT-SIGNATURE header is required",
        "resource": {
            "url": format!("https://{}{}", host, spec.path),
            "description": format!("{} Pay per call in USDC via x402.", spec.blurb),
            "mimeType": "application/json",
            "serviceName": "Smart402",
            "tags": ["smart-money", "solana", "wallet-pnl", "onchain-data", "trading-signals"]
        },
        "accepts": requirements_v2(cfg, fee_payer),
        "extensions": bazaar_extension_v2(spec),
    })
}

/// Build a 402 response: the v1 JSON body (PayAI v1 clients and
/// catalogs read it) plus the `PAYMENT-REQUIRED` header carrying the v2
/// `PaymentRequired` object (what the CDP validator + Bazaar read).
fn payment_required_response(body: Value, body_v2: Value) -> Response {
    let encoded = base64_encode(body_v2.to_string().as_bytes());
    let mut resp = (StatusCode::PAYMENT_REQUIRED, Json(body)).into_response();
    if let Ok(v) = HeaderValue::from_str(&encoded) {
        resp.headers_mut().insert("PAYMENT-REQUIRED", v);
    }
    resp
}

// ---------------------------------------------------------------------------
// Payment verification (v1: X-PAYMENT via FACILITATOR_URL)
// ---------------------------------------------------------------------------
async fn facilitator_post(cfg: &Config, path: &str, body: &str) -> Option<Value> {
    // v1 facilitator calls carry no auth header — via the shared poster
    // the v2 path also uses.
    let url = format!("{}/{}", cfg.facilitator_url, path);
    curl_post_json(&url, body, None).await
}

async fn check_payment(
    cfg: &Config,
    header: Option<&str>,
    reqs: &[PaymentRequirements],
) -> Option<&'static str> {
    let header = header?;
    if cfg.demo_mode && header == "demo" {
        return Some("demo");
    }
    let decoded = base64_decode(header)?;
    let payload: Value = serde_json::from_slice(&decoded).ok()?;
    let requirements = reqs.first()?;
    let requirements_json = serde_json::to_value(requirements).ok()?;
    let body = serde_json::json!({
        "x402Version": 1,
        "paymentPayload": payload,
        "paymentRequirements": requirements_json,
    })
    .to_string();

    let verify = facilitator_post(cfg, "verify", &body).await?;
    if verify.get("isValid").and_then(Value::as_bool) != Some(true) {
        return None;
    }
    let settle = facilitator_post(cfg, "settle", &body).await?;
    if settle.get("success").and_then(Value::as_bool) != Some(true) {
        return None;
    }
    Some("x402")
}

// ---------------------------------------------------------------------------
// x402 v2 payment path: PAYMENT-SIGNATURE payloads, per-network
// facilitator routing, CDP ES256 JWT auth. The v1 path above is the
// original Radar402 flow, unchanged.
// ---------------------------------------------------------------------------

/// Outcome of a successful v2 payment check. `settlement` is the
/// facilitator's SettleResponse JSON, echoed to the buyer in the
/// `PAYMENT-RESPONSE` header (v2 transport requirement).
struct PaidResult {
    via: &'static str,
    settlement: Option<Value>,
}

/// Attach the `PAYMENT-RESPONSE` header (base64 SettleResponse) to a
/// response served after a v2 settlement. No-op for v1/demo payments.
fn with_settlement(mut resp: Response, settlement: &Option<Value>) -> Response {
    if let Some(s) = settlement {
        let encoded = base64_encode(s.to_string().as_bytes());
        if let Ok(v) = HeaderValue::from_str(&encoded) {
            resp.headers_mut().insert("PAYMENT-RESPONSE", v);
        }
    }
    resp
}

/// Shared JSON POST via curl (the codebase's only HTTP client). Returns
/// the parsed JSON body on an HTTP 2xx, else None. `bearer`, when set,
/// is sent as the Authorization header value verbatim.
async fn curl_post_json(url: &str, body: &str, bearer: Option<&str>) -> Option<Value> {
    let mut args: Vec<String> = vec![
        "-sS".into(),
        "-m".into(),
        "20".into(),
        "-w".into(),
        "\n%{http_code}".into(),
        "-H".into(),
        "Content-Type: application/json".into(),
    ];
    if let Some(b) = bearer {
        args.push("-H".into());
        args.push(format!("Authorization: {}", b));
    }
    args.push("--data-binary".into());
    args.push("@-".into());
    args.push(url.to_string());
    let mut child = tokio::process::Command::new("curl")
        .args(&args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    if let Some(mut stdin) = child.stdin.take() {
        use tokio::io::AsyncWriteExt;
        let _ = stdin.write_all(body.as_bytes()).await;
        let _ = stdin.shutdown().await;
    }
    let out = child.wait_with_output().await.ok()?;
    let text = String::from_utf8_lossy(&out.stdout);
    let (json_part, code_part) = text.rsplit_once('\n')?;
    let code: u32 = code_part.trim().parse().ok()?;
    if !(200..300).contains(&code) {
        return None;
    }
    serde_json::from_str(json_part).ok()
}

/// POST to the facilitator selected for `network` (v2 routing): Base ->
/// CDP with a per-request ES256 JWT when CDP keys are configured, else
/// the default facilitator (PayAI) with no auth — same as v1.
async fn facilitator_post_v2(
    cfg: &Config,
    network: &str,
    path: &str,
    body: &str,
) -> Option<Value> {
    let (base_url, use_cdp) = cfg.facilitator_for(network);
    let url = format!("{}/{}", base_url, path);
    let bearer = if use_cdp {
        Some(format!("Bearer {}", cdp_jwt(cfg, "POST", &base_url, path).await?))
    } else {
        None
    };
    curl_post_json(&url, body, bearer.as_deref()).await
}

async fn check_payment_v2(
    cfg: &Config,
    header: Option<&str>,
    reqs: &[PaymentRequirementsV2],
) -> Option<PaidResult> {
    let header = header?;
    if cfg.demo_mode && header == "demo" {
        return Some(PaidResult {
            via: "demo",
            settlement: None,
        });
    }
    let decoded = base64_decode(header)?;
    let payload: Value = serde_json::from_slice(&decoded).ok()?;
    if payload.get("x402Version").and_then(Value::as_u64) != Some(2) {
        return None;
    }
    let caip = payload
        .get("accepted")
        .and_then(|a| a.get("network"))
        .and_then(Value::as_str)?;
    let network = caip2_to_network(caip)?;
    // The requirements we offered for the network the buyer chose — the
    // facilitator validates the payload against exactly these.
    let req = reqs.iter().find(|r| r.network == caip)?;
    let requirements_json = serde_json::to_value(req).ok()?;
    let body = serde_json::json!({
        "x402Version": 2,
        "paymentPayload": payload,
        "paymentRequirements": requirements_json,
    })
    .to_string();

    let verify = facilitator_post_v2(cfg, network, "verify", &body).await?;
    if verify.get("isValid").and_then(Value::as_bool) != Some(true) {
        return None;
    }
    let settle = facilitator_post_v2(cfg, network, "settle", &body).await?;
    if settle.get("success").and_then(Value::as_bool) != Some(true) {
        return None;
    }
    Some(PaidResult {
        via: "x402",
        settlement: Some(settle),
    })
}

// ---------------------------------------------------------------------------
// Coinbase CDP authentication: per-request ES256 JWT (CDP API reference:
// header {alg: ES256, typ: JWT, kid, nonce}; claims {sub: key id,
// iss: "cdp", aud: ["cdp_service"], nbf, exp: now+120s,
// uris: ["<METHOD> <host><path>"]}). Signing shells out to openssl —
// the same pattern the codebase already uses for curl — so no new
// crates are needed. The EC secret may arrive as a PEM block (possibly
// with literal "\n" escapes from the portal JSON), as base64 of the PEM
// text, or as base64 of the DER key; all three are normalized here.
// ---------------------------------------------------------------------------

/// base64url (RFC 4648 §5) without padding — the JWT/JWS encoding.
fn b64url_encode(data: &[u8]) -> String {
    let std = base64_encode(data);
    std.replace('+', "-").replace('/', "_").trim_end_matches('=').to_string()
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// `n` random bytes as hex (for the JWT nonce). Falls back to a
/// time/pid mix if /dev/urandom is unreadable — the nonce only needs
/// to be unique per token, not secret.
fn random_hex(n: usize) -> String {
    let mut buf = vec![0u8; n];
    let ok = std::fs::File::open("/dev/urandom")
        .and_then(|mut f| {
            use std::io::Read;
            f.read_exact(&mut buf)
        })
        .is_ok();
    if !ok {
        let seed = unix_now() ^ ((std::process::id() as u64) << 32) ^ 0x9E3779B97F4A7C15;
        for (i, b) in buf.iter_mut().enumerate() {
            *b = (seed.wrapping_mul(6364136223846793005).wrapping_add(i as u64) >> 56) as u8;
        }
    }
    buf.iter().map(|b| format!("{:02x}", b)).collect()
}

enum EcKeyMaterial {
    Pem(String),
    Der(Vec<u8>),
    /// Raw Ed25519 key as issued by the CDP portal: base64 of
    /// seed(32 bytes) || public key(32 bytes). JWT alg is EdDSA.
    Ed25519Seed(Vec<u8>),
}

/// Normalize a CDP API key secret into PEM text or DER bytes.
fn ec_key_material(secret: &str) -> Option<EcKeyMaterial> {
    let unescaped = secret.replace("\\n", "\n");
    let trimmed = unescaped.trim();
    if trimmed.contains("-----BEGIN") {
        return Some(EcKeyMaterial::Pem(format!("{}\n", trimmed)));
    }
    // Base64 forms: of the PEM text, or of the DER-encoded key.
    let compact: String = trimmed.chars().filter(|c| !c.is_whitespace()).collect();
    let decoded = base64_decode(&compact)?;
    if let Ok(text) = std::str::from_utf8(&decoded) {
        if text.contains("-----BEGIN") {
            return Some(EcKeyMaterial::Pem(format!("{}\n", text.trim())));
        }
    }
    // A 64-byte blob is the CDP Ed25519 raw key form (seed || pubkey);
    // EC key encodings (SEC1 ~121 B, PKCS8 ~138 B) are never 64 bytes.
    if decoded.len() == 64 {
        return Some(EcKeyMaterial::Ed25519Seed(decoded[..32].to_vec()));
    }
    Some(EcKeyMaterial::Der(decoded))
}

/// JWS alg for the configured CDP key: EdDSA for raw Ed25519 keys,
/// ES256 otherwise.
fn cdp_jwt_alg(secret: &str) -> &'static str {
    match ec_key_material(secret) {
        Some(EcKeyMaterial::Ed25519Seed(_)) => "EdDSA",
        _ => "ES256",
    }
}

/// PKCS8 PEM for an Ed25519 seed: the DER form is the fixed 16-byte
/// prefix 302e020100300506032b657004220420 followed by the 32-byte seed.
fn ed25519_seed_to_pem(seed: &[u8]) -> Option<String> {
    if seed.len() != 32 {
        return None;
    }
    let mut der: Vec<u8> = vec![
        0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22,
        0x04, 0x20,
    ];
    der.extend_from_slice(seed);
    let b64 = base64_encode(&der);
    let mut pem = String::from("-----BEGIN PRIVATE KEY-----\n");
    for chunk in b64.as_bytes().chunks(64) {
        pem.push_str(std::str::from_utf8(chunk).ok()?);
        pem.push('\n');
    }
    pem.push_str("-----END PRIVATE KEY-----\n");
    Some(pem)
}

/// DER ECDSA signature (SEQUENCE of two INTEGERs) -> JWS raw form
/// (r || s, 32 bytes each, big-endian, left-padded).
fn der_to_raw_es256(der: &[u8]) -> Option<Vec<u8>> {
    if der.len() < 2 || der[0] != 0x30 {
        return None;
    }
    let mut idx = 1usize;
    let len_byte = *der.get(idx)?;
    idx += 1;
    if len_byte & 0x80 != 0 {
        let n = (len_byte & 0x7f) as usize;
        if n == 0 || n > 2 {
            return None;
        }
        idx += n;
    }
    fn read_int(der: &[u8], idx: &mut usize) -> Option<Vec<u8>> {
        if *der.get(*idx)? != 0x02 {
            return None;
        }
        *idx += 1;
        let l = *der.get(*idx)? as usize;
        *idx += 1;
        let bytes = der.get(*idx..*idx + l)?;
        *idx += l;
        let mut start = 0;
        while start < bytes.len() && bytes[start] == 0 {
            start += 1;
        }
        let sig = &bytes[start..];
        if sig.len() > 32 {
            return None;
        }
        let mut out = vec![0u8; 32 - sig.len()];
        out.extend_from_slice(sig);
        Some(out)
    }
    let r = read_int(der, &mut idx)?;
    let s = read_int(der, &mut idx)?;
    let mut raw = r;
    raw.extend_from_slice(&s);
    Some(raw)
}

/// JWS raw signature -> DER (used by the JWT test to verify with
/// `openssl dgst -verify`, which expects DER).
#[cfg(test)]
fn raw_to_der_es256(raw: &[u8]) -> Option<Vec<u8>> {
    if raw.len() != 64 {
        return None;
    }
    fn enc_int(b: &[u8]) -> Vec<u8> {
        let mut start = 0;
        while start + 1 < b.len() && b[start] == 0 && b[start + 1] < 0x80 {
            start += 1;
        }
        let mut v = Vec::new();
        if b[start] >= 0x80 {
            v.push(0);
        }
        v.extend_from_slice(&b[start..]);
        let mut out = vec![0x02u8, v.len() as u8];
        out.extend_from_slice(&v);
        out
    }
    let mut body = enc_int(&raw[..32]);
    body.extend_from_slice(&enc_int(&raw[32..]));
    let mut out = vec![0x30u8, body.len() as u8];
    out.extend_from_slice(&body);
    Some(out)
}

/// Sign `signing_input` with the CDP EC secret via openssl; returns the
/// raw (r || s) JWS signature. Key/message/signature pass through temp
/// files (removed afterwards) — the secret is never placed on a command
/// line or in the environment of a child process.
async fn cdp_sign(secret: &str, signing_input: &str) -> Option<Vec<u8>> {
    let material = ec_key_material(secret)?;
    let stem = format!("smart402-cdp-{}-{}", std::process::id(), random_hex(8));
    let dir = std::env::temp_dir();
    let key_pem = dir.join(format!("{}.pem", stem));
    let key_der = dir.join(format!("{}.der", stem));
    let msg_file = dir.join(format!("{}.msg", stem));
    let sig_file = dir.join(format!("{}.sig", stem));
    let cleanup = |paths: &[&std::path::Path]| {
        for p in paths {
            let _ = std::fs::remove_file(p);
        }
    };

    let pem_path: std::path::PathBuf = match &material {
        EcKeyMaterial::Ed25519Seed(seed) => {
            let pem = ed25519_seed_to_pem(seed)?;
            std::fs::write(&key_pem, pem).ok()?;
            std::fs::write(&msg_file, signing_input.as_bytes()).ok()?;
            // Ed25519 signs the raw message (no pre-hash) via pkeyutl
            // -rawin; the output IS the 64-byte JWS signature.
            let ok = tokio::process::Command::new("openssl")
                .args([
                    "pkeyutl",
                    "-sign",
                    "-rawin",
                    "-inkey",
                    key_pem.to_str()?,
                    "-in",
                    msg_file.to_str()?,
                    "-out",
                    sig_file.to_str()?,
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await
                .map(|s| s.success())
                .unwrap_or(false);
            let result = if ok {
                std::fs::read(&sig_file)
                    .ok()
                    .and_then(|sig| if sig.len() == 64 { Some(sig) } else { None })
            } else {
                None
            };
            cleanup(&[&key_pem, &key_der, &msg_file, &sig_file]);
            return result;
        }
        EcKeyMaterial::Pem(pem) => {
            std::fs::write(&key_pem, pem).ok()?;
            key_pem.clone()
        }
        EcKeyMaterial::Der(bytes) => {
            std::fs::write(&key_der, bytes).ok()?;
            let ok = tokio::process::Command::new("openssl")
                .args([
                    "pkey",
                    "-inform",
                    "DER",
                    "-in",
                    key_der.to_str()?,
                    "-out",
                    key_pem.to_str()?,
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await
                .map(|s| s.success())
                .unwrap_or(false);
            if !ok {
                cleanup(&[&key_der]);
                return None;
            }
            key_pem.clone()
        }
    };
    std::fs::write(&msg_file, signing_input.as_bytes()).ok()?;
    let ok = tokio::process::Command::new("openssl")
        .args([
            "dgst",
            "-sha256",
            "-sign",
            pem_path.to_str()?,
            "-out",
            sig_file.to_str()?,
            msg_file.to_str()?,
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .map(|s| s.success())
        .unwrap_or(false);
    let result = if ok {
        std::fs::read(&sig_file).ok().and_then(|der| der_to_raw_es256(&der))
    } else {
        None
    };
    cleanup(&[&key_pem, &key_der, &msg_file, &sig_file]);
    result
}

/// The unsigned `header.payload` of a CDP JWT for one request. Pure —
/// unit-tested directly. `uri` follows the CDP SDK format:
/// `"<METHOD> <host><path>"`.
fn cdp_jwt_signing_input(
    key_id: &str,
    method: &str,
    host: &str,
    path: &str,
    now: u64,
    nonce: &str,
    alg: &str,
) -> String {
    let header = json!({
        "alg": alg,
        "kid": key_id,
        "typ": "JWT",
        "nonce": nonce,
    });
    let claims = json!({
        "sub": key_id,
        "iss": "cdp",
        "aud": ["cdp_service"],
        "nbf": now,
        "exp": now + 120,
        "uris": [format!("{} {}{}", method, host, path)],
    });
    format!(
        "{}.{}",
        b64url_encode(header.to_string().as_bytes()),
        b64url_encode(claims.to_string().as_bytes())
    )
}

/// Build a complete per-request CDP JWT for `POST {base_url}/{path}`.
async fn cdp_jwt(cfg: &Config, method: &str, base_url: &str, path: &str) -> Option<String> {
    let key_id = cfg.cdp_api_key_id.as_ref()?;
    let secret = cfg.cdp_api_key_secret.as_ref()?;
    // Split base_url into host + path prefix for the `uris` claim.
    let no_scheme = base_url
        .strip_prefix("https://")
        .or_else(|| base_url.strip_prefix("http://"))
        .unwrap_or(base_url);
    let (host, prefix) = match no_scheme.find('/') {
        Some(i) => (&no_scheme[..i], &no_scheme[i..]),
        None => (no_scheme, ""),
    };
    let full_path = format!("{}/{}", prefix.trim_end_matches('/'), path);
    let input = cdp_jwt_signing_input(key_id, method, host, &full_path, unix_now(), &random_hex(16), cdp_jwt_alg(secret));
    let sig = cdp_sign(secret, &input).await?;
    Some(format!("{}.{}", input, b64url_encode(&sig)))
}

/// Best-effort: learn the facilitator's Solana fee payer for the v2 SVM
/// requirements from `GET {facilitator}/supported` (the kind with
/// x402Version 2, scheme "exact", network = Solana mainnet CAIP-2 —
/// PayAI publishes `extra.feePayer` there). Silent None on any failure;
/// the v2 Solana entry then omits `extra.feePayer`.
async fn fetch_solana_fee_payer(cfg: &Config) -> Option<String> {
    // Item 19: the fee payer must be the SOLANA v2 facilitator's own —
    // a transaction naming PayAI's fee payer cannot settle via CDP or
    // any other selected facilitator. CDP's /supported requires the
    // per-request JWT (401 unauthenticated); PayAI/keyless facilitators
    // are queried without auth, exactly as before.
    let (facilitator_url, use_cdp) = cfg.solana_facilitator();
    let url = format!("{}/supported", facilitator_url);
    let mut args: Vec<String> = vec!["-sS".into(), "-m".into(), "10".into()];
    if use_cdp {
        let jwt = cdp_jwt(cfg, "GET", &facilitator_url, "supported").await?;
        args.push("-H".into());
        args.push(format!("Authorization: Bearer {}", jwt));
    }
    args.push(url);
    let out = tokio::process::Command::new("curl")
        .args(&args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .output()
        .await
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let doc: Value = serde_json::from_slice(&out.stdout).ok()?;
    let kinds = doc.get("kinds")?.as_array()?;
    for kind in kinds {
        if kind.get("x402Version").and_then(Value::as_u64) == Some(2)
            && kind.get("scheme").and_then(Value::as_str) == Some("exact")
            && kind.get("network").and_then(Value::as_str) == Some(CAIP2_SOLANA)
        {
            if let Some(fp) = kind
                .get("extra")
                .and_then(|e| e.get("feePayer"))
                .and_then(Value::as_str)
            {
                return Some(fp.to_string());
            }
        }
    }
    // Fallback: some facilitators publish their Solana signer only in
    // the top-level `signers` map ("solana:*") instead of per-kind extra.
    if let Some(fp) = doc
        .get("signers")
        .and_then(|s| s.get("solana:*"))
        .and_then(Value::as_array)
        .and_then(|a| a.first())
        .and_then(Value::as_str)
    {
        return Some(fp.to_string());
    }
    None
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------
fn host_of(headers: &HeaderMap, cfg: &Config) -> String {
    headers
        .get("host")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
        .unwrap_or_else(|| format!("localhost:{}", cfg.port))
}

/// The facilitator-published Solana fee payer for v2 SVM requirements
/// (learned at startup; None until then).
async fn fee_payer_of(st: &AppState) -> Option<String> {
    st.solana_fee_payer.lock().await.clone()
}

async fn health(State(st): State<Arc<AppState>>) -> Response {
    if let Some(r) = free_gate(&st).await {
        return r;
    }
    Json(json!({ "status": "ok", "service": "Smart402", "demoMode": st.cfg.demo_mode, "curatedWallets": st.dataset.wallets.len(), "curationSnapshotAt": st.dataset.generated_at, "heliusKeyConfigured": st.ds.helius_key.is_some() }))
        .into_response()
}

/// Listing icon (x402scan displays /favicon.ico as the API's icon).
/// Tiny static asset compiled into the binary; free, like /health.
const FAVICON_ICO: &[u8] = include_bytes!("../assets/favicon.ico");

async fn favicon() -> Response {
    (
        [
            ("content-type", "image/x-icon"),
            ("cache-control", "public, max-age=86400"),
        ],
        FAVICON_ICO,
    )
        .into_response()
}

/// The 402 challenge for one endpoint — returned for unpaid POSTs and
/// for GET/HEAD discovery probes alike.
async fn challenge_for(st: &AppState, headers: &HeaderMap, spec: &EndpointSpec) -> Response {
    let host = host_of(headers, &st.cfg);
    let fp = fee_payer_of(st).await;
    payment_required_response(
        payment_required_body(&st.cfg, &host, spec),
        payment_required_body_v2(&st.cfg, &host, spec, fp.as_deref()),
    )
}

fn bad_request(msg: String) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({ "error": msg })),
    )
        .into_response()
}

/// Step 2 of the paid-call flow: verify + settle the payment. v1
/// `X-PAYMENT` keeps its exact Radar402 handling; a v2
/// `PAYMENT-SIGNATURE` header (only when X-PAYMENT is absent) goes
/// through the v2 path with per-network facilitator routing. Any
/// failure re-issues the endpoint's 402 challenge.
async fn pay(
    st: &AppState,
    spec: &EndpointSpec,
    headers: &HeaderMap,
) -> Result<(&'static str, Option<Value>), Response> {
    let cfg = &st.cfg;
    let host = host_of(headers, cfg);
    let fp = fee_payer_of(st).await;
    let x_payment = headers.get("x-payment").and_then(|v| v.to_str().ok());
    if x_payment.is_some() {
        let reqs = requirements(cfg, &host, spec);
        match check_payment(cfg, x_payment, &reqs).await {
            Some(v) => Ok((v, None)),
            None => Err(challenge_for(st, headers, spec).await),
        }
    } else if let Some(sig) = headers.get("payment-signature").and_then(|v| v.to_str().ok()) {
        let reqs_v2 = requirements_v2(cfg, fp.as_deref());
        match check_payment_v2(cfg, Some(sig), &reqs_v2).await {
            Some(p) => Ok((p.via, p.settlement)),
            None => Err(challenge_for(st, headers, spec).await),
        }
    } else {
        Err(challenge_for(st, headers, spec).await)
    }
}

// ---------------------------------------------------------------------------
// SHA-256 (compact implementation — the codebase carries no hash crate;
// used only to bind compensating credits / coalescing keys to the exact
// validated request input). Verified against the FIPS test vectors in
// the unit tests below.
// ---------------------------------------------------------------------------
fn sha256_hex(data: &[u8]) -> String {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bitlen = (data.len() as u64).wrapping_mul(8);
    let mut msg = data.to_vec();
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bitlen.to_be_bytes());
    for chunk in msg.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[4 * i],
                chunk[4 * i + 1],
                chunk[4 * i + 2],
                chunk[4 * i + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let (mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh) =
            (h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7]);
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }
    h.iter().map(|x| format!("{:08x}", x)).collect()
}

/// Hash of the canonical (validated, normalized) request input. The
/// validators build the input value deterministically, so the same
/// logical request hashes identically at issue and redemption time
/// regardless of the raw body's key order or whitespace.
fn input_hash(input: &Value) -> String {
    let canonical = serde_json::to_string(input).unwrap_or_default();
    sha256_hex(canonical.as_bytes())
}

// ---------------------------------------------------------------------------
// Gap 1: compensating credits (mirrors Radar402's issue_credit /
// take_credit for degraded premium reports). A credit is bound to
// (endpoint path, input hash), is single-use, and lives 24h.
// ---------------------------------------------------------------------------
async fn issue_credit(st: &AppState, key: (String, String)) -> CreditEntry {
    let entry = CreditEntry {
        id: random_hex(16),
        issued: Instant::now(),
        expires_unix: unix_now() + CREDIT_TTL.as_secs(),
    };
    let mut credits = st.credits.lock().await;
    if credits.len() >= CREDIT_MAX_ENTRIES {
        credits.retain(|_, e| e.issued.elapsed() < CREDIT_TTL);
        while credits.len() >= CREDIT_MAX_ENTRIES {
            let oldest = credits
                .iter()
                .min_by_key(|(_, e)| e.issued)
                .map(|(k, _)| k.clone());
            match oldest {
                Some(k) => {
                    credits.remove(&k);
                }
                None => break,
            }
        }
    }
    credits.insert(key, entry.clone());
    entry
}

/// Consume the credit stored under `key` iff it exists, is unexpired
/// and its id matches the presented one. A mismatched/expired credit is
/// NOT consumed (an expired entry is swept opportunistically).
async fn take_credit(st: &AppState, key: &(String, String), id: &str) -> Option<CreditEntry> {
    let mut credits = st.credits.lock().await;
    let state = credits
        .get(key)
        .map(|e| (e.id == id, e.issued.elapsed() < CREDIT_TTL));
    match state {
        Some((true, true)) => credits.remove(key),
        Some((_, false)) => {
            credits.remove(key);
            None
        }
        _ => None,
    }
}

/// Put back a credit whose redemption serve failed: the buyer paid for
/// an answer they still have not received, so the make-good survives
/// the failed retry (same id, original expiry).
async fn restore_credit(st: &AppState, key: (String, String), entry: CreditEntry) {
    let mut credits = st.credits.lock().await;
    credits.entry(key).or_insert(entry);
}

/// The `compensatingCredit` block surfaced in post-settlement error
/// bodies: the credit id plus exactly how to redeem it.
fn credit_json(entry: &CreditEntry, endpoint: &str, note: &str) -> Value {
    json!({
        "id": entry.id,
        "endpoint": endpoint,
        "validForSeconds": CREDIT_TTL.as_secs(),
        "expiresAtUnix": entry.expires_unix,
        "howToRedeem": "Retry the identical request to the same endpoint with header \"X-COMPENSATING-CREDIT: <id>\" (or a top-level \"compensatingCredit\": \"<id>\" string field in the JSON body) and NO payment header. The credit is bound to this endpoint + the exact request input and is served free exactly once.",
        "note": note,
    })
}

// ---------------------------------------------------------------------------
// Gap 2: fan-out controls — 429 helper, free-path rate gate, and the
// coalescing + deadline serve wrapper.
// ---------------------------------------------------------------------------
fn too_many_requests(what: &str) -> Response {
    let mut resp = (
        StatusCode::TOO_MANY_REQUESTS,
        Json(json!({
            "error": format!("{}; nothing was charged. Retry shortly.", what)
        })),
    )
        .into_response();
    resp.headers_mut()
        .insert("Retry-After", HeaderValue::from_static("2"));
    resp
}

/// Free-path saturation gate (/, /health, /openapi.json, /service.json):
/// None = proceed; Some(429 + Retry-After) = window exhausted.
async fn free_gate(st: &AppState) -> Option<Response> {
    let mut g = st.free_rate.lock().await;
    if g.0.elapsed() >= FREE_RATE_WINDOW {
        *g = (Instant::now(), 0);
    }
    g.1 += 1;
    if g.1 > FREE_RATE_LIMIT {
        let retry_after = FREE_RATE_WINDOW
            .as_secs()
            .saturating_sub(g.0.elapsed().as_secs())
            .max(1);
        let mut resp = (
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({ "error": "Free-path rate limit reached; retry shortly." })),
        )
            .into_response();
        if let Ok(v) = HeaderValue::from_str(&retry_after.to_string()) {
            resp.headers_mut().insert("Retry-After", v);
        }
        return Some(resp);
    }
    None
}

/// UTC calendar date ("YYYY-MM-DD") for a unix timestamp — civil-from-days
/// algorithm (Howard Hinnant), no date crate needed.
fn utc_date_string(unix_secs: u64) -> String {
    let z = (unix_secs / 86_400) as i64 + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    let year = if m <= 2 { y + 1 } else { y };
    format!("{:04}-{:02}-{:02}", year, m, d)
}

fn utc_today_string() -> String {
    utc_date_string(unix_now())
}

/// Client IP for free-trial accounting: CF-Connecting-IP first (set by
/// Cloudflare), else the first X-Forwarded-For hop (set by Caddy), else
/// the socket peer. Falls back to "unknown" (one shared bucket).
fn client_ip(headers: &HeaderMap, peer: Option<SocketAddr>) -> String {
    if let Some(v) = headers
        .get("cf-connecting-ip")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        return v.to_string();
    }
    if let Some(v) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()) {
        if let Some(first) = v.split(',').next().map(|s| s.trim()).filter(|s| !s.is_empty()) {
            return first.to_string();
        }
    }
    peer.map(|p| p.ip().to_string())
        .unwrap_or_else(|| "unknown".to_string())
}

/// Claim one free-trial slot from `map` for (ip, date). Returns the
/// remaining quota AFTER this claim, or None when exhausted / disabled.
/// Entries for other dates are pruned so the map cannot grow unbounded.
fn claim_from_map(
    map: &mut HashMap<(String, String), u32>,
    ip: &str,
    date: &str,
    limit: u32,
) -> Option<u32> {
    if limit == 0 {
        return None;
    }
    map.retain(|(_, d), _| d == date);
    let key = (ip.to_string(), date.to_string());
    let count = map.entry(key).or_insert(0);
    if *count >= limit {
        return None;
    }
    *count += 1;
    Some(limit - *count)
}

async fn try_claim_free_trial(st: &AppState, ip: &str) -> Option<u32> {
    let limit = st.cfg.free_trial_per_day;
    let date = utc_today_string();
    let mut map = st.free_trial.lock().await;
    claim_from_map(&mut map, ip, &date, limit)
}

/// Give back a claimed slot whose serve failed, so a failed free read
/// does not burn the caller's daily quota.
async fn refund_free_trial(st: &AppState, ip: &str) {
    let date = utc_today_string();
    let mut map = st.free_trial.lock().await;
    if let Some(c) = map.get_mut(&(ip.to_string(), date)) {
        *c = c.saturating_sub(1);
    }
}

/// Item-15: explicit free-trial opt-in header. Only a request that
/// deliberately sends `X-Free-Trial: 1` (or `true`) may use an opt-in
/// trial; discovery probes and PayAPI checkers never send it, so they
/// keep seeing the plain 402 / paid paths exactly as before.
fn trial_opted_in(headers: &HeaderMap) -> bool {
    headers
        .get("x-free-trial")
        .and_then(|v| v.to_str().ok())
        .map(|v| {
            let v = v.trim().to_ascii_lowercase();
            v == "1" || v == "true" || v == "yes"
        })
        .unwrap_or(false)
}

async fn try_claim_feed_trial(st: &AppState, ip: &str) -> Option<u32> {
    let limit = st.cfg.free_trial_feed_per_day;
    let date = utc_today_string();
    let mut map = st.free_trial_feed.lock().await;
    claim_from_map(&mut map, ip, &date, limit)
}

async fn refund_feed_trial(st: &AppState, ip: &str) {
    let date = utc_today_string();
    let mut map = st.free_trial_feed.lock().await;
    if let Some(c) = map.get_mut(&(ip.to_string(), date)) {
        *c = c.saturating_sub(1);
    }
}

/// Serve one composed read under gap-2 controls: identical concurrent
/// reads coalesce onto a single upstream fan-out (shared OnceCell), and
/// every caller enforces the endpoint's total deadline. On deadline
/// expiry the call fails honestly — no data is fabricated to meet the
/// budget. (Per-entry degradation inside the budget is the builders'
/// existing behaviour, e.g. wallet-balances' `partial: true`.)
async fn serve_with_controls<Fut>(
    st: &AppState,
    spec: &EndpointSpec,
    key: &(String, String),
    fut: Fut,
) -> Result<Value, String>
where
    Fut: std::future::Future<Output = Result<Value, String>>,
{
    let ckey = format!("{}:{}", key.0, key.1);
    let cell = {
        let mut map = st.inflight.lock().await;
        map.entry(ckey.clone())
            .or_insert_with(|| Arc::new(tokio::sync::OnceCell::new()))
            .clone()
    };
    let budget = Duration::from_secs(spec.budget_secs);
    let outcome = tokio::time::timeout(budget, cell.get_or_init(|| fut)).await;
    // Retire the cell so the next (non-concurrent) request re-reads.
    {
        let mut map = st.inflight.lock().await;
        if map
            .get(&ckey)
            .map(|c| Arc::ptr_eq(c, &cell))
            .unwrap_or(false)
        {
            map.remove(&ckey);
        }
    }
    match outcome {
        Ok(res) => res.clone(),
        Err(_) => Err(format!(
            "Upstream read exceeded this endpoint's {}s total budget and was abandoned; no data was fabricated to meet the deadline.",
            spec.budget_secs
        )),
    }
}

/// Full paid-call pipeline shared by all five endpoints:
/// probe -> parse -> validate -> concurrency gate -> pay (or credit
/// redemption) -> serve (coalesced, deadline-bounded). `validate` turns
/// the parsed body into a ready-to-serve request value (or a 400
/// message); `serve` performs the composed read (Err -> 502, or 400
/// when the message is an "Invalid input:" client error found only
/// after chain state was consulted, e.g. an over-wide logs range ending
/// at latest). Any failure AFTER settlement carries a gap-1
/// compensating credit in the error body.
async fn paid_handler<V, F, Fut>(
    st: &AppState,
    spec: &EndpointSpec,
    headers: &HeaderMap,
    body: &Bytes,
    validate: V,
    serve: F,
) -> Response
where
    V: FnOnce(&Value) -> Result<Value, String>,
    F: FnOnce(Value) -> Fut,
    Fut: std::future::Future<Output = Result<Value, String>>,
{
    paid_handler_with_ip(st, spec, headers, body, None, false, validate, serve).await
}

#[allow(clippy::too_many_arguments)]
async fn paid_handler_with_ip<V, F, Fut>(
    st: &AppState,
    spec: &EndpointSpec,
    headers: &HeaderMap,
    body: &Bytes,
    peer_ip: Option<String>,
    optin_trial_get: bool,
    validate: V,
    serve: F,
) -> Response
where
    V: FnOnce(&Value) -> Result<Value, String>,
    F: FnOnce(Value) -> Fut,
    Fut: std::future::Future<Output = Result<Value, String>>,
{
    let parsed: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    // A compensating credit (gap 1) may be presented via the
    // X-COMPENSATING-CREDIT header or as a top-level "compensatingCredit"
    // string field in the JSON body.
    let presented_credit: Option<String> = headers
        .get("x-compensating-credit")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            parsed
                .get("compensatingCredit")
                .and_then(Value::as_str)
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        });
    let has_payment =
        headers.contains_key("x-payment") || headers.contains_key("payment-signature");
    // Item 18 Phase 3: a credit-pack proof is the three X-Credit-*
    // headers together. A present-but-malformed/underfunded proof is
    // NOT an error here: it simply never redeems, and the request
    // falls through to the exact standard payment gate (402 when
    // unpaid) — see step 3 and design SS5.4.
    let pack_proof: Option<(String, String, String)> = (|| {
        let w = headers.get("x-credit-wallet")?.to_str().ok()?.trim().to_string();
        let n = headers.get("x-credit-nonce")?.to_str().ok()?.trim().to_string();
        let g = headers.get("x-credit-signature")?.to_str().ok()?.trim().to_string();
        if w.is_empty() || n.is_empty() || g.is_empty() {
            return None;
        }
        Some((w, n, g))
    })();
    // Item 18 Phase 1: internal service-auth (bundle composition).
    // A correct shared-secret header serves the call with no payment;
    // a wrong/absent one changes nothing at all — the request runs
    // the ordinary pipeline below, byte-identical to before.
    if service_auth_ok(headers, st.cfg.internal_service_secret.as_deref()) {
        eprintln!(
            "[smart402] internal service-auth serve {} (bundle composition)",
            spec.path
        );
        let input = match validate(&parsed) {
            Ok(v) => v,
            Err(msg) => return bad_request(msg),
        };
        let key = (spec.path.to_string(), input_hash(&input));
        let _global_permit = match st.global_sem.clone().try_acquire_owned() {
            Ok(p) => p,
            Err(_) => return too_many_requests("Smart402 is at its global concurrency cap"),
        };
        let _endpoint_permit = match st
            .endpoint_sems
            .get(spec.path)
            .expect("one semaphore per endpoint")
            .clone()
            .try_acquire_owned()
        {
            Ok(p) => p,
            Err(_) => return too_many_requests("This endpoint is at its concurrency cap"),
        };
        return match serve_with_controls(st, spec, &key, serve(input)).await {
            Ok(mut data) => {
                if let Some(obj) = data.as_object_mut() {
                    obj.insert("demo".into(), json!(false));
                    obj.insert("paidVia".into(), json!("internal-service"));
                }
                Json(data).into_response()
            }
            Err(msg) => {
                let status = if msg.starts_with("Invalid input:") {
                    StatusCode::BAD_REQUEST
                } else {
                    StatusCode::BAD_GATEWAY
                };
                (status, Json(json!({ "error": msg, "paidVia": "internal-service" })))
                    .into_response()
            }
        };
    }
    // 0) Discovery probe: no payment headers and no credit -> 402,
    //    EXCEPT (a) the legacy free trial on /api/smart-wallets only
    //    (any unpaid call, unchanged), and (b) the item-15 opt-in
    //    trial on /api/smart-money-feed: GET-originated calls only
    //    (optin_trial_get is set solely by the GET handler) that carry
    //    the explicit `X-Free-Trial` header. Plain unpaid probes never
    //    carry that header, so they still receive the 402 challenge.
    if !has_payment && presented_credit.is_none() && pack_proof.is_none() {
        let legacy_trial = spec.path == SMART_WALLETS.path && st.cfg.free_trial_per_day > 0;
        let optin_trial = optin_trial_get
            && spec.path == SMART_FEED.path
            && st.cfg.free_trial_feed_per_day > 0
            && trial_opted_in(headers);
        if !legacy_trial && !optin_trial {
            return challenge_for(st, headers, spec).await;
        }
        let is_feed_trial = optin_trial && !legacy_trial;
        // Free-trial flow (smart-wallets only): validate first (a 400
        // never consumes quota), then the free-path rate limiter, then
        // the same gap-2 concurrency gates as paid calls, then claim
        // one quota slot, then serve under the same deadline/coalescing
        // controls. Exhausted quota -> the normal 402 challenge.
        let input = match validate(&parsed) {
            Ok(v) => v,
            Err(msg) => return bad_request(msg),
        };
        if let Some(r) = free_gate(st).await {
            return r;
        }
        let _global_permit = match st.global_sem.clone().try_acquire_owned() {
            Ok(p) => p,
            Err(_) => return too_many_requests("Smart402 is at its global concurrency cap"),
        };
        let _endpoint_permit = match st
            .endpoint_sems
            .get(spec.path)
            .expect("one semaphore per endpoint")
            .clone()
            .try_acquire_owned()
        {
            Ok(p) => p,
            Err(_) => return too_many_requests("This endpoint is at its concurrency cap"),
        };
        let ip = peer_ip.clone().unwrap_or_else(|| "unknown".to_string());
        let remaining = match if is_feed_trial {
            try_claim_feed_trial(st, &ip).await
        } else {
            try_claim_free_trial(st, &ip).await
        } {
            Some(r) => r,
            None => return challenge_for(st, headers, spec).await,
        };
        let key = (spec.path.to_string(), input_hash(&input));
        return match serve_with_controls(st, spec, &key, serve(input)).await {
            Ok(mut data) => {
                if let Some(obj) = data.as_object_mut() {
                    obj.insert("demo".into(), json!(false));
                    obj.insert("paidVia".into(), json!("free-trial"));
                    obj.insert("freeTrial".into(), json!(true));
                    obj.insert("freeRemaining".into(), json!(remaining));
                    if is_feed_trial {
                        // Reduced trial: at most 5 feed entries.
                        if let Some(feed) = obj.get_mut("feed").and_then(Value::as_array_mut) {
                            if feed.len() > 5 {
                                feed.truncate(5);
                            }
                            let n = feed.len();
                            obj.insert("returned".into(), json!(n));
                        }
                        obj.insert("trialNote".into(), json!("Free trial: up to 5 feed entries. Paid calls return up to the requested limit."));
                    }
                }
                Json(data).into_response()
            }
            Err(msg) => {
                // No payment was taken, so no compensating credit —
                // and the claimed slot is refunded so the caller can
                // retry within their quota.
                if is_feed_trial {
                    refund_feed_trial(st, &ip).await;
                } else {
                    refund_free_trial(st, &ip).await;
                }
                let status = if msg.starts_with("Invalid input:") {
                    StatusCode::BAD_REQUEST
                } else {
                    StatusCode::BAD_GATEWAY
                };
                (status, Json(json!({ "error": msg, "paidVia": "free-trial", "freeTrial": true })))
                    .into_response()
            }
        };
    }
    // 1) Parse + validate (before payment verification, as before —
    //    a pre-payment 400 never charges and never mints a credit).
    let input = match validate(&parsed) {
        Ok(v) => v,
        Err(msg) => return bad_request(msg),
    };
    // The credit / coalescing key: endpoint + hash of the exact
    // validated input.
    let key = (spec.path.to_string(), input_hash(&input));
    // 2) Concurrency gate (gap 2) BEFORE the payment gate: a saturated
    //    service answers 429 + Retry-After and never charges anyone.
    let _global_permit = match st.global_sem.clone().try_acquire_owned() {
        Ok(p) => p,
        Err(_) => return too_many_requests("Smart402 is at its global concurrency cap"),
    };
    let _endpoint_permit = match st
        .endpoint_sems
        .get(spec.path)
        .expect("one semaphore per endpoint")
        .clone()
        .try_acquire_owned()
    {
        Ok(p) => p,
        Err(_) => return too_many_requests("This endpoint is at its concurrency cap"),
    };
    // 3) Credit redemption when a valid credit is presented for this
    //    exact endpoint + input; otherwise the payment gate. An
    //    unknown / expired / wrong-input credit is not consumed and
    //    simply falls through to the payment gate (402 when unpaid).
    let mut spent_credit: Option<CreditEntry> = None;
    let mut pack_spent: Option<(String, String)> = None; // (wallet, lot ref)
    let (paid_via, settlement) = if let Some((wallet, nonce, sig)) = &pack_proof {
        match try_redeem_pack(st, wallet, nonce, sig).await {
            Some(lot_ref) => {
                pack_spent = Some((wallet.to_lowercase(), lot_ref));
                ("credit-pack", None)
            }
            None => match pay(st, spec, headers).await {
                Ok(p) => p,
                Err(r) => return r,
            },
        }
    } else if let Some(cid) = &presented_credit {
        match take_credit(st, &key, cid).await {
            Some(entry) => {
                spent_credit = Some(entry);
                ("credit", None)
            }
            None => match pay(st, spec, headers).await {
                Ok(p) => p,
                Err(r) => return r,
            },
        }
    } else {
        match pay(st, spec, headers).await {
            Ok(p) => p,
            Err(r) => return r,
        }
    };
    // 4) Serve the composed read (coalesced, deadline-bounded).
    let serve_fut = serve(input);
    match serve_with_controls(st, spec, &key, serve_fut).await {
        Ok(mut data) => {
            if let Some(obj) = data.as_object_mut() {
                obj.insert("demo".into(), json!(paid_via == "demo"));
                obj.insert("paidVia".into(), json!(paid_via));
                if spent_credit.is_some() {
                    obj.insert("creditUsed".into(), json!(true));
                }
                if pack_spent.is_some() {
                    obj.insert("creditPackUsed".into(), json!(true));
                }
            }
            with_settlement(Json(data).into_response(), &settlement)
        }
        Err(msg) => {
            let status = if msg.starts_with("Invalid input:") {
                StatusCode::BAD_REQUEST
            } else {
                StatusCode::BAD_GATEWAY
            };
            // Gap 1 make-good: the payment settled (or a credit was
            // spent) but the buyer received no answer. A credit-spent
            // call keeps its credit (restored, same id, original
            // expiry); a paid call mints a fresh single-use credit
            // bound to this endpoint + exact input, valid 24h.
            let credit_block = if let Some((wallet, lot_ref)) = &pack_spent {
                // Item 18 Phase 3: a pack redemption whose delivery
                // failed is automatically re-credited to the same lot.
                let recredited = st.pack_ledger.recredit(wallet, lot_ref);
                json!({
                    "type": "credit-pack",
                    "recredited": recredited,
                    "note": "This call was paid with a credit-pack credit but could not be served, so the credit was automatically returned to your pack balance."
                })
            } else if let Some(entry) = &spent_credit {
                restore_credit(st, key.clone(), entry.clone()).await;
                credit_json(
                    entry,
                    spec.path,
                    "Your compensating credit was NOT consumed by this failed retry: it remains valid for this exact endpoint + input until it expires.",
                )
            } else {
                let entry = issue_credit(st, key.clone()).await;
                credit_json(
                    &entry,
                    spec.path,
                    "Your payment settled but this read could not be served, so a free compensating re-call was recorded automatically.",
                )
            };
            with_settlement(
                (
                    status,
                    Json(json!({
                        "error": msg,
                        "paidVia": paid_via,
                        "compensatingCredit": credit_block
                    })),
                )
                    .into_response(),
                &settlement,
            )
        }
    }
}

// ---------------------------------------------------------------------------
// Input validation (all of it runs BEFORE payment verification)
// ---------------------------------------------------------------------------
fn str_field(v: &Value, name: &str) -> Result<String, String> {
    v.get(name)
        .and_then(Value::as_str)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            format!(
                "Invalid input: '{}' is required and must be a non-empty string.",
                name
            )
        })
}

fn solana_addr_field(v: &Value, name: &str, what: &str) -> Result<String, String> {
    let s = str_field(v, name)?;
    if !is_solana_address(&s) {
        return Err(format!(
            "Invalid input: '{}' must be a valid Solana {} (base58 address).",
            name, what
        ));
    }
    Ok(s)
}

/// Numeric input that may arrive as a JSON number or (from the GET
/// query form) as a string. Returns None when absent.
fn num_field(v: &Value, name: &str) -> Option<f64> {
    match v.get(name) {
        Some(Value::Number(n)) => n.as_f64(),
        Some(Value::String(s)) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

fn validate_smart_feed(v: &Value) -> Result<Value, String> {
    let limit = match num_field(v, "limit") {
        Some(n) if n >= 1.0 && n <= 50.0 => n as u64,
        Some(_) => {
            return Err(
                "Invalid input: 'limit' must be an integer between 1 and 50.".to_string(),
            )
        }
        None => 25,
    };
    let min_usd = match num_field(v, "minUsd") {
        Some(n) if n >= 0.0 && n <= 100_000.0 => n,
        Some(_) => {
            return Err(
                "Invalid input: 'minUsd' must be a number between 0 and 100000.".to_string(),
            )
        }
        None => 100.0,
    };
    Ok(json!({ "limit": limit, "minUsd": min_usd }))
}

fn validate_wallet_score(v: &Value) -> Result<Value, String> {
    let wallet = solana_addr_field(v, "wallet", "wallet address")?;
    Ok(json!({ "wallet": wallet }))
}

fn validate_token_smart_money(v: &Value) -> Result<Value, String> {
    let token = solana_addr_field(v, "token", "token mint")?;
    Ok(json!({ "token": token }))
}

fn validate_smart_wallets(_v: &Value) -> Result<Value, String> {
    Ok(json!({}))
}

async fn smart_feed(
    State(st): State<Arc<AppState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    smart_feed_impl(st, peer, headers, body, false).await
}

async fn smart_feed_impl(
    st: Arc<AppState>,
    peer: SocketAddr,
    headers: HeaderMap,
    body: Bytes,
    optin_trial_get: bool,
) -> Response {
    let ds = st.ds.clone();
    let cache = st.cache.clone();
    let dataset = st.dataset.clone();
    let cg = st.cg.clone();
    let ip = client_ip(&headers, Some(peer));
    paid_handler_with_ip(
        &st,
        &SMART_FEED,
        &headers,
        &body,
        Some(ip),
        optin_trial_get,
        validate_smart_feed,
        move |input| async move {
            build_smart_feed(
                &ds,
                &cache,
                &dataset,
                input["limit"].as_u64().unwrap_or(25) as usize,
                input["minUsd"].as_f64().unwrap_or(100.0),
                Some(&cg),
            )
            .await
        },
    )
    .await
}

async fn wallet_score(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let ds = st.ds.clone();
    let cache = st.cache.clone();
    paid_handler(
        &st,
        &WALLET_SCORE,
        &headers,
        &body,
        validate_wallet_score,
        move |input| async move {
            build_wallet_score(&ds, &cache, input["wallet"].as_str().unwrap()).await
        },
    )
    .await
}

async fn token_smart_money(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let ds = st.ds.clone();
    let cache = st.cache.clone();
    let dataset = st.dataset.clone();
    let cg = st.cg.clone();
    paid_handler(
        &st,
        &TOKEN_SMART_MONEY,
        &headers,
        &body,
        validate_token_smart_money,
        move |input| async move {
            build_token_smart_money(
                &ds,
                &cache,
                &dataset,
                input["token"].as_str().unwrap(),
                Some(&cg),
            )
            .await
        },
    )
    .await
}

fn validate_smart_money_verdict(v: &Value) -> Result<Value, String> {
    // Same input shape as token-smart-money: one Solana mint.
    validate_token_smart_money(v)
}

async fn smart_money_verdict(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let ds = st.ds.clone();
    let cache = st.cache.clone();
    let dataset = st.dataset.clone();
    let cg = st.cg.clone();
    paid_handler(
        &st,
        &SMART_MONEY_VERDICT,
        &headers,
        &body,
        validate_smart_money_verdict,
        move |input| async move {
            build_smart_money_verdict(
                &ds,
                &cache,
                &dataset,
                input["token"].as_str().unwrap(),
                &cg,
            )
            .await
        },
    )
    .await
}

async fn smart_wallets(
    State(st): State<Arc<AppState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let ip = client_ip(&headers, Some(peer));
    let dataset = st.dataset.clone();
    paid_handler_with_ip(
        &st,
        &SMART_WALLETS,
        &headers,
        &body,
        Some(ip),
        false,
        validate_smart_wallets,
        move |_input| async move { Ok(build_smart_wallets(&dataset)) },
    )
    .await
}

// ---------------------------------------------------------------------------
// GET-with-query support on the paid paths (2026-12-06, PayAPI fix B).
// PayAPI's funded verification checker pays with GET + query parameters
// and a standard x402 payment header; the routes used to answer GET
// with a bare 402 challenge, so the header was never read and every
// check failed. GET now feeds the SAME `paid_handler` pipeline as
// POST: the query string is converted to the endpoint's JSON input and
// handed to the POST handler unchanged. The one preserved probe
// behaviour: an unpaid GET with NO query string (and no payment/credit
// header) returns the identical 402 challenge as before, so directory
// crawlers that never POST still read the payment requirements. A GET
// with query parameters runs the full pipeline — the smart-wallets free
// trial included, exactly as an unpaid POST with a body does today.
// ---------------------------------------------------------------------------

/// Minimal percent-decoding for query strings (`%XX` and `+` = space).
/// Invalid escapes pass through literally; decoded bytes are read as
/// UTF-8 lossily (addresses/hashes are ASCII in practice).
fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let hex = |b: u8| -> Option<u8> {
        match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            b'A'..=b'F' => Some(b - b'A' + 10),
            _ => None,
        }
    };
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                if let (Some(h), Some(l)) = (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                    out.push(h * 16 + l);
                    i += 3;
                } else {
                    out.push(bytes[i]);
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Parse a raw query string into (name, value) pairs, percent-decoded,
/// preserving order and repeats (array fields need the repeats).
fn parse_query(raw: Option<&str>) -> Vec<(String, String)> {
    let mut pairs = Vec::new();
    if let Some(q) = raw {
        for part in q.split('&') {
            if part.is_empty() {
                continue;
            }
            let (k, v) = match part.split_once('=') {
                Some((k, v)) => (k, v),
                None => (part, ""),
            };
            pairs.push((percent_decode(k), percent_decode(v)));
        }
    }
    pairs
}

/// Convert query pairs into the endpoint input object — the GET twin
/// of the POST JSON body. `limit` and `minUsd` become JSON numbers
/// when they parse (the validators also accept numeric strings, so a
/// non-numeric value still reaches validation and 400s properly);
/// every other field is a plain string, last value wins.
fn query_input(pairs: &[(String, String)]) -> Value {
    let mut obj = serde_json::Map::new();
    for (k, v) in pairs {
        match k.as_str() {
            "limit" => {
                let parsed = v
                    .parse::<u64>()
                    .map(Value::from)
                    .unwrap_or_else(|_| Value::String(v.clone()));
                obj.insert(k.clone(), parsed);
            }
            "minUsd" => {
                let parsed = v
                    .parse::<f64>()
                    .map(Value::from)
                    .unwrap_or_else(|_| Value::String(v.clone()));
                obj.insert(k.clone(), parsed);
            }
            _ => {
                obj.insert(k.clone(), Value::String(v.clone()));
            }
        }
    }
    Value::Object(obj)
}
/// What a GET request should do: run the pipeline with a synthesized
/// JSON body, or — for a bare unpaid probe — return the 402 challenge.
enum GetInput {
    Challenge(Response),
    Body(Bytes),
}

async fn get_input(
    st: &AppState,
    headers: &HeaderMap,
    spec: &EndpointSpec,
    raw: Option<&str>,
) -> GetInput {
    let has_payment =
        headers.contains_key("x-payment") || headers.contains_key("payment-signature");
    let has_credit = headers.contains_key("x-compensating-credit");
    let pairs = parse_query(raw);
    if !has_payment && !has_credit && pairs.is_empty() {
        return GetInput::Challenge(challenge_for(st, headers, spec).await);
    }
    GetInput::Body(Bytes::from(query_input(&pairs).to_string()))
}

async fn smart_feed_get(
    State(st): State<Arc<AppState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    // A trial-opted-in GET with query params must reach the pipeline
    // even though it carries no payment header (get_input would only
    // challenge a bare no-query probe, so this is already the case);
    // the opt-in flag is forwarded so paid_handler can serve the trial.
    match get_input(&st, &headers, &SMART_FEED, raw.as_deref()).await {
        GetInput::Challenge(r) => r,
        GetInput::Body(b) => smart_feed_impl(st, peer, headers, b, true).await,
    }
}

async fn wallet_score_get(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    match get_input(&st, &headers, &WALLET_SCORE, raw.as_deref()).await {
        GetInput::Challenge(r) => r,
        GetInput::Body(b) => wallet_score(State(st), headers, b).await,
    }
}

async fn token_smart_money_get(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    match get_input(&st, &headers, &TOKEN_SMART_MONEY, raw.as_deref()).await {
        GetInput::Challenge(r) => r,
        GetInput::Body(b) => token_smart_money(State(st), headers, b).await,
    }
}

async fn smart_wallets_get(
    State(st): State<Arc<AppState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    match get_input(&st, &headers, &SMART_WALLETS, raw.as_deref()).await {
        GetInput::Challenge(r) => r,
        GetInput::Body(b) => smart_wallets(State(st), ConnectInfo(peer), headers, b).await,
    }
}

async fn smart_money_verdict_get(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    match get_input(&st, &headers, &SMART_MONEY_VERDICT, raw.as_deref()).await {
        GetInput::Challenge(r) => r,
        GetInput::Body(b) => smart_money_verdict(State(st), headers, b).await,
    }
}

// ---------------------------------------------------------------------------
// OpenAPI + index (free discovery documents)
// ---------------------------------------------------------------------------
async fn openapi(State(st): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Some(r) = free_gate(&st).await {
        return r;
    }
    let cfg = &st.cfg;
    let host = host_of(&headers, cfg);
    let mut paths = serde_json::Map::new();
    // Free/infrastructure operations carry `"security": []` so
    // discovery probers (x402scan, 2026-12-07) exclude them from
    // payment-challenge probing instead of flagging their 200s as
    // errors. Paid operations (below) are untouched.
    let free_op = |summary: &str| -> Value {
        json!({
            "summary": summary,
            "security": [],
            "responses": { "200": { "description": "JSON response." } }
        })
    };
    // Gap 10: `/` publicly serves the HTML landing page; the JSON
    // service document lives at /service.json.
    paths.insert(
        "/".to_string(),
        json!({ "get": {
            "summary": "Landing page (HTML, free). The JSON service document is at /service.json.",
            "security": [],
            "responses": { "200": { "description": "HTML landing page." } }
        } }),
    );
    paths.insert(
        "/favicon.ico".to_string(),
        json!({ "get": {
            "summary": "Listing icon (ICO, free).",
            "security": [],
            "responses": { "200": { "description": "ICO image." } }
        } }),
    );
    paths.insert(
        "/service.json".to_string(),
        json!({ "get": free_op("Service document (JSON, free).") }),
    );
    paths.insert(
        "/health".to_string(),
        json!({ "get": free_op("Health check (free).") }),
    );
    paths.insert(
        "/openapi.json".to_string(),
        json!({ "get": free_op("This OpenAPI document (free).") }),
    );
    for spec in ENDPOINTS {
        // GET twin of the paid operation: same payment contract, with
        // the input fields as query parameters (arrays repeat the
        // parameter; `tokens` also accepts a comma-separated value).
        let schema = (spec.input_schema)();
        let required: Vec<&str> = schema
            .get("required")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        let mut params: Vec<Value> = Vec::new();
        if let Some(props) = schema.get("properties").and_then(Value::as_object) {
            for (name, prop) in props {
                let mut p = json!({
                    "name": name,
                    "in": "query",
                    "required": required.contains(&name.as_str()),
                    "schema": prop
                });
                if prop.get("type").and_then(Value::as_str) == Some("array") {
                    p["style"] = json!("form");
                    p["explode"] = json!(true);
                }
                params.push(p);
            }
        }
        let get_op = json!({
            "summary": format!("{} (GET form: input as query parameters.)", spec.summary),
            "parameters": params,
            "responses": {
                "200": { "description": "JSON result." },
                "400": { "description": "Invalid input (bad wallet/token address or out-of-range parameter). A 400 raised AFTER settlement carries a compensatingCredit (see 502)." },
                "402": { "description": "Payment required — x402 payment requirements in the response body and in the PAYMENT-REQUIRED header." },
                "429": { "description": "Concurrency cap reached; nothing was charged. Retry after the Retry-After delay." },
                "502": { "description": "All upstream data sources failed (or the endpoint's total time budget expired); nothing was fabricated. If the payment had settled, the body carries a single-use compensatingCredit bound to this endpoint + the exact request input, valid 24h." }
            },
            "x-payment-info": {
                "x402Version": 1,
                "accepts": serde_json::to_value(requirements(cfg, &host, spec)).unwrap_or(Value::Null)
            }
        });
        let op = json!({
            "summary": spec.summary,
            "requestBody": {
                "required": true,
                "content": {
                    "application/json": {
                        "schema": (spec.input_schema)(),
                        "example": (spec.input_example)()
                    }
                }
            },
            "responses": {
                "200": { "description": "JSON result (composed read)." },
                "400": { "description": "Invalid input (bad wallet/token address or out-of-range parameter). A 400 raised AFTER settlement carries a compensatingCredit (see 502)." },
                "402": { "description": "Payment required — x402 payment requirements in the response body and in the PAYMENT-REQUIRED header." },
                "429": { "description": "Concurrency cap reached; nothing was charged. Retry after the Retry-After delay." },
                "502": { "description": "All upstream data sources failed (or the endpoint's total time budget expired); nothing was fabricated. If the payment had settled, the body carries a single-use compensatingCredit bound to this endpoint + the exact request input, valid 24h — retry the identical request with header X-COMPENSATING-CREDIT: <id> and no payment header to be served free once." }
            },
            "x-payment-info": {
                "x402Version": 1,
                "accepts": serde_json::to_value(requirements(cfg, &host, spec)).unwrap_or(Value::Null)
            }
        });
        paths.insert(spec.path.to_string(), json!({ "post": op, "get": get_op }));
    }
    // Item 18 Phase 3: the Hunter 55 credit-pack route is documented
    // here directly — it is not an ENDPOINTS row (its price and payment
    // flow differ: one Base-only pack purchase, not a per-call price),
    // and ENDPOINTS also drives the runtime concurrency semaphores, so
    // the pack must not be added to it.
    let pack_schema = json!({
        "type": "object",
        "properties": {
            "wallet": {
                "type": "string",
                "description": "Buyer EVM wallet address the credits are bound to. In a real (non-demo) purchase the payer is taken from the verified payment payload; this field is only a fallback and is required in demo mode."
            }
        }
    });
    let pack_responses = json!({
        "200": { "description": "JSON result (pack purchase: credits granted and bound to the buyer wallet)." },
        "400": { "description": "Invalid input." },
        "402": { "description": "Payment required — x402 payment requirements in the response body and in the PAYMENT-REQUIRED header." }
    });
    let pack_post_op = json!({
        "summary": "Hunter 55 credit pack: 55 prepaid Base-network calls on any Smart402 route for $1.00 USDC (wallet-bound, non-transferable, 90-day expiry).",
        "requestBody": {
            "required": false,
            "content": {
                "application/json": {
                    "schema": pack_schema,
                    "example": { "wallet": "0x0000000000000000000000000000000000000000" }
                }
            }
        },
        "responses": pack_responses,
        "x-payment-info": {
            "x402Version": 1,
            "accepts": serde_json::to_value(pack_requirements(cfg, &host)).unwrap_or(Value::Null)
        }
    });
    let pack_get_op = json!({
        "summary": "Hunter 55 credit pack: 55 prepaid Base-network calls on any Smart402 route for $1.00 USDC (wallet-bound, non-transferable, 90-day expiry). (GET form: input as query parameters.)",
        "parameters": [
            { "name": "wallet", "in": "query", "required": false,
              "schema": { "type": "string" },
              "description": "Buyer EVM wallet address the credits are bound to (fallback; in a real purchase the payer is taken from the verified payment payload)." }
        ],
        "responses": pack_responses,
        "x-payment-info": {
            "x402Version": 1,
            "accepts": serde_json::to_value(pack_requirements(cfg, &host)).unwrap_or(Value::Null)
        }
    });
    paths.insert(
        PACK_HUNTER55_PATH.to_string(),
        json!({ "post": pack_post_op, "get": pack_get_op }),
    );
    Json(json!({
        "openapi": "3.0.3",
        "info": {
            "title": "Smart402",
            "version": "1.0.0",
            "description": "Solana smart-money tracking, pay per call in USDC via the x402 protocol — no accounts, no API keys. Follow a curated set of proven profitable Solana wallets (selected from on-chain evidence by a published method): their live trade feed, any wallet's PnL + 0-100 score from its swap history, and what the smart set is buying, selling and holding in any token. Settlement networks: base ($0.02), solana ($0.01), polygon ($0.01) per call. Market context (the `market` object on token-smart-money, smart-money-feed entries and smart-money-verdict) is data by the CoinGecko API, attributed in every response as market_data_by: \"CoinGecko API\"; the liquidity band and the verdict are computed by Smart402 and labelled computed_by: \"Smart402\".",
            "contact": {
                "name": "Smart402",
                "email": CONTACT_EMAIL,
                "url": PUBLIC_URL
            }
        },
        "servers": [{ "url": format!("https://{}", host) }],
        "paths": Value::Object(paths),
    }))
    .into_response()
}

/// The JSON service document — served at /service.json, and at the
/// app's `/` route on the origin (publicly Caddy serves the HTML
/// landing page at `/`; see gap 10 in PARITY-AUDIT.md).
async fn service_doc(State(st): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Some(r) = free_gate(&st).await {
        return r;
    }
    let cfg = &st.cfg;
    let host = host_of(&headers, cfg);
    let mut endpoints = serde_json::Map::new();
    for spec in ENDPOINTS {
        endpoints.insert(
            format!("POST {}", spec.path),
            json!({
                "summary": spec.summary,
                "price": "USDC per call (base $0.02, solana $0.01, polygon $0.01 settlement)",
                "input": (spec.input_example)(),
                "unpaidResponse": "HTTP 402 with x402 payment requirements (accepts: base, solana, polygon)."
            }),
        );
        endpoints.insert(
            format!("GET {}", spec.path),
            json!({
                "summary": format!("GET form of the POST endpoint: {}", spec.summary),
                "price": "USDC per call (base $0.02, solana $0.01, polygon $0.01 settlement)",
                "input": "The POST fields as query parameters.",
                "inputExample": query_params_example(spec),
                "unpaidResponse": "HTTP 402 with x402 payment requirements (accepts: base, solana, polygon)."
            }),
        );
    }
    // Item 18 Phase 3: the Hunter 55 credit-pack route, documented
    // directly for the same reason as in openapi() above (not an
    // ENDPOINTS row; Base-only pack price, not a per-call price).
    endpoints.insert(
        format!("POST {}", PACK_HUNTER55_PATH),
        json!({
            "summary": "Hunter 55 credit pack: 55 prepaid Base-network calls on any Smart402 route for $1.00 USDC (wallet-bound, non-transferable, 90-day expiry). Redeem with a wallet-signed nonce (see GET /api/credit-pack/nonce); balances at POST /api/credit-pack/balance.",
            "price": "USDC per pack (base $1.00 settlement only)",
            "input": { "wallet": "0x0000000000000000000000000000000000000000" },
            "unpaidResponse": "HTTP 402 with x402 payment requirements (accepts: base only)."
        }),
    );
    endpoints.insert(
        format!("GET {}", PACK_HUNTER55_PATH),
        json!({
            "summary": "GET form of the POST endpoint: Hunter 55 credit pack: 55 prepaid Base-network calls on any Smart402 route for $1.00 USDC (wallet-bound, non-transferable, 90-day expiry).",
            "price": "USDC per pack (base $1.00 settlement only)",
            "input": "The POST fields as query parameters.",
            "inputExample": { "wallet": "0x0000000000000000000000000000000000000000" },
            "unpaidResponse": "HTTP 402 with x402 payment requirements (accepts: base only)."
        }),
    );
    endpoints.insert(
        "GET /service.json".to_string(),
        json!("This service document (free)."),
    );
    endpoints.insert(
        "GET /".to_string(),
        json!("Landing page (HTML, free). The JSON service document is at /service.json."),
    );
    endpoints.insert(
        "GET /health".to_string(),
        json!("Health check (free)."),
    );
    endpoints.insert(
        "GET /openapi.json".to_string(),
        json!("OpenAPI 3 document with x-payment-info for every paid operation (free)."),
    );
    let reqs_json = serde_json::to_value(requirements(cfg, &host, &SMART_FEED))
        .unwrap_or(Value::Null);
    Json(json!({
        "service": "Smart402 — Solana smart-money tracker (Rust, axum/tokio)",
        "positioning": "Follow the wallets that actually make money on Solana. Smart402 tracks a curated set of proven profitable wallets (selected from on-chain evidence by a published method, not by follower counts): their live trade feed, any wallet's PnL + 0-100 score, and what the smart set is buying, selling and holding in any token — composed answers in one call, not raw RPC passthrough.",
        "dataSources": ["Helius enhanced transactions (keyed) with public Solana RPC fallback", "DexScreener prices", "CoinGecko API — market context (price, 24h change, market cap/FDV, 24h volume, top-pool liquidity, GT Score, holder count) for token-smart-money, smart-money-feed entries and smart-money-verdict; attributed in responses as market_data_by: \"CoinGecko API\"", "Curated wallet dataset (off-line curation pipeline, snapshot below)"],
        "marketContext": {
            "provider": "CoinGecko API (Solana onchain endpoints keyed by mint address)",
            "fields": "market object: priceUsd, priceChange24hPct, marketCapUsd, fdvUsd, volume24hUsd, liquidity {topPoolReserveUsd, topPoolAddress, topPoolDex}, gtScore, holders, name/symbol/logoUrl",
            "computedBySmart402": "liquidity_band (deep/tradable/thin/dust from CoinGecko reserve + volume) and the smart-money-verdict label (ACCUMULATING/DISTRIBUTING/QUIET/ILLIQUID) are Smart402 computations, labelled computed_by: \"Smart402\" — they are not CoinGecko fields.",
            "degradation": "When CoinGecko is unreachable or has no data for a mint, market is null and the rest of the response is unchanged; the verdict endpoint then returns verdict: null with a note instead of fabricating a label.",
            "cache": "In-process TTL cache (COINGECKO_CACHE_TTL_SECS, default 90s, clamped 60-120s); failures are negative-cached 30s."
        },
        "curation": {
            "wallets": st.dataset.wallets.len(),
            "snapshotAt": st.dataset.generated_at,
            "windowDays": st.dataset.window_days,
            "method": "Average-cost PnL in SOL over the trailing window; wallets must clear minimum closed round-trips, win-rate and net-PnL floors, with anti-wash and diversification filters. Full method is published with the service."
        },
        "prices": [
            { "network": "base",    "amount": format!("${}", cfg.price_base_usd),    "atomic": cfg.price_base_atomic,    "asset": BASE_USDC,    "assetSymbol": "USDC", "payTo": cfg.pay_to_evm },
            { "network": "solana",  "amount": format!("${}", cfg.price_solana_usd),  "atomic": cfg.price_solana_atomic,  "asset": SOLANA_USDC,  "assetSymbol": "USDC", "payTo": cfg.pay_to_solana },
            { "network": "polygon", "amount": format!("${}", cfg.price_polygon_usd), "atomic": cfg.price_polygon_atomic, "asset": POLYGON_USDC, "assetSymbol": "USDC", "payTo": cfg.pay_to_evm },
        ],
        "endpoints": Value::Object(endpoints),
        "limits": {
            "feedLimitMax": 50,
            "walletScoreWindowSwaps": 100,
            "tokenViewWindowSwapsPerWallet": 100
        },
        "acceptsExample": reqs_json,
        "facilitator": cfg.facilitator_url,
        "facilitators": {
            "v1": cfg.facilitator_url,
            "v2": {
                "base": cfg.base_facilitator().0,
                "baseAuth": if cfg.base_facilitator().1 { "cdp-es256-jwt" } else { "none" },
                "solana": cfg.solana_facilitator().0,
                "polygon": cfg.polygon_facilitator().0
            }
        },
        "freeTrial": {
            "endpoint": "/api/smart-wallets (any unpaid call, POST or GET-with-query) plus an opt-in trial on /api/smart-money-feed (GET only, header X-Free-Trial: 1, no payment header; plain unpaid calls still return 402)",
            "perClientIpPerDay": cfg.free_trial_per_day,
            "smartMoneyFeedOptInPerClientIpPerDay": cfg.free_trial_feed_per_day,
            "smartMoneyFeedTrialNote": "Opt-in feed trial serves are truncated to 5 entries and carry freeTrial: true. Requests carrying a payment header always take the paid path.", 
            "clientIp": "CF-Connecting-IP, else first X-Forwarded-For hop, else socket peer",
            "responseMarker": "Free serves carry \"freeTrial\": true and \"freeRemaining\": <calls left today>; once the quota is exhausted the endpoint returns the normal HTTP 402 challenge.",
            "stateNote": "Counters are kept in process and reset when the service restarts."
        },
        "makeGood": "If a payment settles and the serve then fails (HTTP 502, or a post-settlement HTTP 400), the error response carries a single-use compensating credit (compensatingCredit.id) bound to the same endpoint + the exact request input, valid 24h: retry the identical request with header \"X-COMPENSATING-CREDIT: <id>\" (or a top-level \"compensatingCredit\": \"<id>\" body field) and no payment header and it is served free, exactly once. A failed credit retry does not consume the credit.",
        "requestControls": {
            "deadlineSecondsPerEndpoint": {
                "smart-money-feed": SMART_FEED.budget_secs,
                "wallet-score": WALLET_SCORE.budget_secs,
                "token-smart-money": TOKEN_SMART_MONEY.budget_secs,
                "smart-wallets": SMART_WALLETS.budget_secs,
                "smart-money-verdict": SMART_MONEY_VERDICT.budget_secs
            },
            "concurrency": "Global and per-endpoint caps; saturation is answered 429 + Retry-After BEFORE any payment is taken. Identical concurrent requests are coalesced onto one upstream fan-out.",
            "freePathRateLimit": "600 requests/minute across /, /health, /openapi.json and /service.json; 429 + Retry-After when saturated."
        },
        "demoMode": if cfg.demo_mode {
            "DEMO_MODE is ON: header \"X-PAYMENT: demo\" simulates payment (no money moves); the data served is still live."
        } else {
            "DEMO_MODE is OFF: a real facilitator-verified x402 payment is required."
        },
    }))
    .into_response()
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------
#[tokio::main]
async fn main() {
    load_dotenv();
    let cfg = Arc::new(Config::from_env());
    let port = cfg.port;
    let state = Arc::new(AppState {
        cfg: cfg.clone(),
        solana_fee_payer: Mutex::new(None),
        credits: Mutex::new(HashMap::new()),
        inflight: Mutex::new(HashMap::new()),
        global_sem: Arc::new(Semaphore::new(GLOBAL_MAX_CONCURRENT)),
        endpoint_sems: ENDPOINTS
            .iter()
            .map(|s| (s.path, Arc::new(Semaphore::new(s.max_concurrent))))
            .collect(),
        free_rate: Mutex::new((Instant::now(), 0)),
        free_trial: Mutex::new(HashMap::new()),
        free_trial_feed: Mutex::new(HashMap::new()),
        ds: Arc::new(DataSources::from_env()),
        cg: Arc::new(CoinGeckoClient::from_env()),
        cache: Arc::new(TtlCache::new()),
        dataset: Arc::new(load_dataset()),
        pack_ledger: PackLedger::load(&PathBuf::from(env_or(
            "CREDIT_LEDGER_PATH",
            "credit-ledger.jsonl",
        ))),
        credit_nonces: Mutex::new(HashMap::new()),
    });
    // Best-effort, non-blocking: learn the facilitator's Solana fee
    // payer for the v2 SVM requirements (see fetch_solana_fee_payer).
    {
        let st = state.clone();
        tokio::spawn(async move {
            if let Some(fp) = fetch_solana_fee_payer(&st.cfg).await {
                *st.solana_fee_payer.lock().await = Some(fp);
            }
        });
    }
    // Facilitator routing state — the line to check in the journal when
    // wondering why Base v2 payments are (not) hitting CDP.
    let (base_fac_url, base_cdp) = cfg.base_facilitator();
    if base_cdp {
        println!(
            "Smart402 facilitators: v1 -> {} (all networks); v2 base -> CDP {} (per-request ES256 JWT); v2 solana -> {}; v2 polygon -> {}",
            cfg.facilitator_url, base_fac_url, cfg.solana_facilitator().0, cfg.polygon_facilitator().0
        );
    } else {
        println!(
            "Smart402 facilitators: v1 -> {} (all networks); v2 base -> {} (PayAI fallback — CDP NOT configured: CDP_API_KEY_ID/CDP_API_KEY_SECRET unset or empty); v2 solana -> {}; v2 polygon -> {}",
            cfg.facilitator_url, base_fac_url, cfg.solana_facilitator().0, cfg.polygon_facilitator().0
        );
    }
    let cg_auth_summary = state.cg.auth_summary();
    let app = Router::new()
        .route("/health", get(health))
        .route("/", get(service_doc))
        .route("/service.json", get(service_doc))
        .route("/openapi.json", get(openapi))
        .route("/favicon.ico", get(favicon))
        .route(SMART_FEED.path, post(smart_feed).get(smart_feed_get))
        .route(WALLET_SCORE.path, post(wallet_score).get(wallet_score_get))
        .route(TOKEN_SMART_MONEY.path, post(token_smart_money).get(token_smart_money_get))
        .route(SMART_WALLETS.path, post(smart_wallets).get(smart_wallets_get))
        .route(SMART_MONEY_VERDICT.path, post(smart_money_verdict).get(smart_money_verdict_get))
        .route(PACK_HUNTER55_PATH, post(credit_pack_purchase).get(credit_pack_purchase_get))
        .route("/api/credit-pack/nonce", get(credit_pack_nonce))
        .route("/api/credit-pack/balance", post(credit_pack_balance))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port))
        .await
        .expect("bind 127.0.0.1 failed");
    println!(
        "Smart402 listening on http://127.0.0.1:{} (DEMO_MODE={}, facilitator={})",
        port,
        if cfg.demo_mode { "1" } else { "0" },
        cfg.facilitator_url
    );
    println!(
        "Smart402 free trial: /api/smart-wallets {} free calls per client IP per UTC day (0 = disabled; in-process counters reset on restart)",
        cfg.free_trial_per_day
    );
    println!(
        "Smart402 opt-in free trial: GET /api/smart-money-feed (X-Free-Trial: 1) {} free calls per client IP per UTC day (0 = disabled)",
        cfg.free_trial_feed_per_day
    );
    println!(
        "Smart402 CoinGecko market context: {} (market fields degrade to null when CoinGecko is unreachable)",
        cg_auth_summary
    );
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await
    .expect("server error");
}


// ---------------------------------------------------------------------------
// Item 18 (2026-12-07): Phase 1 internal service-auth + Phase 3 credit
// packs (Hunter 55). Everything in this section is additive: the
// existing x402 payment paths above are byte-identical to before.
// ---------------------------------------------------------------------------

/// Constant-time string equality for secret comparison (lengths are
/// compared first; the byte loop never short-circuits).
fn ct_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for i in 0..a.len() {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

/// True iff the request carries the internal service-auth header with
/// exactly the configured shared secret. No configured secret -> the
/// path is disabled and this is always false.
fn service_auth_ok(headers: &HeaderMap, secret: Option<&str>) -> bool {
    let secret = match secret {
        Some(s) if !s.is_empty() => s,
        _ => return false,
    };
    match headers.get("x-internal-service-auth").and_then(|v| v.to_str().ok()) {
        Some(presented) => ct_eq(presented.trim(), secret),
        None => false,
    }
}

// --- EIP-191 wallet signatures (credit-pack redemption + balance) ---

fn keccak256(data: &[u8]) -> [u8; 32] {
    use sha3::Digest;
    let mut h = sha3::Keccak256::new();
    h.update(data);
    let out = h.finalize();
    let mut r = [0u8; 32];
    r.copy_from_slice(&out);
    r
}

fn is_evm_address(s: &str) -> bool {
    s.len() == 42
        && s.starts_with("0x")
        && s[2..].chars().all(|c| c.is_ascii_hexdigit())
}

/// The exact message a wallet signs for credit-pack access (nonce
/// issuance returns it verbatim; the wallet signs it with EIP-191
/// `signMessage`).
fn credit_message(wallet: &str, nonce: &str) -> String {
    format!(
        "Smart402 credit pack access\nwallet: {}\nnonce: {}",
        wallet.to_lowercase(),
        nonce
    )
}

fn eip191_hash(message: &str) -> [u8; 32] {
    let prefixed = format!("\x19Ethereum Signed Message:\n{}{}", message.len(), message);
    keccak256(prefixed.as_bytes())
}

fn hex_decode(s: &str) -> Option<Vec<u8>> {
    let s = s.strip_prefix("0x").unwrap_or(s);
    if s.len() % 2 != 0 {
        return None;
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    let b = s.as_bytes();
    let mut i = 0;
    while i < b.len() {
        let hi = (b[i] as char).to_digit(16)?;
        let lo = (b[i + 1] as char).to_digit(16)?;
        out.push((hi * 16 + lo) as u8);
        i += 2;
    }
    Some(out)
}

/// Recover the signer address of an EIP-191 signature over `message`.
/// Returns the lowercase 0x address, or None for any malformed input.
fn evm_address_from_signature(message: &str, signature_hex: &str) -> Option<String> {
    use k256::ecdsa::{RecoveryId, Signature, VerifyingKey};
    let sig_bytes = hex_decode(signature_hex)?;
    if sig_bytes.len() != 65 {
        return None;
    }
    let v = sig_bytes[64];
    let rec_id = match v {
        27 => 0u8,
        28 => 1u8,
        0 | 1 => v,
        _ => return None,
    };
    let recovery = RecoveryId::try_from(rec_id).ok()?;
    let signature = Signature::from_slice(&sig_bytes[..64]).ok()?;
    let hash = eip191_hash(message);
    let key = VerifyingKey::recover_from_prehash(&hash, &signature, recovery).ok()?;
    let point = key.to_encoded_point(false);
    let bytes = point.as_bytes();
    if bytes.len() != 65 {
        return None;
    }
    let digest = keccak256(&bytes[1..]);
    Some(format!("0x{}", hex_encode(&digest[12..])))
}

fn hex_encode(data: &[u8]) -> String {
    data.iter().map(|b| format!("{:02x}", b)).collect()
}

/// Verify a credit proof signature for `wallet` + `nonce`.
fn credit_signature_valid(wallet: &str, nonce: &str, signature_hex: &str) -> bool {
    if !is_evm_address(wallet) {
        return false;
    }
    match evm_address_from_signature(&credit_message(wallet, nonce), signature_hex) {
        Some(recovered) => ct_eq(&recovered, &wallet.to_lowercase()),
        None => false,
    }
}

// --- Credit-pack ledger (append-only JSONL, fsync, single lock) ---

const PACK_HUNTER55_PATH: &str = "/api/credit-pack/hunter-55";
const PACK_NAME: &str = "hunter-55";
const PACK_CREDITS: u32 = 55;
const PACK_PRICE_ATOMIC: &str = "1000000"; // $1.00 USDC
const PACK_PRICE_USD: &str = "1.00";
const PACK_EXPIRY_SECS: u64 = 90 * 24 * 3600;
const NONCE_TTL_SECS: u64 = 300;

#[derive(Clone)]
struct PackLot {
    remaining: u32,
    expires_unix: u64,
    settlement_ref: String,
}

#[derive(Default)]
struct PackLedgerInner {
    lots: HashMap<String, Vec<PackLot>>,
    issued: HashMap<String, Value>,
}

/// Persistent credit-pack ledger. State lives in memory behind one
/// mutex; every mutation is first appended as one JSON line to the
/// ledger file and fsynced, then applied — so the check, the durable
/// write and the apply are one atomic step under the lock (no
/// double-spend under concurrency), and a restart replays the file to
/// the identical state.
struct PackLedger {
    mu: std::sync::Mutex<PackLedgerInner>,
    path: PathBuf,
}

impl PackLedger {
    fn load(path: &PathBuf) -> Arc<Self> {
        let mut inner = PackLedgerInner::default();
        if let Ok(content) = std::fs::read_to_string(path) {
            for line in content.lines() {
                if let Ok(ev) = serde_json::from_str::<Value>(line) {
                    Self::apply(&mut inner, &ev);
                }
            }
        }
        Arc::new(PackLedger {
            mu: std::sync::Mutex::new(inner),
            path: path.clone(),
        })
    }

    fn apply(inner: &mut PackLedgerInner, ev: &Value) {
        let wallet = match ev.get("wallet").and_then(Value::as_str) {
            Some(w) => w.to_lowercase(),
            None => return,
        };
        match ev.get("type").and_then(Value::as_str) {
            Some("issue") => {
                let reference = ev
                    .get("settlementRef")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                if reference.is_empty() || inner.issued.contains_key(&reference) {
                    return;
                }
                let credits = ev.get("credits").and_then(Value::as_u64).unwrap_or(0) as u32;
                let expires = ev.get("expiresUnix").and_then(Value::as_u64).unwrap_or(0);
                inner.lots.entry(wallet).or_default().push(PackLot {
                    remaining: credits,
                    expires_unix: expires,
                    settlement_ref: reference.clone(),
                });
                inner.issued.insert(reference, ev.clone());
            }
            Some("redeem") => {
                let ts = ev.get("ts").and_then(Value::as_u64).unwrap_or(0);
                if let Some(lots) = inner.lots.get_mut(&wallet) {
                    if let Some(lot) = lots
                        .iter_mut()
                        .filter(|l| l.remaining > 0 && l.expires_unix > ts)
                        .min_by_key(|l| l.expires_unix)
                    {
                        lot.remaining -= 1;
                    }
                }
            }
            Some("recredit") => {
                let lot_ref = ev.get("lotRef").and_then(Value::as_str).unwrap_or("");
                if let Some(lots) = inner.lots.get_mut(&wallet) {
                    if let Some(lot) = lots.iter_mut().find(|l| l.settlement_ref == lot_ref) {
                        lot.remaining += 1;
                    }
                }
            }
            _ => {}
        }
    }

    fn append(&self, ev: &Value) -> bool {
        use std::io::Write;
        let line = format!("{}\n", ev);
        let mut opts = std::fs::OpenOptions::new();
        opts.create(true).append(true);
        match opts.open(&self.path) {
            Ok(mut f) => {
                if f.write_all(line.as_bytes()).is_err() {
                    return false;
                }
                f.sync_all().is_ok()
            }
            Err(_) => false,
        }
    }

    /// Issue a pack. Idempotent on the settlement reference: a replay
    /// returns the original receipt with `already = true` and issues
    /// nothing new.
    fn issue(
        &self,
        wallet: &str,
        credits: u32,
        expires_unix: u64,
        settlement_ref: &str,
        pack: &str,
    ) -> Option<(Value, bool)> {
        let wallet = wallet.to_lowercase();
        let mut inner = self.mu.lock().ok()?;
        if let Some(receipt) = inner.issued.get(settlement_ref) {
            return Some((receipt.clone(), true));
        }
        let ev = json!({
            "type": "issue",
            "wallet": wallet,
            "credits": credits,
            "expiresUnix": expires_unix,
            "settlementRef": settlement_ref,
            "pack": pack,
            "ts": unix_now(),
        });
        if !self.append(&ev) {
            return None;
        }
        Self::apply(&mut inner, &ev);
        Some((ev, false))
    }

    /// Current spendable balance: (total credits, earliest expiry
    /// among live lots).
    fn balance(&self, wallet: &str, now: u64) -> (u32, Option<u64>) {
        let inner = match self.mu.lock() {
            Ok(g) => g,
            Err(_) => return (0, None),
        };
        let mut total = 0u32;
        let mut earliest: Option<u64> = None;
        if let Some(lots) = inner.lots.get(&wallet.to_lowercase()) {
            for lot in lots {
                if lot.remaining > 0 && lot.expires_unix > now {
                    total += lot.remaining;
                    earliest = Some(match earliest {
                        Some(e) => e.min(lot.expires_unix),
                        None => lot.expires_unix,
                    });
                }
            }
        }
        (total, earliest)
    }

    fn lots_json(&self, wallet: &str, now: u64) -> Value {
        let inner = match self.mu.lock() {
            Ok(g) => g,
            Err(_) => return json!([]),
        };
        let mut out = Vec::new();
        if let Some(lots) = inner.lots.get(&wallet.to_lowercase()) {
            for lot in lots {
                if lot.remaining > 0 && lot.expires_unix > now {
                    out.push(json!({
                        "remaining": lot.remaining,
                        "expiresAt": lot.expires_unix,
                        "settlementRef": lot.settlement_ref,
                    }));
                }
            }
        }
        Value::Array(out)
    }

    /// Atomically decrement one credit. Returns the lot's settlement
    /// reference (for a possible later re-credit), or None when the
    /// balance is insufficient or every lot has expired.
    fn redeem(&self, wallet: &str, now: u64) -> Option<String> {
        let wallet = wallet.to_lowercase();
        let mut inner = self.mu.lock().ok()?;
        let lot_ref = {
            let lots = inner.lots.get(&wallet)?;
            lots.iter()
                .filter(|l| l.remaining > 0 && l.expires_unix > now)
                .min_by_key(|l| l.expires_unix)
                .map(|l| l.settlement_ref.clone())?
        };
        let ev = json!({
            "type": "redeem",
            "wallet": wallet,
            "lotRef": lot_ref,
            "ts": now,
        });
        if !self.append(&ev) {
            return None;
        }
        Self::apply(&mut inner, &ev);
        Some(lot_ref)
    }

    /// Return one credit to the lot it was spent from (failed or
    /// degraded delivery make-good).
    fn recredit(&self, wallet: &str, lot_ref: &str) -> bool {
        let wallet = wallet.to_lowercase();
        let mut inner = match self.mu.lock() {
            Ok(g) => g,
            Err(_) => return false,
        };
        let ev = json!({
            "type": "recredit",
            "wallet": wallet,
            "lotRef": lot_ref,
            "ts": unix_now(),
        });
        if !self.append(&ev) {
            return false;
        }
        Self::apply(&mut inner, &ev);
        true
    }
}

/// Full redemption attempt for a presented credit proof: the nonce
/// must be outstanding for the wallet and unexpired, the EIP-191
/// signature must recover the wallet, and the ledger must hold a
/// spendable credit. Any failure returns None and consumes nothing
/// (except a validly-signed nonce, which is single-use) — the caller
/// then falls through to the standard payment gate.
async fn try_redeem_pack(
    st: &AppState,
    wallet: &str,
    nonce: &str,
    signature: &str,
) -> Option<String> {
    if !is_evm_address(wallet) {
        return None;
    }
    let wallet_lc = wallet.to_lowercase();
    let now = unix_now();
    {
        let nonces = st.credit_nonces.lock().await;
        match nonces.get(&wallet_lc) {
            Some((n, exp)) if n == nonce && *exp > now => {}
            _ => return None,
        }
    }
    if !credit_signature_valid(wallet, nonce, signature) {
        return None;
    }
    // Signature proven: the nonce is single-use from here.
    {
        let mut nonces = st.credit_nonces.lock().await;
        nonces.remove(&wallet_lc);
    }
    st.pack_ledger.redeem(&wallet_lc, now)
}

// --- Credit-pack purchase (Hunter 55) ---

fn pack_output_schema() -> Value {
    json!({
        "input": {
            "type": "http",
            "method": "POST",
            "bodyType": "json",
            "body": {
                "wallet": { "type": "string", "description": "Buyer EVM wallet address the credits are bound to. In a real (non-demo) purchase the payer is taken from the verified payment payload; this field is only a fallback and is required in demo mode." }
            },
            "queryParams": {
                "wallet": { "type": "string", "description": "Same as the POST body's wallet field (GET form)." }
            }
        },
        "output": { "type": "object" }
    })
}

fn pack_requirements(cfg: &Config, host: &str) -> Vec<PaymentRequirements> {
    vec![PaymentRequirements {
        scheme: "exact",
        network: "base",
        max_amount_required: PACK_PRICE_ATOMIC.to_string(),
        resource: format!("https://{}{}", host, PACK_HUNTER55_PATH),
        description: format!(
            "Smart402 Hunter 55 credit pack — {} Base-network calls on any Smart402 route for ${} USDC. Wallet-bound, non-transferable, 90-day expiry.",
            PACK_CREDITS, PACK_PRICE_USD
        ),
        mime_type: "application/json",
        pay_to: cfg.pay_to_evm.clone(),
        max_timeout_seconds: 60,
        asset: BASE_USDC,
        extra: Some(json!({ "name": "USD Coin", "version": "2" })),
        output_schema: Some(pack_output_schema()),
    }]
}

fn pack_requirements_v2(cfg: &Config) -> Vec<PaymentRequirementsV2> {
    vec![PaymentRequirementsV2 {
        scheme: "exact",
        network: CAIP2_BASE,
        amount: PACK_PRICE_ATOMIC.to_string(),
        asset: BASE_USDC,
        pay_to: cfg.pay_to_evm.clone(),
        max_timeout_seconds: 60,
        extra: Some(json!({ "name": "USD Coin", "version": "2" })),
    }]
}

fn pack_challenge(st: &AppState, headers: &HeaderMap) -> Response {
    let cfg = &st.cfg;
    let host = host_of(headers, cfg);
    let body = json!({
        "x402Version": 1,
        "error": "X-PAYMENT header is required",
        "accepts": pack_requirements(cfg, &host),
        "extensions": {
            "bazaar": {
                "info": {
                    "input": {
                        "method": "POST",
                        "body": { "type": "object", "properties": { "wallet": { "type": "string" } } },
                        "queryParams": { "type": "object", "properties": { "wallet": { "type": "string" } } }
                    },
                    "output": { "type": "json", "example": { "pack": PACK_NAME, "credits": PACK_CREDITS, "network": "base" } }
                },
                "resource": {
                    "serviceName": "Smart402",
                    "tags": ["smart-money", "solana", "credit-pack", "prepaid"]
                }
            }
        },
    });
    let body_v2 = json!({
        "x402Version": 2,
        "error": "PAYMENT-SIGNATURE header is required",
        "resource": {
            "url": format!("https://{}{}", host, PACK_HUNTER55_PATH),
            "description": "Smart402 Hunter 55 credit pack — prepaid Base-network calls on any Smart402 route. Pay per pack in USDC via x402.",
            "mimeType": "application/json",
            "serviceName": "Smart402",
            "tags": ["smart-money", "solana", "credit-pack", "prepaid"]
        },
        "accepts": pack_requirements_v2(cfg),
        "extensions": {
            "bazaar": {
                "info": {
                    "input": {
                        "type": "http",
                        "method": "POST",
                        "bodyType": "json",
                        "body": { "wallet": "0x0000000000000000000000000000000000000000" },
                        "queryParams": { "wallet": "0x0000000000000000000000000000000000000000" }
                    },
                    "output": { "type": "json", "example": { "pack": PACK_NAME, "credits": PACK_CREDITS, "network": "base" } }
                }
            }
        },
    });
    payment_required_response(body, body_v2)
}

/// v1 payment check for the pack route only: identical verify/settle
/// flow to `check_payment`, but returns the settle response so the
/// caller can derive the idempotency reference. The existing routes'
/// `check_payment` is untouched.
async fn check_payment_pack_v1(
    cfg: &Config,
    header: Option<&str>,
    reqs: &[PaymentRequirements],
) -> Option<Value> {
    let header = header?;
    if cfg.demo_mode && header == "demo" {
        return Some(json!({ "demo": true }));
    }
    let decoded = base64_decode(header)?;
    let payload: Value = serde_json::from_slice(&decoded).ok()?;
    let requirements = reqs.first()?;
    let requirements_json = serde_json::to_value(requirements).ok()?;
    let body = serde_json::json!({
        "x402Version": 1,
        "paymentPayload": payload,
        "paymentRequirements": requirements_json,
    })
    .to_string();
    let verify = facilitator_post(cfg, "verify", &body).await?;
    if verify.get("isValid").and_then(Value::as_bool) != Some(true) {
        return None;
    }
    let settle = facilitator_post(cfg, "settle", &body).await?;
    if settle.get("success").and_then(Value::as_bool) != Some(true) {
        return None;
    }
    Some(settle)
}

fn payer_from_payload(payload: &Value) -> Option<String> {
    let from = payload
        .get("payload")
        .and_then(|p| p.get("authorization"))
        .and_then(|a| a.get("from"))
        .and_then(Value::as_str)?;
    if is_evm_address(from) {
        Some(from.to_lowercase())
    } else {
        None
    }
}

fn settlement_ref_of(settle: &Value, fallback_seed: &str) -> String {
    for key in ["transaction", "txHash", "transactionHash"] {
        if let Some(t) = settle.get(key).and_then(Value::as_str) {
            if !t.is_empty() {
                return t.to_string();
            }
        }
    }
    format!("sha256:{}", sha256_hex(fallback_seed.as_bytes()))
}

async fn credit_pack_purchase(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let cfg = &st.cfg;
    let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let host = host_of(&headers, cfg);
    let x_payment = headers.get("x-payment").and_then(|v| v.to_str().ok());
    let sig_header = headers
        .get("payment-signature")
        .and_then(|v| v.to_str().ok());
    if x_payment.is_none() && sig_header.is_none() {
        return pack_challenge(&st, &headers);
    }
    let body_wallet = parsed
        .get("wallet")
        .and_then(Value::as_str)
        .map(|s| s.trim().to_lowercase())
        .filter(|s| is_evm_address(s));
    let (paid_via, settlement, payer, reference) = if let Some(h) = x_payment {
        if cfg.demo_mode && h == "demo" {
            let wallet = match body_wallet.clone() {
                Some(w) => w,
                None => {
                    return bad_request(
                        "Invalid input: in demo mode the pack purchase body must include the buyer 'wallet' address."
                            .to_string(),
                    )
                }
            };
            let reference = format!("demo:{}", sha256_hex(body.as_ref()));
            ("demo", None, wallet, reference)
        } else {
            let decoded = match base64_decode(h).and_then(|d| serde_json::from_slice::<Value>(&d).ok()) {
                Some(v) => v,
                None => return pack_challenge(&st, &headers),
            };
            // Pack credits are Base-network only: a payment for any
            // other network is not accepted for this pack.
            if decoded.get("network").and_then(Value::as_str) != Some("base") {
                return pack_challenge(&st, &headers);
            }
            let reqs = pack_requirements(cfg, &host);
            let settle = match check_payment_pack_v1(cfg, Some(h), &reqs).await {
                Some(s) => s,
                None => return pack_challenge(&st, &headers),
            };
            let payer = match payer_from_payload(&decoded).or(body_wallet.clone()) {
                Some(p) => p,
                None => return pack_challenge(&st, &headers),
            };
            let reference = settlement_ref_of(&settle, h);
            ("x402", None, payer, reference)
        }
    } else if let Some(h) = sig_header {
        if cfg.demo_mode && h == "demo" {
            let wallet = match body_wallet.clone() {
                Some(w) => w,
                None => {
                    return bad_request(
                        "Invalid input: in demo mode the pack purchase body must include the buyer 'wallet' address."
                            .to_string(),
                    )
                }
            };
            let reference = format!("demo:{}", sha256_hex(body.as_ref()));
            ("demo", None, wallet, reference)
        } else {
            let decoded = match base64_decode(h).and_then(|d| serde_json::from_slice::<Value>(&d).ok()) {
                Some(v) => v,
                None => return pack_challenge(&st, &headers),
            };
            if decoded
                .get("accepted")
                .and_then(|a| a.get("network"))
                .and_then(Value::as_str)
                != Some(CAIP2_BASE)
            {
                return pack_challenge(&st, &headers);
            }
            let reqs_v2 = pack_requirements_v2(cfg);
            let paid = match check_payment_v2(cfg, Some(h), &reqs_v2).await {
                Some(p) => p,
                None => return pack_challenge(&st, &headers),
            };
            let settle = paid.settlement.clone().unwrap_or(json!({}));
            let payer = settle
                .get("payer")
                .and_then(Value::as_str)
                .filter(|s| is_evm_address(s))
                .map(|s| s.to_lowercase())
                .or_else(|| payer_from_payload(&decoded))
                .or(body_wallet.clone());
            let payer = match payer {
                Some(p) => p,
                None => return pack_challenge(&st, &headers),
            };
            let reference = settlement_ref_of(&settle, h);
            (paid.via, paid.settlement, payer, reference)
        }
    } else {
        return pack_challenge(&st, &headers);
    };
    let expires = unix_now() + PACK_EXPIRY_SECS;
    let (receipt, already) = match st
        .pack_ledger
        .issue(&payer, PACK_CREDITS, expires, &reference, PACK_NAME)
    {
        Some(r) => r,
        None => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "error": "Payment settled but the credit ledger could not record the issuance; contact support with your settlement reference.", "settlementRef": reference })),
            )
                .into_response()
        }
    };
    let issued_expires = receipt
        .get("expiresUnix")
        .and_then(Value::as_u64)
        .unwrap_or(expires);
    let (balance, _) = st.pack_ledger.balance(&payer, unix_now());
    let out = json!({
        "pack": PACK_NAME,
        "product": "Smart402",
        "network": "base",
        "wallet": payer,
        "creditsIssued": if already { 0 } else { PACK_CREDITS },
        "packCredits": PACK_CREDITS,
        "balance": balance,
        "expiresAt": issued_expires,
        "settlementRef": reference,
        "alreadyIssued": already,
        "paidVia": paid_via,
        "priceUsd": PACK_PRICE_USD,
        "terms": {
            "networkLocked": "base",
            "transferable": false,
            "expiryDays": 90,
            "redemption": "Present X-Credit-Wallet, X-Credit-Nonce and X-Credit-Signature headers on any Smart402 paid route; one credit pays for one call. Failed deliveries are re-credited automatically.",
            "refunds": "On-chain settlement is final; the remedy for a failed delivery is automatic re-credit, not a refund."
        }
    });
    with_settlement(Json(out).into_response(), &settlement)
}

async fn credit_pack_purchase_get(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    let has_payment =
        headers.contains_key("x-payment") || headers.contains_key("payment-signature");
    let pairs = parse_query(raw.as_deref());
    if !has_payment && pairs.is_empty() {
        return pack_challenge(&st, &headers);
    }
    let body = Bytes::from(query_input(&pairs).to_string());
    credit_pack_purchase(State(st), headers, body).await
}

/// Issue a credit-access nonce for a wallet. The nonce itself is not
/// a credential — every use still requires the wallet's signature —
/// so issuing one is safe unauthenticated; balances are never exposed
/// without a valid signature (see credit_pack_balance).
async fn credit_pack_nonce(
    State(st): State<Arc<AppState>>,
    RawQuery(raw): RawQuery,
) -> Response {
    let pairs = parse_query(raw.as_deref());
    let wallet = pairs
        .iter()
        .find(|(k, _)| k == "wallet")
        .map(|(_, v)| v.trim().to_lowercase());
    let wallet = match wallet {
        Some(w) if is_evm_address(&w) => w,
        _ => {
            return bad_request(
                "Invalid input: query parameter 'wallet' must be an EVM address.".to_string(),
            )
        }
    };
    let nonce = random_hex(16);
    let expires = unix_now() + NONCE_TTL_SECS;
    {
        let mut nonces = st.credit_nonces.lock().await;
        nonces.insert(wallet.clone(), (nonce.clone(), expires));
    }
    Json(json!({
        "wallet": wallet,
        "nonce": nonce,
        "message": credit_message(&wallet, &nonce),
        "expiresAt": expires,
        "howToUse": "Sign 'message' with your wallet (EIP-191 signMessage). For a balance check, POST /api/credit-pack/balance with {wallet, nonce, signature}. To redeem one credit on a paid route, send headers X-Credit-Wallet, X-Credit-Nonce and X-Credit-Signature with the call."
    }))
    .into_response()
}

/// Signature-gated pack balance/status. No valid signature -> 401 and
/// no balance information (no unauthenticated balance oracle).
async fn credit_pack_balance(
    State(st): State<Arc<AppState>>,
    body: Bytes,
) -> Response {
    let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let wallet = parsed
        .get("wallet")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_lowercase();
    let nonce = parsed
        .get("nonce")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let signature = parsed
        .get("signature")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let unauthorized = || {
        (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "A valid wallet signature over a fresh nonce from GET /api/credit-pack/nonce is required." })),
        )
            .into_response()
    };
    if !is_evm_address(&wallet) || nonce.is_empty() || signature.is_empty() {
        return unauthorized();
    }
    let now = unix_now();
    {
        let nonces = st.credit_nonces.lock().await;
        match nonces.get(&wallet) {
            Some((n, exp)) if *n == nonce && *exp > now => {}
            _ => return unauthorized(),
        }
    }
    if !credit_signature_valid(&wallet, &nonce, &signature) {
        return unauthorized();
    }
    {
        let mut nonces = st.credit_nonces.lock().await;
        nonces.remove(&wallet);
    }
    let (balance, earliest) = st.pack_ledger.balance(&wallet, now);
    Json(json!({
        "wallet": wallet,
        "network": "base",
        "balance": balance,
        "earliestExpiry": earliest,
        "lots": st.pack_ledger.lots_json(&wallet, now),
    }))
    .into_response()
}

// ---------------------------------------------------------------------------
// Unit tests: price conversion, the per-network requirement shapes
// (v1 + v2), and the CDP ES256 JWT construction (verified end-to-end
// against openssl with a throwaway P-256 key — same tests as Radar402).
// ---------------------------------------------------------------------------
#[cfg(test)]
mod tests {
    use super::*;

    fn test_cfg() -> Config {
        Config {
            port: 3000,
            pay_to_evm: "0x1111111111111111111111111111111111111111".to_string(),
            pay_to_solana: DEFAULT_SOLANA_PAY_TO.to_string(),
            facilitator_url: "https://facilitator.example".to_string(),
            facilitator_url_base: None,
            facilitator_solana: None,
            facilitator_polygon: None,
            cdp_api_key_id: None,
            cdp_api_key_secret: None,
            demo_mode: true,
            price_base_atomic: price_to_atomic("0.02"),
            price_solana_atomic: price_to_atomic("0.01"),
            price_polygon_atomic: price_to_atomic("0.01"),
            price_base_usd: "0.02".to_string(),
            price_solana_usd: "0.01".to_string(),
            price_polygon_usd: "0.01".to_string(),
            free_trial_per_day: 10,
            free_trial_feed_per_day: 5,
            internal_service_secret: None,
            credit_ledger_path: "credit-ledger-test.jsonl".to_string(),
        }
    }

    #[test]
    fn sha256_matches_fips_vectors() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            sha256_hex(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
        );
    }

    /// Gap 6: the Bazaar discovery spec allows at most 5 tags — both
    /// builders (v1 extensions.bazaar and the v2 resource object) must
    /// stay within the limit for every endpoint (Radar402 asserts the
    /// same on its side).
    #[test]
    fn bazaar_tags_within_five_in_both_builders() {
        let cfg = test_cfg();
        for spec in ENDPOINTS {
            let v1 = bazaar_extension(spec);
            let tags = v1["bazaar"]["resource"]["tags"].as_array().unwrap();
            assert!(
                tags.len() <= 5,
                "v1 bazaar tags for {}: {} > 5",
                spec.path,
                tags.len()
            );
            let v2 = payment_required_body_v2(&cfg, "smart402.test", spec, None);
            let tags2 = v2["resource"]["tags"].as_array().unwrap();
            assert!(
                tags2.len() <= 5,
                "v2 resource tags for {}: {} > 5",
                spec.path,
                tags2.len()
            );
        }
    }

    #[test]
    fn utc_date_string_known_dates() {
        assert_eq!(utc_date_string(0), "1970-01-01");
        assert_eq!(utc_date_string(1_704_067_200), "2024-01-01");
        assert_eq!(utc_date_string(1_704_067_200 + 86_399), "2024-01-01");
        assert_eq!(utc_date_string(1_704_067_200 + 86_400), "2024-01-02");
        // Leap day.
        assert_eq!(utc_date_string(1_709_164_800), "2024-02-29");
    }

    #[test]
    fn client_ip_prefers_cf_then_xff_then_peer() {
        let mut h = HeaderMap::new();
        h.insert("cf-connecting-ip", HeaderValue::from_static("203.0.113.7"));
        h.insert(
            "x-forwarded-for",
            HeaderValue::from_static("198.51.100.1, 10.0.0.1"),
        );
        let peer: SocketAddr = "192.0.2.9:443".parse().unwrap();
        assert_eq!(client_ip(&h, Some(peer)), "203.0.113.7");
        h.remove("cf-connecting-ip");
        assert_eq!(client_ip(&h, Some(peer)), "198.51.100.1");
        h.remove("x-forwarded-for");
        assert_eq!(client_ip(&h, Some(peer)), "192.0.2.9");
        assert_eq!(client_ip(&h, None), "unknown");
    }

    #[test]
    fn free_trial_claim_grants_exhausts_and_isolates_per_ip() {
        let mut map: HashMap<(String, String), u32> = HashMap::new();
        let date = "2026-12-05";
        assert_eq!(claim_from_map(&mut map, "1.1.1.1", date, 2), Some(1));
        assert_eq!(claim_from_map(&mut map, "1.1.1.1", date, 2), Some(0));
        assert_eq!(claim_from_map(&mut map, "1.1.1.1", date, 2), None);
        // Per-IP isolation.
        assert_eq!(claim_from_map(&mut map, "2.2.2.2", date, 2), Some(1));
        // Limit 0 disables.
        assert_eq!(claim_from_map(&mut map, "3.3.3.3", date, 0), None);
        // A new UTC day resets (old-date entries are pruned).
        assert_eq!(claim_from_map(&mut map, "1.1.1.1", "2026-12-06", 2), Some(1));
    }

    #[test]
    fn trial_opt_in_header_parsing() {
        let mut h = HeaderMap::new();
        assert!(!trial_opted_in(&h));
        h.insert("x-free-trial", HeaderValue::from_static("1"));
        assert!(trial_opted_in(&h));
        h.insert("x-free-trial", HeaderValue::from_static("true"));
        assert!(trial_opted_in(&h));
        h.insert("x-free-trial", HeaderValue::from_static("0"));
        assert!(!trial_opted_in(&h));
    }

    #[test]
    fn price_conversion() {
        assert_eq!(price_to_atomic("0.002"), "2000");
        assert_eq!(price_to_atomic("0.008"), "8000");
        assert_eq!(price_to_atomic("1"), "1000000");
        assert_eq!(price_to_atomic("0.000001"), "1");
        assert_eq!(price_to_atomic("0.09"), "90000");
    }

    #[test]
    fn requirements_carry_smart402_prices_per_network() {
        let cfg = test_cfg();
        for spec in ENDPOINTS {
            let reqs = requirements(&cfg, "smart402.test", spec);
            assert_eq!(reqs.len(), 3);
            let nets: Vec<&str> = reqs.iter().map(|r| r.network).collect();
            assert_eq!(nets, vec!["base", "solana", "polygon"]);
            // Base $0.02, Solana $0.01, Polygon $0.01 (portfolio
            // decision 2026-12-06, bottom third of the niche band).
            assert_eq!(reqs[0].max_amount_required, "20000", "{} on base", spec.path);
            assert_eq!(reqs[1].max_amount_required, "10000", "{} on solana", spec.path);
            assert_eq!(reqs[2].max_amount_required, "10000", "{} on polygon", spec.path);
            for r in &reqs {
                assert!(r.resource.ends_with(spec.path));
            }
            assert_eq!(reqs[0].pay_to, "0x1111111111111111111111111111111111111111");
            assert_eq!(reqs[0].asset, BASE_USDC);
            assert_eq!(reqs[1].pay_to, DEFAULT_SOLANA_PAY_TO);
            assert_eq!(reqs[1].asset, SOLANA_USDC);
            assert_eq!(reqs[2].asset, POLYGON_USDC);
        }
        let v2 = requirements_v2(&cfg, Some("FeePayer111"));
        let nets: Vec<&str> = v2.iter().map(|r| r.network).collect();
        assert_eq!(
            nets,
            vec![CAIP2_BASE, CAIP2_SOLANA, CAIP2_POLYGON]
        );
        assert_eq!(v2[0].amount, "20000");
        assert_eq!(v2[1].amount, "10000");
        assert_eq!(v2[2].amount, "10000");
        assert_eq!(
            v2[1].extra.as_ref().unwrap()["feePayer"],
            json!("FeePayer111")
        );
    }

    #[test]
    fn facilitator_selection_item19_second_facilitator() {
        // Selector "cdp" without CDP keys falls back to the default
        // facilitator (same rule as Base).
        let mut cfg = test_cfg();
        cfg.facilitator_solana = Some("cdp".to_string());
        cfg.facilitator_polygon = Some("cdp".to_string());
        assert_eq!(
            cfg.facilitator_for("solana"),
            ("https://facilitator.example".to_string(), false)
        );
        assert_eq!(
            cfg.facilitator_for("polygon"),
            ("https://facilitator.example".to_string(), false)
        );

        // With CDP keys, both networks route to CDP + JWT; Base is
        // unaffected by the Solana/Polygon selectors.
        cfg.cdp_api_key_id = Some("key-id".to_string());
        cfg.cdp_api_key_secret = Some("secret".to_string());
        assert_eq!(
            cfg.facilitator_for("solana"),
            (CDP_FACILITATOR_URL.to_string(), true)
        );
        assert_eq!(
            cfg.facilitator_for("polygon"),
            (CDP_FACILITATOR_URL.to_string(), true)
        );

        // A keyless facilitator URL selector is used verbatim (no auth),
        // trailing slash trimmed; "payai" and unknown values keep the
        // default facilitator.
        cfg.facilitator_solana = Some("https://x402.dexter.cash/".to_string());
        assert_eq!(
            cfg.facilitator_for("solana"),
            ("https://x402.dexter.cash".to_string(), false)
        );
        cfg.facilitator_polygon = Some("payai".to_string());
        assert_eq!(
            cfg.facilitator_for("polygon"),
            ("https://facilitator.example".to_string(), false)
        );
        cfg.facilitator_polygon = Some("bogus".to_string());
        assert_eq!(
            cfg.facilitator_for("polygon"),
            ("https://facilitator.example".to_string(), false)
        );
    }

    #[test]
    fn jwt_signing_input_claims() {
        let input = cdp_jwt_signing_input(
            "my-key-id",
            "POST",
            "api.cdp.coinbase.com",
            "/platform/v2/x402/verify",
            1_700_000_000,
            "nonce123",
            "ES256",
        );
        let mut parts = input.split('.');
        let header: Value =
            serde_json::from_slice(&base64_decode(parts.next().unwrap()).unwrap()).unwrap();
        let claims: Value =
            serde_json::from_slice(&base64_decode(parts.next().unwrap()).unwrap()).unwrap();
        assert_eq!(header["alg"], "ES256");
        assert_eq!(header["typ"], "JWT");
        assert_eq!(header["kid"], "my-key-id");
        assert_eq!(header["nonce"], "nonce123");
        assert_eq!(claims["sub"], "my-key-id");
        assert_eq!(claims["iss"], "cdp");
        assert_eq!(claims["aud"][0], "cdp_service");
        assert_eq!(claims["nbf"], 1_700_000_000u64);
        assert_eq!(claims["exp"], 1_700_000_120u64);
        assert_eq!(
            claims["uris"][0],
            "POST api.cdp.coinbase.com/platform/v2/x402/verify"
        );
    }

    /// End-to-end: generate a throwaway P-256 key with openssl, sign a
    /// CDP JWT with the production code path, and verify the signature
    /// with openssl against the public key. Also covers the escaped-PEM
    /// and base64-PEM secret forms the portal produces.
    #[tokio::test]
    async fn jwt_es256_signs_and_verifies_with_openssl() {
        use std::process::Command;
        let dir = std::env::temp_dir().join(format!("smart402-jwt-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let key_pem = dir.join("key.pem");
        let pub_pem = dir.join("pub.pem");
        let gen = Command::new("openssl")
            .args([
                "genpkey",
                "-algorithm",
                "EC",
                "-pkeyopt",
                "ec_paramgen_curve:P-256",
                "-out",
                key_pem.to_str().unwrap(),
            ])
            .status()
            .unwrap();
        assert!(gen.success());
        let pubout = Command::new("openssl")
            .args([
                "pkey",
                "-in",
                key_pem.to_str().unwrap(),
                "-pubout",
                "-out",
                pub_pem.to_str().unwrap(),
            ])
            .status()
            .unwrap();
        assert!(pubout.success());
        let secret_pem = std::fs::read_to_string(&key_pem).unwrap();

        for (label, secret) in [
            ("pem", secret_pem.clone()),
            ("escaped-pem", secret_pem.replace('\n', "\\n")),
            ("base64-pem", base64_encode(secret_pem.as_bytes())),
        ] {
            let input = cdp_jwt_signing_input(
                "test-key-id",
                "POST",
                "api.cdp.coinbase.com",
                "/platform/v2/x402/settle",
                unix_now(),
                &random_hex(16),
                "ES256",
            );
            let raw = cdp_sign(&secret, &input)
                .await
                .unwrap_or_else(|| panic!("cdp_sign failed for {}", label));
            assert_eq!(raw.len(), 64, "raw ES256 signature must be 64 bytes");
            // Verify with openssl (expects DER).
            let msg = dir.join("msg.bin");
            let sig = dir.join("sig.der");
            std::fs::write(&msg, input.as_bytes()).unwrap();
            std::fs::write(&sig, raw_to_der_es256(&raw).unwrap()).unwrap();
            let out = Command::new("openssl")
                .args([
                    "dgst",
                    "-sha256",
                    "-verify",
                    pub_pem.to_str().unwrap(),
                    "-signature",
                    sig.to_str().unwrap(),
                    msg.to_str().unwrap(),
                ])
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&out.stdout);
            assert!(
                stdout.contains("Verified OK"),
                "openssl verification failed for {}: {} {}",
                label,
                stdout,
                String::from_utf8_lossy(&out.stderr)
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// ---------------------------------------------------------------------------
// Item 18 tests: service-auth, pack ledger, EIP-191 redemption crypto.
// ---------------------------------------------------------------------------
#[cfg(test)]
mod item18_tests {
    use super::*;
    use k256::ecdsa::SigningKey;

    fn hdr_map(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.insert(
                axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                HeaderValue::from_str(v).unwrap(),
            );
        }
        h
    }

    #[test]
    fn service_auth_accepts_exact_secret_only() {
        let secret = Some("test-secret-value");
        assert!(service_auth_ok(
            &hdr_map(&[("x-internal-service-auth", "test-secret-value")]),
            secret
        ));
        assert!(!service_auth_ok(
            &hdr_map(&[("x-internal-service-auth", "test-secret-valu")]),
            secret
        ));
        assert!(!service_auth_ok(
            &hdr_map(&[("x-internal-service-auth", "wrong")]),
            secret
        ));
        assert!(!service_auth_ok(&hdr_map(&[]), secret));
        // No configured secret disables the path entirely.
        assert!(!service_auth_ok(
            &hdr_map(&[("x-internal-service-auth", "test-secret-value")]),
            None
        ));
    }

    fn temp_ledger(tag: &str) -> (Arc<PackLedger>, PathBuf) {
        let path = std::env::temp_dir().join(format!(
            "smart402-pack-test-{}-{}.jsonl",
            std::process::id(),
            tag
        ));
        let _ = std::fs::remove_file(&path);
        (PackLedger::load(&path), path)
    }

    const WALLET: &str = "0xabcdefabcdefabcdefabcdefabcdefabcdefabcd";

    #[test]
    fn pack_issue_and_replay_idempotency() {
        let (ledger, path) = temp_ledger("issue");
        let (r1, already1) = ledger
            .issue(WALLET, 55, unix_now() + 1000, "tx-ref-1", PACK_NAME)
            .unwrap();
        assert!(!already1);
        assert_eq!(r1["credits"], 55);
        let (_r2, already2) = ledger
            .issue(WALLET, 55, unix_now() + 1000, "tx-ref-1", PACK_NAME)
            .unwrap();
        assert!(already2, "replayed settlement must not double-issue");
        let (bal, _) = ledger.balance(WALLET, unix_now());
        assert_eq!(bal, 55);
        // Reload from disk: state must survive a restart identically.
        let ledger2 = PackLedger::load(&path);
        let (bal2, _) = ledger2.balance(WALLET, unix_now());
        assert_eq!(bal2, 55);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn pack_redeem_and_recredit() {
        let (ledger, path) = temp_ledger("redeem");
        ledger
            .issue(WALLET, 2, unix_now() + 1000, "tx-ref-2", PACK_NAME)
            .unwrap();
        let lot = ledger.redeem(WALLET, unix_now()).expect("first redeem");
        assert_eq!(lot, "tx-ref-2");
        assert_eq!(ledger.balance(WALLET, unix_now()).0, 1);
        assert!(ledger.recredit(WALLET, &lot));
        assert_eq!(ledger.balance(WALLET, unix_now()).0, 2);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn pack_redeem_expired_or_empty_is_none() {
        let (ledger, path) = temp_ledger("expired");
        ledger
            .issue(WALLET, 1, unix_now() - 10, "tx-ref-old", PACK_NAME)
            .unwrap();
        assert!(ledger.redeem(WALLET, unix_now()).is_none());
        assert_eq!(ledger.balance(WALLET, unix_now()).0, 0);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn pack_double_spend_race_exactly_one_wins() {
        let (ledger, path) = temp_ledger("race");
        ledger
            .issue(WALLET, 1, unix_now() + 1000, "tx-ref-race", PACK_NAME)
            .unwrap();
        let mut handles = Vec::new();
        for _ in 0..16 {
            let l = ledger.clone();
            handles.push(std::thread::spawn(move || l.redeem(WALLET, unix_now())));
        }
        let mut wins = 0;
        for h in handles {
            if h.join().unwrap().is_some() {
                wins += 1;
            }
        }
        assert_eq!(wins, 1, "exactly one concurrent redeem may succeed");
        assert_eq!(ledger.balance(WALLET, unix_now()).0, 0);
        let _ = std::fs::remove_file(&path);
    }

    fn test_signer() -> (SigningKey, String) {
        // Deterministic throwaway key (never used outside tests).
        let key = SigningKey::from_slice(&[7u8; 32]).unwrap();
        let vk = key.verifying_key();
        let point = vk.to_encoded_point(false);
        let digest = keccak256(&point.as_bytes()[1..]);
        let addr = format!("0x{}", hex_encode(&digest[12..]));
        (key, addr)
    }

    fn sign_message(key: &SigningKey, message: &str) -> String {
        let hash = eip191_hash(message);
        let (sig, rec) = key.sign_prehash_recoverable(&hash).unwrap();
        let mut bytes = sig.to_bytes().to_vec();
        bytes.push(27 + rec.to_byte());
        format!("0x{}", hex_encode(&bytes))
    }

    #[test]
    fn eip191_recovery_roundtrip_and_rejects() {
        let (key, addr) = test_signer();
        let nonce = "0123456789abcdef";
        let sig = sign_message(&key, &credit_message(&addr, nonce));
        assert!(credit_signature_valid(&addr, nonce, &sig));
        // Wrong nonce, wrong wallet, malformed signature all reject.
        assert!(!credit_signature_valid(&addr, "ffffffffffffffff", &sig));
        assert!(!credit_signature_valid(
            "0x1111111111111111111111111111111111111111",
            nonce,
            &sig
        ));
        assert!(!credit_signature_valid(&addr, nonce, "0xzz"));
        assert!(!credit_signature_valid(&addr, nonce, "0x1234"));
        assert!(!credit_signature_valid("not-an-address", nonce, &sig));
    }

    fn pack_test_cfg() -> Config {
        Config {
            port: 3000,
            pay_to_evm: "0x1111111111111111111111111111111111111111".to_string(),
            pay_to_solana: DEFAULT_SOLANA_PAY_TO.to_string(),
            facilitator_url: "https://facilitator.example".to_string(),
            facilitator_url_base: None,
            facilitator_solana: None,
            facilitator_polygon: None,
            cdp_api_key_id: None,
            cdp_api_key_secret: None,
            demo_mode: true,
            price_base_atomic: price_to_atomic("0.02"),
            price_solana_atomic: price_to_atomic("0.01"),
            price_polygon_atomic: price_to_atomic("0.01"),
            price_base_usd: "0.02".to_string(),
            price_solana_usd: "0.01".to_string(),
            price_polygon_usd: "0.01".to_string(),
            free_trial_per_day: 10,
            free_trial_feed_per_day: 5,
            internal_service_secret: None,
            credit_ledger_path: "credit-ledger-test.jsonl".to_string(),
        }
    }

    #[test]
    fn pack_requirements_are_base_only_one_dollar() {
        let cfg = pack_test_cfg();
        let reqs = pack_requirements(&cfg, "smart.example");
        assert_eq!(reqs.len(), 1);
        assert_eq!(reqs[0].network, "base");
        assert_eq!(reqs[0].max_amount_required, "1000000");
        assert_eq!(reqs[0].pay_to, cfg.pay_to_evm);
        let reqs_v2 = pack_requirements_v2(&cfg);
        assert_eq!(reqs_v2.len(), 1);
        assert_eq!(reqs_v2[0].network, CAIP2_BASE);
        assert_eq!(reqs_v2[0].amount, "1000000");
    }
}
