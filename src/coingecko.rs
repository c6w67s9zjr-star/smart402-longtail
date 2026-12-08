//! CoinGecko market-context client (Long Tail feature, 2026-12-08).
//!
//! What it does: for a Solana mint, fetch the token's market data
//! (price, 24h change, market cap / FDV, 24h volume, top-pool
//! liquidity), token info (name / symbol / logo, GT Score, holder
//! count) and batch prices from the CoinGecko API (Solana onchain
//! endpoints keyed by mint address — "All plans" tier, so the
//! feature keeps working on a free Demo key after the hackathon
//! Analyst key expires), and assemble the `market` object that
//! Option A adds to token-smart-money / smart-money-feed responses.
//!
//! Design rules (blueprint R1/R2/R5):
//!   * The fetch layer is a trait (`CgFetch`) so tests inject
//!     fixtures — every unit/integration test is offline.
//!   * Parsing is pure: raw CoinGecko JSON in, typed fields out.
//!   * An in-process TTL cache (default 90s, clamped to the design's
//!     60–120s band) is keyed by (call type, mint); failures are
//!     negative-cached for a shorter window (30s) so a CoinGecko
//!     outage degrades to `market: null` without hammering the API
//!     on every paid call. The cache lock is NEVER held across an
//!     upstream await (check → release → fetch → re-lock → insert).
//!   * Every upstream call is time-boxed (3s — see
//!     FETCH_TIMEOUT_SECS) and every failure path returns None —
//!     enrichment must never delay or break the base response it
//!     decorates.
//!   * The API key comes only from the environment (`COINGECKO_API_KEY`,
//!     loaded from `.env` by main.rs' dotenv loader). It is sent via
//!     curl's stdin header file (`-H @-`), so it never appears in
//!     process argv or logs: as `x-cg-pro-api-key` on the Pro host,
//!     as `x-cg-demo-api-key` on the public host (see
//!     `auth_header_name`). With no key configured, the client uses
//!     the keyless public API host and sends no auth header. It is
//!     never hardcoded, printed, or written to any fixture/report.
//!   * Attribution: every assembled market object carries
//!     `market_data_by: "CoinGecko API"`. The `liquidity_band` is
//!     OUR computation from CoinGecko's reserve/volume figures and
//!     is labelled `computed_by: "Smart402"` wherever it appears —
//!     computed labels are ours, never presented as CoinGecko fields.

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::Mutex;

use crate::round_to;

pub const DEFAULT_API_BASE: &str = "https://pro-api.coingecko.com/api/v3";
/// Keyless / Demo-key host, used when no API key is configured (or
/// when COINGECKO_API_BASE points at it explicitly).
pub const PUBLIC_API_BASE: &str = "https://api.coingecko.com/api/v3";
pub const DEFAULT_TTL_SECS: u64 = 90;
/// Hard cap on cache entries (Opus review L6): once exceeded,
/// expired entries are evicted first, then the oldest, regardless
/// of TTL — cache memory is bounded by construction, not just in
/// practice.
pub const CACHE_MAX_ENTRIES: usize = 4096;
/// Failed lookups are re-tried at most once per this window
/// (blueprint addition, stated here: without it, a CoinGecko outage
/// would cost two upstream calls on EVERY paid request; with it, the
/// cost is bounded to one attempt per mint per 30s while callers
/// still see the honest `market: null` degradation).
pub const NEGATIVE_TTL_SECS: u64 = 30;
/// Upstream timeout per CoinGecko call. Kept short (Opus review
/// L2): enrichment runs inside the paid endpoints' 45–60s serve
/// budgets, and a hung upstream must not be able to tip a call that
/// would otherwise succeed into a budget 502. 3s is ample for these
/// small JSON responses; on timeout the call degrades to
/// `market: null` exactly as before.
const FETCH_TIMEOUT_SECS: u64 = 3;

// ---------------------------------------------------------------------------
// Fetch layer (trait so tests can fake it)
// ---------------------------------------------------------------------------

/// One upstream GET: returns the parsed JSON body on HTTP 2xx, None
/// on any failure (transport, non-2xx, unparseable body). Boxed
/// futures keep the trait object-safe without an async-trait
/// dependency (the codebase keeps its dependency list minimal).
pub type CgFetchFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = Option<Value>> + Send>>;

pub trait CgFetch: Send + Sync {
    fn get_json(&self, url: &str) -> CgFetchFuture;
}

/// Which auth header a base URL takes: CoinGecko's public host
/// (keyless / free Demo keys) expects `x-cg-demo-api-key`; the Pro
/// host — and any other explicit base, e.g. a local mock — takes
/// `x-cg-pro-api-key`. Pure, so the selection is unit-tested.
pub fn auth_header_name(base_url: &str) -> &'static str {
    let host = base_url
        .split("://")
        .nth(1)
        .unwrap_or(base_url)
        .split('/')
        .next()
        .unwrap_or("")
        .split(':')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    if host == "api.coingecko.com" {
        "x-cg-demo-api-key"
    } else {
        "x-cg-pro-api-key"
    }
}

/// The default base when COINGECKO_API_BASE is not set: the Pro
/// host when a key is configured, the keyless public host when it
/// is not. An explicit COINGECKO_API_BASE always wins (handled by
/// the caller passing it as `explicit`).
fn resolve_base_url(explicit: Option<String>, has_key: bool) -> String {
    match explicit {
        Some(b) => b,
        None if has_key => DEFAULT_API_BASE.to_string(),
        None => PUBLIC_API_BASE.to_string(),
    }
}

/// Classify curl's raw stdout (body + "\n" + `%{http_code}`) into a
/// parsed JSON body. Pure, so the production fetch layer's failure
/// handling is unit-tested offline (Opus review L3): non-2xx,
/// malformed JSON, and the empty / `000` output a timeout or
/// transport failure leaves behind all map to None (degrade).
fn classify_curl_output(text: &str) -> Option<Value> {
    let (body_part, code_part) = text.rsplit_once('\n')?;
    let code: u32 = code_part.trim().parse().ok()?;
    if !(200..300).contains(&code) {
        return None;
    }
    serde_json::from_str(body_part).ok()
}

/// Production fetch: system curl, mirroring lib.rs' HTTP approach.
/// The API key (when configured) travels in a header read from
/// stdin (`-H @-`), never in argv.
pub struct CurlFetch {
    api_key: Option<String>,
    header_name: &'static str,
}

impl CgFetch for CurlFetch {
    fn get_json(&self, url: &str) -> CgFetchFuture {
        let url = url.to_string();
        let api_key = self.api_key.clone();
        let header_name = self.header_name;
        Box::pin(async move {
            let mut cmd = tokio::process::Command::new("curl");
            cmd.args([
                "-sS",
                "-m",
                &FETCH_TIMEOUT_SECS.to_string(),
                "-w",
                "\n%{http_code}",
                "-A",
                "Smart402/0.1",
            ]);
            let mut stdin_payload: Option<String> = None;
            if let Some(key) = &api_key {
                cmd.args(["-H", "@-"]);
                stdin_payload = Some(format!("{}: {}\n", header_name, key));
            }
            cmd.arg(&url)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null());
            let mut child = cmd.spawn().ok()?;
            if let Some(mut stdin) = child.stdin.take() {
                use tokio::io::AsyncWriteExt;
                if let Some(payload) = &stdin_payload {
                    let _ = stdin.write_all(payload.as_bytes()).await;
                }
                let _ = stdin.shutdown().await;
            }
            let out = child.wait_with_output().await.ok()?;
            let text = String::from_utf8_lossy(&out.stdout);
            classify_curl_output(&text)
        })
    }
}

// ---------------------------------------------------------------------------
// Client + TTL cache
// ---------------------------------------------------------------------------

pub struct CoinGeckoClient {
    base_url: String,
    ttl: Duration,
    key_configured: bool,
    fetch: Arc<dyn CgFetch>,
    /// (call type, mint) -> (fetched at, parsed market object).
    /// `None` payload = negative entry (lookup failed / unknown
    /// mint), honoured for NEGATIVE_TTL_SECS instead of the full TTL.
    cache: Mutex<HashMap<(String, String), (Instant, Option<Value>)>>,
}

impl CoinGeckoClient {
    pub fn new(base_url: String, api_key: Option<String>, ttl: Duration) -> Self {
        let base_url = base_url.trim_end_matches('/').to_string();
        let header_name = auth_header_name(&base_url);
        CoinGeckoClient {
            base_url,
            ttl,
            key_configured: api_key.is_some(),
            fetch: Arc::new(CurlFetch {
                api_key,
                header_name,
            }),
            cache: Mutex::new(HashMap::new()),
        }
    }

    /// Test constructor: inject a fake fetch layer.
    pub fn with_fetch(base_url: &str, ttl: Duration, fetch: Arc<dyn CgFetch>) -> Self {
        CoinGeckoClient {
            base_url: base_url.trim_end_matches('/').to_string(),
            ttl,
            key_configured: false,
            fetch,
            cache: Mutex::new(HashMap::new()),
        }
    }

    /// Build from the process environment (main.rs' dotenv loader has
    /// already run): COINGECKO_API_KEY (optional — without it the
    /// keyless public API host is used at its shared low rate limit
    /// and no auth header is sent), COINGECKO_API_BASE
    /// (COINGECKO_BASE_URL accepted as an alias; an explicit base
    /// always wins — otherwise the Pro host when a key is set, the
    /// public host when it is not), COINGECKO_CACHE_TTL_SECS
    /// (default 90, clamped to 60–120 per the design's cache band).
    pub fn from_env() -> Self {
        let key = std::env::var("COINGECKO_API_KEY")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());
        let explicit_base = std::env::var("COINGECKO_API_BASE")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .or_else(|| {
                std::env::var("COINGECKO_BASE_URL")
                    .ok()
                    .filter(|v| !v.trim().is_empty())
            });
        let base = resolve_base_url(explicit_base, key.is_some());
        let ttl_secs = std::env::var("COINGECKO_CACHE_TTL_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_TTL_SECS)
            .clamp(60, 120);
        CoinGeckoClient::new(base, key, Duration::from_secs(ttl_secs))
    }

    /// True when an API key is configured (Analyst/Pro header auth).
    pub fn key_configured(&self) -> bool {
        self.key_configured
    }

    /// One-line description of the effective auth mode and base,
    /// for the startup log — worded to match README.md and
    /// .env.example exactly.
    pub fn auth_summary(&self) -> String {
        if self.key_configured {
            format!(
                "API key via {} header (base {})",
                auth_header_name(&self.base_url),
                self.base_url
            )
        } else {
            format!(
                "keyless public API, no auth header (base {})",
                self.base_url
            )
        }
    }

    async fn cache_get(&self, kind: &str, mint: &str) -> Option<Option<Value>> {
        let map = self.cache.lock().await;
        let (at, v) = map.get(&(kind.to_string(), mint.to_string()))?;
        let fresh_for = if v.is_some() {
            self.ttl
        } else {
            Duration::from_secs(NEGATIVE_TTL_SECS).min(self.ttl)
        };
        if at.elapsed() < fresh_for {
            Some(v.clone())
        } else {
            None
        }
    }

    async fn cache_put(&self, kind: &str, mint: &str, value: Option<Value>) {
        let mut map = self.cache.lock().await;
        map.insert(
            (kind.to_string(), mint.to_string()),
            (Instant::now(), value),
        );
        // Hard cap (L6): past CACHE_MAX_ENTRIES, evict expired
        // entries first, then the oldest, regardless of TTL.
        if map.len() > CACHE_MAX_ENTRIES {
            map.retain(|_, (at, _)| at.elapsed() < self.ttl);
            if map.len() > CACHE_MAX_ENTRIES {
                let excess = map.len() - CACHE_MAX_ENTRIES;
                let mut by_age: Vec<((String, String), Instant)> =
                    map.iter().map(|(k, (at, _))| (k.clone(), *at)).collect();
                by_age.sort_by(|a, b| a.1.cmp(&b.1));
                for (k, _) in by_age.into_iter().take(excess) {
                    map.remove(&k);
                }
            }
        }
    }

    /// GET /ping — used by the live smoke check only.
    pub async fn ping(&self) -> bool {
        self.fetch
            .get_json(&format!("{}/ping", self.base_url))
            .await
            .is_some()
    }

    /// Full market context for one mint (Option A / verdict input):
    /// the assembled `market` object, or None when CoinGecko has no
    /// usable data for the mint or is unreachable (the caller then
    /// serves `market: null` — degradation, never an error).
    pub async fn market_context(&self, mint: &str) -> Option<Value> {
        if let Some(hit) = self.cache_get("market", mint).await {
            return hit;
        }
        let data_url = format!(
            "{}/onchain/networks/solana/tokens/{}?include=top_pools",
            self.base_url, mint
        );
        let info_url = format!(
            "{}/onchain/networks/solana/tokens/{}/info",
            self.base_url, mint
        );
        let (data, info) = tokio::join!(
            self.fetch.get_json(&data_url),
            self.fetch.get_json(&info_url)
        );
        let market = match data {
            Some(d) => {
                let fields = parse_token_market(&d);
                let info_fields = info.as_ref().map(parse_token_info).unwrap_or_default();
                assemble_market(mint, &fields, &info_fields)
            }
            None => None,
        };
        self.cache_put("market", mint, market.clone()).await;
        market
    }

    /// Batch prices for the feed (one upstream call for all mints):
    /// mint -> (price USD, 24h change % when the API reports it).
    /// Mints with no price are simply absent from the map.
    pub async fn prices(&self, mints: &[String]) -> HashMap<String, (f64, Option<f64>)> {
        let mut out: HashMap<String, (f64, Option<f64>)> = HashMap::new();
        let mut missing: Vec<String> = Vec::new();
        for m in mints {
            match self.cache_get("price", m).await {
                Some(Some(v)) => {
                    if let (Some(p), c) = (
                        v.get("priceUsd").and_then(Value::as_f64),
                        v.get("priceChange24hPct").and_then(Value::as_f64),
                    ) {
                        out.insert(m.clone(), (p, c));
                    }
                }
                Some(None) => {}
                None => missing.push(m.clone()),
            }
        }
        if !missing.is_empty() {
            let url = format!(
                "{}/onchain/simple/networks/solana/token_price/{}?include_24hr_change=true",
                self.base_url,
                missing.join(",")
            );
            let parsed = match self.fetch.get_json(&url).await {
                Some(v) => parse_simple_price(&v, &missing),
                None => HashMap::new(),
            };
            for m in &missing {
                match parsed.get(m) {
                    Some(&(p, c)) => {
                        out.insert(m.clone(), (p, c));
                        self.cache_put(
                            "price",
                            m,
                            Some(json!({ "priceUsd": p, "priceChange24hPct": c })),
                        )
                        .await;
                    }
                    None => {
                        self.cache_put("price", m, None).await;
                    }
                }
            }
        }
        out
    }
}

// ---------------------------------------------------------------------------
// Pure parsing (CoinGecko onchain response shapes)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq)]
pub struct TokenMarketFields {
    pub name: Option<String>,
    pub symbol: Option<String>,
    pub logo_url: Option<String>,
    pub price_usd: Option<f64>,
    pub price_change_24h_pct: Option<f64>,
    pub market_cap_usd: Option<f64>,
    pub fdv_usd: Option<f64>,
    pub volume_24h_usd: Option<f64>,
    pub top_pool_reserve_usd: Option<f64>,
    pub top_pool_address: Option<String>,
    pub top_pool_dex: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct TokenInfoFields {
    pub name: Option<String>,
    pub symbol: Option<String>,
    pub logo_url: Option<String>,
    pub gt_score: Option<f64>,
    pub holders: Option<u64>,
}

/// Numbers in CoinGecko onchain payloads arrive as JSON numbers or
/// as decimal strings depending on the field; accept both.
fn num(v: Option<&Value>) -> Option<f64> {
    match v {
        Some(Value::Number(n)) => n.as_f64(),
        Some(Value::String(s)) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

fn str_field(v: &Value, key: &str) -> Option<String> {
    v.get(key)
        .and_then(Value::as_str)
        .map(|s| s.to_string())
        .filter(|s| !s.is_empty())
}

/// Parse `GET /onchain/networks/solana/tokens/{mint}?include=top_pools`.
pub fn parse_token_market(v: &Value) -> TokenMarketFields {
    let mut f = TokenMarketFields::default();
    let attrs = match v.pointer("/data/attributes") {
        Some(a) => a,
        None => return f,
    };
    f.name = str_field(attrs, "name");
    f.symbol = str_field(attrs, "symbol");
    f.logo_url = str_field(attrs, "image_url");
    f.price_usd = num(attrs.get("price_usd"));
    f.market_cap_usd = num(attrs.get("market_cap_usd"));
    f.fdv_usd = num(attrs.get("fdv_usd"));
    f.volume_24h_usd = num(attrs.pointer("/volume_usd/h24"))
        .or_else(|| num(attrs.get("volume_24h_usd")));
    f.price_change_24h_pct = num(attrs.pointer("/price_change_percentage/h24"))
        .or_else(|| num(attrs.get("price_change_24h_pct")));
    // Top pool: the first entry of relationships.top_pools, resolved
    // against the `included` pool objects (deepest reserve wins when
    // several are included).
    let top_id = v
        .pointer("/data/relationships/top_pools/data/0/id")
        .and_then(Value::as_str)
        .map(|s| s.to_string());
    if let Some(included) = v.get("included").and_then(Value::as_array) {
        let mut best: Option<(Option<f64>, String, Option<String>, Option<f64>)> = None;
        for p in included {
            if p.get("type").and_then(Value::as_str) != Some("pool") {
                continue;
            }
            let pa = match p.get("attributes") {
                Some(a) => a,
                None => continue,
            };
            // Reserve stays Option (Opus review L1): a pool object
            // that lacks reserve_in_usd means "unknown", never 0.0 —
            // a label must not be derived from absent data.
            let reserve = num(pa.get("reserve_in_usd"));
            let addr = match str_field(pa, "address") {
                Some(a) => a,
                None => continue,
            };
            let is_top = top_id.as_deref() == p.get("id").and_then(Value::as_str);
            let dex = p
                .pointer("/relationships/dex/data/id")
                .and_then(Value::as_str)
                .map(|s| s.to_string());
            // Live-shape note (verified 2026-12-08 against the Pro
            // API): the token attributes carry NO
            // price_change_percentage, but each pool does — the top
            // pool's h24 change stands in for the token's when the
            // token-level field is absent.
            let pool_change = num(pa.pointer("/price_change_percentage/h24"));
            // Depth comparison only: an unknown reserve ranks below
            // any reported one, but the stored value stays Option.
            let depth = reserve.unwrap_or(f64::NEG_INFINITY);
            let better = match &best {
                None => true,
                Some((r, _, _, _)) => is_top || depth > r.unwrap_or(f64::NEG_INFINITY),
            };
            if better {
                best = Some((reserve, addr, dex, pool_change));
            }
        }
        if let Some((reserve, addr, dex, pool_change)) = best {
            // May stay None (pool reported no reserve): the
            // total_reserve_in_usd fallback below gets its chance,
            // and failing that the verdict's volume branch decides.
            f.top_pool_reserve_usd = reserve;
            f.top_pool_address = Some(addr);
            f.top_pool_dex = dex;
            if f.price_change_24h_pct.is_none() {
                f.price_change_24h_pct = pool_change;
            }
        }
    }
    if f.top_pool_reserve_usd.is_none() {
        f.top_pool_reserve_usd = num(attrs.get("total_reserve_in_usd"));
    }
    f
}

/// Parse `GET /onchain/networks/solana/tokens/{mint}/info`.
pub fn parse_token_info(v: &Value) -> TokenInfoFields {
    let mut f = TokenInfoFields::default();
    let attrs = match v.pointer("/data/attributes") {
        Some(a) => a,
        None => return f,
    };
    f.name = str_field(attrs, "name");
    f.symbol = str_field(attrs, "symbol");
    f.logo_url = str_field(attrs, "image_url");
    f.gt_score = num(attrs.get("gt_score")).or_else(|| num(attrs.get("score")));
    f.holders = attrs
        .get("holders_count")
        .or_else(|| attrs.get("holders"))
        .and_then(|h| {
            h.as_u64()
                .or_else(|| h.get("count").and_then(Value::as_u64))
                .or_else(|| num(Some(h)).map(|n| n as u64))
        });
    f
}

/// Parse `GET /onchain/simple/networks/solana/token_price/{mints}`:
/// attributes.token_prices maps mint -> decimal-string price; the
/// 24h change (when requested and reported) is a sibling per-mint
/// map under one of several key spellings — accept any of them.
pub fn parse_simple_price(
    v: &Value,
    mints: &[String],
) -> HashMap<String, (f64, Option<f64>)> {
    let mut out = HashMap::new();
    let attrs = match v.pointer("/data/attributes") {
        Some(a) => a,
        None => return out,
    };
    let prices = match attrs.get("token_prices") {
        Some(p) => p,
        None => return out,
    };
    let change_map = [
        "token_24h_price_change_percentage",
        "token_price_change_percentage",
        "h24_price_change_percentage",
        "token_prices_24h_change",
    ]
    .iter()
    .find_map(|k| attrs.get(*k));
    for m in mints {
        if let Some(p) = num(prices.get(m.as_str())) {
            let change = change_map.and_then(|cm| num(cm.get(m.as_str())));
            out.insert(m.clone(), (p, change));
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Liquidity band — OUR computation (labelled computed_by Smart402)
// ---------------------------------------------------------------------------

/// Band thresholds on the top pool's reserve in USD, with a 24h
/// volume cross-check: a pool is only "deep"/"tradable" when real
/// volume confirms the reserve is tradeable, not stranded. When
/// the reserve is unknown (None — CoinGecko reported no pool
/// reserve), the band is graded on the volume evidence alone,
/// capped at "tradable" (depth cannot be confirmed without a
/// reserve figure): absent data must never by itself produce a
/// "dust" band (Opus review L1).
pub fn liquidity_band(reserve_usd: Option<f64>, volume_24h_usd: Option<f64>) -> &'static str {
    let volume = volume_24h_usd.unwrap_or(0.0);
    let reserve = match reserve_usd {
        Some(r) => r,
        None => {
            return if volume >= 100_000.0 {
                "tradable"
            } else if volume >= 10_000.0 {
                "thin"
            } else {
                "dust"
            };
        }
    };
    if reserve >= 1_000_000.0 && volume >= 100_000.0 {
        "deep"
    } else if reserve >= 100_000.0 && volume >= 10_000.0 {
        "tradable"
    } else if reserve >= 10_000.0 {
        "thin"
    } else {
        "dust"
    }
}

/// Assemble the response `market` object from parsed fields. Returns
/// None when there is no usable market data at all (no price and no
/// market cap) — the caller then serves `market: null`.
pub fn assemble_market(
    mint: &str,
    f: &TokenMarketFields,
    info: &TokenInfoFields,
) -> Option<Value> {
    if f.price_usd.is_none() && f.market_cap_usd.is_none() && f.fdv_usd.is_none() {
        return None;
    }
    let band = liquidity_band(f.top_pool_reserve_usd, f.volume_24h_usd);
    Some(json!({
        "mint": mint,
        "name": info.name.clone().or_else(|| f.name.clone()),
        "symbol": info.symbol.clone().or_else(|| f.symbol.clone()),
        "logoUrl": info.logo_url.clone().or_else(|| f.logo_url.clone()),
        "priceUsd": f.price_usd.map(|p| round_to(p, 8)),
        "priceChange24hPct": f.price_change_24h_pct.map(|p| round_to(p, 2)),
        "marketCapUsd": f.market_cap_usd.map(|p| round_to(p, 2)),
        "fdvUsd": f.fdv_usd.map(|p| round_to(p, 2)),
        "volume24hUsd": f.volume_24h_usd.map(|p| round_to(p, 2)),
        "liquidity": {
            "topPoolReserveUsd": f.top_pool_reserve_usd.map(|p| round_to(p, 2)),
            "topPoolAddress": f.top_pool_address,
            "topPoolDex": f.top_pool_dex,
        },
        "liquidity_band": {
            "value": band,
            "computed_by": "Smart402",
        },
        "gtScore": info.gt_score.map(|p| round_to(p, 2)),
        "holders": info.holders,
        "market_data_by": "CoinGecko API",
    }))
}

/// The slim market object for one smart-money-feed entry, built from
/// a batch price lookup (the feed does not fetch per-token detail).
pub fn feed_market_json(price_usd: f64, change_24h_pct: Option<f64>) -> Value {
    json!({
        "priceUsd": round_to(price_usd, 8),
        "priceChange24hPct": change_24h_pct.map(|p| round_to(p, 2)),
        "market_data_by": "CoinGecko API",
    })
}

// ---------------------------------------------------------------------------
// Tests (offline; the fetch layer is faked)
// ---------------------------------------------------------------------------
#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct FakeFetch {
        routes: HashMap<String, Option<Value>>,
        calls: AtomicUsize,
    }

    impl FakeFetch {
        fn new(routes: HashMap<String, Option<Value>>) -> Arc<Self> {
            Arc::new(FakeFetch {
                routes,
                calls: AtomicUsize::new(0),
            })
        }
    }

    impl CgFetch for FakeFetch {
        fn get_json(&self, url: &str) -> CgFetchFuture {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let mut found: Option<Value> = None;
            for (needle, resp) in &self.routes {
                if url.contains(needle.as_str()) {
                    found = resp.clone();
                    break;
                }
            }
            Box::pin(async move { found })
        }
    }

    const MINT: &str = "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263";

    fn token_data_fixture() -> Value {
        json!({
            "data": {
                "id": format!("solana_{}", MINT),
                "type": "token",
                "attributes": {
                    "address": MINT,
                    "name": "Bonk",
                    "symbol": "BONK",
                    "image_url": "https://assets.coingecko.com/coins/images/28600/large/bonk.jpg",
                    "price_usd": "0.00003859",
                    "fdv_usd": "2890000.5",
                    "market_cap_usd": "2540000.25",
                    "total_reserve_in_usd": "812345.5",
                    "volume_usd": { "h24": "950000.75" },
                    "price_change_percentage": { "h24": "-3.25" }
                },
                "relationships": {
                    "top_pools": { "data": [{ "id": "solana_POOL1", "type": "pool" }] }
                }
            },
            "included": [
                {
                    "id": "solana_POOL2",
                    "type": "pool",
                    "attributes": { "address": "POOL2ADDR", "reserve_in_usd": "500000.0" },
                    "relationships": { "dex": { "data": { "id": "orca", "type": "dex" } } }
                },
                {
                    "id": "solana_POOL1",
                    "type": "pool",
                    "attributes": { "address": "POOL1ADDR", "reserve_in_usd": "812345.5" },
                    "relationships": { "dex": { "data": { "id": "raydium", "type": "dex" } } }
                }
            ]
        })
    }

    fn token_info_fixture() -> Value {
        json!({
            "data": {
                "id": format!("solana_{}", MINT),
                "type": "token_info",
                "attributes": {
                    "address": MINT,
                    "name": "Bonk",
                    "symbol": "BONK",
                    "image_url": "https://assets.coingecko.com/coins/images/28600/large/bonk.jpg",
                    "gt_score": 71.234,
                    "holders_count": 812345
                }
            }
        })
    }

    fn price_fixture() -> Value {
        json!({
            "data": {
                "id": "x",
                "type": "simple_token_price",
                "attributes": {
                    "token_prices": { MINT: "0.00003859" },
                    "token_24h_price_change_percentage": { MINT: "-3.25" }
                }
            }
        })
    }

    #[test]
    fn parse_market_extracts_all_fields_and_top_pool() {
        let f = parse_token_market(&token_data_fixture());
        assert_eq!(f.symbol.as_deref(), Some("BONK"));
        assert_eq!(f.price_usd, Some(0.00003859));
        assert_eq!(f.market_cap_usd, Some(2540000.25));
        assert_eq!(f.fdv_usd, Some(2890000.5));
        assert_eq!(f.volume_24h_usd, Some(950000.75));
        assert_eq!(f.price_change_24h_pct, Some(-3.25));
        // The relationships-designated top pool wins over the
        // merely-included deeper-or-equal pool list.
        assert_eq!(f.top_pool_address.as_deref(), Some("POOL1ADDR"));
        assert_eq!(f.top_pool_reserve_usd, Some(812345.5));
        assert_eq!(f.top_pool_dex.as_deref(), Some("raydium"));
    }

    #[test]
    fn parse_market_falls_back_to_top_pool_change() {
        // Live Pro-API shape (verified 2026-12-08): token attributes
        // have no price_change_percentage; the included top pool
        // carries it as strings. The parser must surface the pool's
        // h24 change as the token's 24h change.
        let mut v = token_data_fixture();
        v["data"]["attributes"]
            .as_object_mut()
            .unwrap()
            .remove("price_change_percentage");
        if let Some(pools) = v["included"].as_array_mut() {
            for p in pools.iter_mut() {
                p["attributes"]["price_change_percentage"] =
                    json!({ "h24": "-0.28" });
            }
        }
        let f = parse_token_market(&v);
        assert_eq!(f.price_change_24h_pct, Some(-0.28));
    }

    #[test]
    fn parse_info_extracts_gt_score_and_holders() {
        let f = parse_token_info(&token_info_fixture());
        assert_eq!(f.gt_score, Some(71.234));
        assert_eq!(f.holders, Some(812345));
        assert_eq!(f.symbol.as_deref(), Some("BONK"));
    }

    #[test]
    fn parse_simple_price_reads_string_prices_and_change() {
        let out = parse_simple_price(&price_fixture(), &[MINT.to_string()]);
        assert_eq!(out.get(MINT), Some(&(0.00003859, Some(-3.25))));
        // Unknown mint is absent, not zero.
        let out2 = parse_simple_price(&price_fixture(), &["UnknownMint".to_string()]);
        assert!(out2.is_empty());
    }

    #[test]
    fn assemble_market_labels_attribution_and_band() {
        let f = parse_token_market(&token_data_fixture());
        let info = parse_token_info(&token_info_fixture());
        let m = assemble_market(MINT, &f, &info).expect("market assembles");
        assert_eq!(m["market_data_by"], json!("CoinGecko API"));
        assert_eq!(m["liquidity_band"]["computed_by"], json!("Smart402"));
        // reserve 812k + volume 950k -> tradable (deep needs >= 1M reserve)
        assert_eq!(m["liquidity_band"]["value"], json!("tradable"));
        assert_eq!(m["gtScore"], json!(71.23));
        assert_eq!(m["holders"], json!(812345));
        assert_eq!(m["priceUsd"], json!(0.00003859));
        // No usable data at all -> None (caller serves market: null).
        assert!(assemble_market(MINT, &TokenMarketFields::default(), &TokenInfoFields::default()).is_none());
    }

    #[test]
    fn liquidity_band_boundaries() {
        // deep: reserve >= 1M AND volume >= 100k
        assert_eq!(liquidity_band(Some(1_000_000.0), Some(100_000.0)), "deep");
        assert_eq!(liquidity_band(Some(5_000_000.0), Some(99_999.0)), "tradable");
        // tradable: reserve >= 100k AND volume >= 10k
        assert_eq!(liquidity_band(Some(100_000.0), Some(10_000.0)), "tradable");
        assert_eq!(liquidity_band(Some(100_000.0), Some(9_999.0)), "thin");
        assert_eq!(liquidity_band(Some(999_999.0), Some(0.0)), "thin");
        // thin: reserve >= 10k regardless of volume
        assert_eq!(liquidity_band(Some(10_000.0), None), "thin");
        assert_eq!(liquidity_band(Some(50_000.0), Some(5_000_000.0)), "thin");
        // dust: below 10k reserve, or nothing known
        assert_eq!(liquidity_band(Some(9_999.0), Some(5_000_000.0)), "dust");
        assert_eq!(liquidity_band(None, None), "dust");
        assert_eq!(liquidity_band(Some(0.0), Some(0.0)), "dust");
    }

    #[tokio::test]
    async fn market_context_uses_cache_and_degrades_to_none() {
        let mut routes = HashMap::new();
        routes.insert(format!("/tokens/{}?include=top_pools", MINT), Some(token_data_fixture()));
        routes.insert(format!("/tokens/{}/info", MINT), Some(token_info_fixture()));
        let fake = FakeFetch::new(routes);
        let client = CoinGeckoClient::with_fetch(
            "https://fixture.local/api/v3",
            Duration::from_secs(90),
            fake.clone(),
        );
        let m1 = client.market_context(MINT).await.expect("first fetch");
        assert_eq!(m1["symbol"], json!("BONK"));
        assert_eq!(fake.calls.load(Ordering::SeqCst), 2);
        // Second call is a cache hit: no further upstream calls.
        let m2 = client.market_context(MINT).await.expect("cached");
        assert_eq!(m1, m2);
        assert_eq!(fake.calls.load(Ordering::SeqCst), 2);
        // Unknown mint: both fetches fail -> None (degradation), and
        // the negative result is cached too (no repeat upstream hit).
        assert!(client.market_context("UnknownMint1111111111111111111111111111").await.is_none());
        let calls_after_miss = fake.calls.load(Ordering::SeqCst);
        assert!(client.market_context("UnknownMint1111111111111111111111111111").await.is_none());
        assert_eq!(fake.calls.load(Ordering::SeqCst), calls_after_miss);
    }

    #[tokio::test]
    async fn cache_entries_expire_after_ttl() {
        let mut routes = HashMap::new();
        routes.insert(format!("/tokens/{}?include=top_pools", MINT), Some(token_data_fixture()));
        routes.insert(format!("/tokens/{}/info", MINT), Some(token_info_fixture()));
        let fake = FakeFetch::new(routes);
        let client = CoinGeckoClient::with_fetch(
            "https://fixture.local/api/v3",
            Duration::from_millis(60),
            fake.clone(),
        );
        assert!(client.market_context(MINT).await.is_some());
        assert_eq!(fake.calls.load(Ordering::SeqCst), 2);
        tokio::time::sleep(Duration::from_millis(90)).await;
        assert!(client.market_context(MINT).await.is_some());
        assert_eq!(fake.calls.load(Ordering::SeqCst), 4);
    }

    #[test]
    fn auth_header_and_base_defaults_follow_the_key() {
        // Header selection: public host -> Demo header; Pro host
        // (and any other explicit base, e.g. a local mock) -> Pro
        // header.
        assert_eq!(
            auth_header_name("https://api.coingecko.com/api/v3"),
            "x-cg-demo-api-key"
        );
        assert_eq!(
            auth_header_name("https://pro-api.coingecko.com/api/v3"),
            "x-cg-pro-api-key"
        );
        assert_eq!(auth_header_name("http://127.0.0.1:9999"), "x-cg-pro-api-key");
        // Base defaulting, key set/unset x explicit base: an
        // explicit COINGECKO_API_BASE always wins.
        assert_eq!(resolve_base_url(None, true), DEFAULT_API_BASE);
        assert_eq!(resolve_base_url(None, false), PUBLIC_API_BASE);
        assert_eq!(
            resolve_base_url(Some("http://example.local/v3".to_string()), true),
            "http://example.local/v3"
        );
        assert_eq!(
            resolve_base_url(Some("http://example.local/v3".to_string()), false),
            "http://example.local/v3"
        );
    }

    #[test]
    fn classify_curl_output_covers_fetch_failure_shapes() {
        // 2xx + valid JSON -> the parsed body.
        assert_eq!(
            classify_curl_output("{\"data\":{\"x\":1}}\n200"),
            Some(json!({"data": {"x": 1}}))
        );
        // Non-2xx -> None, even with a JSON error body.
        assert!(classify_curl_output("{\"error\":\"boom\"}\n500").is_none());
        assert!(classify_curl_output("{\"error\":\"slow down\"}\n429").is_none());
        // Malformed JSON on a 200 (e.g. an HTML error page) -> None.
        assert!(classify_curl_output("<html>not json</html>\n200").is_none());
        // Timeout / transport failure: empty output, or a body
        // fragment with curl's 000 code -> None.
        assert!(classify_curl_output("").is_none());
        assert!(classify_curl_output("\n000").is_none());
        // Missing fields: the body parses at the fetch layer; the
        // parse layer then degrades it to no market object.
        let v = classify_curl_output("{\"data\":{}}\n200").expect("parses");
        let f = parse_token_market(&v);
        assert!(assemble_market(MINT, &f, &TokenInfoFields::default()).is_none());
    }

    #[test]
    fn pool_without_reserve_is_unknown_not_zero() {
        // Opus review L1 repro: a top pool that lacks
        // reserve_in_usd, on a token with $900k 24h volume, must
        // not yield reserve 0.0, a dust band, or an ILLIQUID
        // verdict derived from the absence.
        let v = json!({
            "data": {
                "id": format!("solana_{}", MINT),
                "type": "token",
                "attributes": {
                    "address": MINT,
                    "name": "Bonk",
                    "symbol": "BONK",
                    "price_usd": "0.00003859",
                    "market_cap_usd": "2540000.25",
                    "volume_usd": { "h24": "900000.0" }
                },
                "relationships": {
                    "top_pools": { "data": [{ "id": "solana_POOL1", "type": "pool" }] }
                }
            },
            "included": [
                {
                    "id": "solana_POOL1",
                    "type": "pool",
                    "attributes": { "address": "POOL1ADDR" },
                    "relationships": { "dex": { "data": { "id": "raydium", "type": "dex" } } }
                }
            ]
        });
        let f = parse_token_market(&v);
        assert_eq!(f.top_pool_reserve_usd, None);
        assert_eq!(f.top_pool_address.as_deref(), Some("POOL1ADDR"));
        let m = assemble_market(MINT, &f, &TokenInfoFields::default())
            .expect("market assembles from price/market cap");
        assert_eq!(m["liquidity"]["topPoolReserveUsd"], Value::Null);
        assert_ne!(m["liquidity_band"]["value"], json!("dust"));
        // The verdict takes the volume branch: $900k volume is far
        // above the illiquid floor, so a strong buy signal stands.
        let sm = crate::verdict::SmartMoneySide {
            buys: 9,
            sells: 0,
            buy_sol: 20.0,
            sell_sol: 0.0,
            net_sol: 20.0,
            net_usd: Some(2000.0),
            wallets_active: 3,
            holders: 2,
        };
        let verdict = crate::verdict::compute_verdict(&sm, Some(&m));
        assert_eq!(verdict["verdict"], json!("ACCUMULATING"));
        // Unknown reserve graded on volume alone (band rules).
        assert_eq!(liquidity_band(None, Some(900_000.0)), "tradable");
        assert_eq!(liquidity_band(None, Some(50_000.0)), "thin");
    }

    #[tokio::test]
    async fn cache_hard_cap_evicts_oldest() {
        let client = CoinGeckoClient::with_fetch(
            "https://fixture.local/api/v3",
            Duration::from_secs(90),
            FakeFetch::new(HashMap::new()),
        );
        let total = CACHE_MAX_ENTRIES + 50;
        for i in 0..total {
            client
                .cache_put("market", &format!("mint{}", i), Some(json!({ "i": i })))
                .await;
        }
        let map = client.cache.lock().await;
        assert!(map.len() <= CACHE_MAX_ENTRIES, "len {}", map.len());
        // The oldest entries were evicted; the newest survive.
        assert!(!map.contains_key(&("market".to_string(), "mint0".to_string())));
        assert!(map.contains_key(&(
            "market".to_string(),
            format!("mint{}", total - 1)
        )));
    }

    #[tokio::test]
    async fn batch_prices_single_call_and_cached() {
        let mut routes = HashMap::new();
        routes.insert("/token_price/".to_string(), Some(price_fixture()));
        let fake = FakeFetch::new(routes);
        let client = CoinGeckoClient::with_fetch(
            "https://fixture.local/api/v3",
            Duration::from_secs(90),
            fake.clone(),
        );
        let out = client.prices(&[MINT.to_string()]).await;
        assert_eq!(out.get(MINT), Some(&(0.00003859, Some(-3.25))));
        assert_eq!(fake.calls.load(Ordering::SeqCst), 1);
        let out2 = client.prices(&[MINT.to_string()]).await;
        assert_eq!(out2, out);
        assert_eq!(fake.calls.load(Ordering::SeqCst), 1);
    }
}
