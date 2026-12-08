//! Smart402 library: Solana smart-money data layer.
//!
//! What it does, composed (never raw passthrough):
//!   * pulls a wallet's SWAP history from the Helius enhanced
//!     transactions API (keyed; transient failures retried with
//!     backoff), falling back to plain Solana JSON-RPC
//!     (`getSignaturesForAddress` + `getTransaction`) on public
//!     endpoints when no key is configured or the keyed path still
//!     fails after retries — every flows-based response carries a
//!     `dataSource` field naming the producer that actually served
//!     it, and every fallback firing is logged;
//!   * normalizes every transaction into a `TxFlow` — the target
//!     wallet's own per-mint balance deltas plus its native SOL delta —
//!     from `accountData` (enhanced) or from pre/post balance tables
//!     (raw RPC), so both producers feed ONE accounting engine;
//!   * runs average-cost PnL accounting per mint in SOL under the
//!     governing curation spec (`curation/METHOD.md` §4 — see the
//!     SPEC.md note at the repo root): the SOL leg is the wSOL delta
//!     when one is present, otherwise the net native flow; sells
//!     without a buy inside the window are excluded (no cost basis);
//!     a round trip closes at <= 5% of its peak quantity. One
//!     documented deviation from METHOD.md §4: USD-stable legs are
//!     valued at the snapshot SOL price so stable-paid trades are
//!     priced instead of dropped or mispriced at a dust SOL leg —
//!     evidence in `benchmark/SPEC-UNIFICATION.md`. The engine
//!     produces realized PnL, win rate over closed round-trips and a
//!     documented 0–100 score;
//!   * serves the curated smart-wallet dataset (produced off-line by
//!     the documented curation pipeline in `curation/METHOD.md`) and
//!     builds the feed / token-view answers from live flows of those
//!     wallets, aggressively cached to protect Helius quota.
//!
//! Failure philosophy (shared with Radar402/RPC402): a transport
//! failure on one upstream moves to the next; if every upstream is
//! unreachable the caller gets an honest error (502 at the HTTP
//! layer) — a result is never fabricated.

pub mod coingecko;
pub mod verdict;

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use serde_json::{json, Value};
use tokio::sync::Mutex;

// ===========================================================================
// base64 (standard alphabet) — shared with the x402 header code in main.rs
// ===========================================================================
pub fn base64_encode(data: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b = [
            chunk[0] as u32,
            *chunk.get(1).unwrap_or(&0) as u32,
            *chunk.get(2).unwrap_or(&0) as u32,
        ];
        let n = (b[0] << 16) | (b[1] << 8) | b[2];
        out.push(ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(ALPHABET[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            ALPHABET[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

pub fn base64_decode(input: &str) -> Option<Vec<u8>> {
    let mut vals: Vec<u8> = Vec::new();
    for c in input.chars() {
        let v = match c {
            'A'..='Z' => c as u8 - b'A',
            'a'..='z' => c as u8 - b'a' + 26,
            '0'..='9' => c as u8 - b'0' + 52,
            '+' | '-' => 62,
            '/' | '_' => 63,
            '=' => break,
            _ => continue,
        };
        vals.push(v);
    }
    let mut out = Vec::with_capacity(vals.len() * 3 / 4);
    for chunk in vals.chunks(4) {
        if chunk.len() < 2 {
            break;
        }
        let n = chunk.len();
        let mut buf: u32 = 0;
        for (i, v) in chunk.iter().enumerate() {
            buf |= (*v as u32) << (18 - 6 * i);
        }
        out.push((buf >> 16) as u8);
        if n > 2 {
            out.push((buf >> 8) as u8);
        }
        if n > 3 {
            out.push(buf as u8);
        }
    }
    Some(out)
}

// ===========================================================================
// Solana address validation (base58, 32-byte ed25519 keys)
// ===========================================================================
pub fn base58_decode(input: &str) -> Option<Vec<u8>> {
    const ALPHABET: &[u8; 58] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
    let mut bytes: Vec<u8> = Vec::new();
    for c in input.bytes() {
        let val = ALPHABET.iter().position(|&a| a == c)? as u32;
        let mut carry = val;
        for b in bytes.iter_mut().rev() {
            let cur = (*b as u32) * 58 + carry;
            *b = (cur & 0xff) as u8;
            carry = cur >> 8;
        }
        while carry > 0 {
            bytes.insert(0, (carry & 0xff) as u8);
            carry >>= 8;
        }
    }
    let leading = input.bytes().take_while(|&c| c == b'1').count();
    let mut out = vec![0u8; leading];
    out.extend_from_slice(&bytes);
    Some(out)
}

pub fn is_solana_address(s: &str) -> bool {
    (32..=44).contains(&s.len())
        && s.bytes().all(|b| b.is_ascii_alphanumeric())
        && base58_decode(s).map(|b| b.len() == 32).unwrap_or(false)
}

// ===========================================================================
// HTTP via system curl (keeps the dependency list minimal, as in Radar402)
// ===========================================================================
pub const HTTP_TIMEOUT_SECS: u64 = 15;

async fn http_request(url: &str, body: Option<&str>, timeout_secs: u64) -> Option<String> {
    let mut cmd = tokio::process::Command::new("curl");
    cmd.args([
        "-sS",
        "-m",
        &timeout_secs.to_string(),
        "-w",
        "\n%{http_code}",
        "-A",
        "Smart402/0.1",
    ]);
    if body.is_some() {
        cmd.args(["-H", "Content-Type: application/json", "--data-binary", "@-"]);
    }
    cmd.arg(url)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child = cmd.spawn().ok()?;
    if let Some(body) = body {
        use tokio::io::AsyncWriteExt;
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(body.as_bytes()).await;
            let _ = stdin.shutdown().await;
        }
    }
    let out = child.wait_with_output().await.ok()?;
    let text = String::from_utf8_lossy(&out.stdout);
    let (body_part, code_part) = text.rsplit_once('\n')?;
    let code: u32 = code_part.trim().parse().ok()?;
    if !(200..300).contains(&code) {
        return None;
    }
    Some(body_part.to_string())
}

async fn http_get_json(url: &str) -> Option<Value> {
    let text = http_request(url, None, HTTP_TIMEOUT_SECS).await?;
    serde_json::from_str(&text).ok()
}

async fn http_post_json(url: &str, body: &str) -> Option<Value> {
    let text = http_request(url, Some(body), HTTP_TIMEOUT_SECS).await?;
    serde_json::from_str(&text).ok()
}

// ===========================================================================
// Constants: mints and programs the accounting treats specially
// ===========================================================================
pub const WSOL_MINT: &str = "So11111111111111111111111111111111111111112";
pub const USDC_MINT: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
pub const USDT_MINT: &str = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB";
pub const USD1_MINT: &str = "USD1ttGY1N17NEEHLmELoaybftRBUSErhqYiQzvEmuB";
pub const PYUSD_MINT: &str = "2b1kV6DkPAnxd5ixfnxCpjxmKwqjjaYmCZfHsFu24GXo";
const LAMPORTS_PER_SOL: f64 = 1_000_000_000.0;

/// The curation method's stablecoin set (METHOD.md §4, deviation D4 —
/// "stablecoins are cash, not alpha"): these mints are never the
/// traded token in PnL accounting, so a SOL<->stable conversion can
/// never book a fake round trip.
fn is_stable(mint: &str) -> bool {
    mint == USDC_MINT || mint == USDT_MINT || mint == USD1_MINT || mint == PYUSD_MINT
}

// ===========================================================================
// TTL cache (in-process; the quota shield — see CAPACITY.md)
// ===========================================================================
pub struct TtlCache {
    map: Mutex<HashMap<String, (Instant, Value)>>,
}

impl TtlCache {
    pub fn new() -> Self {
        TtlCache {
            map: Mutex::new(HashMap::new()),
        }
    }

    pub async fn get(&self, key: &str) -> Option<Value> {
        let map = self.map.lock().await;
        match map.get(key) {
            Some((at, v)) if at.elapsed() < Duration::from_secs(3600) => Some(v.clone()),
            _ => None,
        }
    }

    pub async fn get_fresh(&self, key: &str, ttl: Duration) -> Option<Value> {
        let map = self.map.lock().await;
        match map.get(key) {
            Some((at, v)) if at.elapsed() < ttl => Some(v.clone()),
            _ => None,
        }
    }

    pub async fn put(&self, key: &str, value: Value) {
        let mut map = self.map.lock().await;
        if map.len() > 4096 {
            map.retain(|_, (at, _)| at.elapsed() < Duration::from_secs(3600));
        }
        map.insert(key.to_string(), (Instant::now(), value));
    }
}

impl Default for TtlCache {
    fn default() -> Self {
        Self::new()
    }
}

// ===========================================================================
// Data sources: Helius (keyed) + public Solana RPC + DexScreener
// ===========================================================================
pub struct DataSources {
    pub helius_key: Option<String>,
}

impl DataSources {
    pub fn from_env() -> Self {
        let key = std::env::var("HELIUS_API_KEY")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());
        DataSources { helius_key: key }
    }

    /// JSON-RPC URLs in preference order: keyed Helius first (higher
    /// rate limits, archive access), then two independent keyless
    /// public endpoints (mainnet-beta throttles aggressively under
    /// burst load; publicnode is the second chance).
    pub fn rpc_urls(&self) -> Vec<String> {
        let mut urls = Vec::new();
        if let Some(k) = &self.helius_key {
            urls.push(format!("https://mainnet.helius-rpc.com/?api-key={}", k));
        }
        urls.push("https://api.mainnet-beta.solana.com".to_string());
        urls.push("https://solana-rpc.publicnode.com".to_string());
        urls
    }

    pub async fn rpc_call(&self, method: &str, params: Value) -> Option<Value> {
        let body = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params })
            .to_string();
        for url in self.rpc_urls() {
            if let Some(resp) = http_post_json(&url, &body).await {
                if resp.get("error").is_none() {
                    return resp.get("result").cloned();
                }
            }
        }
        None
    }

    /// Helius enhanced transactions for one address (SWAP type only).
    /// Returns the raw parsed transaction array, or None when the
    /// keyed API is unavailable (no key, transport failure, error).
    pub async fn enhanced_swaps(&self, wallet: &str, limit: usize) -> Option<Vec<Value>> {
        let key = self.helius_key.as_ref()?;
        let url = format!(
            "https://api.helius.xyz/v0/addresses/{}/transactions?api-key={}&type=SWAP&limit={}",
            wallet, key, limit
        );
        let v = http_get_json(&url).await?;
        v.as_array().cloned()
    }
}

// ===========================================================================
// TxFlow: one transaction normalized to the target wallet's own deltas
// ===========================================================================
#[derive(Debug, Clone)]
pub struct TxFlow {
    pub signature: String,
    pub timestamp: i64,
    /// (mint, signed raw delta, decimals) for the target wallet.
    pub deltas: Vec<(String, i128, u32)>,
    /// Wallet's net native-SOL flow in lamports, fee excluded —
    /// measured identically by both producers: the wallet's native
    /// balance change with the transaction fee added back when the
    /// wallet paid it (enhanced producer: `accountData`
    /// `nativeBalanceChange` + `fee` when `feePayer` is the wallet;
    /// raw-RPC producer: pre/post balances + `meta.fee` when the
    /// wallet is account key 0). Used as the SOL leg only when the
    /// tx carries no wSOL token delta — see `sol_delta`.
    pub native_lamports: i128,
}

impl TxFlow {
    /// The wallet's SOL leg in this tx, in SOL units — the curation
    /// method's rule (METHOD.md §4, `wallet_deltas` in curate.py):
    /// the wSOL token delta when one is present, otherwise the net
    /// native flow. Never the sum: native flow beside a wSOL leg is
    /// wrap/unwrap and account-rent noise, and a balance-change
    /// native figure also carries the transaction fee, so summing
    /// double-counts the leg.
    pub fn sol_delta(&self) -> f64 {
        let mut wsol_raw: i128 = 0;
        for (mint, raw, _) in &self.deltas {
            if mint == WSOL_MINT {
                wsol_raw += *raw;
            }
        }
        // curate.py's threshold is |wsol delta| > 1e-12 SOL; wSOL raw
        // units are lamports (9 decimals), so any nonzero raw delta
        // clears it.
        let lamports = if wsol_raw != 0 {
            wsol_raw
        } else {
            self.native_lamports
        };
        lamports as f64 / LAMPORTS_PER_SOL
    }

    /// USD-stable movement for the wallet in this tx, in USD units.
    pub fn stable_delta_usd(&self) -> f64 {
        let mut usd = 0.0;
        for (mint, raw, decimals) in &self.deltas {
            if is_stable(mint) {
                usd += (*raw as f64) / 10f64.powi(*decimals as i32);
            }
        }
        usd
    }
}

/// Producer A: Helius enhanced transactions -> TxFlow list for `wallet`.
fn flows_from_enhanced(txs: &[Value], wallet: &str) -> Vec<TxFlow> {
    let mut out = Vec::new();
    for tx in txs {
        if !tx.get("transactionError").map(|e| e.is_null()).unwrap_or(true) {
            continue;
        }
        // Native leg: the wallet's `nativeBalanceChange` from
        // accountData, with the transaction fee added back when the
        // wallet is the fee payer — the same fee-free quantity
        // flows_from_rpc measures from pre/post balances. Netting
        // `nativeTransfers` instead (the previous approach) is
        // blind to swaps funded by wrapping SOL inside the same
        // transaction: the wrap is a balance change, not a transfer,
        // and the wallet's wSOL balance change nets to zero across
        // such a tx (wrap + spend), so `sol_delta` fell back to a
        // residual platform-fee transfer and the buy was mispriced
        // at dust (benchmark/GATE-DIAGNOSIS-3.md, Class 2).
        let mut native: i128 = 0;
        if let Some(accounts) = tx.get("accountData").and_then(Value::as_array) {
            for acc in accounts {
                if acc.get("account").and_then(Value::as_str) == Some(wallet) {
                    native += acc
                        .get("nativeBalanceChange")
                        .and_then(Value::as_i64)
                        .unwrap_or(0) as i128;
                }
            }
        }
        if tx.get("feePayer").and_then(Value::as_str) == Some(wallet) {
            native += tx.get("fee").and_then(Value::as_i64).unwrap_or(0) as i128;
        }
        let mut deltas: Vec<(String, i128, u32)> = Vec::new();
        if let Some(accounts) = tx.get("accountData").and_then(Value::as_array) {
            // Token balance changes are recorded per token account;
            // aggregate every change whose userAccount is the wallet.
            let mut agg: HashMap<String, (i128, u32)> = HashMap::new();
            for acc in accounts {
                if let Some(changes) = acc.get("tokenBalanceChanges").and_then(Value::as_array) {
                    for ch in changes {
                        if ch.get("userAccount").and_then(Value::as_str) != Some(wallet) {
                            continue;
                        }
                        let mint = match ch.get("mint").and_then(Value::as_str) {
                            Some(m) => m.to_string(),
                            None => continue,
                        };
                        let raw_obj = match ch.get("rawTokenAmount") {
                            Some(r) => r,
                            None => continue,
                        };
                        let raw: i128 = raw_obj
                            .get("tokenAmount")
                            .and_then(Value::as_str)
                            .and_then(|s| s.parse::<i128>().ok())
                            .unwrap_or(0);
                        let decimals = raw_obj
                            .get("decimals")
                            .and_then(Value::as_u64)
                            .unwrap_or(0) as u32;
                        let e = agg.entry(mint).or_insert((0, decimals));
                        e.0 += raw;
                    }
                }
            }
            for (mint, (raw, dec)) in agg {
                if raw != 0 {
                    deltas.push((mint, raw, dec));
                }
            }
        }
        out.push(TxFlow {
            signature: tx
                .get("signature")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            timestamp: tx.get("timestamp").and_then(Value::as_i64).unwrap_or(0),
            deltas,
            native_lamports: native,
        });
    }
    out
}

/// Producer B: raw RPC (getSignaturesForAddress + getTransaction,
/// jsonParsed) -> TxFlow list. Slower (one call per tx) and capped —
/// the keyless/key-failure fallback.
async fn flows_from_rpc(ds: &DataSources, wallet: &str, limit: usize) -> Option<Vec<TxFlow>> {
    let cap = limit.min(40);
    let sigs = ds
        .rpc_call(
            "getSignaturesForAddress",
            json!([wallet, { "limit": cap }]),
        )
        .await?;
    let sig_list = sigs.as_array()?;
    let mut out = Vec::new();
    for s in sig_list {
        if !s.get("err").map(|e| e.is_null()).unwrap_or(false) {
            continue;
        }
        let sig = match s.get("signature").and_then(Value::as_str) {
            Some(v) => v,
            None => continue,
        };
        let tx = match ds
            .rpc_call(
                "getTransaction",
                json!([sig, { "encoding": "jsonParsed", "maxSupportedTransactionVersion": 1 }]),
            )
            .await
        {
            Some(t) => t,
            None => continue,
        };
        let meta = match tx.get("meta") {
            Some(m) => m,
            None => continue,
        };
        // Wallet index in accountKeys (jsonParsed: objects with pubkey).
        let keys = tx
            .pointer("/transaction/message/accountKeys")
            .and_then(Value::as_array);
        let idx = keys.and_then(|ks| {
            ks.iter().position(|k| {
                k.get("pubkey").and_then(Value::as_str) == Some(wallet)
                    || k.as_str() == Some(wallet)
            })
        });
        let native: i128 = match idx {
            Some(i) => {
                let pre = meta
                    .get("preBalances")
                    .and_then(Value::as_array)
                    .and_then(|a| a.get(i))
                    .and_then(Value::as_i64)
                    .unwrap_or(0) as i128;
                let post = meta
                    .get("postBalances")
                    .and_then(Value::as_array)
                    .and_then(|a| a.get(i))
                    .and_then(Value::as_i64)
                    .unwrap_or(0) as i128;
                let mut change = post - pre;
                // Balance changes include the transaction fee when
                // the wallet is the fee payer (account key 0). The
                // curation method's native leg is transfer-based and
                // fee-free, so add the fee back in that case.
                if i == 0 {
                    change += meta.get("fee").and_then(Value::as_i64).unwrap_or(0) as i128;
                }
                change
            }
            None => 0,
        };
        // Per-mint deltas from pre/post token balances owned by wallet.
        let mut agg: HashMap<String, (i128, u32)> = HashMap::new();
        let collect = |arr: Option<&Vec<Value>>, sign: i128, agg: &mut HashMap<String, (i128, u32)>| {
            if let Some(bals) = arr {
                for b in bals {
                    if b.get("owner").and_then(Value::as_str) != Some(wallet) {
                        continue;
                    }
                    let mint = match b.get("mint").and_then(Value::as_str) {
                        Some(m) => m.to_string(),
                        None => continue,
                    };
                    let amt = match b.pointer("/uiTokenAmount/amount") {
                        Some(a) => a,
                        None => continue,
                    };
                    let raw: i128 = amt
                        .as_str()
                        .and_then(|s| s.parse::<i128>().ok())
                        .unwrap_or(0);
                    let decimals = b
                        .pointer("/uiTokenAmount/decimals")
                        .and_then(Value::as_u64)
                        .unwrap_or(0) as u32;
                    let e = agg.entry(mint).or_insert((0, decimals));
                    e.0 += sign * raw;
                }
            }
        };
        collect(
            meta.get("preTokenBalances").and_then(Value::as_array),
            -1,
            &mut agg,
        );
        collect(
            meta.get("postTokenBalances").and_then(Value::as_array),
            1,
            &mut agg,
        );
        let deltas: Vec<(String, i128, u32)> = agg
            .into_iter()
            .filter(|(_, (raw, _))| *raw != 0)
            .map(|(m, (raw, dec))| (m, raw, dec))
            .collect();
        out.push(TxFlow {
            signature: sig.to_string(),
            timestamp: tx.get("blockTime").and_then(Value::as_i64).unwrap_or(0),
            deltas,
            native_lamports: native,
        });
    }
    Some(out)
}

/// In-band provenance values for flows-based responses: which
/// producer actually supplied the flows a response was computed
/// from. Before this field existed, a fallback answer was
/// indistinguishable from an enhanced one
/// (benchmark/GATE-DIAGNOSIS-3.md, Class 1).
pub const SOURCE_HELIUS_ENHANCED: &str = "helius-enhanced";
pub const SOURCE_RPC_FALLBACK: &str = "rpc-fallback";

/// Backoff schedule (seconds) between enhanced-path attempts in
/// keyed mode: an initial attempt plus one retry after each delay
/// (~20 s of added latency worst case on a dead upstream). Keyless
/// mode gets an empty schedule — there the RPC fallback is the
/// primary path and `enhanced_swaps` returns None without making
/// a call, so there is nothing to retry.
const ENHANCED_RETRY_BACKOFFS_SECS: [u64; 3] = [1, 4, 15];

fn enhanced_backoffs(key_configured: bool) -> &'static [u64] {
    if key_configured {
        &ENHANCED_RETRY_BACKOFFS_SECS
    } else {
        &[]
    }
}

/// A wallet's flows plus the producer that supplied them.
pub struct FetchedFlows {
    pub flows: Vec<TxFlow>,
    pub source: &'static str,
}

/// Fetch a wallet's swap flows: Helius enhanced first — in keyed
/// mode, retried with backoff, because a single transient failure
/// (429, 5xx, timeout) must not silently substitute the
/// 40-signature all-types RPC window for the 100-SWAP enhanced
/// window — raw-RPC fallback second. Every fallback firing is
/// logged. `Err` only when both producers fail outright.
pub async fn fetch_wallet_flows(
    ds: &DataSources,
    wallet: &str,
    limit: usize,
) -> Result<FetchedFlows, String> {
    if ds.helius_key.is_some() {
        let backoffs = enhanced_backoffs(true);
        let mut retries_done = 0usize;
        loop {
            if let Some(txs) = ds.enhanced_swaps(wallet, limit).await {
                return Ok(FetchedFlows {
                    flows: flows_from_enhanced(&txs, wallet),
                    source: SOURCE_HELIUS_ENHANCED,
                });
            }
            match backoffs.get(retries_done) {
                Some(secs) => {
                    tokio::time::sleep(Duration::from_secs(*secs)).await;
                    retries_done += 1;
                }
                None => break,
            }
        }
        eprintln!(
            "[smart402] enhanced path failed for wallet {} after {} retries; using the public-RPC fallback window",
            wallet, retries_done
        );
    } else {
        eprintln!(
            "[smart402] no Helius key configured; wallet {} served from the public-RPC fallback window (primary path in keyless mode)",
            wallet
        );
    }
    match flows_from_rpc(ds, wallet, limit).await {
        Some(flows) => Ok(FetchedFlows {
            flows,
            source: SOURCE_RPC_FALLBACK,
        }),
        None => Err(
            "Upstream swap history unavailable (Helius enhanced API and public RPC both failed)."
                .to_string(),
        ),
    }
}

// ===========================================================================
// Average-cost PnL engine (pure — unit-tested, benchmark-verified)
// ===========================================================================
#[derive(Debug, Clone, Default)]
pub struct Position {
    pub qty: f64,
    pub cost_sol: f64,
    pub realized_sol: f64,
    pub cycle_realized_sol: f64,
    pub closed_cycles: u64,
    pub winning_cycles: u64,
}

#[derive(Debug, Clone, Default)]
pub struct WalletStats {
    pub swaps: u64,
    pub priced_trades: u64,
    pub buys: u64,
    pub sells: u64,
    pub realized_pnl_sol: f64,
    pub closed_round_trips: u64,
    pub win_rate: Option<f64>,
    pub last_active_unix: i64,
    pub first_active_unix: i64,
    pub per_mint_realized: Vec<(String, f64)>,
    pub open_positions: Vec<(String, f64, f64)>, // (mint, qty, cost_sol)
    pub score: f64,
}

/// One priced trade extracted from a flow (used by the feed and the
/// token view as well as the engine).
#[derive(Debug, Clone)]
pub struct PricedTrade {
    pub mint: String,
    pub side: &'static str, // "buy" | "sell"
    pub token_amount: f64,  // absolute, token units
    pub sol_amount: f64,    // absolute SOL-denominated leg (SOL leg plus
    // USD-stable legs converted at the snapshot SOL price — the one
    // documented deviation from METHOD.md §4, see SPEC-UNIFICATION.md)
    pub timestamp: i64,
    pub signature: String,
}

/// Extract the priced trade from a flow, if any. A flow is priced for
/// token T when T's delta is nonzero AND a SOL or USD-stable leg moved
/// the other way. Stablecoin mints themselves are never the priced
/// token (curation METHOD.md §4, deviation D4). With several
/// non-SOL/stable tokens moving, the one with the largest absolute
/// unit delta is the attributed token (the rest are ignored for PnL —
/// documented approximation; in practice aggregator routes net
/// through wSOL so one token dominates).
pub fn priced_trade(flow: &TxFlow, sol_price_usd: f64) -> Option<PricedTrade> {
    let sol = flow.sol_delta();
    let stable = flow.stable_delta_usd();
    let leg_sol = sol + if sol_price_usd > 0.0 {
        stable / sol_price_usd
    } else {
        0.0
    };
    if leg_sol.abs() < 1e-9 {
        return None;
    }
    let mut best: Option<(String, f64)> = None;
    for (mint, raw, decimals) in &flow.deltas {
        if mint == WSOL_MINT || is_stable(mint) {
            continue;
        }
        let amount = (*raw as f64) / 10f64.powi(*decimals as i32);
        if amount == 0.0 {
            continue;
        }
        if best
            .as_ref()
            .map(|(_, a)| amount.abs() > a.abs())
            .unwrap_or(true)
        {
            best = Some((mint.clone(), amount));
        }
    }
    let (mint, amount) = best?;
    // Buy: token in, leg out. Sell: token out, leg in.
    if amount > 0.0 && leg_sol < 0.0 {
        Some(PricedTrade {
            mint,
            side: "buy",
            token_amount: amount,
            sol_amount: -leg_sol,
            timestamp: flow.timestamp,
            signature: flow.signature.clone(),
        })
    } else if amount < 0.0 && leg_sol > 0.0 {
        Some(PricedTrade {
            mint,
            side: "sell",
            token_amount: -amount,
            sol_amount: leg_sol,
            timestamp: flow.timestamp,
            signature: flow.signature.clone(),
        })
    } else {
        None
    }
}

/// Run average-cost accounting over flows (any order — the engine
/// sorts by timestamp ascending itself), under the governing
/// curation spec (METHOD.md §4): a round trip closes when the
/// remaining position is <= 5% of its peak quantity, and sells
/// without a buy inside the window are excluded from PnL (no cost
/// basis).
pub fn compute_wallet_stats(flows: &[TxFlow], sol_price_usd: f64, now_unix: i64) -> WalletStats {
    let mut sorted: Vec<&TxFlow> = flows.iter().collect();
    sorted.sort_by_key(|f| f.timestamp);
    let mut positions: HashMap<String, Position> = HashMap::new();
    let mut peak_qty: HashMap<String, f64> = HashMap::new();
    let mut st = WalletStats::default();
    st.first_active_unix = sorted.first().map(|f| f.timestamp).unwrap_or(0);
    st.last_active_unix = sorted.last().map(|f| f.timestamp).unwrap_or(0);
    st.swaps = sorted.len() as u64;
    for flow in &sorted {
        let trade = match priced_trade(flow, sol_price_usd) {
            Some(t) => t,
            None => continue,
        };
        st.priced_trades += 1;
        let pos = positions.entry(trade.mint.clone()).or_default();
        if trade.side == "buy" {
            st.buys += 1;
            pos.qty += trade.token_amount;
            pos.cost_sol += trade.sol_amount;
            let peak = peak_qty.entry(trade.mint.clone()).or_insert(0.0);
            if pos.qty > *peak {
                *peak = pos.qty;
            }
        } else {
            st.sells += 1;
            // Curation basis rule (METHOD.md §4, curate.py
            // `analyze_wallet`): a position at or below the 1e-12
            // dust epsilon has no tracked basis.
            if pos.qty > 1e-12 {
                let avg_cost = pos.cost_sol / pos.qty;
                let closed_qty = trade.token_amount.min(pos.qty);
                let realized = trade.sol_amount * (closed_qty / trade.token_amount)
                    - avg_cost * closed_qty;
                pos.realized_sol += realized;
                pos.cycle_realized_sol += realized;
                pos.cost_sol -= avg_cost * closed_qty;
                pos.qty -= closed_qty;
                let peak = peak_qty.get(&trade.mint).copied().unwrap_or(0.0);
                if pos.qty <= peak * 0.05 {
                    pos.closed_cycles += 1;
                    if pos.cycle_realized_sol > 0.0 {
                        pos.winning_cycles += 1;
                    }
                    pos.cycle_realized_sol = 0.0;
                    pos.qty = 0.0;
                    pos.cost_sol = 0.0;
                    peak_qty.insert(trade.mint.clone(), 0.0);
                }
            }
            // else: sell with no buy inside the window (position
            // opened before the window, no tracked cost basis) —
            // EXCLUDED from PnL entirely under the curation method
            // (METHOD.md §4): the sell still counts in `sells` and
            // `priced_trades` (curate.py increments its sell count
            // before the same basis check), but it books no
            // proceeds, no cycle PnL and no round trip. Counting the
            // proceeds at zero basis, as the product did before the
            // unification, fabricates profit out of the window
            // boundary.
        }
    }
    let mut wins = 0u64;
    let mut cycles = 0u64;
    for (mint, pos) in &positions {
        st.realized_pnl_sol += pos.realized_sol;
        wins += pos.winning_cycles;
        cycles += pos.closed_cycles;
        st.per_mint_realized.push((mint.clone(), pos.realized_sol));
        if pos.qty > 0.0 {
            st.open_positions
                .push((mint.clone(), pos.qty, pos.cost_sol));
        }
    }
    st.closed_round_trips = cycles;
    st.win_rate = if cycles > 0 {
        Some(wins as f64 / cycles as f64)
    } else {
        None
    };
    st.per_mint_realized
        .sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    // Documented score (0–100): realized PnL 40 (full at +50 SOL in
    // window, floored at 0), win rate 35, activity 15 (full at 100
    // priced trades), recency 10 (<=2d: 10, <=7d: 7, <=14d: 4, else 1;
    // no closed cycles caps the total at 55 — an unproven wallet
    // cannot score as proven).
    let pnl_pts = (st.realized_pnl_sol.max(0.0) / 50.0).min(1.0) * 40.0;
    let win_pts = st.win_rate.unwrap_or(0.0) * 35.0;
    let act_pts = (st.priced_trades as f64 / 100.0).min(1.0) * 15.0;
    let age_days = if st.last_active_unix > 0 {
        ((now_unix - st.last_active_unix).max(0) as f64) / 86_400.0
    } else {
        999.0
    };
    let rec_pts = if age_days <= 2.0 {
        10.0
    } else if age_days <= 7.0 {
        7.0
    } else if age_days <= 14.0 {
        4.0
    } else {
        1.0
    };
    let mut score = pnl_pts + win_pts + act_pts + rec_pts;
    if cycles == 0 {
        score = score.min(55.0);
    }
    st.score = (score * 10.0).round() / 10.0;
    st
}

// ===========================================================================
// Prices + token metadata (DexScreener, keyless, cached)
// ===========================================================================
pub struct TokenMeta {
    pub symbol: Option<String>,
    pub price_usd: Option<f64>,
}

/// DexScreener metadata for one mint: highest-liquidity Solana pair
/// where the mint is the base token. Cached 300s by the caller.
pub async fn fetch_token_meta(mint: &str) -> TokenMeta {
    let url = format!("https://api.dexscreener.com/latest/dex/tokens/{}", mint);
    let v = match http_get_json(&url).await {
        Some(v) => v,
        None => {
            return TokenMeta {
                symbol: None,
                price_usd: None,
            }
        }
    };
    let mut best: Option<(f64, TokenMeta)> = None;
    if let Some(pairs) = v.get("pairs").and_then(Value::as_array) {
        for p in pairs {
            if p.get("chainId").and_then(Value::as_str) != Some("solana") {
                continue;
            }
            if p.pointer("/baseToken/address").and_then(Value::as_str) != Some(mint) {
                continue;
            }
            let liq = p
                .pointer("/liquidity/usd")
                .and_then(Value::as_f64)
                .unwrap_or(0.0);
            let meta = TokenMeta {
                symbol: p
                    .pointer("/baseToken/symbol")
                    .and_then(Value::as_str)
                    .map(|s| s.to_string()),
                price_usd: p.get("priceUsd").and_then(|x| {
                    x.as_f64()
                        .or_else(|| x.as_str().and_then(|s| s.parse::<f64>().ok()))
                }),
            };
            if best.as_ref().map(|(l, _)| liq > *l).unwrap_or(true) {
                best = Some((liq, meta));
            }
        }
    }
    best.map(|(_, m)| m).unwrap_or(TokenMeta {
        symbol: None,
        price_usd: None,
    })
}

pub async fn token_meta_cached(cache: &TtlCache, mint: &str) -> TokenMeta {
    let key = format!("meta:{}", mint);
    if let Some(v) = cache.get_fresh(&key, Duration::from_secs(300)).await {
        return TokenMeta {
            symbol: v.get("symbol").and_then(Value::as_str).map(|s| s.to_string()),
            price_usd: v.get("priceUsd").and_then(Value::as_f64),
        };
    }
    let meta = fetch_token_meta(mint).await;
    cache
        .put(
            &key,
            json!({ "symbol": meta.symbol, "priceUsd": meta.price_usd }),
        )
        .await;
    meta
}

/// Current SOL/USD price, cached 60s. Primary source: the deepest
/// DexScreener USDC pair quoted in wSOL (SOL = priceUsd / priceNative
/// of USDC) — a major SOL/USDC pool, not a thin wSOL-base listing.
/// Fallback: the wSOL-base pair method of fetch_token_meta.
pub async fn sol_price_usd(cache: &TtlCache) -> Option<f64> {
    if let Some(v) = cache.get_fresh("solprice", Duration::from_secs(60)).await {
        return v.as_f64();
    }
    let url = format!(
        "https://api.dexscreener.com/latest/dex/tokens/{}",
        USDC_MINT
    );
    if let Some(v) = http_get_json(&url).await {
        let mut best: Option<(f64, f64)> = None; // (liquidity, sol price)
        if let Some(pairs) = v.get("pairs").and_then(Value::as_array) {
            for p in pairs {
                if p.get("chainId").and_then(Value::as_str) != Some("solana") {
                    continue;
                }
                if p.pointer("/quoteToken/address").and_then(Value::as_str) != Some(WSOL_MINT) {
                    continue;
                }
                let liq = p
                    .pointer("/liquidity/usd")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0);
                let usd = p.get("priceUsd").and_then(|x| {
                    x.as_f64()
                        .or_else(|| x.as_str().and_then(|s| s.parse::<f64>().ok()))
                });
                let native = p.get("priceNative").and_then(|x| {
                    x.as_f64()
                        .or_else(|| x.as_str().and_then(|s| s.parse::<f64>().ok()))
                });
                if let (Some(u), Some(n)) = (usd, native) {
                    if n > 0.0 && best.as_ref().map(|(l, _)| liq > *l).unwrap_or(true) {
                        best = Some((liq, u / n));
                    }
                }
            }
        }
        if let Some((_, price)) = best {
            if price > 0.0 {
                cache.put("solprice", json!(price)).await;
                return Some(price);
            }
        }
    }
    let meta = fetch_token_meta(WSOL_MINT).await;
    if let Some(p) = meta.price_usd {
        cache.put("solprice", json!(p)).await;
        return Some(p);
    }
    None
}

// ===========================================================================
// Curated dataset (produced by curation/ pipeline; see METHOD.md)
// ===========================================================================
#[derive(Debug, Clone)]
pub struct CuratedWallet {
    pub address: String,
    pub realized_pnl_sol: f64,
    pub realized_pnl_usd: f64,
    pub win_rate: Option<f64>,
    pub round_trips: u64,
    pub swaps: u64,
    pub score: f64,
    pub last_active_unix: i64,
}

#[derive(Debug, Clone, Default)]
pub struct CuratedDataset {
    pub generated_at: String,
    pub window_days: u64,
    pub sol_price_usd: f64,
    pub wallets: Vec<CuratedWallet>,
}

pub fn dataset_from_json(v: &Value) -> Option<CuratedDataset> {
    let arr = v.get("wallets")?.as_array()?;
    let mut wallets = Vec::new();
    for w in arr {
        let address = w.get("address")?.as_str()?.to_string();
        if !is_solana_address(&address) {
            continue;
        }
        // Score at snapshot time: recompute with the same documented
        // formula inputs the curation pipeline recorded (win rate,
        // round trips, realized PnL, swaps, last activity) — the
        // snapshot JSON carries raw stats; the score shown is the
        // engine's, computed by compute_wallet_stats live for the
        // wallet-score endpoint; here we keep the snapshot's own
        // `score` field when present.
        wallets.push(CuratedWallet {
            address,
            realized_pnl_sol: w
                .get("realized_pnl_sol")
                .and_then(Value::as_f64)
                .unwrap_or(0.0),
            realized_pnl_usd: w
                .get("realized_pnl_usd")
                .and_then(Value::as_f64)
                .unwrap_or(0.0),
            win_rate: w.get("win_rate").and_then(Value::as_f64),
            round_trips: w.get("round_trips").and_then(Value::as_u64).unwrap_or(0),
            swaps: w.get("swaps").and_then(Value::as_u64).unwrap_or(0),
            score: w.get("score").and_then(Value::as_f64).unwrap_or(0.0),
            last_active_unix: w
                .get("last_active_unix")
                .and_then(Value::as_i64)
                .unwrap_or(0),
        });
    }
    Some(CuratedDataset {
        generated_at: v
            .get("generated_at")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        window_days: v.get("window_days").and_then(Value::as_u64).unwrap_or(30),
        sol_price_usd: v
            .get("sol_price_usd")
            .and_then(Value::as_f64)
            .unwrap_or(0.0),
        wallets,
    })
}

/// Load the curated dataset from the first existing candidate path
/// (env SMART402_CURATED_FILE wins; then ./curated-wallets.json next
/// to the executable, in the CWD, and in the crate directory).
pub fn load_dataset() -> CuratedDataset {
    let mut candidates: Vec<std::path::PathBuf> = Vec::new();
    if let Ok(p) = std::env::var("SMART402_CURATED_FILE") {
        if !p.trim().is_empty() {
            candidates.push(std::path::PathBuf::from(p.trim()));
        }
    }
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            candidates.push(dir.join("curated-wallets.json"));
        }
    }
    candidates.push(std::path::PathBuf::from("curated-wallets.json"));
    candidates.push(
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("curated-wallets.json"),
    );
    candidates.push(
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("curation/curated-wallets.json"),
    );
    for path in candidates {
        if let Ok(text) = std::fs::read_to_string(&path) {
            if let Ok(v) = serde_json::from_str::<Value>(&text) {
                if let Some(ds) = dataset_from_json(&v) {
                    return ds;
                }
            }
        }
    }
    CuratedDataset::default()
}

// ===========================================================================
// Shared flow fetching with cache (the quota shield)
// ===========================================================================
/// Flows for a wallet plus their provenance (`dataSource`). Cached
/// per (wallet, limit bucket): feed uses a small bucket, score/token
/// views a larger one; both share entries when the bucket matches.
/// The cache envelope stores the source next to the flows, tagged at
/// fetch time, so a cached fallback answer keeps reporting
/// `rpc-fallback` for its whole TTL instead of losing its marking.
pub struct WalletFlows {
    pub flows: Arc<Vec<TxFlow>>,
    pub source: &'static str,
}

pub async fn flows_cached(
    ds: &DataSources,
    cache: &TtlCache,
    wallet: &str,
    limit: usize,
    ttl_secs: u64,
) -> Result<WalletFlows, String> {
    let key = format!("flows:{}:{}", wallet, limit);
    if let Some(v) = cache.get_fresh(&key, Duration::from_secs(ttl_secs)).await {
        let source = match v.get("source").and_then(Value::as_str) {
            Some(s) if s == SOURCE_RPC_FALLBACK => Some(SOURCE_RPC_FALLBACK),
            Some(s) if s == SOURCE_HELIUS_ENHANCED => Some(SOURCE_HELIUS_ENHANCED),
            _ => None,
        };
        if let (Some(source), Some(arr)) = (source, v.get("flows")) {
            if let Ok(flows) = serde_json::from_value::<Vec<FlowJson>>(arr.clone()) {
                return Ok(WalletFlows {
                    flows: Arc::new(flows.into_iter().map(TxFlow::from).collect()),
                    source,
                });
            }
        }
    }
    let fetched = fetch_wallet_flows(ds, wallet, limit).await?;
    let stored: Vec<FlowJson> = fetched.flows.iter().map(FlowJson::from).collect();
    cache
        .put(
            &key,
            json!({
                "source": fetched.source,
                "flows": serde_json::to_value(&stored).unwrap_or(Value::Null),
            }),
        )
        .await;
    Ok(WalletFlows {
        flows: Arc::new(fetched.flows),
        source: fetched.source,
    })
}

#[derive(serde::Serialize, serde::Deserialize)]
struct FlowJson {
    signature: String,
    timestamp: i64,
    deltas: Vec<(String, i128, u32)>,
    native_lamports: i128,
}

impl From<&TxFlow> for FlowJson {
    fn from(f: &TxFlow) -> Self {
        FlowJson {
            signature: f.signature.clone(),
            timestamp: f.timestamp,
            deltas: f.deltas.clone(),
            native_lamports: f.native_lamports,
        }
    }
}

impl From<FlowJson> for TxFlow {
    fn from(f: FlowJson) -> Self {
        TxFlow {
            signature: f.signature,
            timestamp: f.timestamp,
            deltas: f.deltas,
            native_lamports: f.native_lamports,
        }
    }
}

fn now_unix() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn round_to(x: f64, places: i32) -> f64 {
    let m = 10f64.powi(places);
    (x * m).round() / m
}

// ===========================================================================
// Endpoint builders
// ===========================================================================
/// POST /api/wallet-score — PnL + score for any Solana wallet, from
/// its last ~100 swaps, plus open positions with known cost basis.
pub async fn build_wallet_score(
    ds: &DataSources,
    cache: &TtlCache,
    wallet: &str,
) -> Result<Value, String> {
    let sol_price = sol_price_usd(cache).await.unwrap_or(0.0);
    let wf = flows_cached(ds, cache, wallet, 100, 300).await?;
    let now = now_unix();
    let stats = compute_wallet_stats(&wf.flows, sol_price, now);
    // Open positions: current token balances for mints with a tracked
    // cost basis, valued at live prices (top 10 by USD value).
    let mut open: Vec<Value> = Vec::new();
    if !stats.open_positions.is_empty() {
        if let Some(holdings) = token_holdings(ds, wallet, None).await {
            for (mint, qty, cost_sol) in stats.open_positions.iter().take(24) {
                let held = holdings.get(mint).copied().unwrap_or(0.0);
                if held <= 0.0 {
                    continue;
                }
                let meta = token_meta_cached(cache, mint).await;
                let value_usd = meta.price_usd.map(|p| held * p);
                let unrealized_sol = match (meta.price_usd, sol_price) {
                    (Some(p), sp) if sp > 0.0 => {
                        let qty_valued = held.min(*qty);
                        Some(qty_valued * p / sp - cost_sol * (qty_valued / qty.max(1e-12)))
                    }
                    _ => None,
                };
                open.push(json!({
                    "token": mint,
                    "symbol": meta.symbol,
                    "amount": round_to(held, 6),
                    "avgCostSolPerToken": if *qty > 0.0 { json!(round_to(cost_sol / qty, 10)) } else { Value::Null },
                    "valueUsd": value_usd.map(|v| round_to(v, 2)),
                    "unrealizedPnlSol": unrealized_sol.map(|v| round_to(v, 4)),
                }));
                if open.len() >= 10 {
                    break;
                }
            }
        }
    }
    Ok(json!({
        "wallet": wallet,
        "windowSwaps": stats.swaps,
        "pricedTrades": stats.priced_trades,
        "buys": stats.buys,
        "sells": stats.sells,
        "realizedPnlSol": round_to(stats.realized_pnl_sol, 4),
        "realizedPnlUsd": if sol_price > 0.0 { json!(round_to(stats.realized_pnl_sol * sol_price, 2)) } else { Value::Null },
        "winRate": stats.win_rate.map(|w| round_to(w, 3)),
        "closedRoundTrips": stats.closed_round_trips,
        "score": stats.score,
        "scoreMethod": "0-100: realized PnL 40 (full at +50 SOL/window), win rate 35, activity 15 (full at 100 priced trades), recency 10; wallets with no closed round-trip are capped at 55. Average-cost accounting in SOL over the sampled window under the governing curation method (METHOD.md §4); USD-stable legs valued at the snapshot SOL price (documented deviation from METHOD.md §4, see the published spec note).",
        "lastActiveUnix": stats.last_active_unix,
        "firstActiveUnix": stats.first_active_unix,
        "solPriceUsd": if sol_price > 0.0 { json!(round_to(sol_price, 2)) } else { Value::Null },
        "topTokensByRealizedPnl": stats.per_mint_realized.iter().take(5).map(|(m, p)| json!({ "token": m, "realizedPnlSol": round_to(*p, 4) })).collect::<Vec<_>>(),
        "openPositions": open,
        "dataSource": wf.source,
        "method": "Average-cost PnL over the wallet's most recent 100 SWAP transactions (Helius enhanced, retried on failure; the public-RPC fallback samples 40, and any response it serves is marked in the dataSource field), under the governing curation method (METHOD.md §4): the SOL leg is the wSOL delta when present, otherwise the native flow; a round trip closes at <=5% of its peak quantity; sells of positions opened before the window are excluded (no cost basis in the window). Token-to-token swaps with no SOL/stable leg are counted as swaps but excluded from PnL.",
    }))
}

/// Current SPL holdings of a wallet: mint -> amount in token units.
/// Uses getTokenAccountsByOwner over both token programs. With `only`
/// set, queries that mint directly (cheaper). None on total failure.
pub async fn token_holdings(
    ds: &DataSources,
    wallet: &str,
    only: Option<&str>,
) -> Option<HashMap<String, f64>> {
    let mut out: HashMap<String, f64> = HashMap::new();
    let filters: Vec<Value> = match only {
        Some(mint) => vec![json!({ "mint": mint })],
        None => vec![
            json!({ "programId": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA" }),
            json!({ "programId": "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb" }),
        ],
    };
    let mut any_ok = false;
    for filter in filters {
        let res = ds
            .rpc_call(
                "getTokenAccountsByOwner",
                json!([wallet, filter, { "encoding": "jsonParsed" }]),
            )
            .await;
        if let Some(res) = res {
            any_ok = true;
            if let Some(accounts) = res.get("value").and_then(Value::as_array) {
                for acc in accounts {
                    let info = match acc.pointer("/account/data/parsed/info") {
                        Some(i) => i,
                        None => continue,
                    };
                    let mint = match info.get("mint").and_then(Value::as_str) {
                        Some(m) => m.to_string(),
                        None => continue,
                    };
                    let amount = info
                        .pointer("/tokenAmount/uiAmount")
                        .and_then(Value::as_f64)
                        .unwrap_or(0.0);
                    if amount > 0.0 {
                        *out.entry(mint).or_insert(0.0) += amount;
                    }
                }
            }
        }
    }
    if any_ok {
        Some(out)
    } else {
        None
    }
}

/// Bounded concurrency for the per-wallet upstream fan-out in the
/// multi-wallet builders (feed, token view). These builders used to
/// walk the curated set strictly sequentially: one wallet's Helius
/// enhanced fetch (~1–4 s; 15 s curl timeout; up to ~20 s of retry
/// backoff under throttling) plus its holdings RPC, times 36
/// wallets, put a cold response at ~36–180 s — at or past the 60 s
/// endpoint budget and far past a typical agent client's patience
/// (~15 s). Paid token-smart-money calls were abandoned mid-flight
/// by the buyer (Caddy 499 at 14.6 s, twice, 2026-12-07/08) after
/// their payments had already settled. See
/// hidden_files/delivery-bug-fix-20261208.md. (Ported from the
/// production Smart402 delivery fix, 2026-12-08.)
const WALLET_FANOUT_CONCURRENCY: usize = 12;

/// Per-wallet deadline inside the multi-wallet builders. A wallet
/// whose upstream work has not finished within this bound degrades
/// exactly like a wallet whose fetch failed outright (skipped in
/// the token view; not counted as served in the feed) instead of
/// stalling the whole response. Together with
/// WALLET_FANOUT_CONCURRENCY this caps the fan-out at
/// ceil(wallets / concurrency) * deadline = 45 s < the 60 s
/// endpoint budget even if every upstream call hangs to its own
/// timeout.
const WALLET_TASK_DEADLINE_SECS: u64 = 15;

/// The feed's endpoint budget is 45 s (not 60 s), so its
/// per-wallet deadline is tighter: 3 waves * 12 s = 36 s < 45 s.
/// (With 15 s the feed could still be killed whole by its own
/// budget when a burst of earlier calls had tripped the upstream
/// rate window — observed live 2026-12-08: feed 502 at exactly
/// 45.0 s right after a 108-call enhanced burst, vs 200 in 6.5 s
/// in a quiet window.)
const FEED_TASK_DEADLINE_SECS: u64 = 12;

/// POST /api/smart-money-feed — recent significant trades by the
/// curated smart wallets, newest first. Long Tail Option A: each
/// returned entry gains a `market` object (batch CoinGecko price +
/// 24h change, attributed `market_data_by: "CoinGecko API"`) when
/// `cg` is provided and CoinGecko has the mint; on any CoinGecko
/// failure the entry's market is null and the rest of the response
/// is exactly as before.
pub async fn build_smart_feed(
    ds: &DataSources,
    cache: &TtlCache,
    dataset: &CuratedDataset,
    limit: usize,
    min_usd: f64,
    cg: Option<&coingecko::CoinGeckoClient>,
) -> Result<Value, String> {
    if dataset.wallets.is_empty() {
        return Err(
            "Curated wallet dataset is not installed on this instance (curation snapshot missing); the feed cannot be served honestly."
                .to_string(),
        );
    }
    let mut entries: Vec<Value> = Vec::new();
    let mut wallets_served = 0u64;
    let mut any_fallback = false;
    // Fetch all wallets' flows with bounded concurrency + a
    // per-wallet deadline (see WALLET_FANOUT_CONCURRENCY), then
    // merge in dataset order exactly as the sequential loop did.
    let feed_addresses: Vec<String> =
        dataset.wallets.iter().map(|w| w.address.clone()).collect();
    let feed_jobs = feed_addresses.into_iter().enumerate().map(|(idx, address)| {
        async move {
            let outcome = tokio::time::timeout(
                Duration::from_secs(FEED_TASK_DEADLINE_SECS),
                flows_cached(ds, cache, &address, 15, 120),
            )
            .await;
            (idx, outcome)
        }
    });
    // The SOL price is only needed at merge time; fetch it
    // concurrently with the fan-out instead of serially before it.
    let feed_collect = futures_util::stream::iter(feed_jobs)
        .buffer_unordered(WALLET_FANOUT_CONCURRENCY)
        .collect::<Vec<_>>();
    let (mut feed_fetched, feed_sol_price) =
        tokio::join!(feed_collect, sol_price_usd(cache));
    let sol_price = feed_sol_price.unwrap_or(0.0);
    feed_fetched.sort_by_key(|(idx, _)| *idx);
    for (idx, outcome) in feed_fetched {
        let w = &dataset.wallets[idx];
        let wf = match outcome {
            Ok(Ok(f)) => f,
            _ => continue,
        };
        wallets_served += 1;
        if wf.source == SOURCE_RPC_FALLBACK {
            any_fallback = true;
        }
        for flow in wf.flows.iter() {
            if let Some(t) = priced_trade(flow, sol_price) {
                let usd = t.sol_amount * sol_price;
                if sol_price > 0.0 && usd < min_usd {
                    continue;
                }
                entries.push(json!({
                    "wallet": w.address,
                    "walletScore": w.score,
                    "side": t.side,
                    "token": t.mint,
                    "tokenAmount": round_to(t.token_amount, 4),
                    "solAmount": round_to(t.sol_amount, 4),
                    "usdAmount": round_to(usd, 2),
                    "timestamp": t.timestamp,
                    "signature": t.signature,
                }));
            }
        }
    }
    entries.sort_by_key(|e| -e.get("timestamp").and_then(Value::as_i64).unwrap_or(0));
    // Symbols for the tokens that made the cut (bounded lookups).
    let total = entries.len();
    entries.truncate(limit);
    // Long Tail Option A: CoinGecko market context per entry — ONE
    // batch price call for the distinct mints on the returned page.
    // Runs only here, inside the serve path (never on a 402), and
    // any failure degrades each entry to `market: null`.
    if let Some(cg) = cg {
        let mut mints: Vec<String> = Vec::new();
        for e in &entries {
            if let Some(m) = e.get("token").and_then(Value::as_str) {
                if !mints.iter().any(|x| x == m) {
                    mints.push(m.to_string());
                }
            }
        }
        if !mints.is_empty() {
            let prices = cg.prices(&mints).await;
            for e in entries.iter_mut() {
                let mint = e
                    .get("token")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let market = match prices.get(&mint) {
                    Some(&(p, c)) => coingecko::feed_market_json(p, c),
                    None => Value::Null,
                };
                if let Some(obj) = e.as_object_mut() {
                    obj.insert("market".into(), market);
                }
            }
        }
    }
    // The distinct-mint set (first 12, in entry order) is computed
    // exactly as before, but the meta lookups now run with bounded
    // concurrency instead of sequentially — they were a serial
    // DexScreener tail on an already-fanned-out request. The merge
    // preserves the original semantics exactly: `symbol` is
    // inserted only on the first entry of each distinct mint.
    let mut seen: Vec<String> = Vec::new();
    for e in entries.iter() {
        let mint = e
            .get("token")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if !mint.is_empty() && !seen.contains(&mint) && seen.len() < 12 {
            seen.push(mint);
        }
    }
    let meta_jobs = seen.into_iter().map(|mint| async move {
        let meta = token_meta_cached(cache, &mint).await;
        (mint, meta.symbol)
    });
    let metas: HashMap<String, Option<String>> = futures_util::stream::iter(meta_jobs)
        .buffer_unordered(WALLET_FANOUT_CONCURRENCY)
        .collect()
        .await;
    let mut merged: Vec<String> = Vec::new();
    for e in entries.iter_mut() {
        let mint = e
            .get("token")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if !mint.is_empty() && !merged.contains(&mint) {
            if let Some(symbol) = metas.get(&mint) {
                merged.push(mint);
                if let Some(obj) = e.as_object_mut() {
                    obj.insert(
                        "symbol".into(),
                        symbol.clone().map(Value::from).unwrap_or(Value::Null),
                    );
                }
            }
        }
    }
    Ok(json!({
        "feed": entries,
        "returned": total.min(limit),
        "walletsTracked": dataset.wallets.len(),
        "walletsServed": wallets_served,
        "minUsd": min_usd,
        "solPriceUsd": if sol_price > 0.0 { json!(round_to(sol_price, 2)) } else { Value::Null },
        "curationSnapshotAt": dataset.generated_at,
        "dataSource": if any_fallback { SOURCE_RPC_FALLBACK } else { SOURCE_HELIUS_ENHANCED },
        "method": "Each curated wallet's 15 most recent swaps, priced trades only (SOL or USD-stable leg), filtered at the minUsd floor, merged newest-first. Flows are Helius enhanced (retried on failure); dataSource marks any response that used the public-RPC fallback for at least one wallet. Wallet set: see /api/smart-wallets and the published curation method.",
    }))
}

/// POST /api/token-smart-money — what the curated wallets are doing
/// in one token: window flows + current holders among the set.
/// Long Tail Option A: the response gains a `market` object (full
/// CoinGecko market context for the mint, attributed
/// `market_data_by: "CoinGecko API"`, with our computed
/// `liquidity_band`) when `cg` is provided and CoinGecko has usable
/// data; on any CoinGecko failure the field is null and the rest of
/// the response is exactly as before.
pub async fn build_token_smart_money(
    ds: &DataSources,
    cache: &TtlCache,
    dataset: &CuratedDataset,
    mint: &str,
    cg: Option<&coingecko::CoinGeckoClient>,
) -> Result<Value, String> {
    if dataset.wallets.is_empty() {
        return Err(
            "Curated wallet dataset is not installed on this instance (curation snapshot missing); the token view cannot be served honestly."
                .to_string(),
        );
    }
    let mut per_wallet: Vec<Value> = Vec::new();
    let (mut buys, mut sells) = (0u64, 0u64);
    let (mut buy_sol, mut sell_sol) = (0.0f64, 0.0f64);
    let mut holders = 0u64;
    let mut any_fallback = false;
    // Fetch every wallet's flows and holdings with bounded
    // concurrency + a per-wallet deadline (see
    // WALLET_FANOUT_CONCURRENCY), then aggregate in dataset order
    // exactly as the sequential loop did. Flows and holdings for a
    // wallet run concurrently (they are independent reads); a
    // wallet whose flows fail or whose work misses the deadline is
    // skipped whole — the same degradation as a fetch error before.
    // The flows TTL at this call site is 600 s (was 300 s): the
    // same 10-minute freshness the response already documents for
    // holdings, and it halves how often a buyer pays the cold-sweep
    // cost. (The cache entry is shared; each call site picks its
    // own freshness window on read.)
    let token_addresses: Vec<String> =
        dataset.wallets.iter().map(|w| w.address.clone()).collect();
    let token_jobs = token_addresses.into_iter().enumerate().map(|(idx, address)| {
        async move {
            let work = async {
                let flows_fut = flows_cached(ds, cache, &address, 100, 600);
                let holdings_fut = token_holdings_cached(ds, cache, &address, mint);
                tokio::join!(flows_fut, holdings_fut)
            };
            let outcome = tokio::time::timeout(
                Duration::from_secs(WALLET_TASK_DEADLINE_SECS),
                work,
            )
            .await;
            (idx, outcome)
        }
    });
    // SOL price and token meta are only needed at aggregation /
    // response time; fetch them concurrently with the fan-out
    // instead of serially before it.
    let token_collect = futures_util::stream::iter(token_jobs)
        .buffer_unordered(WALLET_FANOUT_CONCURRENCY)
        .collect::<Vec<_>>();
    let (mut token_fetched, token_sol_price, meta) = tokio::join!(
        token_collect,
        sol_price_usd(cache),
        token_meta_cached(cache, mint),
    );
    let sol_price = token_sol_price.unwrap_or(0.0);
    token_fetched.sort_by_key(|(idx, _)| *idx);
    for (idx, outcome) in token_fetched {
        let w = &dataset.wallets[idx];
        let (wf, holding) = match outcome {
            Ok((Ok(f), h)) => (f, h),
            _ => continue,
        };
        if wf.source == SOURCE_RPC_FALLBACK {
            any_fallback = true;
        }
        let flows = &wf.flows;
        let (mut wb, mut ws) = (0u64, 0u64);
        let (mut wbuy_sol, mut wsell_sol) = (0.0f64, 0.0f64);
        let mut last_ts = 0i64;
        let mut last_side = "";
        for flow in flows.iter() {
            if let Some(t) = priced_trade(flow, sol_price) {
                if t.mint != mint {
                    continue;
                }
                if t.side == "buy" {
                    wb += 1;
                    wbuy_sol += t.sol_amount;
                } else {
                    ws += 1;
                    wsell_sol += t.sol_amount;
                }
                if t.timestamp >= last_ts {
                    last_ts = t.timestamp;
                    last_side = t.side;
                }
            }
        }
        let held_amount = holding.unwrap_or(0.0);
        if held_amount > 0.0 {
            holders += 1;
        }
        if wb + ws > 0 || held_amount > 0.0 {
            buys += wb;
            sells += ws;
            buy_sol += wbuy_sol;
            sell_sol += wsell_sol;
            per_wallet.push(json!({
                "wallet": w.address,
                "walletScore": w.score,
                "buys": wb,
                "sells": ws,
                "buySol": round_to(wbuy_sol, 4),
                "sellSol": round_to(wsell_sol, 4),
                "netSol": round_to(wbuy_sol - wsell_sol, 4),
                "holding": round_to(held_amount, 4),
                "lastAction": if last_ts > 0 { json!({ "side": last_side, "timestamp": last_ts }) } else { Value::Null },
            }));
        }
    }
    per_wallet.sort_by(|a, b| {
        b.get("netSol")
            .and_then(Value::as_f64)
            .unwrap_or(0.0)
            .partial_cmp(&a.get("netSol").and_then(Value::as_f64).unwrap_or(0.0))
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    let mut out = json!({
        "token": mint,
        "symbol": meta.symbol,
        "priceUsd": meta.price_usd.map(|p| round_to(p, 8)),
        "walletsTracked": dataset.wallets.len(),
        "walletsActive": per_wallet.len(),
        "holdersAmongCurated": holders,
        "aggregate": {
            "buys": buys,
            "sells": sells,
            "buySol": round_to(buy_sol, 4),
            "sellSol": round_to(sell_sol, 4),
            "netSol": round_to(buy_sol - sell_sol, 4),
            "netUsd": if sol_price > 0.0 { json!(round_to((buy_sol - sell_sol) * sol_price, 2)) } else { Value::Null },
        },
        "wallets": per_wallet,
        "dataSource": if any_fallback { SOURCE_RPC_FALLBACK } else { SOURCE_HELIUS_ENHANCED },
        "windowNote": "Flows cover each curated wallet's most recent 100 swaps (Helius enhanced, retried on failure; dataSource marks any response that used the public-RPC fallback for at least one wallet); holdings are live balances at serve time (cached up to 10 minutes).",
        "curationSnapshotAt": dataset.generated_at,
    });
    // Option A enrichment (serve path only; failure -> market: null,
    // response otherwise unchanged).
    if let Some(cg) = cg {
        let market = cg.market_context(mint).await;
        if let Some(obj) = out.as_object_mut() {
            obj.insert(
                "market".into(),
                market.unwrap_or(Value::Null),
            );
        }
    }
    Ok(out)
}

async fn token_holdings_cached(
    ds: &DataSources,
    cache: &TtlCache,
    wallet: &str,
    mint: &str,
) -> Option<f64> {
    let key = format!("holding:{}:{}", wallet, mint);
    if let Some(v) = cache.get_fresh(&key, Duration::from_secs(600)).await {
        return v.as_f64();
    }
    let holdings = token_holdings(ds, wallet, Some(mint)).await?;
    let amount = holdings.get(mint).copied().unwrap_or(0.0);
    cache.put(&key, json!(amount)).await;
    Some(amount)
}

/// POST /api/smart-money-verdict — Long Tail Option B: one composed
/// answer for a token. The smart-money half is exactly the
/// token-smart-money computation (same window, same wallets); the
/// market half is the same CoinGecko context Option A attaches; the
/// verdict itself is the pure function in verdict.rs, labelled
/// `computed_by: "Smart402"`. When CoinGecko has no usable data the
/// verdict is null with a note — never fabricated.
pub async fn build_smart_money_verdict(
    ds: &DataSources,
    cache: &TtlCache,
    dataset: &CuratedDataset,
    mint: &str,
    cg: &coingecko::CoinGeckoClient,
) -> Result<Value, String> {
    let base = build_token_smart_money(ds, cache, dataset, mint, Some(cg)).await?;
    let agg = base.get("aggregate").cloned().unwrap_or(Value::Null);
    let g = |k: &str| agg.get(k).and_then(Value::as_f64).unwrap_or(0.0);
    let gu = |k: &str| agg.get(k).and_then(Value::as_u64).unwrap_or(0);
    let sm = verdict::SmartMoneySide {
        buys: gu("buys"),
        sells: gu("sells"),
        buy_sol: g("buySol"),
        sell_sol: g("sellSol"),
        net_sol: g("netSol"),
        net_usd: agg.get("netUsd").and_then(Value::as_f64),
        wallets_active: base
            .get("walletsActive")
            .and_then(Value::as_u64)
            .unwrap_or(0),
        holders: base
            .get("holdersAmongCurated")
            .and_then(Value::as_u64)
            .unwrap_or(0),
    };
    let market = base.get("market").cloned().unwrap_or(Value::Null);
    let verdict_block = match base.get("market") {
        Some(m) if !m.is_null() => verdict::compute_verdict(&sm, Some(m)),
        _ => verdict::compute_verdict(&sm, None),
    };
    let mut out = json!({
        "token": mint,
        "symbol": base.get("symbol").cloned().unwrap_or(Value::Null),
        "smartMoney": {
            "walletsTracked": base.get("walletsTracked").cloned().unwrap_or(Value::Null),
            "walletsActive": sm.wallets_active,
            "holdersAmongCurated": sm.holders,
            "aggregate": agg,
            "wallets": base.get("wallets").cloned().unwrap_or(json!([])),
            "dataSource": base.get("dataSource").cloned().unwrap_or(Value::Null),
        },
        "market": market,
        "verdict": verdict_block.get("verdict").cloned().unwrap_or(Value::Null),
        "computed_by": "Smart402",
        "basis": verdict_block.get("basis").cloned().unwrap_or(Value::Null),
        "curationSnapshotAt": base.get("curationSnapshotAt").cloned().unwrap_or(Value::Null),
        "method": "Verdict computed by Smart402 from two grounded halves: the curated set's live flows and holdings for this token (the /api/token-smart-money computation) and CoinGecko market context (price, volume, top-pool liquidity). Labels: ACCUMULATING / DISTRIBUTING on share-tested net flow, QUIET otherwise, ILLIQUID when the top pool cannot absorb a trade (which overrides any flow signal). Market data by CoinGecko API; the verdict and liquidity band are Smart402 computations, not CoinGecko fields.",
    });
    if let Some(note) = verdict_block.get("note") {
        if let Some(obj) = out.as_object_mut() {
            obj.insert("note".into(), note.clone());
        }
    }
    Ok(out)
}

/// POST /api/smart-wallets — the curated leaderboard (snapshot data,
/// no upstream calls; this is the free-trial endpoint).
pub fn build_smart_wallets(dataset: &CuratedDataset) -> Value {
    let mut wallets: Vec<Value> = dataset
        .wallets
        .iter()
        .map(|w| {
            json!({
                "wallet": w.address,
                "score": w.score,
                "realizedPnlSol": round_to(w.realized_pnl_sol, 4),
                "realizedPnlUsd": round_to(w.realized_pnl_usd, 2),
                "winRate": w.win_rate.map(|x| round_to(x, 3)),
                "closedRoundTrips": w.round_trips,
                "swaps": w.swaps,
                "lastActiveUnix": w.last_active_unix,
            })
        })
        .collect();
    wallets.sort_by(|a, b| {
        b.get("score")
            .and_then(Value::as_f64)
            .unwrap_or(0.0)
            .partial_cmp(&a.get("score").and_then(Value::as_f64).unwrap_or(0.0))
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    json!({
        "wallets": wallets,
        "count": wallets.len(),
        "snapshotAt": dataset.generated_at,
        "windowDays": dataset.window_days,
        "snapshotSolPriceUsd": dataset.sol_price_usd,
        "method": "Wallets are curated from on-chain evidence: repeated profitable round-trips over the trailing window (average-cost accounting in SOL), minimum round-trips, win rate and net PnL floors, anti-wash and diversification filters. Full method: the curation document published with the service (curation/METHOD.md in the public repo). Scores use the same documented 0-100 formula as /api/wallet-score.",
    })
}

// ===========================================================================
// Unit tests for the accounting engine (deterministic, offline)
// ===========================================================================
#[cfg(test)]
mod tests {
    use super::*;

    fn flow(ts: i64, deltas: Vec<(&str, i128, u32)>, native: i128) -> TxFlow {
        TxFlow {
            signature: format!("sig{}", ts),
            timestamp: ts,
            deltas: deltas
                .into_iter()
                .map(|(m, r, d)| (m.to_string(), r, d))
                .collect(),
            native_lamports: native,
        }
    }

    const TOK: &str = "TokenMint1111111111111111111111111111111111";

    #[test]
    fn buy_then_sell_full_cycle_is_a_winning_round_trip() {
        // Buy 100 TOK for 10 SOL (native), sell all for 15 SOL.
        let flows = vec![
            flow(1000, vec![(TOK, 100_000_000, 6)], -10_000_000_000),
            flow(2000, vec![(TOK, -100_000_000, 6)], 15_000_000_000),
        ];
        let st = compute_wallet_stats(&flows, 200.0, 3000);
        assert_eq!(st.buys, 1);
        assert_eq!(st.sells, 1);
        assert_eq!(st.closed_round_trips, 1);
        assert_eq!(st.win_rate, Some(1.0));
        assert!((st.realized_pnl_sol - 5.0).abs() < 1e-9);
        assert!(st.score > 40.0);
    }

    #[test]
    fn partial_sells_use_average_cost() {
        // Buy 100 for 10 SOL; sell 50 for 6 SOL (realized +1), sell
        // remaining 50 for 4 SOL (realized -1) -> net 0, cycle closes.
        let flows = vec![
            flow(1000, vec![(TOK, 100_000_000, 6)], -10_000_000_000),
            flow(2000, vec![(TOK, -50_000_000, 6)], 6_000_000_000),
            flow(3000, vec![(TOK, -50_000_000, 6)], 4_000_000_000),
        ];
        let st = compute_wallet_stats(&flows, 200.0, 4000);
        assert!((st.realized_pnl_sol - 0.0).abs() < 1e-9);
        assert_eq!(st.closed_round_trips, 1);
        assert_eq!(st.win_rate, Some(0.0));
    }

    #[test]
    fn unpriced_token_to_token_flow_is_counted_but_not_in_pnl() {
        let other = "OtherMint11111111111111111111111111111111111";
        let flows = vec![flow(
            1000,
            vec![(TOK, -100_000_000, 6), (other, 5_000_000, 6)],
            0,
        )];
        let st = compute_wallet_stats(&flows, 200.0, 2000);
        assert_eq!(st.swaps, 1);
        assert_eq!(st.priced_trades, 0);
        assert_eq!(st.realized_pnl_sol, 0.0);
    }

    #[test]
    fn stable_leg_buy_is_priced_via_snapshot_sol_price() {
        // Buy 100 TOK paying 2000 USDC; SOL at $200 -> cost 10 SOL.
        // NOTE: this is the one documented DEVIATION from the
        // curation method (METHOD.md §4 drops stable-paid trades
        // from PnL entirely). It is retained deliberately: on real
        // cached swap data the curation treatment misprices
        // mixed-leg trades at a dust SOL leg (phantom PnL on exit)
        // and drops ~20% of swaps outright. Evidence:
        // benchmark/SPEC-UNIFICATION.md.
        let flows = vec![flow(
            1000,
            vec![(TOK, 100_000_000, 6), (USDC_MINT, -2_000_000_000, 6)],
            0,
        )];
        let t = priced_trade(&flows[0], 200.0).unwrap();
        assert_eq!(t.side, "buy");
        assert!((t.sol_amount - 10.0).abs() < 1e-9);
    }

    #[test]
    fn round_trip_closes_at_five_percent_of_peak_not_before() {
        // Curation rule (METHOD.md §4): a round trip closes when the
        // remaining position is <= 5% of its peak. Buy 100, sell 94:
        // 6% remains -> still open. Sell 2 more: 4% remains -> closed.
        let open = vec![
            flow(1000, vec![(TOK, 100_000_000, 6)], -10_000_000_000),
            flow(2000, vec![(TOK, -94_000_000, 6)], 11_280_000_000),
        ];
        let st = compute_wallet_stats(&open, 200.0, 3000);
        assert_eq!(st.closed_round_trips, 0);
        assert_eq!(st.open_positions.len(), 1);
        assert!((st.open_positions[0].1 - 6.0).abs() < 1e-9);

        let mut closed = open.clone();
        closed.push(flow(3000, vec![(TOK, -2_000_000, 6)], 240_000_000));
        let st = compute_wallet_stats(&closed, 200.0, 4000);
        assert_eq!(st.closed_round_trips, 1);
        assert_eq!(st.win_rate, Some(1.0));
    }

    #[test]
    fn basis_less_sell_is_excluded_from_pnl_but_counted() {
        // Curation rule (METHOD.md §4): a sell with no buy inside
        // the window has no cost basis and is excluded from PnL —
        // but, exactly as in curate.py, it still counts as a sell
        // and as a priced trade.
        let flows = vec![flow(1000, vec![(TOK, -100_000_000, 6)], 15_000_000_000)];
        let st = compute_wallet_stats(&flows, 200.0, 2000);
        assert_eq!(st.swaps, 1);
        assert_eq!(st.priced_trades, 1);
        assert_eq!(st.sells, 1);
        assert_eq!(st.buys, 0);
        assert_eq!(st.realized_pnl_sol, 0.0);
        assert_eq!(st.closed_round_trips, 0);
        assert_eq!(st.win_rate, None);
    }

    #[test]
    fn basis_less_sell_does_not_leak_into_a_later_cycle() {
        // Sell first (no basis, +15 SOL — must book nothing), then a
        // full in-window cycle: buy 100 for 10, sell for 12 -> +2.
        // Under the pre-unification zero-basis rule the wallet would
        // show +17 and a phantom win basis.
        let flows = vec![
            flow(1000, vec![(TOK, -100_000_000, 6)], 15_000_000_000),
            flow(2000, vec![(TOK, 100_000_000, 6)], -10_000_000_000),
            flow(3000, vec![(TOK, -100_000_000, 6)], 12_000_000_000),
        ];
        let st = compute_wallet_stats(&flows, 200.0, 4000);
        assert!((st.realized_pnl_sol - 2.0).abs() < 1e-9);
        assert_eq!(st.closed_round_trips, 1);
        assert_eq!(st.win_rate, Some(1.0));
        assert_eq!(st.sells, 2);
    }

    #[test]
    fn sol_leg_is_wsol_delta_when_present_never_summed_with_native() {
        // Curation rule (METHOD.md §4): wSOL delta OR native flow,
        // never summed. Here the wallet paid 5 SOL from its wSOL
        // account while its native balance also moved -7 SOL
        // (wrap/unwrap + rent noise): the leg is 5 SOL, not 12.
        let flows = vec![flow(
            1000,
            vec![(TOK, 100_000_000, 6), (WSOL_MINT, -5_000_000_000, 9)],
            -7_000_000_000,
        )];
        let t = priced_trade(&flows[0], 200.0).unwrap();
        assert_eq!(t.side, "buy");
        assert!((t.sol_amount - 5.0).abs() < 1e-9);
    }

    const MPLX: &str = "METAewgxyPbgwsseH8T16a39CQ5VyVxZi9zXiDPY18m";
    const WRAP_WALLET: &str = "EEgQs4bs7LYSUq1n63Q23brnc9HQHDozkHe4XqCpCnca";

    /// Class-2 fixture (benchmark/GATE-DIAGNOSIS-3.md), in the
    /// shape of the real Raydium CLMM trade: a buy funded by
    /// wrapping 8 SOL inside the same transaction. The wrap never
    /// appears in `nativeTransfers` (only a 0.002 SOL platform
    /// transfer does) and the wallet's wSOL balance change nets to
    /// zero across the tx (wrap + spend; the +8 wSOL credit sits on
    /// the pool-side account), so the SOL leg must come from
    /// `nativeBalanceChange` with the fee added back: the balance
    /// fell 8.003005 SOL (8.0 wrap + 0.002 transfer + 0.001005 fee)
    /// and the wallet is the fee payer, giving a -8.002 SOL leg.
    fn wrap_funded_buy_tx() -> Value {
        json!({
            "signature": "wrapfundedbuyfixture",
            "timestamp": 1796000000,
            "transactionError": null,
            "fee": 1005000,
            "feePayer": WRAP_WALLET,
            "nativeTransfers": [
                { "fromUserAccount": WRAP_WALLET, "toUserAccount": "PlatformFee1111111111111111111111111111111", "amount": 2000000 }
            ],
            "accountData": [
                {
                    "account": WRAP_WALLET,
                    "nativeBalanceChange": -8_003_005_000i64,
                    "tokenBalanceChanges": [
                        { "userAccount": WRAP_WALLET, "mint": MPLX,
                          "rawTokenAmount": { "tokenAmount": "9828062384", "decimals": 6 } }
                    ]
                },
                {
                    "account": "CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK",
                    "nativeBalanceChange": 8_000_000_000i64,
                    "tokenBalanceChanges": [
                        { "userAccount": "CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK", "mint": WSOL_MINT,
                          "rawTokenAmount": { "tokenAmount": "8000000000", "decimals": 9 } }
                    ]
                }
            ]
        })
    }

    #[test]
    fn enhanced_wrap_funded_buy_prices_the_wrapped_sol_leg() {
        let txs = vec![wrap_funded_buy_tx()];
        let flows = flows_from_enhanced(&txs, WRAP_WALLET);
        assert_eq!(flows.len(), 1);
        let f = &flows[0];
        // No wSOL delta survives for the wallet, so sol_delta uses
        // the native leg: -8.003005 balance change + 0.001005 fee
        // added back = -8.002 SOL — not the 0.002 residual transfer
        // the nativeTransfers netting used to price it at.
        assert_eq!(f.native_lamports, -8_002_000_000);
        assert!((f.sol_delta() - -8.002).abs() < 1e-9);
        let t = priced_trade(f, 200.0).unwrap();
        assert_eq!(t.side, "buy");
        assert_eq!(t.mint, MPLX);
        assert!((t.sol_amount - 8.002).abs() < 1e-9);
        assert!((t.token_amount - 9828.062384).abs() < 1e-6);
    }

    #[test]
    fn enhanced_native_leg_adds_fee_back_only_when_wallet_pays_it() {
        // Same payload, but someone else paid the fee: the wallet's
        // balance change stands as-is (no add-back).
        let mut tx = wrap_funded_buy_tx();
        tx["feePayer"] = json!("OtherFeePayer1111111111111111111111111111");
        let txs = vec![tx];
        let flows = flows_from_enhanced(&txs, WRAP_WALLET);
        assert_eq!(flows.len(), 1);
        assert_eq!(flows[0].native_lamports, -8_003_005_000);
    }

    #[test]
    fn enhanced_retries_only_in_keyed_mode() {
        // The retry policy (GATE-DIAGNOSIS-3.md, Class 1): keyed
        // mode retries the enhanced path on a 1s/4s/15s backoff
        // before any fallback; keyless mode never retries (the
        // fallback is its primary path).
        assert_eq!(enhanced_backoffs(true), &[1, 4, 15]);
        assert!(enhanced_backoffs(false).is_empty());
    }

    #[test]
    fn extended_stable_set_usd1_is_cash_pyusd_leg_prices() {
        // METHOD.md §4 D4 set is USDC/USDT/USD1/PYUSD: a SOL->USD1
        // conversion is cash movement, never an alpha "buy of USD1".
        let flows = vec![flow(1000, vec![(USD1_MINT, 1_000_000_000, 6)], -10_000_000_000)];
        assert!(priced_trade(&flows[0], 200.0).is_none());
        // And a PYUSD-paid buy prices through the stable leg like a
        // USDC-paid one: pay 2000 PYUSD at SOL $200 -> 10 SOL basis.
        let flows = vec![flow(
            1000,
            vec![(TOK, 100_000_000, 6), (PYUSD_MINT, -2_000_000_000, 6)],
            0,
        )];
        let t = priced_trade(&flows[0], 200.0).unwrap();
        assert_eq!(t.side, "buy");
        assert!((t.sol_amount - 10.0).abs() < 1e-9);
    }

    #[test]
    fn address_validation() {
        assert!(is_solana_address(
            "AfRirTZ1gpb8W6Vfgx8vifFTovQhTLkUq7z1s8QsfNZg"
        ));
        assert!(!is_solana_address("0xAF7d3eAc06bEd94ACAdcab68c55Ea626d82D9915"));
        assert!(!is_solana_address("not an address"));
    }
}
