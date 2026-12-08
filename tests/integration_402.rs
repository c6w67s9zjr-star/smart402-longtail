//! Integration tests for the Long Tail build (offline by design,
//! blueprint R4/R5):
//!
//! 1. `baseline_402_parity` — all 8 pre-change 402 responses in
//!    tests/fixtures/baseline-402.json (4 endpoints × GET/POST)
//!    reproduce exactly (status, v1 body, decoded v2 header) against
//!    the modified binary. The only normalisation is the host:port
//!    (the fixture was captured on 127.0.0.1:4199). This proves the
//!    CoinGecko enrichment never leaks into a payment challenge and
//!    no existing field moved.
//! 2. `verdict_402_challenge_shape` — the NEW endpoint's unpaid
//!    challenge matches the existing endpoints' shape (v1 body +
//!    v2 header, same prices), GET-with-query runs the pipeline to
//!    the same challenge, and an unpaid invalid input still gets the
//!    challenge (the pipeline validates after payment — the order
//!    the baseline fixture proves for the old endpoints).
//! 3. `builders_deterministic_paths` — in-process: the snapshot
//!    builder is pure, and the flows builders fail honestly (not
//!    fabricated) when the curated dataset is empty.
//!
//! The spawned servers are pointed at unreachable facilitator /
//! CoinGecko URLs, so nothing in here touches the network or any
//! real API key.

use std::io::Write;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use smart402::{
    base64_decode, build_smart_feed, build_smart_wallets, build_token_smart_money,
    CuratedDataset, DataSources, TtlCache,
};

const FIXTURE_PORT: u16 = 4199;
const TEST_EVM: &str = "0x1111111111111111111111111111111111111111";
const A_WALLET: &str = "AfRirTZ1gpb8W6Vfgx8vifFTovQhTLkUq7z1s8QsfNZg";

// ---------------------------------------------------------------------------
// tiny HTTP client over system curl (the product itself shells to
// curl; no new dev-dependencies)
// ---------------------------------------------------------------------------
fn http(port: u16, method: &str, path: &str, body: Option<&str>) -> (u16, Vec<(String, String)>, String) {
    let url = format!("http://127.0.0.1:{}{}", port, path);
    let mut cmd = Command::new("curl");
    cmd.args(["-sS", "-m", "30", "-i", "-X", method]);
    if body.is_some() {
        cmd.args(["-H", "Content-Type: application/json", "--data-binary", "@-"]);
    }
    cmd.arg(&url)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child = cmd.spawn().expect("spawn curl");
    if let Some(b) = body {
        let mut stdin = child.stdin.take().unwrap();
        let _ = stdin.write_all(b.as_bytes());
        let _ = stdin.flush();
        drop(stdin);
    }
    let out = child.wait_with_output().expect("curl run");
    let text = String::from_utf8_lossy(&out.stdout).into_owned();
    let (head, resp_body) = text
        .split_once("\r\n\r\n")
        .map(|(h, b)| (h.to_string(), b.to_string()))
        .unwrap_or((text.clone(), String::new()));
    let mut lines = head.lines();
    let status: u16 = lines
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let headers = lines
        .filter_map(|l| {
            l.split_once(':')
                .map(|(k, v)| (k.trim().to_lowercase(), v.trim().to_string()))
        })
        .collect();
    (status, headers, resp_body)
}

fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.as_str())
}

// ---------------------------------------------------------------------------
// server fixture
// ---------------------------------------------------------------------------
struct Server {
    child: Child,
    port: u16,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn dataset_file() -> std::path::PathBuf {
    let path = std::env::temp_dir().join("smart402-it-dataset.json");
    let dataset = json!({
        "generated_at": "x",
        "window_days": 30,
        "sol_price_usd": 1,
        "wallets": [{
            "address": A_WALLET,
            "realized_pnl_sol": 1,
            "realized_pnl_usd": 1,
            "win_rate": 0.5,
            "round_trips": 5,
            "swaps": 10,
            "score": 50,
            "last_active_unix": 1
        }]
    });
    std::fs::write(&path, dataset.to_string()).expect("write dataset");
    path
}

fn spawn_server(port: u16) -> Server {
    let bin = env!("CARGO_BIN_EXE_smart402");
    let child = Command::new(bin)
        .env("PORT", port.to_string())
        .env("DEMO_MODE", "0")
        .env("FREE_TRIAL_SMART_WALLETS_PER_DAY", "0")
        .env("PAY_TO_ADDRESS", TEST_EVM)
        .env("SMART402_CURATED_FILE", dataset_file())
        .env("FACILITATOR_URL", "http://127.0.0.1:9")
        .env("COINGECKO_API_BASE", "http://127.0.0.1:9")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn smart402");
    let server = Server { child, port };
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let (status, _, _) = http(port, "GET", "/health", None);
        if status == 200 {
            return server;
        }
        assert!(Instant::now() < deadline, "server on {} did not come up", port);
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Recursively rewrite the fixture's host:port to this test's port
/// (and vice versa) so bodies compare equal.
fn normalize(mut v: Value, from: &str, to: &str) -> Value {
    match &mut v {
        Value::String(s) => {
            if s.contains(from) {
                *s = s.replace(from, to);
            }
        }
        Value::Array(items) => {
            for it in items {
                *it = normalize(it.clone(), from, to);
            }
        }
        Value::Object(map) => {
            for (_, val) in map.iter_mut() {
                *val = normalize(val.clone(), from, to);
            }
        }
        _ => {}
    }
    v
}

/// Canonicalise numbers for comparison: the fixture was written by
/// Node (JSON.parse collapses 12500000.0 to the integer 12500000),
/// while serde_json keeps the f64 the server emitted. Integral
/// floats become integers on BOTH sides; the underlying response
/// bytes are what parity is about.
fn canon_numbers(v: Value) -> Value {
    match v {
        Value::Number(n) => {
            if let Some(f) = n.as_f64() {
                if f.fract() == 0.0 && f.abs() < 9.0e15 {
                    return Value::Number((f as i64).into());
                }
            }
            Value::Number(n)
        }
        Value::Array(items) => {
            Value::Array(items.into_iter().map(canon_numbers).collect())
        }
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(k, val)| (k, canon_numbers(val)))
                .collect(),
        ),
        other => other,
    }
}

// ---------------------------------------------------------------------------
// 1. Baseline 402 parity (R4)
// ---------------------------------------------------------------------------
#[test]
fn baseline_402_parity() {
    let port = 4211;
    let _server = spawn_server(port);
    let fixture: Value = serde_json::from_str(
        &std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/baseline-402.json"
        ))
        .expect("read fixture"),
    )
    .expect("parse fixture");
    let mine = format!("127.0.0.1:{}", port);
    let theirs = format!("127.0.0.1:{}", FIXTURE_PORT);

    let cases = [
        ("POST /api/smart-money-feed", "POST", "/api/smart-money-feed", Some("{}")),
        ("GET /api/smart-money-feed", "GET", "/api/smart-money-feed", None),
        ("POST /api/wallet-score", "POST", "/api/wallet-score", Some("{}")),
        ("GET /api/wallet-score", "GET", "/api/wallet-score", None),
        ("POST /api/token-smart-money", "POST", "/api/token-smart-money", Some("{}")),
        ("GET /api/token-smart-money", "GET", "/api/token-smart-money", None),
        ("POST /api/smart-wallets", "POST", "/api/smart-wallets", Some("{}")),
        ("GET /api/smart-wallets", "GET", "/api/smart-wallets", None),
    ];
    for (name, method, path, body) in cases {
        let expected = &fixture[name];
        let (status, headers, resp_body) = http(port, method, path, body);
        assert_eq!(status, 402, "{}: status", name);
        assert_eq!(
            status,
            expected["status"].as_u64().unwrap() as u16,
            "{}: status vs fixture",
            name
        );
        let got_body: Value = serde_json::from_str(&resp_body)
            .unwrap_or_else(|e| panic!("{}: body not JSON: {}", name, e));
        assert_eq!(
            canon_numbers(normalize(got_body, &mine, &theirs)),
            canon_numbers(expected["body"].clone()),
            "{}: v1 body differs from baseline",
            name
        );
        let v2_b64 = header(&headers, "payment-required")
            .unwrap_or_else(|| panic!("{}: PAYMENT-REQUIRED header missing", name));
        let v2_bytes = base64_decode(v2_b64).expect("v2 header base64");
        let got_v2: Value = serde_json::from_slice(&v2_bytes).expect("v2 header JSON");
        assert_eq!(
            canon_numbers(normalize(got_v2, &mine, &theirs)),
            canon_numbers(expected["v2"].clone()),
            "{}: v2 header differs from baseline",
            name
        );
    }
}

// ---------------------------------------------------------------------------
// 2. New endpoint: challenge shape + validation order (R3)
// ---------------------------------------------------------------------------
#[test]
fn verdict_402_challenge_shape() {
    let port = 4212;
    let _server = spawn_server(port);
    let mint = "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263";

    let post_body = format!("{{\"token\":\"{}\"}}", mint);
    for (method, body) in [("POST", Some(post_body.as_str())), ("GET", None)] {
        let (status, headers, resp_body) = http(port, method, "/api/smart-money-verdict", body);
        assert_eq!(status, 402, "{} verdict: status", method);
        let v1: Value = serde_json::from_str(&resp_body).expect("v1 body JSON");
        assert_eq!(v1["x402Version"], json!(1));
        // Same top-level shape as every other endpoint's challenge:
        // no market data ever appears in a 402 body.
        let mut keys: Vec<&str> = v1
            .as_object()
            .unwrap()
            .keys()
            .map(|k| k.as_str())
            .collect();
        keys.sort();
        assert_eq!(keys, ["accepts", "error", "extensions", "x402Version"]);
        let accepts = v1["accepts"].as_array().expect("accepts array");
        assert_eq!(accepts.len(), 3);
        let amounts: Vec<&str> = accepts
            .iter()
            .map(|a| a["maxAmountRequired"].as_str().unwrap())
            .collect();
        assert_eq!(amounts, ["20000", "10000", "10000"], "per-network prices");
        assert!(accepts
            .iter()
            .all(|a| a["resource"].as_str().unwrap().ends_with("/api/smart-money-verdict")));
        let v2_b64 = header(&headers, "payment-required").expect("v2 header");
        let v2: Value =
            serde_json::from_slice(&base64_decode(v2_b64).expect("v2 b64")).expect("v2 JSON");
        assert_eq!(v2["x402Version"], json!(2));
        assert_eq!(v2["resource"]["serviceName"], json!("Smart402"));
    }

    // GET with a query string runs the full pipeline -> same 402.
    let (status, _, _) = http(
        port,
        "GET",
        &format!("/api/smart-money-verdict?token={}", mint),
        None,
    );
    assert_eq!(status, 402, "GET-with-query verdict challenge");

    // Existing pipeline order (proven by the baseline fixture: the
    // four old endpoints answer an unpaid invalid body with the 402
    // challenge, and input validation runs only after a payment is
    // presented). The verdict endpoint follows the same order.
    let (status, _, _) = http(port, "POST", "/api/smart-money-verdict", Some("{\"token\":\"nope\"}"));
    assert_eq!(status, 402, "unpaid invalid mint -> 402 challenge (pipeline order)");
    let (status, _, _) = http(port, "POST", "/api/smart-money-verdict", Some("{}"));
    assert_eq!(status, 402, "unpaid missing mint -> 402 challenge (pipeline order)");
}

// ---------------------------------------------------------------------------
// 3. Deterministic in-process builder paths
// ---------------------------------------------------------------------------
#[tokio::test]
async fn builders_deterministic_paths() {
    // Snapshot builder is pure.
    let out = build_smart_wallets(&CuratedDataset::default());
    assert_eq!(out["count"], json!(0));
    assert!(out["wallets"].as_array().unwrap().is_empty());

    // Flows builders with an empty curated set fail honestly (the
    // same error the production code returns when no dataset is
    // installed) instead of fabricating an answer — and they do so
    // before any upstream access, so this is fully offline.
    let ds = DataSources { helius_key: None };
    let cache = TtlCache::new();
    let empty = CuratedDataset::default();
    let err = build_token_smart_money(&ds, &cache, &empty, A_WALLET, None)
        .await
        .expect_err("empty dataset must error");
    assert!(err.contains("dataset is not installed"), "got: {}", err);
    let err = build_smart_feed(&ds, &cache, &empty, 25, 100.0, None)
        .await
        .expect_err("empty dataset must error");
    assert!(err.contains("dataset is not installed"), "got: {}", err);
}
