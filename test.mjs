/**
 * Tests for Smart402 (Rust/axum Solana smart-money tracker).
 *
 * Phase A: server in REAL mode (DEMO_MODE=0, free trial disabled)
 *   - /health; unpaid POST -> 402 for all four endpoints, v1 body
 *     (accepts base+solana+polygon, amounts 20000/10000/10000,
 *     correct payTo/asset per network) + v2 PAYMENT-REQUIRED header
 *     (CAIP-2, Smart402 service name, bazaar v2)
 *   - GET on a paid path -> 402 (never 405)
 *   - X-PAYMENT: demo and PAYMENT-SIGNATURE: demo are REJECTED (402)
 * Phase B: server in DEMO mode (DEMO_MODE=1, keyless — public RPC
 *   fallback), with a two-wallet test curation dataset
 *   - demo-paid happy paths for every endpoint (live data; structural
 *     assertions, not volatile values)
 *   - GET-with-query demo-paid wallet-score
 *   - validation errors -> 400 (bad wallet, bad token, limit range,
 *     negative minUsd)
 *   - /openapi.json and /service.json carry the four endpoints
 * Phase C: compensating-credit regression (DEMO_MODE=1, curl shim
 *   forces a total upstream outage via a flag file)
 *   - paid serve during the outage -> 502 with a compensatingCredit
 *   - credit for a different input -> 402, not consumed
 *   - identical request + credit after recovery -> 200, paidVia credit
 *   - same credit again -> 402 (single-use)
 * Phase D: free trial (DEMO_MODE=0, FREE_TRIAL_SMART_WALLETS_PER_DAY=2)
 *
 * Long Tail additions (2026-12-08): Phase A asserts the new
 * /api/smart-money-verdict endpoint's unpaid challenge (same shape
 * and prices as the other endpoints, no market data in a 402 body,
 * listed in openapi); Phase B asserts the Option A `market` field
 * (CoinGecko-attributed object or null degradation) on
 * token-smart-money / feed entries and the Option B verdict
 * response's composed structure and label coherence.
 *   - free smart-wallets grants with freeTrial/freeRemaining markers,
 *     quota exhaustion -> 402, per-IP isolation, other endpoints 402
 *
 * Run with: node test.mjs   (requires the release binary to be built)
 */
import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const BIN = path.join(HERE, "target", "release", "smart402");
const PORT_A = 4141;
const PORT_B = 4142;
const PORT_C = 4143;
const PORT_D = 4144;
const TEST_EVM = "0x1111111111111111111111111111111111111111";
const SOL_DEFAULT = "AfRirTZ1gpb8W6Vfgx8vifFTovQhTLkUq7z1s8QsfNZg";
const BASE_USDC = "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913";
const SOL_USDC = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
const POLYGON_USDC = "0x3c499c542cEF5E3811e1192ce70d8cC03d5c3359";
const TRIGGER_PAYER = "2puqz7FQxS2u4zMbGWFR8f6ax1YCXumwHWoVLsq5omnF";
const PATHS = [
  "/api/smart-money-feed",
  "/api/wallet-score",
  "/api/token-smart-money",
  "/api/smart-wallets",
];

// Two-wallet test curation dataset (snapshot stats are fixtures; the
// endpoints' live computations are asserted structurally).
const datasetFile = path.join(os.tmpdir(), "smart402-test-dataset.json");
fs.writeFileSync(
  datasetFile,
  JSON.stringify({
    generated_at: "2026-12-06T09:45:00Z",
    window_days: 30,
    sol_price_usd: 59.14,
    method_version: "test-fixture",
    wallets: [
      { address: TRIGGER_PAYER, realized_pnl_sol: 1.5, realized_pnl_usd: 88.7, win_rate: 0.6, round_trips: 8, swaps: 40, score: 52.0, last_active_unix: 1796503849 },
      { address: SOL_DEFAULT, realized_pnl_sol: 2.5, realized_pnl_usd: 147.9, win_rate: 0.65, round_trips: 9, swaps: 50, score: 58.0, last_active_unix: 1796503849 },
    ],
  }),
);

let failures = 0;
let total = 0;
function check(name, cond, extra = "") {
  total++;
  if (cond) console.log(`PASS  ${name}`);
  else {
    failures++;
    console.log(`FAIL  ${name} ${extra}`);
  }
}

async function waitForServer(port, proc) {
  for (let i = 0; i < 60; i++) {
    if (proc.exitCode !== null) throw new Error(`server on ${port} exited early (${proc.exitCode})`);
    try {
      const r = await fetch(`http://127.0.0.1:${port}/health`);
      if (r.ok) return;
    } catch { /* not up yet */ }
    await new Promise((r) => setTimeout(r, 150));
  }
  throw new Error(`server on ${port} did not come up`);
}

function spawnServer(env) {
  const childEnv = { ...process.env, ...env };
  // Force the keyless path locally: data must flow via public RPC.
  delete childEnv.HELIUS_API_KEY;
  delete childEnv.CDP_API_KEY_ID;
  delete childEnv.CDP_API_KEY_SECRET;
  // CoinGecko offline (Opus review L7): never let the suite use the
  // live key from .env — an empty key plus a dead local base make
  // every market field degrade to null deterministically. (Real env
  // vars win over .env in the server's loader, so these stick.)
  childEnv.COINGECKO_API_KEY = "";
  childEnv.COINGECKO_API_BASE = "http://127.0.0.1:9";
  childEnv.SMART402_CURATED_FILE = datasetFile;
  const proc = spawn(BIN, [], { cwd: HERE, env: childEnv, stdio: ["ignore", "pipe", "pipe"] });
  proc.stderr.on("data", (d) => process.stdout.write(`[smart402:err] ${d}`));
  return proc;
}

async function req(port, method, p, body, headers = {}) {
  const r = await fetch(`http://127.0.0.1:${port}${p}`, {
    method,
    headers: { "Content-Type": "application/json", ...headers },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(90000),
  });
  return { status: r.status, headers: r.headers, body: await r.json().catch(() => ({})) };
}
const post = (port, p, body, headers) => req(port, "POST", p, body, headers);
const demoPost = (port, p, body) => post(port, p, body, { "X-PAYMENT": "demo" });
const get = (port, p, headers) => req(port, "GET", p, undefined, headers);
const demoGet = (port, p) => get(port, p, { "X-PAYMENT": "demo" });

function decodeHdr(h) {
  return JSON.parse(Buffer.from(h, "base64").toString("utf8"));
}

function checkV2Header(prefix, headers, p) {
  const hdr = headers.get("payment-required");
  check(`${prefix} PAYMENT-REQUIRED header present`, typeof hdr === "string" && hdr.length > 0);
  if (!hdr) return;
  let v2;
  try {
    v2 = decodeHdr(hdr);
  } catch {
    check(`${prefix} PAYMENT-REQUIRED decodes as JSON`, false);
    return;
  }
  check(`${prefix} header x402Version === 2`, v2.x402Version === 2, `got ${v2.x402Version}`);
  check(`${prefix} header resource.serviceName === 'Smart402'`, v2.resource?.serviceName === "Smart402");
  check(`${prefix} header resource.url is the endpoint`, typeof v2.resource?.url === "string" && v2.resource.url.endsWith(p), v2.resource?.url);
  const nets = (v2.accepts || []).map((a) => a.network);
  check(
    `${prefix} header accepts use CAIP-2 ids`,
    JSON.stringify(nets) === JSON.stringify(["eip155:8453", "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp", "eip155:137"]),
    JSON.stringify(nets),
  );
  check(
    `${prefix} header amounts are 20000/10000/10000`,
    JSON.stringify((v2.accepts || []).map((a) => a.amount)) === JSON.stringify(["20000", "10000", "10000"]),
    JSON.stringify((v2.accepts || []).map((a) => a.amount)),
  );
  const bz = v2.extensions?.bazaar || {};
  check(`${prefix} bazaar v2 info.input discriminated http`, bz.info?.input?.type === "http" && bz.info?.input?.method === "POST" && bz.info?.input?.bodyType === "json");
  check(`${prefix} bazaar v2 schema present`, typeof bz.schema === "object" && bz.schema !== null && bz.schema.$schema?.includes("2020-12"));
}

function checkV1Body(prefix, body, p, payToEvm) {
  check(`${prefix} body x402Version === 1`, body.x402Version === 1);
  const acc = body.accepts || [];
  check(`${prefix} accepts networks base/solana/polygon`,
    JSON.stringify(acc.map((a) => a.network)) === JSON.stringify(["base", "solana", "polygon"]),
    JSON.stringify(acc.map((a) => a.network)));
  check(`${prefix} accepts amounts are 20000/10000/10000`,
    JSON.stringify(acc.map((a) => a.maxAmountRequired)) === JSON.stringify(["20000", "10000", "10000"]),
    JSON.stringify(acc.map((a) => a.maxAmountRequired)));
  check(`${prefix} accepts payTo evm/solana`,
    acc[0]?.payTo === payToEvm && acc[1]?.payTo === SOL_DEFAULT && acc[2]?.payTo === payToEvm,
    JSON.stringify(acc.map((a) => a.payTo)));
  check(`${prefix} accepts assets are the USDC contracts`,
    acc[0]?.asset?.toLowerCase() === BASE_USDC.toLowerCase() &&
    acc[1]?.asset === SOL_USDC &&
    acc[2]?.asset?.toLowerCase() === POLYGON_USDC.toLowerCase());
  check(`${prefix} accepts resource is the endpoint`,
    acc.every((a) => typeof a.resource === "string" && a.resource.endsWith(p)));
  check(`${prefix} accepts carry outputSchema (PayAI v1 discovery)`,
    acc.every((a) => a.outputSchema?.input?.type === "http"));
}

// ---------------------------------------------------------------- Phase A
console.log("--- Phase A: DEMO_MODE=0 (real payment mode) ---");
let proc = spawnServer({
  PORT: String(PORT_A),
  DEMO_MODE: "0",
  FREE_TRIAL_SMART_WALLETS_PER_DAY: "0",
  PAY_TO_ADDRESS: TEST_EVM,
  FACILITATOR_URL: "https://x402.org/facilitator",
});
try {
  await waitForServer(PORT_A, proc);
  const health = await req(PORT_A, "GET", "/health");
  check("A health ok + service + demoMode false + dataset loaded",
    health.status === 200 && health.body.service === "Smart402" && health.body.demoMode === false && health.body.curatedWallets === 2,
    JSON.stringify(health.body));

  const svcDoc = await req(PORT_A, "GET", "/service.json");
  check("A /service.json 200 + Smart402 + makeGood policy",
    svcDoc.status === 200 && String(svcDoc.body.service).includes("Smart402") &&
    typeof svcDoc.body.makeGood === "string" && svcDoc.body.makeGood.includes("compensating credit"),
    JSON.stringify(svcDoc.body).slice(0, 160));

  const VALID_BODY = {
    "/api/smart-money-feed": {},
    "/api/wallet-score": { wallet: TRIGGER_PAYER },
    "/api/token-smart-money": { token: SOL_USDC },
    "/api/smart-wallets": {},
  };
  for (const p of PATHS) {
    const r = await post(PORT_A, p, {});
    check(`A unpaid POST ${p} -> 402`, r.status === 402, `got ${r.status}`);
    checkV1Body(`A POST ${p}`, r.body, p, TEST_EVM);
    checkV2Header(`A POST ${p}`, r.headers, p);
    const g = await get(PORT_A, p);
    check(`A unpaid GET ${p} -> 402 (never 405)`, g.status === 402, `got ${g.status}`);
    // Demo headers in real mode: valid body (validation precedes the
    // payment gate by design), bogus payment -> 402 challenge.
    const d1 = await post(PORT_A, p, VALID_BODY[p], { "X-PAYMENT": "demo" });
    check(`A X-PAYMENT: demo rejected in real mode ${p}`, d1.status === 402, `got ${d1.status}`);
    const d2 = await post(PORT_A, p, VALID_BODY[p], { "PAYMENT-SIGNATURE": "demo" });
    check(`A PAYMENT-SIGNATURE: demo rejected in real mode ${p}`, d2.status === 402, `got ${d2.status}`);
  }

  // Long Tail (2026-12-08): the verdict endpoint rides the same
  // pipeline — same challenge shape, same prices, and no market
  // data ever appears in a 402 body (enrichment runs post-payment).
  const VERDICT_PATH = "/api/smart-money-verdict";
  const vr = await post(PORT_A, VERDICT_PATH, { token: SOL_USDC });
  check(`A unpaid POST ${VERDICT_PATH} -> 402`, vr.status === 402, `got ${vr.status}`);
  checkV1Body(`A POST ${VERDICT_PATH}`, vr.body, VERDICT_PATH, TEST_EVM);
  checkV2Header(`A POST ${VERDICT_PATH}`, vr.headers, VERDICT_PATH);
  check(`A POST ${VERDICT_PATH} 402 body has no market field`,
    !("market" in vr.body) && vr.body.extensions?.bazaar?.info?.output?.example?.verdict !== undefined,
    JSON.stringify(vr.body).slice(0, 160));
  const vg = await get(PORT_A, VERDICT_PATH);
  check(`A unpaid GET ${VERDICT_PATH} -> 402 (never 405)`, vg.status === 402, `got ${vg.status}`);
  const vd = await post(PORT_A, VERDICT_PATH, { token: SOL_USDC }, { "X-PAYMENT": "demo" });
  check(`A X-PAYMENT: demo rejected in real mode ${VERDICT_PATH}`, vd.status === 402, `got ${vd.status}`);

  const oa = await req(PORT_A, "GET", "/openapi.json");
  check("A openapi lists the four endpoints with x-payment-info",
    oa.status === 200 && PATHS.every((p) => oa.body.paths?.[p]?.post?.["x-payment-info"]?.accepts?.length === 3),
    JSON.stringify(Object.keys(oa.body.paths || {})));
  check("A openapi lists the verdict endpoint with x-payment-info",
    oa.status === 200 && oa.body.paths?.[VERDICT_PATH]?.post?.["x-payment-info"]?.accepts?.length === 3 &&
    oa.body.paths?.[VERDICT_PATH]?.get?.["x-payment-info"]?.accepts?.length === 3,
    JSON.stringify(Object.keys(oa.body.paths || {})));
} finally {
  proc.kill();
}

// ---------------------------------------------------------------- Phase B
console.log("--- Phase B: DEMO_MODE=1 (demo payment, keyless data) ---");
proc = spawnServer({
  PORT: String(PORT_B),
  DEMO_MODE: "1",
  FREE_TRIAL_SMART_WALLETS_PER_DAY: "10",
  FACILITATOR_URL: "https://x402.org/facilitator",
});
try {
  await waitForServer(PORT_B, proc);

  const score = await demoPost(PORT_B, "/api/wallet-score", { wallet: TRIGGER_PAYER });
  check("B wallet-score 200 + structure",
    score.status === 200 && score.body.wallet === TRIGGER_PAYER &&
    typeof score.body.score === "number" && score.body.score >= 0 && score.body.score <= 100 &&
    typeof score.body.realizedPnlSol === "number" && score.body.windowSwaps >= 1 &&
    score.body.paidVia === "demo",
    JSON.stringify(score.body).slice(0, 200));
  // Phase B is keyless by construction (spawnServer strips the
  // Helius key), so every flows-based response must be marked as
  // served by the RPC fallback — the dataSource provenance field.
  check("B wallet-score dataSource === rpc-fallback (keyless)",
    score.body.dataSource === "rpc-fallback",
    JSON.stringify(score.body).slice(0, 200));

  const scoreGet = await demoGet(PORT_B, `/api/wallet-score?wallet=${TRIGGER_PAYER}`);
  check("B wallet-score GET-with-query 200",
    scoreGet.status === 200 && scoreGet.body.wallet === TRIGGER_PAYER,
    `got ${scoreGet.status}`);

  const wallets = await demoPost(PORT_B, "/api/smart-wallets", {});
  check("B smart-wallets 200 + 2 wallets sorted by score desc",
    wallets.status === 200 && wallets.body.count === 2 &&
    wallets.body.wallets?.[0]?.wallet === SOL_DEFAULT &&
    wallets.body.wallets?.[0]?.score >= wallets.body.wallets?.[1]?.score,
    JSON.stringify(wallets.body).slice(0, 200));

  const feed = await demoPost(PORT_B, "/api/smart-money-feed", { limit: 5, minUsd: 1 });
  check("B smart-money-feed 200 + structure",
    feed.status === 200 && Array.isArray(feed.body.feed) && feed.body.walletsTracked === 2 &&
    typeof feed.body.returned === "number",
    JSON.stringify(feed.body).slice(0, 200));
  check("B smart-money-feed dataSource === rpc-fallback (keyless)",
    feed.body.dataSource === "rpc-fallback",
    JSON.stringify(feed.body).slice(0, 200));

  const token = await demoPost(PORT_B, "/api/token-smart-money", { token: SOL_USDC });
  check("B token-smart-money 200 + aggregate structure",
    token.status === 200 && token.body.token === SOL_USDC &&
    typeof token.body.aggregate?.netSol === "number" && token.body.walletsTracked === 2,
    JSON.stringify(token.body).slice(0, 200));
  check("B token-smart-money dataSource === rpc-fallback (keyless)",
    token.body.dataSource === "rpc-fallback",
    JSON.stringify(token.body).slice(0, 200));
  // Long Tail Option A: the market field exists on the paid
  // response; it is either a CoinGecko-attributed object or null
  // (degradation) — never an unattributed object.
  check("B token-smart-money carries market (object w/ attribution or null)",
    "market" in token.body &&
    (token.body.market === null || token.body.market?.market_data_by === "CoinGecko API"),
    JSON.stringify(token.body.market ?? null).slice(0, 200));
  check("B smart-money-feed entries carry market when present",
    (feed.body.feed || []).every((e) => "market" in e &&
      (e.market === null || e.market?.market_data_by === "CoinGecko API")),
    JSON.stringify(feed.body.feed?.[0]?.market ?? null).slice(0, 200));

  // Long Tail Option B: the composed verdict endpoint.
  const verdict = await demoPost(PORT_B, "/api/smart-money-verdict", { token: SOL_USDC });
  check("B smart-money-verdict 200 + composed structure",
    verdict.status === 200 && verdict.body.token === SOL_USDC &&
    typeof verdict.body.smartMoney?.aggregate?.netSol === "number" &&
    "market" in verdict.body && "verdict" in verdict.body &&
    verdict.body.computed_by === "Smart402" && typeof verdict.body.basis === "object",
    `got ${verdict.status} ${JSON.stringify(verdict.body).slice(0, 240)}`);
  check("B smart-money-verdict label is coherent with market availability",
    (verdict.body.market === null &&
      verdict.body.verdict === null && typeof verdict.body.note === "string") ||
    (verdict.body.market !== null &&
      ["ACCUMULATING", "DISTRIBUTING", "QUIET", "ILLIQUID"].includes(verdict.body.verdict) &&
      verdict.body.market?.market_data_by === "CoinGecko API" &&
      verdict.body.basis?.smartMoney && verdict.body.basis?.thresholds),
    JSON.stringify(verdict.body).slice(0, 240));
  const verdictGet = await demoGet(PORT_B, `/api/smart-money-verdict?token=${SOL_USDC}`);
  check("B smart-money-verdict GET-with-query 200",
    verdictGet.status === 200 && verdictGet.body.token === SOL_USDC,
    `got ${verdictGet.status}`);
  const verdictBad = await demoPost(PORT_B, "/api/smart-money-verdict", { token: "nope" });
  check("B smart-money-verdict bad mint -> 400", verdictBad.status === 400, `got ${verdictBad.status}`);

  const bad1 = await demoPost(PORT_B, "/api/wallet-score", { wallet: "nope" });
  check("B bad wallet -> 400", bad1.status === 400, `got ${bad1.status}`);
  const bad2 = await demoPost(PORT_B, "/api/token-smart-money", { token: "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48" });
  check("B EVM address as token -> 400", bad2.status === 400, `got ${bad2.status}`);
  const bad3 = await demoPost(PORT_B, "/api/smart-money-feed", { limit: 0 });
  check("B limit 0 -> 400", bad3.status === 400, `got ${bad3.status}`);
  const bad4 = await demoPost(PORT_B, "/api/smart-money-feed", { limit: 51 });
  check("B limit 51 -> 400", bad4.status === 400, `got ${bad4.status}`);
  const bad5 = await demoPost(PORT_B, "/api/smart-money-feed", { minUsd: -5 });
  check("B negative minUsd -> 400", bad5.status === 400, `got ${bad5.status}`);

  const free = await post(PORT_B, "/api/smart-wallets", {});
  check("B unpaid smart-wallets -> free trial 200 with markers",
    free.status === 200 && free.body.freeTrial === true && typeof free.body.freeRemaining === "number",
    `got ${free.status} ${JSON.stringify(free.body).slice(0, 120)}`);
} finally {
  proc.kill();
}

// ---------------------------------------------------------------- Phase C
console.log("--- Phase C: compensating credit under a forced outage ---");
const shimDir = fs.mkdtempSync(path.join(os.tmpdir(), "smart402-shim-"));
const flagFile = path.join(shimDir, "OUTAGE");
fs.writeFileSync(
  path.join(shimDir, "curl"),
  `#!/usr/bin/env node
import fs from "node:fs";
if (fs.existsSync(${JSON.stringify(flagFile)})) {
  process.stdout.write("{}\\n500");
  process.exit(0);
}
const { spawn } = await import("node:child_process");
let input = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", (d) => (input += d));
process.stdin.on("end", () => {
  const real = spawn("/usr/bin/curl", process.argv.slice(2), { stdio: ["pipe", "inherit", "inherit"] });
  real.stdin.end(input);
  real.on("exit", (code) => process.exit(code ?? 1));
});
`,
  { mode: 0o755 },
);
proc = spawnServer({
  PORT: String(PORT_C),
  DEMO_MODE: "1",
  FREE_TRIAL_SMART_WALLETS_PER_DAY: "0",
  FACILITATOR_URL: "https://x402.org/facilitator",
  PATH: `${shimDir}:${process.env.PATH}`,
});
try {
  await waitForServer(PORT_C, proc);
  fs.writeFileSync(flagFile, "outage");
  const out = await demoPost(PORT_C, "/api/wallet-score", { wallet: SOL_DEFAULT });
  check("C paid serve during outage -> 502 with compensatingCredit",
    out.status === 502 && typeof out.body.compensatingCredit?.id === "string",
    `got ${out.status} ${JSON.stringify(out.body).slice(0, 160)}`);
  const creditId = out.body.compensatingCredit?.id;

  const wrong = await post(PORT_C, "/api/wallet-score", { wallet: TRIGGER_PAYER }, { "X-COMPENSATING-CREDIT": creditId });
  check("C credit presented for a different input -> 402 (not consumed)",
    wrong.status === 402, `got ${wrong.status}`);

  fs.rmSync(flagFile);
  const retry = await post(PORT_C, "/api/wallet-score", { wallet: SOL_DEFAULT }, { "X-COMPENSATING-CREDIT": creditId });
  check("C identical request + credit after recovery -> 200 paidVia credit",
    retry.status === 200 && retry.body.paidVia === "credit" && retry.body.wallet === SOL_DEFAULT,
    `got ${retry.status} ${JSON.stringify(retry.body).slice(0, 160)}`);

  const again = await post(PORT_C, "/api/wallet-score", { wallet: SOL_DEFAULT }, { "X-COMPENSATING-CREDIT": creditId });
  check("C same credit again -> 402 (single-use)", again.status === 402, `got ${again.status}`);
} finally {
  proc.kill();
  fs.rmSync(shimDir, { recursive: true, force: true });
}

// ---------------------------------------------------------------- Phase D
console.log("--- Phase D: free trial on /api/smart-wallets ---");
proc = spawnServer({
  PORT: String(PORT_D),
  DEMO_MODE: "0",
  FREE_TRIAL_SMART_WALLETS_PER_DAY: "2",
  FACILITATOR_URL: "https://x402.org/facilitator",
});
try {
  await waitForServer(PORT_D, proc);
  const f1 = await post(PORT_D, "/api/smart-wallets", {});
  check("D free serve 1 -> 200 freeRemaining 1",
    f1.status === 200 && f1.body.freeTrial === true && f1.body.freeRemaining === 1,
    `got ${f1.status} ${JSON.stringify(f1.body).slice(0, 120)}`);
  const f2 = await post(PORT_D, "/api/smart-wallets", {});
  check("D free serve 2 -> 200 freeRemaining 0",
    f2.status === 200 && f2.body.freeRemaining === 0, `got ${f2.status}`);
  const f3 = await post(PORT_D, "/api/smart-wallets", {});
  check("D quota exhausted -> 402", f3.status === 402, `got ${f3.status}`);
  const f4 = await post(PORT_D, "/api/smart-wallets", {}, { "CF-Connecting-IP": "203.0.113.99" });
  check("D different client IP has its own quota -> 200",
    f4.status === 200 && f4.body.freeTrial === true, `got ${f4.status}`);
  const other = await post(PORT_D, "/api/wallet-score", { wallet: TRIGGER_PAYER });
  check("D other endpoints have no free trial -> 402", other.status === 402, `got ${other.status}`);
} finally {
  proc.kill();
}

console.log(`\n${total - failures}/${total} checks passed`);
process.exit(failures === 0 ? 0 : 1);
