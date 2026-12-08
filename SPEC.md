# Smart402 — governing accounting spec

**`curation/METHOD.md` §4 is the single governing accounting spec**
for all three implementations of Smart402's PnL accounting:

1. the curation pipeline (`curation/scripts/curate.py`),
2. the live product (`src/lib.rs`),
3. the benchmark harness (`benchmark/run_benchmark.py`).

Where any document, page or code comment in this repo states the
accounting rules, it states METHOD.md §4's rules: average-cost
accounting in SOL; the SOL leg is the wSOL token delta when one is
present, otherwise the net native flow (never summed); stablecoin
mints (USDC, USDT, USD1, PYUSD) are cash, never the traded token; a
round trip closes when the remaining position is <= 5% of its peak
quantity and is a win when its accumulated realised PnL > 0; sells
of tokens with no buy inside the window are excluded (no cost
basis).

**Sole deviation (product + benchmark):** USD-stable legs are
valued at the snapshot SOL price so that stable-paid trades are
priced, where METHOD.md §4's classify prices only SOL-leg trades.
This deviation is deliberate and evidence-based — on real swap
data the curation treatment demonstrably misstates the chain facts
(it books mixed-leg buys at a dust SOL leg, manufacturing phantom
PnL on exit, and drops ~20% of swaps from PnL entirely). Full
evidence and the rule-by-rule unification record:
`benchmark/SPEC-UNIFICATION.md`.

This note lives outside `curation/` on purpose: METHOD.md is the
arbiter document and is not edited by unification work; this file
only records that it governs.
