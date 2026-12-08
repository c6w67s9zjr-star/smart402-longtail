//! Smart-money verdict — the pure decision function behind
//! POST/GET /api/smart-money-verdict (Long Tail Option B).
//!
//! The verdict is OUR computation, labelled `computed_by:
//! "Smart402"` wherever it appears. It combines:
//!   * the smart-money side (ours): the curated set's aggregate
//!     buys/sells and net SOL flow for the token over the sampled
//!     window, how many curated wallets are active, and how many
//!     currently hold the token — the same numbers
//!     /api/token-smart-money reports;
//!   * the market side (CoinGecko): top-pool reserve, 24h volume,
//!     price — the `market` object assembled by coingecko.rs.
//!
//! Rules (evaluated in this order; every threshold is a named
//! constant so the docs and the tests cite the same numbers):
//!   1. No market data (CoinGecko unreachable / unknown token):
//!      verdict is null and a note says why — we never fabricate a
//!      label without the market half of the evidence.
//!   2. ILLIQUID: the top pool cannot absorb a trade — reserve
//!      below MIN_LIQUID_RESERVE_USD, or (when no reserve is
//!      reported) 24h volume below MIN_LIQUID_VOLUME_USD. ILLIQUID
//!      overrides any buy/sell signal: a smart-money signal on an
//!      untradeable token is not actionable, which is the entire
//!      point of adding market context.
//!   3. ACCUMULATING: at least MIN_SIGNAL_TRADES priced trades in
//!      the window, net flow positive, and net flow at least
//!      NET_FLOW_SHARE of gross flow in the buy direction.
//!   4. DISTRIBUTING: the mirror image on the sell side.
//!   5. QUIET: everything else — no trades, balanced flow, or flow
//!      too one-sided in count but too small in share to call.
//!
//! The function is pure (plain inputs in, JSON out) so the label
//! logic is unit-tested offline with no chain or API access.

use serde_json::{json, Value};

use crate::round_to;

/// Top-pool reserve (USD) below which a token is ILLIQUID.
pub const MIN_LIQUID_RESERVE_USD: f64 = 50_000.0;
/// 24h volume (USD) below which a token with no reported reserve
/// is ILLIQUID.
pub const MIN_LIQUID_VOLUME_USD: f64 = 10_000.0;
/// Minimum priced trades in the window before flow can carry a
/// directional label.
pub const MIN_SIGNAL_TRADES: u64 = 3;
/// |net| must be at least this share of gross flow for a
/// directional label.
pub const NET_FLOW_SHARE: f64 = 0.2;

/// The smart-money half of the verdict inputs — exactly the
/// aggregate /api/token-smart-money computes for the same token.
#[derive(Debug, Clone, Copy, Default)]
pub struct SmartMoneySide {
    pub buys: u64,
    pub sells: u64,
    pub buy_sol: f64,
    pub sell_sol: f64,
    pub net_sol: f64,
    pub net_usd: Option<f64>,
    pub wallets_active: u64,
    pub holders: u64,
}

/// Compute the verdict block for the response. `market` is the
/// assembled CoinGecko market object (coingecko::assemble_market)
/// or None when market data is unavailable.
pub fn compute_verdict(sm: &SmartMoneySide, market: Option<&Value>) -> Value {
    let mut basis = json!({
        "smartMoney": {
            "buys": sm.buys,
            "sells": sm.sells,
            "buySol": round_to(sm.buy_sol, 4),
            "sellSol": round_to(sm.sell_sol, 4),
            "netSol": round_to(sm.net_sol, 4),
            "netUsd": sm.net_usd.map(|v| round_to(v, 2)),
            "walletsActive": sm.wallets_active,
            "holdersAmongCurated": sm.holders,
        },
        "market": Value::Null,
        "thresholds": {
            "minLiquidReserveUsd": MIN_LIQUID_RESERVE_USD,
            "minLiquidVolumeUsd": MIN_LIQUID_VOLUME_USD,
            "minSignalTrades": MIN_SIGNAL_TRADES,
            "netFlowShare": NET_FLOW_SHARE,
        },
    });

    let market = match market {
        Some(m) => m,
        None => {
            return json!({
                "verdict": Value::Null,
                "computed_by": "Smart402",
                "basis": basis,
                "note": "CoinGecko market data is unavailable for this token right now, so no verdict is issued: the verdict requires the market half of the evidence (liquidity and volume), and Smart402 does not fabricate it. The smart-money figures are in basis.smartMoney.",
            });
        }
    };

    let reserve = market
        .pointer("/liquidity/topPoolReserveUsd")
        .and_then(Value::as_f64);
    let volume = market.get("volume24hUsd").and_then(Value::as_f64);
    basis["market"] = json!({
        "priceUsd": market.get("priceUsd").cloned().unwrap_or(Value::Null),
        "priceChange24hPct": market.get("priceChange24hPct").cloned().unwrap_or(Value::Null),
        "marketCapUsd": market.get("marketCapUsd").cloned().unwrap_or(Value::Null),
        "volume24hUsd": volume,
        "topPoolReserveUsd": reserve,
        "liquidityBand": market
            .pointer("/liquidity_band/value")
            .cloned()
            .unwrap_or(Value::Null),
    });

    // Rule 2: liquidity gate first — it overrides any flow signal.
    let illiquid = match reserve {
        Some(r) => r < MIN_LIQUID_RESERVE_USD,
        None => volume.map(|v| v < MIN_LIQUID_VOLUME_USD).unwrap_or(false),
    };
    if illiquid {
        return json!({
            "verdict": "ILLIQUID",
            "computed_by": "Smart402",
            "basis": basis,
            "note": "The top pool cannot absorb a meaningful trade (reserve / 24h volume below the stated thresholds), so any smart-money signal on this token is not actionable right now.",
        });
    }

    // Rules 3–5: directional flow, share-tested.
    let trades = sm.buys + sm.sells;
    let gross = sm.buy_sol + sm.sell_sol;
    let share = if gross > 0.0 { sm.net_sol / gross } else { 0.0 };
    let label = if trades >= MIN_SIGNAL_TRADES && sm.net_sol > 0.0 && share >= NET_FLOW_SHARE {
        "ACCUMULATING"
    } else if trades >= MIN_SIGNAL_TRADES && sm.net_sol < 0.0 && share <= -NET_FLOW_SHARE {
        "DISTRIBUTING"
    } else {
        "QUIET"
    };
    json!({
        "verdict": label,
        "computed_by": "Smart402",
        "basis": basis,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn market(reserve: Option<f64>, volume: Option<f64>) -> Value {
        json!({
            "priceUsd": 1.25,
            "priceChange24hPct": 2.5,
            "marketCapUsd": 5_000_000.0,
            "volume24hUsd": volume,
            "liquidity": { "topPoolReserveUsd": reserve, "topPoolAddress": "POOL", "topPoolDex": "raydium" },
            "liquidity_band": { "value": "tradable", "computed_by": "Smart402" },
            "market_data_by": "CoinGecko API",
        })
    }

    fn side(buys: u64, sells: u64, buy_sol: f64, sell_sol: f64) -> SmartMoneySide {
        SmartMoneySide {
            buys,
            sells,
            buy_sol,
            sell_sol,
            net_sol: buy_sol - sell_sol,
            net_usd: Some((buy_sol - sell_sol) * 100.0),
            wallets_active: 3,
            holders: 2,
        }
    }

    #[test]
    fn accumulating_on_strong_net_buying() {
        // 6 buys / 1 sell, net +8 of gross 10 -> share 0.8.
        let v = compute_verdict(&side(6, 1, 9.0, 1.0), Some(&market(Some(500_000.0), Some(250_000.0))));
        assert_eq!(v["verdict"], json!("ACCUMULATING"));
        assert_eq!(v["computed_by"], json!("Smart402"));
        assert_eq!(v["basis"]["smartMoney"]["netSol"], json!(8.0));
        assert_eq!(v["basis"]["market"]["topPoolReserveUsd"], json!(500_000.0));
    }

    #[test]
    fn distributing_on_strong_net_selling() {
        let v = compute_verdict(&side(1, 6, 1.0, 9.0), Some(&market(Some(500_000.0), Some(250_000.0))));
        assert_eq!(v["verdict"], json!("DISTRIBUTING"));
    }

    #[test]
    fn quiet_on_balanced_or_thin_activity() {
        // Balanced flow: net share 0.
        let v = compute_verdict(&side(4, 4, 5.0, 5.0), Some(&market(Some(500_000.0), Some(250_000.0))));
        assert_eq!(v["verdict"], json!("QUIET"));
        // Directional but below the trade-count floor.
        let v = compute_verdict(&side(2, 0, 4.0, 0.0), Some(&market(Some(500_000.0), Some(250_000.0))));
        assert_eq!(v["verdict"], json!("QUIET"));
        // Enough trades, but net share below the 0.2 threshold.
        let v = compute_verdict(&side(5, 5, 5.5, 4.5), Some(&market(Some(500_000.0), Some(250_000.0))));
        assert_eq!(v["verdict"], json!("QUIET"));
        // No activity at all.
        let v = compute_verdict(&side(0, 0, 0.0, 0.0), Some(&market(Some(500_000.0), Some(250_000.0))));
        assert_eq!(v["verdict"], json!("QUIET"));
    }

    #[test]
    fn illiquid_overrides_a_buy_signal() {
        // Strong accumulation numbers, but the pool is dust:
        // ILLIQUID must win.
        let v = compute_verdict(&side(9, 0, 20.0, 0.0), Some(&market(Some(5_000.0), Some(900_000.0))));
        assert_eq!(v["verdict"], json!("ILLIQUID"));
        assert!(v["note"].as_str().unwrap().contains("not actionable"));
        // Reserve exactly at the threshold is NOT illiquid.
        let v = compute_verdict(
            &side(9, 0, 20.0, 0.0),
            Some(&market(Some(MIN_LIQUID_RESERVE_USD), Some(900_000.0))),
        );
        assert_eq!(v["verdict"], json!("ACCUMULATING"));
        // No reserve reported: the volume leg of the gate decides.
        let v = compute_verdict(&side(9, 0, 20.0, 0.0), Some(&market(None, Some(500.0))));
        assert_eq!(v["verdict"], json!("ILLIQUID"));
        let v = compute_verdict(&side(9, 0, 20.0, 0.0), Some(&market(None, Some(50_000.0))));
        assert_eq!(v["verdict"], json!("ACCUMULATING"));
        // Neither reserve nor volume reported: no liquidity evidence
        // against the token, so flow decides (documented behaviour).
        let v = compute_verdict(&side(9, 0, 20.0, 0.0), Some(&market(None, None)));
        assert_eq!(v["verdict"], json!("ACCUMULATING"));
    }

    #[test]
    fn no_market_data_means_null_verdict_with_note() {
        let v = compute_verdict(&side(9, 0, 20.0, 0.0), None);
        assert_eq!(v["verdict"], Value::Null);
        assert_eq!(v["computed_by"], json!("Smart402"));
        assert!(v["note"].as_str().unwrap().contains("unavailable"));
        // The smart-money basis is still reported for the caller.
        assert_eq!(v["basis"]["smartMoney"]["buys"], json!(9));
        assert_eq!(v["basis"]["market"], Value::Null);
    }
}
