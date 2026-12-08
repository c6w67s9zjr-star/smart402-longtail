//! One-off live smoke check for the CoinGecko client (Long Tail
//! deliverable 6). Run once with:
//!   cargo run --release --example cg_smoke
//! Loads the repo .env itself (the lib deliberately has no dotenv),
//! then prints: ping result, one batch price lookup, and one full
//! market_context for the BONK mint. Prints data shapes only — the
//! API key is never printed.

use smart402::coingecko::CoinGeckoClient;

fn load_dotenv() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/.env");
    let Ok(text) = std::fs::read_to_string(path) else {
        eprintln!("no .env at {} — relying on the process env", path);
        return;
    };
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = line.split_once('=') {
            let k = k.trim();
            if std::env::var_os(k).is_none() {
                std::env::set_var(k, v.trim());
            }
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    load_dotenv();
    let cg = CoinGeckoClient::from_env();
    println!("key configured: {}", cg.key_configured());

    let ping = cg.ping().await;
    println!("ping ok: {}", ping);

    const BONK: &str = "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263";
    let prices = cg.prices(&[BONK.to_string()]).await;
    match prices.get(BONK) {
        Some((price, change)) => println!(
            "token_price BONK: priceUsd={} change24h={:?}",
            price, change
        ),
        None => println!("token_price BONK: no data"),
    }

    match cg.market_context(BONK).await {
        Some(m) => println!(
            "market_context BONK:\n{}",
            serde_json::to_string_pretty(&m).unwrap()
        ),
        None => println!("market_context BONK: null (no usable data)"),
    }
}
