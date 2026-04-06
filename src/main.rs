mod bytecode;
mod config;
mod db;
mod listener;
mod price;
mod simulator;
mod swaps;
mod telegram;
mod types;

use alloy::providers::{Provider, ProviderBuilder, WsConnect};
use eyre::Result;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

use crate::config::Config;
use crate::db::Database;
use crate::types::{Dex, NewPool, WETH};

#[tokio::main]
async fn main() -> Result<()> {
    // Load .env if present
    let _ = dotenvy::dotenv();

    // Initialize logging
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("hi_agent=info".parse().unwrap()),
        )
        .init();

    info!("hi-agent v{} starting", env!("CARGO_PKG_VERSION"));

    // Load config
    let config = Config::from_env()?;
    let weth = WETH;

    info!(
        "Network: {}",
        if config.is_testnet {
            "Base Sepolia (testnet)"
        } else {
            "Base Mainnet"
        }
    );
    info!("Min liquidity: {} ETH", config.min_liquidity_eth);
    info!(
        "Max taxes: buy={}% sell={}%",
        config.max_buy_tax_pct, config.max_sell_tax_pct
    );
    info!(
        "Safety threshold: {}/100",
        config.safety_score_threshold
    );

    // Open database
    let db_path = PathBuf::from("hi-agent.db");
    let db = Arc::new(Database::open(&db_path)?);

    // Initialize Telegram alerts
    let tg = Arc::new(telegram::Telegram::from_env());

    // Create HTTP provider for eth_call simulations
    // (WebSocket is created inside the listener reconnection loop)
    let http_provider = ProviderBuilder::new()
        .connect_http(config.rpc_http_url.parse()?);

    // Secondary provider for log queries (Ankr — no block limit on getLogs)
    let logs_provider = Arc::new(
        ProviderBuilder::new().connect_http(config.rpc_logs_url.parse()?),
    );
    info!("Logs RPC: {}", config.rpc_logs_url);

    // Verify connection
    let chain_id = http_provider.get_chain_id().await?;
    let block = http_provider.get_block_number().await?;
    info!("Connected to chain {chain_id}, block {block}");

    // Channel: listener -> processor
    let (pool_tx, pool_rx) = mpsc::channel::<NewPool>(500);

    // Channel: processor -> price tracker
    let (price_tx, price_rx) = mpsc::channel(500);

    // Run backfill if requested (--backfill or --backfill 24)
    let backfill_hours = parse_backfill_arg();
    if let Some(hours) = backfill_hours {
        let blocks_per_hour = 1800u64; // Base ~2s blocks
        let from_block = block.saturating_sub(hours * blocks_per_hour);
        let dex_addrs = config.dex_addresses();

        info!("Starting backfill: last {hours}h ({from_block}..{block})");
        match listener::backfill_pools(
            http_provider.clone(),
            &dex_addrs,
            pool_tx.clone(),
            from_block,
            block,
        )
        .await
        {
            Ok(count) => info!("Backfill sent {count} pools for processing"),
            Err(e) => error!("Backfill failed: {e}"),
        }
    }

    // Spawn pool event listener with reconnection
    let ws_url = config.rpc_ws_url.clone();
    let dex_addrs = config.dex_addresses();
    tokio::spawn(async move {
        let mut backoff_secs = 1u64;
        loop {
            info!("Connecting WebSocket listener...");
            let ws = WsConnect::new(&ws_url);
            match ProviderBuilder::new().connect_ws(ws).await {
                Ok(provider) => {
                    backoff_secs = 1; // reset on successful connect
                    if let Err(e) =
                        listener::listen_for_new_pools(provider, &dex_addrs, pool_tx.clone())
                            .await
                    {
                        error!("Pool listener error: {e}");
                    }
                    warn!("WebSocket listener disconnected, reconnecting...");
                }
                Err(e) => {
                    error!("WebSocket connection failed: {e}");
                }
            }
            tokio::time::sleep(std::time::Duration::from_secs(backoff_secs)).await;
            backoff_secs = (backoff_secs * 2).min(60);
        }
    });

    // Spawn price tracker
    let price_provider = http_provider.clone();
    let price_db = db.clone();
    tokio::spawn(async move {
        price::run_price_tracker(price_provider, price_db, price_rx).await;
    });

    // Spawn stats reporter (every 5 minutes)
    let stats_db = db.clone();
    let stats_tg = tg.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(300)).await;
            match stats_db.get_stats() {
                Ok(stats) => {
                    info!("Stats: {stats}");
                    stats_tg
                        .alert_stats(
                            stats.total_tokens,
                            stats.would_have_bought,
                            stats.honeypots_detected,
                            stats.avg_hypothetical_pnl,
                        )
                        .await;
                }
                Err(e) => error!("Failed to get stats: {e}"),
            }
        }
    });

    // Main processing loop
    info!("Observer running — waiting for new pools...");
    process_pools(
        pool_rx,
        &http_provider,
        logs_provider,
        db,
        &config,
        weth,
        price_tx,
        tg,
    )
    .await;

    Ok(())
}

/// Process each new pool: analyze bytecode, simulate trades, log results
async fn process_pools<P: alloy::providers::Provider + Clone + 'static, L: alloy::providers::Provider + Clone + Send + Sync + 'static>(
    mut rx: mpsc::Receiver<NewPool>,
    provider: &P,
    logs_provider: Arc<L>,
    db: Arc<Database>,
    config: &Config,
    weth: alloy::primitives::Address,
    price_tx: mpsc::Sender<(
        alloy::primitives::Address,
        alloy::primitives::Address,
        alloy::primitives::Address,
    )>,
    tg: Arc<telegram::Telegram>,
) {
    let dex_addresses = config.dex_addresses();

    while let Some(pool) = rx.recv().await {
        // Skip pairs that don't involve WETH
        let token = match identify_new_token(&pool, weth) {
            Some(t) => t,
            None => {
                debug!(
                    "Skipping non-WETH pair: {:?}/{:?}",
                    pool.token0, pool.token1
                );
                continue;
            }
        };
        let token_str = format!("{token:?}");
        let pool_str = format!("{:?}", pool.pool_address);

        info!("Processing new token: {token_str} on {}", pool.dex);

        // Insert into database
        if let Err(e) = db.insert_token(
            &token_str,
            &pool_str,
            pool.dex.as_str(),
            pool.block_number,
            &pool.discovered_at.to_rfc3339(),
        ) {
            error!("DB insert failed for {token_str}: {e}");
            continue;
        }

        // Step 1: Bytecode analysis (fast, <5ms)
        let bytecode_result =
            bytecode::analyze_bytecode(provider, token).await;
        let bytecode_analysis = match bytecode_result {
            Ok(analysis) => {
                info!(
                    "Bytecode: score={}, proxy={}, dangerous={:?}",
                    analysis.safety_score,
                    analysis.is_proxy,
                    analysis.dangerous_selectors
                );

                if let Err(e) =
                    db.update_bytecode_analysis(&token_str, &analysis)
                {
                    error!("DB update bytecode failed: {e}");
                }

                analysis
            }
            Err(e) => {
                warn!("Bytecode analysis failed for {token_str}: {e}");
                continue;
            }
        };

        // Early reject if bytecode is clearly dangerous
        if bytecode_analysis.safety_score < 20 {
            warn!(
                "REJECTED {token_str}: safety score {} (threshold: 20)",
                bytecode_analysis.safety_score
            );
            let _ = db.update_trade_decision(&token_str, false, bytecode_analysis.safety_score);
            continue;
        }

        // Step 2: Get pool liquidity (retry after delay if zero)
        let is_v3 = pool.dex == Dex::UniswapV3;
        let liquidity_eth = if is_v3 {
            get_v3_liquidity_with_retry(provider, pool.pool_address, weth).await
        } else {
            get_liquidity_with_retry(provider, pool.pool_address, weth).await
        };

        info!("Pool liquidity: {liquidity_eth:.4} ETH");
        let _ = db.update_liquidity(&token_str, liquidity_eth);

        if liquidity_eth < config.min_liquidity_eth {
            warn!(
                "REJECTED {token_str}: liquidity {liquidity_eth:.4} ETH < {:.4} ETH minimum",
                config.min_liquidity_eth
            );
            let _ = db.update_trade_decision(&token_str, false, bytecode_analysis.safety_score);
            continue;
        }

        // Step 3: Simulate buy/sell
        let sim_result = match pool.dex {
            Dex::UniswapV2 => {
                simulator::simulate_trade(
                    provider,
                    token,
                    pool.pool_address,
                    dex_addresses.uniswap_v2_router,
                    weth,
                )
                .await
            }
            Dex::UniswapV3 => {
                let fee = pool.fee_tier.unwrap_or(3000);
                simulator::simulate_v3_trade(
                    provider,
                    token,
                    pool.pool_address,
                    dex_addresses.uniswap_v3_quoter,
                    weth,
                    fee,
                )
                .await
            }
            Dex::Aerodrome => {
                simulator::simulate_aerodrome_trade(
                    provider,
                    token,
                    pool.pool_address,
                    dex_addresses.aerodrome_router,
                    dex_addresses.aerodrome_factory,
                    weth,
                )
                .await
            }
        };

        let simulation = match sim_result {
            Ok(sim) => {
                info!(
                    "Simulation: sell_ok={}, buy_tax={:.1}%, sell_tax={:.1}%",
                    sim.sell_simulation_passed,
                    sim.estimated_buy_tax,
                    sim.estimated_sell_tax
                );
                let _ = db.update_simulation(&token_str, &sim);
                sim
            }
            Err(e) => {
                warn!("Simulation failed for {token_str}: {e}");
                continue;
            }
        };

        // Step 4: Make trade decision (bytecode + liquidity + simulation)
        let would_buy = bytecode_analysis.safety_score >= config.safety_score_threshold
            && simulation.sell_simulation_passed
            && simulation.estimated_buy_tax <= config.max_buy_tax_pct
            && simulation.estimated_sell_tax <= config.max_sell_tax_pct
            && liquidity_eth >= config.min_liquidity_eth;

        let _ = db.update_trade_decision(
            &token_str,
            would_buy,
            bytecode_analysis.safety_score,
        );

        if would_buy {
            info!(
                "WOULD BUY {token_str} (score={}, liq={liquidity_eth:.2} ETH, buy_tax={:.1}%, sell_tax={:.1}%)",
                bytecode_analysis.safety_score,
                simulation.estimated_buy_tax,
                simulation.estimated_sell_tax,
            );

            // Schedule delayed swap analysis (2 min) — gives time for real trading activity
            let swap_provider = logs_provider.clone();
            let swap_db = db.clone();
            let swap_tg = tg.clone();
            let swap_pool = pool.pool_address;
            let swap_token_str = token_str.clone();
            let swap_block = pool.block_number;
            let weth_is_token0 = pool.token0 == weth;
            let swap_dex = pool.dex.as_str().to_string();

            tokio::spawn(async move {
                // Wait 2 minutes for trading activity to accumulate
                tokio::time::sleep(std::time::Duration::from_secs(120)).await;

                let swap_result = swaps::analyze_swaps(
                    &swap_provider,
                    swap_pool,
                    weth,
                    weth_is_token0,
                    swap_block,
                )
                .await;

                match swap_result {
                    Ok(sa) if sa.total_swaps > 0 => {
                        info!(
                            "Delayed swap check {swap_token_str}: {}/{} buy/sell, {} wallets, sell_vol={:.1}%, manipulation={}",
                            sa.buys, sa.sells, sa.unique_wallets, sa.sell_volume_pct, sa.manipulation_score,
                        );

                        let _ = swap_db.update_swap_analysis(&swap_token_str, &sa);

                        if sa.manipulation_score >= 60 {
                            warn!(
                                "MANIPULATION DETECTED {swap_token_str}: score={} (buys={}, sells={}, wallets={})",
                                sa.manipulation_score, sa.buys, sa.sells, sa.unique_wallets,
                            );

                            // Downgrade trade decision
                            let _ = swap_db.update_trade_decision(&swap_token_str, false, 0);

                            // Alert via Telegram
                            swap_tg.send(&format!(
                                "MANIPULATION WARNING\n\
                                 Token: <code>{swap_token_str}</code>\n\
                                 DEX: {swap_dex}\n\
                                 Score: {}/100\n\
                                 Buys: {} | Sells: {}\n\
                                 Unique wallets: {}\n\
                                 Sell volume: {:.1}%\n\
                                 Repeat buyers: {}\n\
                                 Previously marked as WOULD BUY — now downgraded",
                                sa.manipulation_score,
                                sa.buys, sa.sells,
                                sa.unique_wallets,
                                sa.sell_volume_pct,
                                sa.repeat_buyers,
                            )).await;
                        } else {
                            // Send swap metrics alongside the original alert
                            swap_tg.send(&format!(
                                "Swap check for <code>{swap_token_str}</code>\n\
                                 Buys: {} | Sells: {} | Wallets: {}\n\
                                 Sell vol: {:.1}% | Manipulation: {}/100",
                                sa.buys, sa.sells, sa.unique_wallets,
                                sa.sell_volume_pct, sa.manipulation_score,
                            )).await;
                        }
                    }
                    Ok(_) => {
                        debug!("No swaps found for {swap_token_str} after 2 min");
                    }
                    Err(e) => {
                        warn!("Delayed swap analysis failed for {swap_token_str}: {e}");
                    }
                }
            });

            tg.alert_would_buy(
                &token_str,
                pool.dex.as_str(),
                bytecode_analysis.safety_score,
                liquidity_eth,
                simulation.estimated_buy_tax,
                simulation.estimated_sell_tax,
            )
            .await;

            // Get discovery price
            let price_result = if is_v3 {
                simulator::get_v3_token_price_eth(provider, pool.pool_address, weth).await
            } else {
                simulator::get_token_price_eth(provider, pool.pool_address, weth).await
            };
            if let Ok(price) = price_result {
                let _ = db.update_discovery_price(&token_str, price);
            }

            // Schedule price tracking
            let _ = price_tx
                .send((token, pool.pool_address, weth))
                .await;
        } else {
            info!(
                "SKIP {token_str} (score={}, sell_ok={}, buy_tax={:.1}%, sell_tax={:.1}%, liq={liquidity_eth:.2})",
                bytecode_analysis.safety_score,
                simulation.sell_simulation_passed,
                simulation.estimated_buy_tax,
                simulation.estimated_sell_tax,
            );
        }
    }
}

/// Check pool liquidity, retrying up to 3 times with delays if zero.
/// Liquidity is often added in a separate transaction after pair creation.
async fn get_liquidity_with_retry<P: alloy::providers::Provider>(
    provider: &P,
    pool: alloy::primitives::Address,
    weth: alloy::primitives::Address,
) -> f64 {
    for attempt in 0..3 {
        match simulator::get_pool_liquidity_eth(provider, pool, weth).await {
            Ok(liq) if liq > 0.0 => return liq,
            Ok(_) => {
                if attempt < 2 {
                    debug!("Liquidity is zero, retrying in {}s...", (attempt + 1) * 2);
                    tokio::time::sleep(std::time::Duration::from_secs((attempt + 1) * 2)).await;
                }
            }
            Err(e) => {
                warn!("Liquidity check failed (attempt {}): {e}", attempt + 1);
                if attempt < 2 {
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                }
            }
        }
    }
    0.0
}

/// Same as get_liquidity_with_retry but for V3 pools.
async fn get_v3_liquidity_with_retry<P: alloy::providers::Provider>(
    provider: &P,
    pool: alloy::primitives::Address,
    weth: alloy::primitives::Address,
) -> f64 {
    for attempt in 0..3 {
        match simulator::get_v3_pool_liquidity_eth(provider, pool, weth).await {
            Ok(liq) if liq > 0.0 => return liq,
            Ok(_) => {
                if attempt < 2 {
                    debug!("V3 liquidity is zero, retrying in {}s...", (attempt + 1) * 2);
                    tokio::time::sleep(std::time::Duration::from_secs((attempt + 1) * 2)).await;
                }
            }
            Err(e) => {
                warn!("V3 liquidity check failed (attempt {}): {e}", attempt + 1);
                if attempt < 2 {
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                }
            }
        }
    }
    0.0
}

/// Determine which token in the pair is the new one (not WETH).
/// Returns None if neither token is WETH (we only care about WETH pairs).
fn identify_new_token(pool: &NewPool, weth: alloy::primitives::Address) -> Option<alloy::primitives::Address> {
    if pool.token0 == weth {
        Some(pool.token1)
    } else if pool.token1 == weth {
        Some(pool.token0)
    } else {
        None
    }
}

/// Parse --backfill [hours] from CLI args. Returns Some(hours) if present.
fn parse_backfill_arg() -> Option<u64> {
    let args: Vec<String> = std::env::args().collect();
    let pos = args.iter().position(|a| a == "--backfill")?;
    // If next arg is a number, use it as hours; otherwise default to 24
    let hours = args
        .get(pos + 1)
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(2);
    Some(hours)
}
