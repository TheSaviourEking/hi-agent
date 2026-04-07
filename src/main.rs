mod bytecode;
mod config;
mod db;
mod deployer;
mod listener;
mod price;
mod rpc;
mod sentinel;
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

    // Initialize Telegram alerts + command listener
    let tg = Arc::new(telegram::Telegram::from_env());
    {
        let tg_listener = tg.clone();
        tokio::spawn(async move {
            tg_listener.run_command_listener().await;
        });
    }

    // Create deployer watcher
    let deployer_watch = Arc::new(deployer::DeployerWatch::new());

    // Create LP sentinel watchlist
    let dex_addrs = config.dex_addresses();
    let watchlist = Arc::new(sentinel::WatchList::new(vec![
        dex_addrs.uniswap_v2_router,
        dex_addrs.uniswap_v3_quoter, // V3 uses different removal path but watch anyway
        dex_addrs.aerodrome_router,
    ]));

    // Create HTTP provider for eth_call simulations
    // (WebSocket is created inside the listener reconnection loop)
    let http_provider = ProviderBuilder::new()
        .connect_http(config.rpc_http_url.parse()?);

    // RPC fallback chain for log queries — ordered by block range limit and reliability
    // Build RPC fallback chain — ordered by getLogs block range limit
    // Best providers first, public fallbacks last
    let logs_chain = {
        let mut endpoints: Vec<(String, &'static str)> = Vec::new();

        if !config.is_testnet {
            // 1. Ankr — up to 10K blocks per getLogs (best for log queries)
            if let Ok(key) = std::env::var("ANKR_API_KEY") {
                endpoints.push((format!("https://rpc.ankr.com/base/{key}"), "Ankr"));
            }

            // 2. QuickNode — up to 10K blocks per getLogs
            if let Ok(url) = std::env::var("QUICKNODE_URL") {
                endpoints.push((url, "QuickNode"));
            }

            // 3. Alchemy — 10 blocks per getLogs on free tier, but works for small ranges
            endpoints.push((config.rpc_http_url.clone(), "Alchemy"));

            // 4. Public RPCs — no API key, rate limited but always available
            endpoints.push(("https://base.llamarpc.com".into(), "LlamaRPC"));
            endpoints.push(("https://base.drpc.org".into(), "dRPC"));
            endpoints.push(("https://mainnet.base.org".into(), "Base Public"));
        } else {
            if let Ok(key) = std::env::var("ANKR_API_KEY") {
                endpoints.push((format!("https://rpc.ankr.com/base_sepolia/{key}"), "Ankr Sepolia"));
            }
            endpoints.push((config.rpc_http_url.clone(), "Alchemy Sepolia"));
            endpoints.push(("https://sepolia.base.org".into(), "Base Sepolia Public"));
        }

        let static_endpoints: Vec<(&str, &'static str)> = endpoints
            .into_iter()
            .map(|(url, label)| {
                let leaked: &'static str = Box::leak(url.into_boxed_str());
                (leaked, label)
            })
            .collect();

        Arc::new(rpc::RpcChain::new(static_endpoints))
    };
    info!("Logs RPC chain: {} providers", logs_chain.len());

    // Verify connection
    let chain_id = http_provider.get_chain_id().await?;
    let block = http_provider.get_block_number().await?;
    info!("Connected to chain {chain_id}, block {block}");

    // Channel: listener -> processor
    let (pool_tx, pool_rx) = mpsc::channel::<NewPool>(500);

    // Channel: processor -> price tracker
    let (price_tx, price_rx) = mpsc::channel(500);

    // Auto-backfill gap: if DB has data, fill from last block to current
    if let Ok(Some(last_db_block)) = db.last_block() {
        if block > last_db_block + 10 {
            let gap = block - last_db_block;
            info!("Gap detected: DB at block {last_db_block}, chain at {block} ({gap} blocks behind)");
            let dex_addrs = config.dex_addresses();
            match listener::backfill_pools(
                &logs_chain,
                &dex_addrs,
                pool_tx.clone(),
                last_db_block + 1,
                block,
            )
            .await
            {
                Ok(count) => info!("Gap backfill: found {count} pools in {gap} blocks"),
                Err(e) => warn!("Gap backfill failed: {e}"),
            }
        }
    }

    // Run backfill if explicitly requested (--backfill or --backfill 2)
    let backfill_hours = parse_backfill_arg();
    if let Some(hours) = backfill_hours {
        let blocks_per_hour = 1800u64; // Base ~2s blocks
        let from_block = block.saturating_sub(hours * blocks_per_hour);
        let dex_addrs = config.dex_addresses();

        info!("Starting backfill: last {hours}h ({from_block}..{block})");
        match listener::backfill_pools(
            &logs_chain,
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

    // Spawn LP sentinel (dedicated WebSocket for pre-rug detection)
    {
        let sentinel_ws_url = config.rpc_ws_url.clone();
        let sentinel_watchlist = watchlist.clone();
        let sentinel_db = db.clone();
        let sentinel_tg = tg.clone();
        tokio::spawn(async move {
            loop {
                let ws = WsConnect::new(&sentinel_ws_url);
                match ProviderBuilder::new().connect_ws(ws).await {
                    Ok(provider) => {
                        info!("LP sentinel WebSocket connected");
                        if let Err(e) = sentinel::run_sentinel(
                            provider,
                            sentinel_watchlist.clone(),
                            sentinel_db.clone(),
                            sentinel_tg.clone(),
                        ).await {
                            warn!("LP sentinel error: {e}");
                        }
                    }
                    Err(e) => {
                        warn!("LP sentinel WebSocket failed: {e}");
                    }
                }
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            }
        });
    }

    // Spawn deployer monitor (checks deployer wallets every 15s)
    {
        let dm_provider = ProviderBuilder::new()
            .connect_http(config.rpc_http_url.parse()?);
        let dm_watch = deployer_watch.clone();
        let dm_db = db.clone();
        let dm_tg = tg.clone();
        tokio::spawn(async move {
            deployer::run_deployer_monitor(dm_provider, dm_watch, dm_db, dm_tg).await;
        });
    }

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
                    let pnl_str = stats.avg_hypothetical_pnl
                        .map(|p| format!("{p:+.1}%"))
                        .unwrap_or_else(|| "N/A".into());
                    let stats_msg = format!(
                        "<b>Stats</b>\n\
                         Tokens: {} | Buy: {} | Honeypots: {}\n\
                         Avg P&L: {pnl_str}",
                        stats.total_tokens,
                        stats.would_have_bought,
                        stats.honeypots_detected,
                    );
                    // Update cached stats for /status command
                    *stats_tg.last_stats.write() = stats_msg.clone();
                    stats_tg.send_stats(&stats_msg).await;
                }
                Err(e) => error!("Failed to get stats: {e}"),
            }
        }
    });

    // Spawn hourly health heartbeat
    let hb_tg = tg.clone();
    let hb_db = db.clone();
    let hb_watchlist = watchlist.clone();
    let hb_provider = ProviderBuilder::new()
        .connect_http(config.rpc_http_url.parse()?);
    tokio::spawn(async move {
        let start = std::time::Instant::now();
        let mut last_block: u64 = 0;
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(3600)).await; // Every hour
            let uptime_hours = start.elapsed().as_secs() / 3600;
            let current_block = hb_provider.get_block_number().await.unwrap_or(0);
            let sentinel_pools = hb_watchlist.count();
            let block_progress = if last_block > 0 {
                format!("{} blocks since last check", current_block.saturating_sub(last_block))
            } else {
                "first check".into()
            };
            last_block = current_block;

            let stats_str = match hb_db.get_stats() {
                Ok(s) => format!("Tokens: {} | Buy: {} | HP: {}", s.total_tokens, s.would_have_bought, s.honeypots_detected),
                Err(_) => "DB error".into(),
            };

            let msg = format!(
                "<b>Heartbeat</b> ({}h uptime)\n\
                 Block: {} ({})\n\
                 {}\n\
                 Sentinel watching: {} pools",
                uptime_hours, current_block, block_progress,
                stats_str, sentinel_pools,
            );
            hb_tg.send(&msg).await;
        }
    });

    // Main processing loop (runs until CTRL+C)
    info!("Observer running — waiting for new pools...");
    tokio::select! {
        _ = process_pools(
            pool_rx,
            http_provider,
            logs_chain,
            db,
            &config,
            weth,
            price_tx,
            tg,
            watchlist,
            deployer_watch,
        ) => {
            warn!("Processing loop ended unexpectedly");
        }
        _ = tokio::signal::ctrl_c() => {
            info!("Shutting down gracefully...");
        }
    }

    Ok(())
}

/// Process each new pool: analyze bytecode, simulate trades, log results.
/// Each token is processed concurrently (up to 10 at once) to avoid head-of-line blocking.
async fn process_pools<P: alloy::providers::Provider + Clone + Send + Sync + 'static>(
    mut rx: mpsc::Receiver<NewPool>,
    provider: P,
    logs_chain: Arc<rpc::RpcChain>,
    db: Arc<Database>,
    config: &Config,
    weth: alloy::primitives::Address,
    price_tx: mpsc::Sender<(
        alloy::primitives::Address,
        alloy::primitives::Address,
        alloy::primitives::Address,
        Dex,
    )>,
    tg: Arc<telegram::Telegram>,
    watchlist: Arc<sentinel::WatchList>,
    deployer_watch: Arc<deployer::DeployerWatch>,
) {
    let dex_addresses = Arc::new(config.dex_addresses());
    let semaphore = Arc::new(tokio::sync::Semaphore::new(10));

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
        // Spawn concurrent processing — limited by semaphore
        let permit = semaphore.clone().acquire_owned().await.unwrap();
        let provider = provider.clone();
        let db = db.clone();
        let tg = tg.clone();
        let logs_chain = logs_chain.clone();
        let dex_addresses = dex_addresses.clone();
        let price_tx = price_tx.clone();
        let watchlist = watchlist.clone();
        let deployer_watch = deployer_watch.clone();

        tokio::spawn(async move {
        let _permit = permit; // held until task completes
        let provider = &provider; // rebind as reference for inner function calls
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
            return;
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
                return;
            }
        };

        // Early reject if bytecode is clearly dangerous
        if bytecode_analysis.safety_score < 20 {
            warn!(
                "REJECTED {token_str}: safety score {} (threshold: 20)",
                bytecode_analysis.safety_score
            );
            let _ = db.update_trade_decision(&token_str, false, bytecode_analysis.safety_score);
            return;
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

        if liquidity_eth < tg.get_min_liquidity() {
            warn!(
                "REJECTED {token_str}: liquidity {liquidity_eth:.4} ETH < {:.4} ETH minimum",
                tg.get_min_liquidity()
            );
            let _ = db.update_trade_decision(&token_str, false, bytecode_analysis.safety_score);
            return;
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
                return;
            }
        };

        // Step 3b: Check LP lock status (V2/Aerodrome only — V3 uses NFT positions)
        let (lp_locked, deployer_lp_pct) = if is_v3 {
            // V3 LP is NFT-based — can't check with ERC20 balanceOf
            // Report as unknown (not locked, 0% unlocked = no data)
            (false, 0.0)
        } else {
            simulator::check_lp_lock(
                provider,
                pool.pool_address,
                None,
            )
            .await
            .unwrap_or((false, 100.0))
        };

        info!(
            "LP lock: locked={lp_locked}, unlocked={deployer_lp_pct:.0}%"
        );
        let _ = db.update_lp_lock(&token_str, lp_locked, deployer_lp_pct);

        // Step 4: Basic checks — read live thresholds (may be changed via Telegram)
        let live_threshold = tg.get_safety_threshold();
        let live_min_liq = tg.get_min_liquidity();
        let live_max_buy_tax = tg.get_max_buy_tax();
        let live_max_sell_tax = tg.get_max_sell_tax();

        let passes_basic = bytecode_analysis.safety_score >= live_threshold
            && simulation.sell_simulation_passed
            && simulation.estimated_buy_tax <= live_max_buy_tax
            && simulation.estimated_sell_tax <= live_max_sell_tax
            && liquidity_eth >= live_min_liq;

        if !passes_basic {
            let _ = db.update_trade_decision(&token_str, false, bytecode_analysis.safety_score);
        } else {
            // LP lock is a scoring factor, not a hard gate — warn but don't reject
            if !lp_locked {
                warn!(
                    "LP UNLOCKED {token_str}: {deployer_lp_pct:.0}% unlocked — rug risk"
                );
            }
            info!(
                "CANDIDATE {token_str} (score={}, liq={liquidity_eth:.2} ETH, buy_tax={:.1}%, sell_tax={:.1}%) — awaiting swap analysis",
                bytecode_analysis.safety_score,
                simulation.estimated_buy_tax,
                simulation.estimated_sell_tax,
            );

            // Register with LP sentinel for pre-rug monitoring
            let router_for_sentinel = match pool.dex {
                Dex::UniswapV2 => dex_addresses.uniswap_v2_router,
                Dex::UniswapV3 => dex_addresses.uniswap_v3_quoter,
                Dex::Aerodrome => dex_addresses.aerodrome_router,
            };
            watchlist.watch(sentinel::WatchedPool {
                token_address: token,
                pool_address: pool.pool_address,
                router_address: router_for_sentinel,
                discovered_block: pool.block_number,
                discovered_at: pool.discovered_at,
            });

            // Track deployer wallet for pre-rug signals
            // Get the pool creator's address from the creation transaction
            if let Some(tx_hash) = pool.deployer.or_else(|| {
                // If we don't have the deployer yet, skip — will be available
                // when we add tx hash tracking to the event decoder
                None
            }) {
                if let Ok(balance) = provider.get_balance(tx_hash).await {
                    let eth_balance = balance.to::<u128>() as f64 / 1e18;
                    deployer_watch.track(deployer::TrackedDeployer {
                        deployer_address: tx_hash,
                        token_address: token,
                        pool_address: pool.pool_address,
                        initial_eth_balance: eth_balance,
                    });
                }
            }

            // Notify that we found a candidate (swap verdict follows in 2 min)
            let lp_status = if lp_locked { "LOCKED" } else { "UNLOCKED" };
            tg.send_candidate(&format!(
                "CANDIDATE on {}\n\
                 Token: <code>{token_str}</code>\n\
                 Score: {}/100 | Liq: {liquidity_eth:.2} ETH\n\
                 Buy tax: {:.1}% | Sell tax: {:.1}%\n\
                 LP: {lp_status} ({deployer_lp_pct:.0}% unlocked)\n\
                 Swap analysis in 2 min...",
                pool.dex,
                bytecode_analysis.safety_score,
                simulation.estimated_buy_tax,
                simulation.estimated_sell_tax,
            ))
            .await;

            // Schedule swap analysis after 2 min, then make final decision
            let swap_provider = logs_chain.clone();
            let swap_db = db.clone();
            let swap_tg = tg.clone();
            let swap_pool = pool.pool_address;
            let swap_token_str = token_str.clone();
            let swap_block = pool.block_number;
            let swap_score = bytecode_analysis.safety_score;
            let swap_liq = liquidity_eth;
            let swap_buy_tax = simulation.estimated_buy_tax;
            let swap_sell_tax = simulation.estimated_sell_tax;
            let weth_is_token0 = pool.token0 == weth;
            let swap_dex = pool.dex.as_str().to_string();

            tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_secs(120)).await;

                let swap_result = swaps::analyze_swaps(
                    &swap_provider,
                    swap_pool,
                    weth,
                    weth_is_token0,
                    swap_block,
                    swap_liq,
                )
                .await;

                let sa = swap_result.unwrap_or_default();
                let _ = swap_db.update_swap_analysis(&swap_token_str, &sa);

                if sa.total_swaps > 0 {
                    info!(
                        "Swap verdict {swap_token_str}: {}/{} buy/sell, {} wallets, sell_vol={:.1}%, manipulation={}",
                        sa.buys, sa.sells, sa.unique_wallets, sa.sell_volume_pct, sa.manipulation_score,
                    );
                }

                let manipulation_ok = sa.manipulation_score < 60;

                if manipulation_ok {
                    // FINAL VERDICT: WOULD BUY
                    let _ = swap_db.update_trade_decision(&swap_token_str, true, swap_score);

                    info!("WOULD BUY {swap_token_str} (manipulation={}, swaps={})", sa.manipulation_score, sa.total_swaps);

                    swap_tg.send_verdict(&format!(
                        "<b>WOULD BUY</b> on {swap_dex}\n\
                         Token: <code>{swap_token_str}</code>\n\
                         Score: {swap_score}/100 | Liq: {swap_liq:.2} ETH\n\
                         Buy tax: {swap_buy_tax:.1}% | Sell tax: {swap_sell_tax:.1}%\n\
                         Swaps: {} buy / {} sell | {} wallets\n\
                         Sell vol: {:.1}% | Manipulation: {}/100\n\
                         <a href=\"https://basescan.org/address/{swap_token_str}\">BaseScan</a> | \
                         <a href=\"https://dexscreener.com/base/{swap_token_str}\">DexScreener</a>",
                        sa.buys, sa.sells, sa.unique_wallets,
                        sa.sell_volume_pct, sa.manipulation_score,
                    )).await;
                } else {
                    // FINAL VERDICT: REJECTED
                    let _ = swap_db.update_trade_decision(&swap_token_str, false, swap_score);

                    warn!(
                        "REJECTED {swap_token_str}: manipulation={} (buys={}, sells={}, wallets={})",
                        sa.manipulation_score, sa.buys, sa.sells, sa.unique_wallets,
                    );

                    swap_tg.send_verdict(&format!(
                        "REJECTED (manipulation)\n\
                         Token: <code>{swap_token_str}</code>\n\
                         Buys: {} | Sells: {} | Wallets: {}\n\
                         Sell vol: {:.1}% | Score: {}/100",
                        sa.buys, sa.sells, sa.unique_wallets,
                        sa.sell_volume_pct, sa.manipulation_score,
                    )).await;
                }
            });

            // Get discovery price
            let price_result = if is_v3 {
                simulator::get_v3_token_price_eth(provider, pool.pool_address, weth).await
            } else {
                simulator::get_token_price_eth(provider, pool.pool_address, weth).await
            };
            if let Ok(price) = price_result {
                let _ = db.update_discovery_price(&token_str, price);
            }

            // Schedule price tracking (for all candidates, regardless of swap verdict)
            let _ = price_tx
                .send((token, pool.pool_address, weth, pool.dex))
                .await;
        }
        }); // end tokio::spawn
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
