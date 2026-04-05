use alloy::providers::Provider;
use alloy::rpc::types::Filter;
use alloy::sol;
use alloy::sol_types::SolEvent;
use chrono::Utc;
use eyre::{Result, WrapErr};
use futures::StreamExt;
use tracing::{debug, error, info, warn};

use crate::config::DexAddresses;
use crate::types::{Dex, NewPool};

// Uniswap V2 Factory
sol! {
    #[sol(rpc)]
    interface IUniswapV2Factory {
        event PairCreated(address indexed token0, address indexed token1, address pair, uint256 pairIndex);
    }
}

// Uniswap V3 Factory
sol! {
    #[sol(rpc)]
    interface IUniswapV3Factory {
        event PoolCreated(address indexed token0, address indexed token1, uint24 indexed fee, int24 tickSpacing, address pool);
    }
}

// Aerodrome Factory
sol! {
    #[sol(rpc)]
    interface IAerodromeFactory {
        event PoolCreated(address indexed token0, address indexed token1, bool stable, address pool, uint256 poolIndex);
    }
}

/// Listen for new pool creation events on all configured DEXes
pub async fn listen_for_new_pools<P: Provider + Clone + 'static>(
    provider: P,
    dex_addresses: &DexAddresses,
    tx: tokio::sync::mpsc::Sender<NewPool>,
) -> Result<()> {
    let factories = dex_addresses.factory_addresses();

    info!(
        "Subscribing to pool creation events on {} factories",
        factories.len()
    );

    // Collect all event signatures we care about
    let event_sigs = vec![
        IUniswapV2Factory::PairCreated::SIGNATURE_HASH,
        IUniswapV3Factory::PoolCreated::SIGNATURE_HASH,
        IAerodromeFactory::PoolCreated::SIGNATURE_HASH,
    ];

    let filter = Filter::new()
        .address(factories.clone())
        .event_signature(event_sigs);

    let sub = provider
        .subscribe_logs(&filter)
        .await
        .wrap_err("Failed to subscribe to pool creation events")?;

    let mut stream = sub.into_stream();

    info!("Listening for new pool creation events...");

    while let Some(log) = stream.next().await {
        let factory_addr = log.address();

        // Determine which DEX this came from
        let dex = if factory_addr == dex_addresses.uniswap_v2_factory {
            Dex::UniswapV2
        } else if factory_addr == dex_addresses.uniswap_v3_factory {
            Dex::UniswapV3
        } else if factory_addr == dex_addresses.aerodrome_factory {
            Dex::Aerodrome
        } else {
            warn!("Unknown factory address: {factory_addr}");
            continue;
        };

        // Decode based on DEX type
        let pool = match dex {
            Dex::UniswapV2 => decode_v2_pair_created(&log),
            Dex::UniswapV3 => decode_v3_pool_created(&log),
            Dex::Aerodrome => decode_aerodrome_pool_created(&log),
        };

        match pool {
            Ok(new_pool) => {
                let fee_str = new_pool
                    .fee_tier
                    .map(|f| format!(", fee={f}"))
                    .unwrap_or_default();

                info!(
                    "New {dex} pool: {} (token0={}, token1={}{fee_str}) at block {}",
                    new_pool.pool_address,
                    new_pool.token0,
                    new_pool.token1,
                    new_pool.block_number
                );

                if let Err(e) = tx.send(new_pool).await {
                    error!("Failed to send new pool to channel: {e}");
                }
            }
            Err(e) => {
                debug!("Failed to decode pool creation event: {e}");
            }
        }
    }

    warn!("Pool creation event stream ended");
    Ok(())
}

/// Backfill historical pool creation events from `from_block` to `to_block`.
/// Uses HTTP provider (eth_getLogs) and sends results through the same channel.
/// Processes in chunks to stay within RPC limits.
pub async fn backfill_pools<P: Provider + Clone>(
    provider: P,
    dex_addresses: &DexAddresses,
    tx: tokio::sync::mpsc::Sender<NewPool>,
    from_block: u64,
    to_block: u64,
) -> Result<u64> {
    let factories = dex_addresses.factory_addresses();
    let event_sigs = vec![
        IUniswapV2Factory::PairCreated::SIGNATURE_HASH,
        IUniswapV3Factory::PoolCreated::SIGNATURE_HASH,
        IAerodromeFactory::PoolCreated::SIGNATURE_HASH,
    ];

    // Process in chunks of 2000 blocks (Alchemy free tier limit ~10k, but be safe)
    // Alchemy free tier: max 10 blocks per eth_getLogs request
    const CHUNK_SIZE: u64 = 10;
    let mut total_found = 0u64;
    let mut current = from_block;

    info!(
        "Backfilling blocks {from_block}..{to_block} ({} blocks)",
        to_block - from_block
    );

    while current <= to_block {
        let chunk_end = (current + CHUNK_SIZE - 1).min(to_block);

        let filter = Filter::new()
            .address(factories.clone())
            .event_signature(event_sigs.clone())
            .from_block(current)
            .to_block(chunk_end);

        let logs = match provider.get_logs(&filter).await {
            Ok(logs) => logs,
            Err(e) => {
                warn!("Backfill chunk {current}..{chunk_end} failed: {e}, retrying...");
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                // Retry once
                provider
                    .get_logs(&filter)
                    .await
                    .wrap_err_with(|| format!("Backfill retry failed for {current}..{chunk_end}"))?
            }
        };

        for log in &logs {
            let pool = decode_log(log, dex_addresses);
            match pool {
                Ok(new_pool) => {
                    if let Err(e) = tx.send(new_pool).await {
                        error!("Failed to send backfilled pool: {e}");
                    }
                    total_found += 1;
                }
                Err(_) => {
                    // Skip undecodable logs silently during backfill
                }
            }
        }

        if !logs.is_empty() {
            debug!(
                "Backfill {current}..{chunk_end}: found {} pools",
                logs.len()
            );
        }

        current = chunk_end + 1;

        // Small delay to avoid RPC rate limiting
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }

    info!("Backfill complete: found {total_found} pools in {} blocks", to_block - from_block);
    Ok(total_found)
}

/// Decode a log into a NewPool, determining DEX from the factory address.
fn decode_log(
    log: &alloy::rpc::types::Log,
    dex_addresses: &DexAddresses,
) -> Result<NewPool> {
    let factory_addr = log.address();

    if factory_addr == dex_addresses.uniswap_v2_factory {
        decode_v2_pair_created(log)
    } else if factory_addr == dex_addresses.uniswap_v3_factory {
        decode_v3_pool_created(log)
    } else if factory_addr == dex_addresses.aerodrome_factory {
        decode_aerodrome_pool_created(log)
    } else {
        eyre::bail!("Unknown factory: {factory_addr}")
    }
}

fn decode_v2_pair_created(log: &alloy::rpc::types::Log) -> Result<NewPool> {
    let event = log
        .log_decode::<IUniswapV2Factory::PairCreated>()
        .wrap_err("Failed to decode V2 PairCreated")?;

    let inner = event.inner.data;

    Ok(NewPool {
        dex: Dex::UniswapV2,
        pool_address: inner.pair,
        token0: inner.token0,
        token1: inner.token1,
        fee_tier: None,
        block_number: log.block_number.unwrap_or(0),
        discovered_at: Utc::now(),
    })
}

fn decode_v3_pool_created(log: &alloy::rpc::types::Log) -> Result<NewPool> {
    let event = log
        .log_decode::<IUniswapV3Factory::PoolCreated>()
        .wrap_err("Failed to decode V3 PoolCreated")?;

    let inner = event.inner.data;

    Ok(NewPool {
        dex: Dex::UniswapV3,
        pool_address: inner.pool,
        token0: inner.token0,
        token1: inner.token1,
        fee_tier: Some(inner.fee.to::<u32>()),
        block_number: log.block_number.unwrap_or(0),
        discovered_at: Utc::now(),
    })
}

fn decode_aerodrome_pool_created(log: &alloy::rpc::types::Log) -> Result<NewPool> {
    let event = log
        .log_decode::<IAerodromeFactory::PoolCreated>()
        .wrap_err("Failed to decode Aerodrome PoolCreated")?;

    let inner = event.inner.data;

    Ok(NewPool {
        dex: Dex::Aerodrome,
        pool_address: inner.pool,
        token0: inner.token0,
        token1: inner.token1,
        fee_tier: None,
        block_number: log.block_number.unwrap_or(0),
        discovered_at: Utc::now(),
    })
}
