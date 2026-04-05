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
