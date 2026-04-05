use alloy::primitives::B256;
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

// ABI for Uniswap V2 Factory PairCreated event
sol! {
    #[sol(rpc)]
    interface IUniswapV2Factory {
        event PairCreated(address indexed token0, address indexed token1, address pair, uint256 pairIndex);
    }
}

// Aerodrome uses the same event signature for pool creation
sol! {
    #[sol(rpc)]
    interface IAerodromeFactory {
        event PoolCreated(address indexed token0, address indexed token1, bool stable, address pool, uint256 poolIndex);
    }
}

/// PairCreated event topic0 (keccak256 of event signature)
/// keccak256("PairCreated(address,address,address,uint256)")
fn pair_created_topic() -> B256 {
    IUniswapV2Factory::PairCreated::SIGNATURE_HASH
}

/// PoolCreated event topic0 for Aerodrome
/// keccak256("PoolCreated(address,address,bool,address,uint256)")
fn pool_created_topic() -> B256 {
    IAerodromeFactory::PoolCreated::SIGNATURE_HASH
}

/// Listen for new pool creation events on all configured DEXes
pub async fn listen_for_new_pools<P: Provider + Clone + 'static>(
    provider: P,
    dex_addresses: &DexAddresses,
    tx: tokio::sync::mpsc::Sender<NewPool>,
) -> Result<()> {
    let factories = dex_addresses.factory_addresses();

    info!(
        "Subscribing to PairCreated events on {} factories",
        factories.len()
    );

    // Build filter for all factory addresses
    let filter = Filter::new()
        .address(factories.clone())
        .event_signature(vec![pair_created_topic(), pool_created_topic()]);

    // Subscribe to logs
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
        } else if factory_addr == dex_addresses.aerodrome_factory {
            Dex::Aerodrome
        } else {
            warn!("Unknown factory address: {factory_addr}");
            continue;
        };

        // Decode based on DEX type
        let pool = match dex {
            Dex::UniswapV2 => decode_uniswap_v2_pair_created(&log, dex),
            Dex::Aerodrome => decode_aerodrome_pool_created(&log, dex),
        };

        match pool {
            Ok(new_pool) => {
                info!(
                    "New {dex} pool: {} (token0={}, token1={}) at block {}",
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

fn decode_uniswap_v2_pair_created(
    log: &alloy::rpc::types::Log,
    dex: Dex,
) -> Result<NewPool> {
    let event = log
        .log_decode::<IUniswapV2Factory::PairCreated>()
        .wrap_err("Failed to decode PairCreated event")?;

    let inner = event.inner.data;

    Ok(NewPool {
        dex,
        pool_address: inner.pair,
        token0: inner.token0,
        token1: inner.token1,
        block_number: log.block_number.unwrap_or(0),
        discovered_at: Utc::now(),
    })
}

fn decode_aerodrome_pool_created(
    log: &alloy::rpc::types::Log,
    dex: Dex,
) -> Result<NewPool> {
    let event = log
        .log_decode::<IAerodromeFactory::PoolCreated>()
        .wrap_err("Failed to decode PoolCreated event")?;

    let inner = event.inner.data;

    Ok(NewPool {
        dex,
        pool_address: inner.pool,
        token0: inner.token0,
        token1: inner.token1,
        block_number: log.block_number.unwrap_or(0),
        discovered_at: Utc::now(),
    })
}
