use alloy::primitives::{Address, U256};
use alloy::providers::Provider;
use alloy::rpc::types::Filter;
use alloy::sol;
use alloy::sol_types::SolEvent;
use eyre::Result;
use futures::StreamExt;
use parking_lot::RwLock;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tracing::{info, warn};

use crate::db::Database;
use crate::telegram::Telegram;

// ERC20 events on LP tokens
sol! {
    #[sol(rpc)]
    interface IERC20Events {
        event Transfer(address indexed from, address indexed to, uint256 value);
        event Approval(address indexed owner, address indexed spender, uint256 value);
    }
}

/// Pre-rug signal types
#[derive(Debug, Clone)]
pub enum RugSignal {
    /// LP token approval to router — deployer preparing to remove liquidity
    LpApproval {
        owner: Address,
        spender: Address,
        amount: U256,
    },
    /// LP tokens moving — could be transfer to router or different wallet
    LpTransfer {
        from: Address,
        to: Address,
        amount: U256,
    },
}

impl RugSignal {
    pub fn severity(&self) -> &'static str {
        match self {
            RugSignal::LpApproval { .. } => "HIGH",
            RugSignal::LpTransfer { .. } => "CRITICAL",
        }
    }

    pub fn description(&self) -> String {
        match self {
            RugSignal::LpApproval { owner, spender, .. } => {
                format!("LP approval: {owner} approved {spender} (preparing to remove liquidity)")
            }
            RugSignal::LpTransfer { from, to, amount } => {
                format!("LP transfer: {from} -> {to} ({amount} LP tokens moved)")
            }
        }
    }
}

/// Tracked position for LP monitoring
#[derive(Debug, Clone)]
pub struct WatchedPool {
    pub token_address: Address,
    pub pool_address: Address,
    pub router_address: Address,
    pub discovered_block: u64,
    pub discovered_at: chrono::DateTime<chrono::Utc>,
}

/// Thread-safe registry of pools being watched
pub struct WatchList {
    pools: RwLock<HashMap<Address, WatchedPool>>, // keyed by pool_address (= LP token address)
    routers: RwLock<HashSet<Address>>,             // known router addresses
}

impl WatchList {
    pub fn new(routers: Vec<Address>) -> Self {
        Self {
            pools: RwLock::new(HashMap::new()),
            routers: RwLock::new(routers.into_iter().collect()),
        }
    }

    /// Add a pool to watch
    pub fn watch(&self, pool: WatchedPool) {
        info!("Sentinel watching LP: {:?} for token {:?}", pool.pool_address, pool.token_address);
        self.pools.write().insert(pool.pool_address, pool);
    }

    /// Remove a pool from watch (after exit or expiry)
    pub fn unwatch(&self, pool_address: &Address) {
        self.pools.write().remove(pool_address);
    }

    /// Get all watched pool addresses (for subscription filter)
    pub fn pool_addresses(&self) -> Vec<Address> {
        self.pools.read().keys().cloned().collect()
    }

    /// Check if an address is a known router
    pub fn is_router(&self, addr: &Address) -> bool {
        self.routers.read().contains(addr)
    }

    /// Get the watched pool info
    pub fn get_pool(&self, pool_address: &Address) -> Option<WatchedPool> {
        self.pools.read().get(pool_address).cloned()
    }

    /// Number of watched pools
    pub fn count(&self) -> usize {
        self.pools.read().len()
    }
}

/// Run the LP sentinel — watches for pre-rug signals on all tracked pools.
/// This runs as a dedicated background task with its own WebSocket subscription.
/// It must be FAST — detection to alert in < 1 second.
pub async fn run_sentinel<P: Provider + Clone + 'static>(
    provider: P,
    watchlist: Arc<WatchList>,
    db: Arc<Database>,
    tg: Arc<Telegram>,
) -> Result<()> {
    info!("LP sentinel started — watching for pre-rug signals");

    // We need to periodically rebuild the filter as pools are added/removed
    loop {
        let pool_addrs = watchlist.pool_addresses();
        let pool_count = pool_addrs.len();

        if pool_addrs.is_empty() {
            // Nothing to watch — wait and check again
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            continue;
        }

        info!("Sentinel subscribing to {} LP tokens", pool_addrs.len());

        // Subscribe to Transfer and Approval events on all watched LP tokens
        let filter = Filter::new()
            .address(pool_addrs)
            .event_signature(vec![
                IERC20Events::Transfer::SIGNATURE_HASH,
                IERC20Events::Approval::SIGNATURE_HASH,
            ]);

        let sub = match provider.subscribe_logs(&filter).await {
            Ok(sub) => sub,
            Err(e) => {
                warn!("Sentinel subscription failed: {e}, retrying in 5s");
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                continue;
            }
        };

        let mut stream = sub.into_stream();

        // Process events until the stream ends or we need to rebuild the filter
        let rebuild_interval = tokio::time::interval(std::time::Duration::from_secs(30));
        tokio::pin!(rebuild_interval);

        loop {
            tokio::select! {
                Some(log) = stream.next() => {
                    let lp_address = log.address();

                    // Get the watched pool info
                    let pool = match watchlist.get_pool(&lp_address) {
                        Some(p) => p,
                        None => continue, // Pool was removed from watchlist
                    };

                    // Try to decode as Approval
                    if let Ok(event) = log.log_decode::<IERC20Events::Approval>() {
                        let data = &event.inner.data;

                        // Only care about approvals to router addresses (preparing to remove liquidity)
                        if watchlist.is_router(&data.spender) && data.value > U256::ZERO {
                            let signal = RugSignal::LpApproval {
                                owner: data.owner,
                                spender: data.spender,
                                amount: data.value,
                            };

                            handle_rug_signal(&signal, &pool, &db, &tg).await;
                        }
                        continue;
                    }

                    // Try to decode as Transfer
                    if let Ok(event) = log.log_decode::<IERC20Events::Transfer>() {
                        let data = &event.inner.data;

                        // LP tokens moving TO the router = imminent removal
                        if watchlist.is_router(&data.to) && data.value > U256::ZERO {
                            let signal = RugSignal::LpTransfer {
                                from: data.from,
                                to: data.to,
                                amount: data.value,
                            };

                            handle_rug_signal(&signal, &pool, &db, &tg).await;
                        }

                        // LP tokens moving to ANY address (not mint/burn) = suspicious
                        if data.from != Address::ZERO
                            && data.to != Address::ZERO
                            && !watchlist.is_router(&data.to)
                            && data.value > U256::ZERO
                        {
                            // Could be moving LP to a different wallet before rugging
                            // Lower severity — log but don't emergency alert
                            info!(
                                "Sentinel: LP transfer detected {:?} -> {:?} ({} tokens) for {:?}",
                                data.from, data.to, data.value, pool.token_address
                            );
                        }
                    }
                }
                _ = rebuild_interval.tick() => {
                    // Check if watchlist changed — if so, rebuild subscription
                    let current_addrs = watchlist.pool_addresses();
                    if current_addrs.len() != pool_count {
                        info!("Sentinel: watchlist changed, rebuilding subscription");
                        break; // Break inner loop to rebuild
                    }
                }
            }
        }
    }
}

/// Handle a detected pre-rug signal
async fn handle_rug_signal(
    signal: &RugSignal,
    pool: &WatchedPool,
    db: &Database,
    tg: &Telegram,
) {
    let token_str = format!("{:?}", pool.token_address);
    let severity = signal.severity();
    let description = signal.description();

    // Log it
    warn!(
        "RUG SIGNAL [{}] on {}: {}",
        severity, token_str, description
    );

    // Record in database
    let _ = db.mark_rug_signal(&token_str);

    // IMMEDIATE Telegram alert — bypass all alert level filtering
    let emoji = match signal {
        RugSignal::LpApproval { .. } => "LP APPROVAL — RUG IMMINENT",
        RugSignal::LpTransfer { .. } => "LP TRANSFER TO ROUTER — RUG IN PROGRESS",
    };

    tg.send(&format!(
        "<b>{emoji}</b>\n\
         Token: <code>{token_str}</code>\n\
         Pool: <code>{:?}</code>\n\
         {description}\n\
         \n\
         EXIT IMMEDIATELY\n\
         <a href=\"https://basescan.org/address/{token_str}\">BaseScan</a> | \
         <a href=\"https://dexscreener.com/base/{token_str}\">DexScreener</a>",
        pool.pool_address,
    )).await;
}
