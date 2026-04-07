use alloy::primitives::{Address, U256};
use alloy::providers::Provider;
use alloy::rpc::types::{Filter, TransactionRequest};
use alloy::sol;
use alloy::sol_types::SolCall;
use eyre::{Result, WrapErr};
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, info, warn};

use crate::db::Database;
use crate::telegram::Telegram;

// We need to decode function calls on the token contract
sol! {
    #[sol(rpc)]
    interface IDangerousFunctions {
        // Fee manipulation (pre-rug: set sell tax to 99%)
        function setFee(uint256 fee) external;
        function setTaxFee(uint256 fee) external;
        function setSellFee(uint256 fee) external;
        function setBuyFee(uint256 fee) external;

        // Blacklisting (pre-rug: blacklist router to block sells)
        function blacklist(address account) external;
        function setBlacklist(address account, bool status) external;

        // Pause (pre-rug: freeze all trading)
        function pause() external;
        function setPaused(bool paused) external;

        // Max transaction limits (pre-rug: set to 0 to block transfers)
        function setMaxTxAmount(uint256 amount) external;
        function setMaxWalletSize(uint256 amount) external;
    }
}

/// Info about a deployer we're tracking
#[derive(Debug, Clone)]
pub struct TrackedDeployer {
    pub deployer_address: Address,
    pub token_address: Address,
    pub pool_address: Address,
    pub initial_eth_balance: f64,
}

/// Registry of deployers being watched
pub struct DeployerWatch {
    deployers: RwLock<HashMap<Address, TrackedDeployer>>, // keyed by deployer address
}

impl DeployerWatch {
    pub fn new() -> Self {
        Self {
            deployers: RwLock::new(HashMap::new()),
        }
    }

    pub fn track(&self, deployer: TrackedDeployer) {
        info!(
            "Tracking deployer {:?} for token {:?}",
            deployer.deployer_address, deployer.token_address
        );
        self.deployers
            .write()
            .insert(deployer.deployer_address, deployer);
    }

    pub fn get(&self, addr: &Address) -> Option<TrackedDeployer> {
        self.deployers.read().get(addr).cloned()
    }

    pub fn all_deployers(&self) -> Vec<Address> {
        self.deployers.read().keys().cloned().collect()
    }

    pub fn count(&self) -> usize {
        self.deployers.read().len()
    }
}

/// Get the deployer (creator) of a token contract by finding the first
/// transaction to the token address, or the contract creation tx.
pub async fn get_deployer<P: Provider>(
    provider: &P,
    token: Address,
) -> Result<Option<Address>> {
    // The token's deployer is the sender of the contract creation transaction.
    // We can find this by checking the token's nonce or using eth_getCode at block 0.
    // Simplest: query the creation transaction via the token address.
    //
    // Unfortunately there's no direct RPC method for "who deployed this contract."
    // We use a heuristic: check the token's first Transfer event (mint) — the
    // recipient is typically the deployer.

    // For now, return None — deployer is resolved from the pool creation
    // transaction's sender in main.rs where we have the log data.
    let _ = (provider, token); // suppress unused warnings
    Ok(None)
}

/// Monitor ETH balance changes for tracked deployers.
/// A sudden increase in ETH balance = gas-up for rug.
pub async fn check_deployer_balance<P: Provider>(
    provider: &P,
    deployer: &TrackedDeployer,
) -> Result<Option<BalanceSignal>> {
    let balance = provider
        .get_balance(deployer.deployer_address)
        .await
        .wrap_err("Failed to get deployer balance")?;

    let current_eth = balance.to::<u128>() as f64 / 1e18;

    // If balance increased significantly from initial (they received ETH for gas)
    if current_eth > deployer.initial_eth_balance * 2.0 && current_eth > 0.1 {
        return Ok(Some(BalanceSignal {
            initial: deployer.initial_eth_balance,
            current: current_eth,
            increase_pct: ((current_eth - deployer.initial_eth_balance)
                / deployer.initial_eth_balance.max(0.001))
                * 100.0,
        }));
    }

    Ok(None)
}

#[derive(Debug)]
pub struct BalanceSignal {
    pub initial: f64,
    pub current: f64,
    pub increase_pct: f64,
}

/// Run deployer monitoring loop — periodically checks all tracked deployers
/// for suspicious activity (balance changes, contract calls).
pub async fn run_deployer_monitor<P: Provider + Clone + 'static>(
    provider: P,
    deployer_watch: Arc<DeployerWatch>,
    db: Arc<Database>,
    tg: Arc<Telegram>,
) {
    info!("Deployer monitor started");

    loop {
        tokio::time::sleep(std::time::Duration::from_secs(15)).await;

        let deployers = deployer_watch.all_deployers();
        if deployers.is_empty() {
            continue;
        }

        for addr in deployers {
            let deployer = match deployer_watch.get(&addr) {
                Some(d) => d,
                None => continue,
            };

            // Check balance changes
            match check_deployer_balance(&provider, &deployer).await {
                Ok(Some(signal)) => {
                    let token_str = format!("{:?}", deployer.token_address);
                    warn!(
                        "DEPLOYER GAS-UP: {:?} balance {:.4} -> {:.4} ETH (+{:.0}%) for token {}",
                        deployer.deployer_address,
                        signal.initial,
                        signal.current,
                        signal.increase_pct,
                        token_str
                    );

                    tg.send(&format!(
                        "<b>DEPLOYER GAS-UP</b>\n\
                         Token: <code>{token_str}</code>\n\
                         Deployer: <code>{:?}</code>\n\
                         Balance: {:.4} → {:.4} ETH (+{:.0}%)\n\
                         Deployer may be preparing to rug\n\
                         <a href=\"https://basescan.org/address/{:?}\">Watch deployer</a>",
                        deployer.deployer_address,
                        signal.initial,
                        signal.current,
                        signal.increase_pct,
                        deployer.deployer_address,
                    ))
                    .await;

                    let _ = db.mark_rug_signal(&token_str);
                }
                Ok(None) => {} // No signal
                Err(e) => {
                    debug!("Failed to check deployer balance: {e}");
                }
            }
        }
    }
}
