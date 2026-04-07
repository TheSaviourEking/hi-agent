use alloy::primitives::Address;
use alloy::providers::Provider;
use chrono::Utc;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

use crate::db::Database;
use crate::simulator;
use crate::types::{Dex, PriceCheckType};

/// A scheduled price check
#[derive(Debug, Clone)]
struct ScheduledCheck {
    token_address: Address,
    pool_address: Address,
    weth: Address,
    dex: Dex,
    check_type: PriceCheckType,
    check_at_unix: i64,
}

/// Receives new tokens and schedules price checks at +5m, +30m, +1h, +24h
pub async fn run_price_tracker<P: Provider + Clone + 'static>(
    provider: P,
    db: Arc<Database>,
    mut rx: mpsc::Receiver<(Address, Address, Address, Dex)>, // (token, pool, weth, dex)
) {
    let mut scheduled: Vec<ScheduledCheck> = Vec::new();

    info!("Price tracker started");

    loop {
        // Check for new tokens to track (non-blocking)
        while let Ok((token, pool, weth, dex)) = rx.try_recv() {
            let now = Utc::now().timestamp();
            let token_str = format!("{token:?}");

            // Schedule all price checks
            let checks = [
                (PriceCheckType::FiveMin, 5 * 60),
                (PriceCheckType::ThirtyMin, 30 * 60),
                (PriceCheckType::OneHour, 60 * 60),
                (PriceCheckType::TwentyFourHour, 24 * 60 * 60),
            ];

            for (check_type, delay_secs) in checks {
                scheduled.push(ScheduledCheck {
                    token_address: token,
                    pool_address: pool,
                    weth,
                    dex,
                    check_type,
                    check_at_unix: now + delay_secs,
                });
            }

            debug!("Scheduled 4 price checks for {token_str}");
        }

        // Process any checks that are due
        let now = Utc::now().timestamp();
        let mut remaining = Vec::new();

        for check in scheduled.drain(..) {
            if now >= check.check_at_unix {
                // Time to check price
                let provider = provider.clone();
                let db = db.clone();

                tokio::spawn(async move {
                    execute_price_check(&provider, &db, &check).await;
                });
            } else {
                remaining.push(check);
            }
        }

        scheduled = remaining;

        // Sleep 10 seconds between poll cycles
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
    }
}

async fn execute_price_check<P: Provider>(
    provider: &P,
    db: &Database,
    check: &ScheduledCheck,
) {
    let token_str = format!("{:?}", check.token_address);
    let check_name = check.check_type.column_name();

    // Check price — use correct function for DEX type
    let price_result = match check.dex {
        Dex::UniswapV3 => {
            simulator::get_v3_token_price_eth(provider, check.pool_address, check.weth).await
        }
        _ => {
            simulator::get_token_price_eth(provider, check.pool_address, check.weth).await
        }
    };
    match price_result
    {
        Ok(price) => {
            if let Err(e) =
                db.update_price(&token_str, check.check_type, price)
            {
                error!("Failed to update price for {token_str}: {e}");
            }

            // Update peak price
            let time_str = Utc::now().to_rfc3339();
            if let Err(e) = db.update_peak_price(&token_str, price, &time_str) {
                error!("Failed to update peak price for {token_str}: {e}");
            }

            // If this is the 1h check, calculate hypothetical P&L
            if matches!(check.check_type, PriceCheckType::OneHour) {
                if let Err(e) = db.update_hypothetical_pnl(&token_str) {
                    error!("Failed to update P&L for {token_str}: {e}");
                }
            }
        }
        Err(_) => {
            // Price query failed — pool likely rugged (reserves gone).
            // Record price as 0 so P&L calculation shows the loss.
            debug!("Price unavailable for {token_str} ({check_name}) — recording as 0 (rugged)");
            let _ = db.update_price(&token_str, check.check_type, 0.0);

            if matches!(check.check_type, PriceCheckType::OneHour) {
                let _ = db.update_hypothetical_pnl(&token_str);
            }
        }
    }

    // Check liquidity at the same checkpoint
    let liq_result = match check.dex {
        Dex::UniswapV3 => {
            simulator::get_v3_pool_liquidity_eth(provider, check.pool_address, check.weth).await
        }
        _ => {
            simulator::get_pool_liquidity_eth(provider, check.pool_address, check.weth).await
        }
    };
    match liq_result
    {
        Ok(liq) => {
            info!(
                "Check {check_name} for {token_str}: liq={liq:.4} ETH"
            );

            if let Err(e) =
                db.update_liquidity_at(&token_str, check.check_type, liq)
            {
                error!("Failed to update liquidity for {token_str}: {e}");
            }

            if liq < 0.01 {
                warn!("Liquidity near zero for {token_str} at {check_name} — likely rug");
            }
        }
        Err(e) => {
            warn!(
                "Failed to get liquidity for {token_str} ({check_name}): {e}"
            );
        }
    }
}
