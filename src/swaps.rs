use alloy::primitives::{Address, U256};
use alloy::rpc::types::Filter;
use alloy::sol;
use alloy::sol_types::SolEvent;
use eyre::Result;
use std::collections::HashSet;
use tracing::{debug, warn};

use crate::rpc::RpcChain;

// Uniswap V2/Aerodrome Swap event
sol! {
    #[sol(rpc)]
    interface IUniswapV2Pair {
        event Swap(
            address indexed sender,
            uint256 amount0In,
            uint256 amount1In,
            uint256 amount0Out,
            uint256 amount1Out,
            address indexed to
        );
    }
}

/// Analysis of recent swap activity on a pool
#[derive(Debug, Clone)]
pub struct SwapAnalysis {
    pub total_swaps: u32,
    pub buys: u32,
    pub sells: u32,
    pub buy_pct: f64,
    pub unique_wallets: u32,
    pub unique_buyers: u32,
    pub unique_sellers: u32,
    pub buy_volume_eth: f64,
    pub sell_volume_eth: f64,
    pub sell_volume_pct: f64,       // sell_volume / total_volume * 100
    pub repeat_buyers: u32,          // wallets that bought more than once
    pub manipulation_score: u8,      // 0-100, higher = more suspicious
}

impl Default for SwapAnalysis {
    fn default() -> Self {
        Self {
            total_swaps: 0,
            buys: 0,
            sells: 0,
            buy_pct: 0.0,
            unique_wallets: 0,
            unique_buyers: 0,
            unique_sellers: 0,
            buy_volume_eth: 0.0,
            sell_volume_eth: 0.0,
            sell_volume_pct: 0.0,
            repeat_buyers: 0,
            manipulation_score: 0,
        }
    }
}

/// Analyze recent swap events on a pool to detect manipulation.
/// Looks at swaps from `from_block` to current block.
/// `weth_is_token0` indicates which side of the pair is WETH.
pub async fn analyze_swaps(
    rpc: &RpcChain,
    pool: Address,
    weth: Address,
    weth_is_token0: bool,
    from_block: u64,
    liquidity_eth: f64,
) -> Result<SwapAnalysis> {
    let current_block = rpc.get_block_number().await?;

    // Don't scan more than 200 blocks back (~6.5 min on Base)
    let scan_from = from_block.max(current_block.saturating_sub(200));

    // Using Ankr provider — no strict block limit, but scan in reasonable chunks
    let mut all_swaps: Vec<SwapEvent> = Vec::new();
    let mut current = scan_from;

    while current <= current_block {
        let chunk_end = (current + 199).min(current_block);

        let filter = Filter::new()
            .address(pool)
            .event_signature(IUniswapV2Pair::Swap::SIGNATURE_HASH)
            .from_block(current)
            .to_block(chunk_end);

        match rpc.get_logs(&filter).await {
            Ok(logs) => {
                for log in logs {
                    if let Ok(event) = log.log_decode::<IUniswapV2Pair::Swap>() {
                        let data = &event.inner.data;

                        // Determine if this is a buy or sell
                        // Buy = WETH goes in, tokens come out
                        // Sell = tokens go in, WETH comes out
                        let (is_buy, eth_amount) = if weth_is_token0 {
                            if data.amount0In > U256::ZERO {
                                (true, data.amount0In)
                            } else {
                                (false, data.amount0Out)
                            }
                        } else if data.amount1In > U256::ZERO {
                            (true, data.amount1In)
                        } else {
                            (false, data.amount1Out)
                        };

                        all_swaps.push(SwapEvent {
                            sender: data.sender,
                            to: data.to,
                            is_buy,
                            eth_amount,
                        });
                    }
                }
            }
            Err(e) => {
                debug!("Failed to get swap logs for {current}..{chunk_end}: {e}");
            }
        }

        current = chunk_end + 1;
        // Small delay to avoid rate limits
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    if all_swaps.is_empty() {
        return Ok(SwapAnalysis::default());
    }

    // Analyze
    let total = all_swaps.len() as u32;
    let buys = all_swaps.iter().filter(|s| s.is_buy).count() as u32;
    let sells = total - buys;

    let mut all_wallets = HashSet::new();
    let mut buyer_wallets: HashSet<Address> = HashSet::new();
    let mut seller_wallets: HashSet<Address> = HashSet::new();
    let mut buyer_counts: std::collections::HashMap<Address, u32> = std::collections::HashMap::new();

    let mut buy_vol_wei = U256::ZERO;
    let mut sell_vol_wei = U256::ZERO;

    for swap in &all_swaps {
        // Use `to` as the user wallet (sender is usually the router)
        let wallet = swap.to;
        all_wallets.insert(wallet);

        if swap.is_buy {
            buyer_wallets.insert(wallet);
            *buyer_counts.entry(wallet).or_insert(0) += 1;
            buy_vol_wei += swap.eth_amount;
        } else {
            seller_wallets.insert(wallet);
            sell_vol_wei += swap.eth_amount;
        }
    }

    let buy_vol_eth = u256_to_f64(buy_vol_wei) / 1e18;
    let sell_vol_eth = u256_to_f64(sell_vol_wei) / 1e18;
    let total_vol = buy_vol_eth + sell_vol_eth;
    let sell_vol_pct = if total_vol > 0.0 {
        sell_vol_eth / total_vol * 100.0
    } else {
        0.0
    };

    let buy_pct = if total > 0 {
        buys as f64 / total as f64 * 100.0
    } else {
        0.0
    };

    let repeat_buyers = buyer_counts.values().filter(|&&c| c > 1).count() as u32;

    // Calculate manipulation score
    let manipulation_score = calculate_manipulation_score(
        buys,
        sells,
        buy_pct,
        all_wallets.len() as u32,
        sell_vol_pct,
        repeat_buyers,
        total,
        buy_vol_eth,
        liquidity_eth,
    );

    Ok(SwapAnalysis {
        total_swaps: total,
        buys,
        sells,
        buy_pct,
        unique_wallets: all_wallets.len() as u32,
        unique_buyers: buyer_wallets.len() as u32,
        unique_sellers: seller_wallets.len() as u32,
        buy_volume_eth: buy_vol_eth,
        sell_volume_eth: sell_vol_eth,
        sell_volume_pct: sell_vol_pct,
        repeat_buyers,
        manipulation_score,
    })
}

/// Score from 0 (clean) to 100 (definitely manipulated)
fn calculate_manipulation_score(
    buys: u32,
    sells: u32,
    buy_pct: f64,
    unique_wallets: u32,
    sell_vol_pct: f64,
    repeat_buyers: u32,
    total_swaps: u32,
    buy_volume_eth: f64,
    liquidity_eth: f64,
) -> u8 {
    let mut score: f64 = 0.0;

    // CRITICAL: Zero sells with multiple buys = classic rug setup
    // PERK pattern: 6 buys, 0 sells, 6 wallets — looks "diverse" but nobody exits
    if sells == 0 && buys >= 3 {
        score += 40.0;
    } else if sells == 0 && buys >= 1 {
        score += 25.0;
    }

    // Buy ratio: >90% buys is suspicious (only counts if we have sells to compare)
    if sells > 0 {
        if buy_pct > 90.0 {
            score += 25.0;
        } else if buy_pct > 80.0 {
            score += 15.0;
        }
    }

    // Few unique wallets relative to transactions
    if total_swaps > 5 && unique_wallets < 5 {
        score += 20.0;
    } else if total_swaps > 10 && unique_wallets < 8 {
        score += 10.0;
    }

    // Very low sell volume relative to buy volume
    if sell_vol_pct < 5.0 && total_swaps > 3 {
        score += 20.0;
    } else if sell_vol_pct < 15.0 && total_swaps > 3 {
        score += 10.0;
    }

    // Volume vs liquidity ratio: if total buy volume < 10% of pool liquidity,
    // the price is artificial — set by the pool ratio, not real demand
    if liquidity_eth > 0.0 && buy_volume_eth > 0.0 {
        let vol_liq_ratio = buy_volume_eth / liquidity_eth;
        if vol_liq_ratio < 0.05 {
            score += 20.0; // Volume < 5% of liquidity — very artificial
        } else if vol_liq_ratio < 0.10 {
            score += 10.0; // Volume < 10% of liquidity — suspicious
        }
    }

    // Repeat buyers (wash trading signal)
    if repeat_buyers > 3 {
        score += 15.0;
    } else if repeat_buyers > 1 {
        score += 8.0;
    }

    // Too few transactions to judge — reduce confidence (but not below zero-sell score)
    if total_swaps < 3 && sells > 0 {
        score *= 0.5;
    }

    score.clamp(0.0, 100.0) as u8
}

fn u256_to_f64(value: U256) -> f64 {
    let s = value.to_string();
    s.parse::<f64>().unwrap_or(f64::MAX)
}

struct SwapEvent {
    sender: Address,
    to: Address,
    is_buy: bool,
    eth_amount: U256,
}
