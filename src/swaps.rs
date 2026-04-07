use alloy::primitives::{Address, U256};
use alloy::rpc::types::Filter;
use alloy::sol;
use alloy::sol_types::SolEvent;
use eyre::Result;
use std::collections::{HashMap, HashSet};
use tracing::debug;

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
    #[allow(dead_code)] pub unique_buyers: u32,
    #[allow(dead_code)] pub unique_sellers: u32,
    #[allow(dead_code)] pub buy_volume_eth: f64,
    #[allow(dead_code)] pub sell_volume_eth: f64,
    pub sell_volume_pct: f64,
    pub repeat_buyers: u32,
    // Sybil detection
    pub linked_wallets: u32,         // wallets funded by the same source
    pub buys_in_same_block: u32,     // buys that happened in the same block (bot signal)
    pub shared_history_pairs: u32,   // wallet pairs that interacted with same contracts
    pub manipulation_score: u8,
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
            linked_wallets: 0,
            buys_in_same_block: 0,
            shared_history_pairs: 0,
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
    _weth: Address,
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
                            block_number: log.block_number.unwrap_or(0),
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

    // Sybil detection: three independent checks
    // 1. Transaction timing — buys in the same block = bot
    let buys_in_same_block = check_timing_clusters(&all_swaps);

    // 2. Funding sources — wallets funded by the same parent
    let linked_wallets = check_funding_sources(rpc, &buyer_wallets, from_block).await;

    // 3. Shared history — wallets that traded the same tokens before
    let shared_history_pairs = check_shared_history(rpc, &buyer_wallets, from_block).await;

    // Calculate manipulation score with sybil signals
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
        buys_in_same_block,
        linked_wallets,
        shared_history_pairs,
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
        linked_wallets,
        buys_in_same_block,
        shared_history_pairs,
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
    buys_in_same_block: u32,
    linked_wallets: u32,
    shared_history_pairs: u32,
) -> u8 {
    let mut score: f64 = 0.0;

    // === Original signals ===

    if sells == 0 && buys >= 10 {
        score += 25.0;
    } else if sells == 0 && buys >= 5 {
        score += 12.0;
    }

    if sells > 0 && total_swaps >= 10 {
        if buy_pct > 95.0 {
            score += 20.0;
        } else if buy_pct > 90.0 {
            score += 10.0;
        }
    }

    if total_swaps >= 10 && unique_wallets < 5 {
        score += 20.0;
    } else if total_swaps >= 15 && unique_wallets < 8 {
        score += 10.0;
    }

    if sell_vol_pct < 3.0 && total_swaps >= 10 {
        score += 12.0;
    }

    if liquidity_eth > 0.0 && buy_volume_eth > 0.0 {
        let vol_liq_ratio = buy_volume_eth / liquidity_eth;
        if vol_liq_ratio < 0.02 && total_swaps >= 5 {
            score += 10.0;
        }
    }

    if repeat_buyers >= 4 {
        score += 12.0;
    } else if repeat_buyers >= 2 && total_swaps >= 8 {
        score += 6.0;
    }

    // === Sybil detection signals (NEW) ===

    // Multiple buys in the same block = bot using multiple wallets
    // Humans can't submit transactions in the exact same 2-second window
    if buys_in_same_block >= 4 {
        score += 25.0; // 4+ buys in one block = definitely a bot
    } else if buys_in_same_block >= 2 {
        score += 12.0; // 2-3 buys in one block = likely coordinated
    }

    // Wallets funded by the same source = sybil
    if linked_wallets >= 3 {
        score += 25.0; // 3+ wallets from same funder = same person
    } else if linked_wallets >= 2 {
        score += 12.0;
    }

    // Wallets with shared trading history = same operator
    if shared_history_pairs >= 3 {
        score += 20.0; // 3+ pairs with shared history = coordinated group
    } else if shared_history_pairs >= 1 {
        score += 10.0;
    }

    // Too few transactions — discount
    if total_swaps < 5 {
        score *= 0.3;
    }

    score.clamp(0.0, 100.0) as u8
}

/// Check if multiple buyer wallets were funded by the same source.
/// Looks at recent ETH transfers TO each buyer wallet.
async fn check_funding_sources(
    rpc: &RpcChain,
    buyer_wallets: &HashSet<Address>,
    from_block: u64,
) -> u32 {
    if buyer_wallets.len() < 2 {
        return 0;
    }

    // ETH transfers are not ERC20 events — we'd need to trace internal transactions
    // which is expensive. Instead, check ERC20 Transfer events (WETH) as a proxy.
    // Most funding comes via WETH or direct ETH — WETH transfers are trackable.
    let weth: Address = "0x4200000000000000000000000000000000000006".parse().unwrap();

    let mut funding_sources: HashMap<Address, Vec<Address>> = HashMap::new();

    for wallet in buyer_wallets.iter().take(6) { // Cap at 6 to limit RPC calls
        let transfer_sig = crate::sentinel::IERC20Events::Transfer::SIGNATURE_HASH;
        // Scan last ~3 min (100 blocks) — funding right before launch is most suspicious
        let scan_from = from_block.saturating_sub(100);
        let filter = Filter::new()
            .address(weth)
            .event_signature(transfer_sig)
            .topic2(alloy::primitives::B256::left_padding_from(wallet.as_slice()))
            .from_block(scan_from)
            .to_block(from_block);

        if let Ok(logs) = rpc.get_logs(&filter).await {
            for log in logs {
                if let Ok(event) = log.log_decode::<crate::sentinel::IERC20Events::Transfer>() {
                    let funder = event.inner.data.from;
                    funding_sources
                        .entry(funder)
                        .or_default()
                        .push(*wallet);
                }
            }
        }
    }

    // Count the largest cluster of wallets funded by the same source
    funding_sources
        .values()
        .map(|wallets| wallets.len() as u32)
        .max()
        .unwrap_or(0)
}

/// Check how many buys happened in the same block (bot trading signal).
/// Normal humans don't buy in the exact same block.
fn check_timing_clusters(swaps: &[SwapEvent]) -> u32 {
    let mut block_counts: HashMap<u64, u32> = HashMap::new();

    for swap in swaps {
        if swap.is_buy {
            *block_counts.entry(swap.block_number).or_insert(0) += 1;
        }
    }

    // Count buys that share a block with another buy
    let mut clustered = 0u32;
    for &count in block_counts.values() {
        if count > 1 {
            clustered += count;
        }
    }
    clustered
}

/// Check if buyer wallets have interacted with the same contracts.
/// Wallets that always trade the same tokens = same operator.
async fn check_shared_history(
    rpc: &RpcChain,
    buyer_wallets: &HashSet<Address>,
    from_block: u64,
) -> u32 {
    if buyer_wallets.len() < 2 {
        return 0;
    }

    // For each wallet, get their recent swap activity (Transfer events FROM the wallet)
    let mut wallet_tokens: HashMap<Address, HashSet<Address>> = HashMap::new();

    for wallet in buyer_wallets.iter().take(6) { // Cap to limit RPC
        let transfer_sig = crate::sentinel::IERC20Events::Transfer::SIGNATURE_HASH;
        // Scan last ~3 min — wallets that recently traded the same tokens
        let scan_from = from_block.saturating_sub(100);
        let filter = Filter::new()
            .event_signature(transfer_sig)
            .topic1(alloy::primitives::B256::left_padding_from(wallet.as_slice()))
            .from_block(scan_from)
            .to_block(from_block);

        if let Ok(logs) = rpc.get_logs(&filter).await {
            let tokens: HashSet<Address> = logs.iter().map(|l| l.address()).collect();
            wallet_tokens.insert(*wallet, tokens);
        }
    }

    // Count pairs of wallets that share 3+ token interactions
    let wallets: Vec<Address> = wallet_tokens.keys().cloned().collect();
    let mut shared_pairs = 0u32;

    for i in 0..wallets.len() {
        for j in (i + 1)..wallets.len() {
            if let (Some(tokens_a), Some(tokens_b)) =
                (wallet_tokens.get(&wallets[i]), wallet_tokens.get(&wallets[j]))
            {
                let shared = tokens_a.intersection(tokens_b).count();
                if shared >= 3 {
                    shared_pairs += 1;
                }
            }
        }
    }

    shared_pairs
}

fn u256_to_f64(value: U256) -> f64 {
    let s = value.to_string();
    s.parse::<f64>().unwrap_or(f64::MAX)
}

struct SwapEvent {
    #[allow(dead_code)] sender: Address,
    to: Address,
    is_buy: bool,
    eth_amount: U256,
    block_number: u64,
}
