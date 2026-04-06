use alloy::primitives::{Address, Uint, U256, B256, keccak256, map::HashMap};
use alloy::providers::Provider;
use alloy::rpc::types::{state::{AccountOverride, StateOverride}, TransactionRequest};
use alloy::sol;
use alloy::sol_types::SolCall;
use eyre::{Result, WrapErr};
use std::time::Duration;
use tracing::{debug, info, warn};

use crate::types::SimulationResult;

const RPC_TIMEOUT: Duration = Duration::from_secs(10);

// Uniswap V2 Pair interface for reserve queries
sol! {
    #[sol(rpc)]
    interface IUniswapV2Pair {
        function getReserves() external view returns (uint112 reserve0, uint112 reserve1, uint32 blockTimestampLast);
        function token0() external view returns (address);
        function token1() external view returns (address);
    }
}

// Uniswap V2 Router — both view functions and actual swap functions
sol! {
    #[sol(rpc)]
    interface IUniswapV2Router {
        function getAmountsOut(uint256 amountIn, address[] calldata path) external view returns (uint256[] memory amounts);
        function swapExactETHForTokens(uint256 amountOutMin, address[] calldata path, address to, uint256 deadline) external payable returns (uint256[] memory amounts);
        function swapExactTokensForETHSupportingFeeOnTransferTokens(uint256 amountIn, uint256 amountOutMin, address[] calldata path, address to, uint256 deadline) external;
    }
}

// ERC20 approve for sell simulation
sol! {
    #[sol(rpc)]
    interface IERC20Approve {
        function approve(address spender, uint256 amount) external returns (bool);
    }
}

// Uniswap V3 Pool for liquidity/price queries
sol! {
    #[sol(rpc)]
    interface IUniswapV3Pool {
        function slot0() external view returns (uint160 sqrtPriceX96, int24 tick, uint16 observationIndex, uint16 observationCardinality, uint16 observationCardinalityNext, uint8 feeProtocol, bool unlocked);
        function liquidity() external view returns (uint128);
        function token0() external view returns (address);
        function token1() external view returns (address);
    }
}

// Uniswap V3 QuoterV2 for swap simulation
sol! {
    #[sol(rpc)]
    interface IQuoterV2 {
        function quoteExactInputSingle(address tokenIn, address tokenOut, uint24 fee, uint256 amountIn, uint160 sqrtPriceLimitX96) external returns (uint256 amountOut, uint160 sqrtPriceX96After, uint32 initializedTicksCrossed, uint256 gasEstimate);
    }
}

// Aerodrome Router for swap simulation
// Uses Route struct: {from, to, stable, factory}
sol! {
    #[sol(rpc)]
    interface IAerodromeRouter {
        struct Route {
            address from;
            address to;
            bool stable;
            address factory;
        }
        function getAmountsOut(uint256 amountIn, Route[] calldata routes) external view returns (uint256[] memory amounts);
    }
}

// ERC20 for balance/allowance checks
sol! {
    #[sol(rpc)]
    interface IERC20 {
        function balanceOf(address account) external view returns (uint256);
        function totalSupply() external view returns (uint256);
    }
}

/// Simulate buying and selling a token to detect honeypots and estimate taxes.
/// Times out after RPC_TIMEOUT to prevent blocking the pipeline.
pub async fn simulate_trade<P: Provider>(
    provider: &P,
    token: Address,
    pool: Address,
    router: Address,
    weth: Address,
) -> Result<SimulationResult> {
    tokio::time::timeout(RPC_TIMEOUT, simulate_trade_inner(provider, token, pool, router, weth))
        .await
        .map_err(|_| eyre::eyre!("Simulation timed out after {:?}", RPC_TIMEOUT))?
}

async fn simulate_trade_inner<P: Provider>(
    provider: &P,
    token: Address,
    _pool: Address,
    router: Address,
    weth: Address,
) -> Result<SimulationResult> {
    // Use a fake test wallet for simulation — doesn't need to exist on-chain
    // eth_call executes without needing real balance (we set value in the call)
    let test_wallet: Address = "0x1111111111111111111111111111111111111111".parse().unwrap();
    let buy_amount = U256::from(1_000_000_000_000_000u64); // 0.001 ETH
    let deadline = U256::from(u64::MAX); // far future
    let max_uint = U256::MAX;

    // Step 1: Simulate REAL buy via swapExactETHForTokens
    // This executes the actual token transfer(), catching transfer-tax honeypots
    let buy_path = vec![weth, token];
    let buy_call = IUniswapV2Router::swapExactETHForTokensCall {
        amountOutMin: U256::ZERO,
        path: buy_path,
        to: test_wallet,
        deadline,
    };

    let buy_tx = TransactionRequest::default()
        .from(test_wallet)
        .to(router)
        .input(buy_call.abi_encode().into())
        .value(buy_amount);

    let buy_result = provider.call(buy_tx).await;

    let tokens_received = match buy_result {
        Ok(data) => {
            // Decode amounts[] returned by swapExactETHForTokens
            match IUniswapV2Router::swapExactETHForTokensCall::abi_decode_returns(&data) {
                Ok(amounts) if amounts.len() >= 2 => {
                    let received = amounts[amounts.len() - 1];
                    if received == U256::ZERO {
                        return Ok(SimulationResult {
                            sell_simulation_passed: false,
                            estimated_buy_tax: 100.0,
                            estimated_sell_tax: 100.0,
                            revert_reason: Some("Buy returned zero tokens".into()),
                        });
                    }
                    received
                }
                _ => {
                    return Ok(SimulationResult {
                        sell_simulation_passed: false,
                        estimated_buy_tax: 100.0,
                        estimated_sell_tax: 100.0,
                        revert_reason: Some("Failed to decode buy result".into()),
                    });
                }
            }
        }
        Err(e) => {
            return Ok(SimulationResult {
                sell_simulation_passed: false,
                estimated_buy_tax: 100.0,
                estimated_sell_tax: 100.0,
                revert_reason: Some(format!("Buy reverted: {e}")),
            });
        }
    };

    debug!("Buy simulation: {buy_amount} ETH -> {tokens_received} tokens");

    // Step 2: Check actual token balance after buy
    // This catches tokens that report receiving X but actually credit less (stealth tax)
    let bal_call = IERC20::balanceOfCall { account: test_wallet };
    let bal_tx = TransactionRequest::default()
        .to(token)
        .input(bal_call.abi_encode().into());

    let actual_balance = match provider.call(bal_tx).await {
        Ok(data) => {
            IERC20::balanceOfCall::abi_decode_returns(&data).unwrap_or(U256::ZERO)
        }
        Err(_) => tokens_received, // fallback to reported amount
    };

    // Buy tax = difference between what swap reported and actual balance
    let buy_tax = if tokens_received > U256::ZERO {
        let reported = u256_to_f64(tokens_received);
        let actual = u256_to_f64(actual_balance);
        ((reported - actual) / reported * 100.0).max(0.0)
    } else {
        0.0
    };

    // Step 3: Simulate approve (catches approve-blocking honeypots)
    let approve_call = IERC20Approve::approveCall {
        spender: router,
        amount: max_uint,
    };

    let approve_tx = TransactionRequest::default()
        .from(test_wallet)
        .to(token)
        .input(approve_call.abi_encode().into());

    if let Err(e) = provider.call(approve_tx).await {
        return Ok(SimulationResult {
            sell_simulation_passed: false,
            estimated_buy_tax: buy_tax,
            estimated_sell_tax: 100.0,
            revert_reason: Some(format!("Approve reverted (honeypot): {e}")),
        });
    }

    // Step 4: Simulate REAL sell via swapExactTokensForETHSupportingFeeOnTransferTokens
    // Uses state overrides to give the test wallet token balance + router approval
    let sell_path = vec![token, weth];
    let sell_call = IUniswapV2Router::swapExactTokensForETHSupportingFeeOnTransferTokensCall {
        amountIn: actual_balance,
        amountOutMin: U256::ZERO,
        path: sell_path,
        to: test_wallet,
        deadline,
    };

    let sell_tx = TransactionRequest::default()
        .from(test_wallet)
        .to(router)
        .input(sell_call.abi_encode().into());

    // Build state overrides: set token balance and approval for test_wallet
    let token_overrides = build_erc20_overrides(token, test_wallet, router, actual_balance);

    let sell_passed = match provider.call(sell_tx).overrides(token_overrides).await {
        Ok(_) => true,
        Err(e) => {
            warn!("Sell simulation reverted for {token}: {e}");
            return Ok(SimulationResult {
                sell_simulation_passed: false,
                estimated_buy_tax: buy_tax,
                estimated_sell_tax: 100.0,
                revert_reason: Some(format!("Sell reverted (honeypot): {e}")),
            });
        }
    };

    // Estimate sell tax from round-trip
    let sell_tax = {
        let amounts_out = simulate_get_amounts_out(provider, router, actual_balance, &[token, weth]).await;
        match amounts_out {
            Ok(amounts) if amounts.len() >= 2 && amounts[1] > U256::ZERO => {
                let eth_back = u256_to_f64(amounts[1]);
                let eth_in = u256_to_f64(buy_amount);
                let total_loss = ((eth_in - eth_back) / eth_in * 100.0).max(0.0);
                (total_loss - buy_tax - 0.6).max(0.0)
            }
            _ => 0.0,
        }
    };

    info!(
        "Token {token}: buy_tax={buy_tax:.1}%, sell_tax={sell_tax:.1}%, sell_passes={sell_passed}"
    );

    Ok(SimulationResult {
        sell_simulation_passed: sell_passed,
        estimated_buy_tax: buy_tax,
        estimated_sell_tax: sell_tax,
        revert_reason: if !sell_passed {
            Some("Sell simulation failed — likely honeypot".into())
        } else {
            None
        },
    })
}

/// Get pool reserves via eth_call
async fn get_reserves<P: Provider>(
    provider: &P,
    pool: Address,
) -> Result<(U256, U256)> {
    let call_data = IUniswapV2Pair::getReservesCall {};

    let tx = TransactionRequest::default()
        .to(pool)
        .input(call_data.abi_encode().into());

    let result = provider.call(tx).await.wrap_err("getReserves call failed")?;

    let decoded = IUniswapV2Pair::getReservesCall::abi_decode_returns(&result)
        .wrap_err("Failed to decode getReserves")?;

    Ok((
        U256::from(decoded.reserve0),
        U256::from(decoded.reserve1),
    ))
}

/// Get token0 address from pair
async fn get_token0<P: Provider>(provider: &P, pool: Address) -> Result<Address> {
    let call_data = IUniswapV2Pair::token0Call {};

    let tx = TransactionRequest::default()
        .to(pool)
        .input(call_data.abi_encode().into());

    let result = provider.call(tx).await.wrap_err("token0 call failed")?;

    let decoded = IUniswapV2Pair::token0Call::abi_decode_returns(&result)
        .wrap_err("Failed to decode token0")?;

    Ok(Address::from(decoded.0))
}

/// Simulate getAmountsOut via eth_call
async fn simulate_get_amounts_out<P: Provider>(
    provider: &P,
    router: Address,
    amount_in: U256,
    path: &[Address],
) -> Result<Vec<U256>> {
    let call_data = IUniswapV2Router::getAmountsOutCall {
        amountIn: amount_in,
        path: path.to_vec(),
    };

    let tx = TransactionRequest::default()
        .to(router)
        .input(call_data.abi_encode().into());

    let result = provider
        .call(tx)
        .await
        .wrap_err("getAmountsOut call failed")?;

    let decoded =
        IUniswapV2Router::getAmountsOutCall::abi_decode_returns(&result)
            .wrap_err("Failed to decode getAmountsOut")?;

    // Single return value is the Vec directly
    Ok(decoded)
}

/// Calculate theoretical AMM output using constant product formula
/// output = (input * 997 * reserve_out) / (reserve_in * 1000 + input * 997)
fn calculate_amm_output(
    amount_in: U256,
    reserve_in: U256,
    reserve_out: U256,
) -> U256 {
    let amount_in_with_fee = amount_in * U256::from(997);
    let numerator = amount_in_with_fee * reserve_out;
    let denominator = reserve_in * U256::from(1000) + amount_in_with_fee;

    if denominator == U256::ZERO {
        return U256::ZERO;
    }

    numerator / denominator
}

/// Build state overrides to give `wallet` a token balance and router approval.
/// Tries common ERC20 storage layouts (slots 0-5 for balanceOf, slots 1-6 for allowance).
/// This is a brute-force approach — we override multiple possible slots so at least one works.
fn build_erc20_overrides(
    token: Address,
    wallet: Address,
    router: Address,
    amount: U256,
) -> StateOverride {
    // We don't know which storage slot the token uses for balanceOf/allowance.
    // Standard Solidity layout: balanceOf at slot N, allowance at slot N+1.
    // Common slots: OpenZeppelin uses 0 (balanceOf) and 1 (allowance),
    // but some tokens use 2/3, 3/4, etc.
    //
    // We override ALL common slots — extra overrides are harmless.
    // Storage key for mapping(address => uint256) at slot S:
    //   keccak256(abi.encode(address, S))
    // Storage key for mapping(address => mapping(address => uint256)) at slot S:
    //   keccak256(abi.encode(spender, keccak256(abi.encode(owner, S))))

    let mut state_diff: Vec<(B256, B256)> = Vec::new();
    let amount_b256 = B256::from(amount.to_be_bytes::<32>());

    // Override balanceOf[wallet] at slots 0-5
    for slot in 0u64..=5 {
        let key = balance_slot(wallet, slot);
        state_diff.push((key, amount_b256));
    }

    // Override allowance[wallet][router] at slots 1-6
    for slot in 1u64..=6 {
        let key = allowance_slot(wallet, router, slot);
        state_diff.push((key, B256::from(U256::MAX.to_be_bytes::<32>())));
    }

    let mut account = AccountOverride::default();
    account.set_state_diff(state_diff);

    let mut overrides = StateOverride::default();
    overrides.insert(token, account);
    overrides
}

/// Compute storage slot for balanceOf[addr] at mapping slot `slot`
fn balance_slot(addr: Address, slot: u64) -> B256 {
    let mut buf = [0u8; 64];
    buf[12..32].copy_from_slice(addr.as_slice()); // left-pad address to 32 bytes
    buf[56..64].copy_from_slice(&slot.to_be_bytes()); // slot as uint256 (last 8 bytes)
    keccak256(buf)
}

/// Compute storage slot for allowance[owner][spender] at mapping slot `slot`
fn allowance_slot(owner: Address, spender: Address, slot: u64) -> B256 {
    // First: keccak256(abi.encode(owner, slot)) — the inner mapping key
    let inner = balance_slot(owner, slot);
    // Then: keccak256(abi.encode(spender, inner_key))
    let mut buf = [0u8; 64];
    buf[12..32].copy_from_slice(spender.as_slice());
    buf[32..64].copy_from_slice(inner.as_slice());
    keccak256(buf)
}

/// Safely convert U256 to f64 (lossy but won't panic on overflow)
fn u256_to_f64(value: U256) -> f64 {
    // Convert via string to avoid u128 overflow panic
    let s = value.to_string();
    s.parse::<f64>().unwrap_or(f64::MAX)
}

/// Get liquidity in ETH terms for a pool
pub async fn get_pool_liquidity_eth<P: Provider>(
    provider: &P,
    pool: Address,
    weth: Address,
) -> Result<f64> {
    let reserves = get_reserves(provider, pool).await?;
    let token0 = get_token0(provider, pool).await?;

    let weth_reserve = if token0 == weth {
        reserves.0
    } else {
        reserves.1
    };

    // Convert wei to ETH (safe conversion)
    let eth = u256_to_f64(weth_reserve) / 1e18;
    Ok(eth)
}

/// Get current token price in ETH terms (price of 1 token in ETH)
/// Note: this is a raw reserve ratio, not decimal-normalized.
/// For hypothetical P&L comparison this is fine since we compare
/// ratios at different times using the same pool.
pub async fn get_token_price_eth<P: Provider>(
    provider: &P,
    pool: Address,
    weth: Address,
) -> Result<f64> {
    let reserves = get_reserves(provider, pool).await?;
    let token0 = get_token0(provider, pool).await?;

    let (weth_reserve, token_reserve) = if token0 == weth {
        (reserves.0, reserves.1)
    } else {
        (reserves.1, reserves.0)
    };

    if token_reserve == U256::ZERO {
        return Ok(0.0);
    }

    // Raw ratio — works for P&L comparison since both snapshots
    // use the same pool with the same decimal mismatch
    let price = u256_to_f64(weth_reserve) / u256_to_f64(token_reserve);
    Ok(price)
}

// ========== Uniswap V3 functions ==========

/// Get V3 pool liquidity in ETH terms.
/// Uses WETH balance of the pool contract as a proxy for liquidity depth.
pub async fn get_v3_pool_liquidity_eth<P: Provider>(
    provider: &P,
    pool: Address,
    weth: Address,
) -> Result<f64> {
    // Check pool has active liquidity
    let liq_call = IUniswapV3Pool::liquidityCall {};
    let tx = TransactionRequest::default()
        .to(pool)
        .input(liq_call.abi_encode().into());
    let result = provider.call(tx).await.wrap_err("V3 liquidity() call failed")?;
    let liquidity = IUniswapV3Pool::liquidityCall::abi_decode_returns(&result)
        .wrap_err("Failed to decode V3 liquidity")?;

    if liquidity == 0 {
        return Ok(0.0);
    }

    // Get WETH balance of the pool to estimate ETH depth
    let bal_call = IERC20::balanceOfCall { account: pool };
    let tx = TransactionRequest::default()
        .to(weth)
        .input(bal_call.abi_encode().into());
    let result = provider.call(tx).await.wrap_err("WETH balanceOf call failed")?;
    let weth_balance = IERC20::balanceOfCall::abi_decode_returns(&result)
        .wrap_err("Failed to decode WETH balance")?;

    let eth = u256_to_f64(weth_balance) / 1e18;
    Ok(eth)
}

/// Simulate buy and sell on a V3 pool via QuoterV2.
pub async fn simulate_v3_trade<P: Provider>(
    provider: &P,
    token: Address,
    pool: Address,
    quoter: Address,
    weth: Address,
    fee: u32,
) -> Result<SimulationResult> {
    tokio::time::timeout(
        RPC_TIMEOUT,
        simulate_v3_trade_inner(provider, token, pool, quoter, weth, fee),
    )
    .await
    .map_err(|_| eyre::eyre!("V3 simulation timed out after {:?}", RPC_TIMEOUT))?
}

async fn simulate_v3_trade_inner<P: Provider>(
    provider: &P,
    token: Address,
    _pool: Address,
    quoter: Address,
    weth: Address,
    fee: u32,
) -> Result<SimulationResult> {
    let fee_u24: Uint<24, 1> = Uint::from(fee);
    let buy_amount = U256::from(1_000_000_000_000_000u64); // 0.001 ETH

    // Step 1: Simulate buy (WETH -> token)
    let buy_call = IQuoterV2::quoteExactInputSingleCall {
        tokenIn: weth,
        tokenOut: token,
        fee: fee_u24,
        amountIn: buy_amount,
        sqrtPriceLimitX96: Uint::from(0u64),
    };

    let tx = TransactionRequest::default()
        .to(quoter)
        .input(buy_call.abi_encode().into());

    let buy_result = provider.call(tx).await;

    let tokens_out = match buy_result {
        Ok(data) => {
            let decoded = IQuoterV2::quoteExactInputSingleCall::abi_decode_returns(&data)
                .wrap_err("Failed to decode V3 buy quote")?;
            decoded.amountOut
        }
        Err(e) => {
            return Ok(SimulationResult {
                sell_simulation_passed: false,
                estimated_buy_tax: 100.0,
                estimated_sell_tax: 100.0,
                revert_reason: Some(format!("V3 buy simulation failed: {e}")),
            });
        }
    };

    if tokens_out == U256::ZERO {
        return Ok(SimulationResult {
            sell_simulation_passed: false,
            estimated_buy_tax: 100.0,
            estimated_sell_tax: 100.0,
            revert_reason: Some("V3 buy returned zero tokens".into()),
        });
    }

    debug!("V3 buy: {buy_amount} WETH -> {tokens_out} tokens");

    // Step 2: Simulate sell (token -> WETH)
    let sell_call = IQuoterV2::quoteExactInputSingleCall {
        tokenIn: token,
        tokenOut: weth,
        fee: fee_u24,
        amountIn: tokens_out,
        sqrtPriceLimitX96: Uint::from(0u64),
    };

    let tx = TransactionRequest::default()
        .to(quoter)
        .input(sell_call.abi_encode().into());

    let sell_result = provider.call(tx).await;

    let (sell_passed, eth_back) = match sell_result {
        Ok(data) => {
            let decoded = IQuoterV2::quoteExactInputSingleCall::abi_decode_returns(&data)
                .wrap_err("Failed to decode V3 sell quote")?;
            (decoded.amountOut > U256::ZERO, decoded.amountOut)
        }
        Err(e) => {
            warn!("V3 sell simulation failed for {token}: {e}");
            return Ok(SimulationResult {
                sell_simulation_passed: false,
                estimated_buy_tax: 0.0,
                estimated_sell_tax: 100.0,
                revert_reason: Some(format!("V3 sell failed: {e}")),
            });
        }
    };

    // Step 3: Estimate taxes from round-trip loss
    // V3 has no hidden tax mechanism — round-trip loss is pool fee + price impact
    // Any excess loss beyond expected pool fees indicates a token-level tax
    let buy_f64 = u256_to_f64(buy_amount);
    let back_f64 = u256_to_f64(eth_back);

    // Expected round-trip fee loss: two swaps * fee_tier
    // e.g., 3000 = 0.3%, so round-trip = ~0.6%
    let expected_fee_loss_pct = (fee as f64 / 1_000_000.0) * 2.0 * 100.0;
    let total_loss_pct = ((buy_f64 - back_f64) / buy_f64 * 100.0).max(0.0);

    // Anything beyond pool fees + ~1% price impact is likely a token tax
    let estimated_tax = (total_loss_pct - expected_fee_loss_pct - 1.0).max(0.0);
    // Split evenly between buy and sell (can't distinguish without more analysis)
    let buy_tax = estimated_tax / 2.0;
    let sell_tax = estimated_tax / 2.0;

    info!(
        "V3 Token {token}: buy_tax={buy_tax:.1}%, sell_tax={sell_tax:.1}%, sell_passes={sell_passed}, fee_tier={fee}"
    );

    Ok(SimulationResult {
        sell_simulation_passed: sell_passed,
        estimated_buy_tax: buy_tax,
        estimated_sell_tax: sell_tax,
        revert_reason: if !sell_passed {
            Some("V3 sell returned zero — likely honeypot".into())
        } else {
            None
        },
    })
}

/// Get V3 token price from sqrtPriceX96
pub async fn get_v3_token_price_eth<P: Provider>(
    provider: &P,
    pool: Address,
    weth: Address,
) -> Result<f64> {
    let slot0_call = IUniswapV3Pool::slot0Call {};
    let tx = TransactionRequest::default()
        .to(pool)
        .input(slot0_call.abi_encode().into());
    let result = provider.call(tx).await.wrap_err("V3 slot0 call failed")?;
    let decoded = IUniswapV3Pool::slot0Call::abi_decode_returns(&result)
        .wrap_err("Failed to decode V3 slot0")?;

    let sqrt_price_x96 = u256_to_f64(U256::from(decoded.sqrtPriceX96));
    let q96 = 2.0_f64.powi(96);

    // price = (sqrtPriceX96 / 2^96)^2
    // This gives token1/token0 price
    let price_ratio = (sqrt_price_x96 / q96).powi(2);

    // Determine if WETH is token0 or token1
    let token0_call = IUniswapV3Pool::token0Call {};
    let tx = TransactionRequest::default()
        .to(pool)
        .input(token0_call.abi_encode().into());
    let result = provider.call(tx).await?;
    let token0 = Address::from(
        IUniswapV3Pool::token0Call::abi_decode_returns(&result)?.0,
    );

    // price_ratio = token1 per token0
    // If WETH is token0: price_ratio = tokens per WETH, so token price = 1/price_ratio
    // If WETH is token1: price_ratio = WETH per token, which is what we want
    let price = if token0 == weth {
        if price_ratio > 0.0 { 1.0 / price_ratio } else { 0.0 }
    } else {
        price_ratio
    };

    Ok(price)
}

// ========== Aerodrome functions ==========

/// Check if pool LP tokens are locked.
/// Returns (is_locked, unlocked_pct) where unlocked_pct is the % of LP NOT in burn/lock addresses.
/// A token is considered locked if >90% of LP is in known burn/lock addresses.
pub async fn check_lp_lock<P: Provider>(
    provider: &P,
    pool: Address,
    _deployer: Option<Address>,
) -> Result<(bool, f64)> {
    // Known burn addresses + common LP lock contracts on Base
    let lock_addresses: Vec<Address> = vec![
        // Burn addresses
        "0x0000000000000000000000000000000000000000".parse().unwrap(),
        "0x000000000000000000000000000000000000dEaD".parse().unwrap(),
        // Unicrypt LP locker
        "0x663A5C229c09b049E36dCc11a9B0d4a8Eb9db214".parse().unwrap(),
        // Team Finance locker
        "0xE2fE530C047f2d85298b07D9333C05D8e0C9db6D".parse().unwrap(),
        // Uncx locker (v3)
        "0x231278eDd38B00B07fBd52120CEf685B9BaEBCC1".parse().unwrap(),
    ];

    // Get total LP supply
    let supply_call = IERC20::totalSupplyCall {};
    let tx = TransactionRequest::default()
        .to(pool)
        .input(supply_call.abi_encode().into());
    let result = provider.call(tx).await.wrap_err("LP totalSupply failed")?;
    let total_supply = IERC20::totalSupplyCall::abi_decode_returns(&result)
        .wrap_err("Failed to decode LP totalSupply")?;

    if total_supply == U256::ZERO {
        return Ok((false, 100.0));
    }

    // Sum up LP in all known lock/burn addresses
    let mut locked_amount = U256::ZERO;
    for addr in &lock_addresses {
        let bal_call = IERC20::balanceOfCall { account: *addr };
        let tx = TransactionRequest::default()
            .to(pool)
            .input(bal_call.abi_encode().into());
        if let Ok(result) = provider.call(tx).await {
            if let Ok(bal) = IERC20::balanceOfCall::abi_decode_returns(&result) {
                locked_amount += bal;
            }
        }
    }

    // Also check balance of the pool itself (Uniswap V2 minimum liquidity = 1000 wei locked at address(pool))
    let pool_bal_call = IERC20::balanceOfCall { account: pool };
    let tx = TransactionRequest::default()
        .to(pool)
        .input(pool_bal_call.abi_encode().into());
    if let Ok(result) = provider.call(tx).await {
        if let Ok(bal) = IERC20::balanceOfCall::abi_decode_returns(&result) {
            locked_amount += bal;
        }
    }

    let total_f64 = u256_to_f64(total_supply);
    let locked_f64 = u256_to_f64(locked_amount);
    let locked_pct = locked_f64 / total_f64 * 100.0;
    let unlocked_pct = 100.0 - locked_pct;

    // >90% locked = safe, deployer can't rug
    let is_locked = locked_pct > 90.0;

    Ok((is_locked, unlocked_pct))
}

/// Aerodrome pools use V2-style reserves — reuse the same liquidity check.
pub async fn get_aerodrome_pool_liquidity_eth<P: Provider>(
    provider: &P,
    pool: Address,
    weth: Address,
) -> Result<f64> {
    // Aerodrome pools have the same getReserves/token0 interface as V2
    get_pool_liquidity_eth(provider, pool, weth).await
}

/// Simulate buy and sell on Aerodrome via Router.getAmountsOut with Route struct.
pub async fn simulate_aerodrome_trade<P: Provider>(
    provider: &P,
    token: Address,
    _pool: Address,
    router: Address,
    factory: Address,
    weth: Address,
) -> Result<SimulationResult> {
    tokio::time::timeout(
        RPC_TIMEOUT,
        simulate_aerodrome_trade_inner(provider, token, router, factory, weth),
    )
    .await
    .map_err(|_| eyre::eyre!("Aerodrome simulation timed out after {:?}", RPC_TIMEOUT))?
}

async fn simulate_aerodrome_trade_inner<P: Provider>(
    provider: &P,
    token: Address,
    router: Address,
    factory: Address,
    weth: Address,
) -> Result<SimulationResult> {
    let buy_amount = U256::from(1_000_000_000_000_000u64); // 0.001 ETH

    // Buy route: WETH -> token (volatile pool)
    let buy_route = vec![IAerodromeRouter::Route {
        from: weth,
        to: token,
        stable: false,
        factory,
    }];

    let buy_call = IAerodromeRouter::getAmountsOutCall {
        amountIn: buy_amount,
        routes: buy_route,
    };

    let tx = TransactionRequest::default()
        .to(router)
        .input(buy_call.abi_encode().into());

    let buy_result = provider.call(tx).await;

    let tokens_out = match buy_result {
        Ok(data) => {
            let decoded = IAerodromeRouter::getAmountsOutCall::abi_decode_returns(&data)
                .wrap_err("Failed to decode Aerodrome buy quote")?;
            let amounts = decoded;
            if amounts.len() < 2 || amounts[amounts.len() - 1] == U256::ZERO {
                return Ok(SimulationResult {
                    sell_simulation_passed: false,
                    estimated_buy_tax: 100.0,
                    estimated_sell_tax: 100.0,
                    revert_reason: Some("Aerodrome buy returned zero".into()),
                });
            }
            amounts[amounts.len() - 1]
        }
        Err(e) => {
            return Ok(SimulationResult {
                sell_simulation_passed: false,
                estimated_buy_tax: 100.0,
                estimated_sell_tax: 100.0,
                revert_reason: Some(format!("Aerodrome buy failed: {e}")),
            });
        }
    };

    debug!("Aerodrome buy: {buy_amount} WETH -> {tokens_out} tokens");

    // Sell route: token -> WETH (volatile pool)
    let sell_route = vec![IAerodromeRouter::Route {
        from: token,
        to: weth,
        stable: false,
        factory,
    }];

    let sell_call = IAerodromeRouter::getAmountsOutCall {
        amountIn: tokens_out,
        routes: sell_route,
    };

    let tx = TransactionRequest::default()
        .to(router)
        .input(sell_call.abi_encode().into());

    let sell_result = provider.call(tx).await;

    let (sell_passed, eth_back) = match sell_result {
        Ok(data) => {
            let decoded = IAerodromeRouter::getAmountsOutCall::abi_decode_returns(&data)
                .wrap_err("Failed to decode Aerodrome sell quote")?;
            let amounts = decoded;
            if amounts.len() < 2 || amounts[amounts.len() - 1] == U256::ZERO {
                (false, U256::ZERO)
            } else {
                (true, amounts[amounts.len() - 1])
            }
        }
        Err(e) => {
            warn!("Aerodrome sell simulation failed for {token}: {e}");
            return Ok(SimulationResult {
                sell_simulation_passed: false,
                estimated_buy_tax: 0.0,
                estimated_sell_tax: 100.0,
                revert_reason: Some(format!("Aerodrome sell failed: {e}")),
            });
        }
    };

    // Estimate taxes from round-trip loss
    // Aerodrome volatile pools have 0.3% fee by default, so ~0.6% round-trip
    let buy_f64 = u256_to_f64(buy_amount);
    let back_f64 = u256_to_f64(eth_back);
    let total_loss_pct = ((buy_f64 - back_f64) / buy_f64 * 100.0).max(0.0);
    // Subtract pool fees (~0.6%) and price impact (~1%)
    let estimated_tax = (total_loss_pct - 1.6).max(0.0);
    let buy_tax = estimated_tax / 2.0;
    let sell_tax = estimated_tax / 2.0;

    info!(
        "Aerodrome Token {token}: buy_tax={buy_tax:.1}%, sell_tax={sell_tax:.1}%, sell_passes={sell_passed}"
    );

    Ok(SimulationResult {
        sell_simulation_passed: sell_passed,
        estimated_buy_tax: buy_tax,
        estimated_sell_tax: sell_tax,
        revert_reason: if !sell_passed {
            Some("Aerodrome sell returned zero — likely honeypot".into())
        } else {
            None
        },
    })
}

/// Aerodrome price — same as V2 (reserve ratio).
pub async fn get_aerodrome_token_price_eth<P: Provider>(
    provider: &P,
    pool: Address,
    weth: Address,
) -> Result<f64> {
    get_token_price_eth(provider, pool, weth).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_amm_output_calculation() {
        // 1 ETH in, reserves: 10 ETH / 10000 tokens
        let amount_in = U256::from(1_000_000_000_000_000_000u128); // 1 ETH
        let reserve_in = U256::from(10_000_000_000_000_000_000u128); // 10 ETH
        let reserve_out = U256::from(10_000_000_000_000_000_000_000u128); // 10000 tokens

        let output = calculate_amm_output(amount_in, reserve_in, reserve_out);

        // Should get ~906.6 tokens (with 0.3% fee and price impact)
        let tokens = output.to::<u128>() as f64 / 1e18;
        assert!(tokens > 900.0 && tokens < 910.0, "Got {tokens}");
    }

    #[test]
    fn test_amm_output_zero_reserves() {
        let output = calculate_amm_output(
            U256::from(1000),
            U256::ZERO,
            U256::from(1000),
        );
        // With zero reserve_in, denominator = 0 + amount*997, should not panic
        assert!(output > U256::ZERO);
    }
}
