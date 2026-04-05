use alloy::primitives::{Address, U256};
use alloy::providers::Provider;
use alloy::sol;
use alloy::sol_types::SolCall;
use alloy::rpc::types::TransactionRequest;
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

// Uniswap V2 Router for swap simulation
sol! {
    #[sol(rpc)]
    interface IUniswapV2Router {
        function getAmountsOut(uint256 amountIn, address[] calldata path) external view returns (uint256[] memory amounts);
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
    pool: Address,
    router: Address,
    weth: Address,
) -> Result<SimulationResult> {
    // Step 1: Get pool reserves to determine token ordering and liquidity
    let reserves = get_reserves(provider, pool).await?;
    let token0 = get_token0(provider, pool).await?;

    let (weth_reserve, token_reserve) = if token0 == weth {
        (reserves.0, reserves.1)
    } else {
        (reserves.1, reserves.0)
    };

    debug!(
        "Pool reserves: WETH={}, Token={}",
        weth_reserve, token_reserve
    );

    // If no liquidity, can't trade
    if weth_reserve == 0 || token_reserve == 0 {
        return Ok(SimulationResult {
            sell_simulation_passed: false,
            estimated_buy_tax: 100.0,
            estimated_sell_tax: 100.0,
            revert_reason: Some("No liquidity in pool".into()),
        });
    }

    // Step 2: Simulate buy (small amount — 0.001 ETH equivalent)
    let buy_amount = U256::from(1_000_000_000_000_000u64); // 0.001 ETH

    let buy_path = vec![weth, token];
    let expected_tokens_out =
        simulate_get_amounts_out(provider, router, buy_amount, &buy_path).await;

    let expected_tokens = match expected_tokens_out {
        Ok(amounts) => {
            if amounts.len() < 2 || amounts[1] == U256::ZERO {
                return Ok(SimulationResult {
                    sell_simulation_passed: false,
                    estimated_buy_tax: 100.0,
                    estimated_sell_tax: 100.0,
                    revert_reason: Some("Buy simulation returned zero".into()),
                });
            }
            amounts[1]
        }
        Err(e) => {
            return Ok(SimulationResult {
                sell_simulation_passed: false,
                estimated_buy_tax: 100.0,
                estimated_sell_tax: 100.0,
                revert_reason: Some(format!("Buy simulation failed: {e}")),
            });
        }
    };

    debug!("Expected tokens from buy: {expected_tokens}");

    // Step 3: Calculate buy tax by comparing router output to AMM formula
    let theoretical_tokens =
        calculate_amm_output(buy_amount, weth_reserve, token_reserve);
    let buy_tax = if theoretical_tokens > U256::ZERO {
        let actual = u256_to_f64(expected_tokens);
        let theoretical = u256_to_f64(theoretical_tokens);
        ((theoretical - actual) / theoretical * 100.0).max(0.0)
    } else {
        0.0
    };

    // Step 4: Simulate sell (sell back the tokens we'd receive)
    let sell_path = vec![token, weth];
    let expected_eth_back =
        simulate_get_amounts_out(provider, router, expected_tokens, &sell_path)
            .await;

    let (sell_passed, sell_tax) = match expected_eth_back {
        Ok(amounts) => {
            if amounts.len() < 2 || amounts[1] == U256::ZERO {
                (false, 100.0)
            } else {
                let eth_back = amounts[1];
                // Calculate sell tax: compare what router returns to AMM formula
                // After a buy, reserves have shifted — recalculate
                let new_weth_reserve = weth_reserve + buy_amount;
                let new_token_reserve = token_reserve - expected_tokens;
                let theoretical_eth_back =
                    calculate_amm_output(expected_tokens, new_token_reserve, new_weth_reserve);
                let sell_tax = if theoretical_eth_back > U256::ZERO {
                    let actual = u256_to_f64(eth_back);
                    let theoretical = u256_to_f64(theoretical_eth_back);
                    ((theoretical - actual) / theoretical * 100.0).max(0.0)
                } else {
                    0.0
                };
                (true, sell_tax)
            }
        }
        Err(e) => {
            warn!("Sell simulation failed for {token}: {e}");
            (false, 100.0)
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
