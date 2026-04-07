use alloy::primitives::Address;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Which DEX a pool was created on
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Dex {
    UniswapV2,
    UniswapV3,
    Aerodrome,
}

impl Dex {
    pub fn as_str(&self) -> &'static str {
        match self {
            Dex::UniswapV2 => "uniswap_v2",
            Dex::UniswapV3 => "uniswap_v3",
            Dex::Aerodrome => "aerodrome",
        }
    }
}

impl std::fmt::Display for Dex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A newly discovered pool
#[derive(Debug, Clone)]
pub struct NewPool {
    pub dex: Dex,
    pub pool_address: Address,
    pub token0: Address,
    pub token1: Address,
    pub fee_tier: Option<u32>, // V3 fee in hundredths of bip (e.g. 3000 = 0.3%)
    pub deployer: Option<Address>, // tx sender who created the pool
    pub block_number: u64,
    pub discovered_at: DateTime<Utc>,
}

/// Result of bytecode safety analysis
#[derive(Debug, Clone, Default)]
pub struct BytecodeAnalysis {
    pub bytecode_size: usize,
    pub is_proxy: bool,
    pub dangerous_selectors: Vec<String>,
    pub ownership_renounced: bool,
    pub safety_score: u8, // 0-100, higher = safer
}

/// Result of buy/sell simulation
#[derive(Debug, Clone)]
pub struct SimulationResult {
    pub sell_simulation_passed: bool,
    pub estimated_buy_tax: f64,
    pub estimated_sell_tax: f64,
    pub revert_reason: Option<String>,
}

/// WETH address on Base (same predeploy address on mainnet and Sepolia)
pub const WETH: Address = Address::new([
    0x42, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x06,
]);

#[derive(Debug, Clone, Copy)]
pub enum PriceCheckType {
    FiveMin,
    ThirtyMin,
    OneHour,
    TwentyFourHour,
}

impl PriceCheckType {
    pub fn column_name(&self) -> &'static str {
        match self {
            PriceCheckType::FiveMin => "price_at_5m",
            PriceCheckType::ThirtyMin => "price_at_30m",
            PriceCheckType::OneHour => "price_at_1h",
            PriceCheckType::TwentyFourHour => "price_at_24h",
        }
    }

    pub fn liquidity_column_name(&self) -> &'static str {
        match self {
            PriceCheckType::FiveMin => "liquidity_at_5m",
            PriceCheckType::ThirtyMin => "liquidity_at_30m",
            PriceCheckType::OneHour => "liquidity_at_1h",
            PriceCheckType::TwentyFourHour => "liquidity_at_24h",
        }
    }
}
