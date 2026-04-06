use alloy::primitives::Address;
use eyre::{Result, WrapErr};
use std::str::FromStr;

/// Network selection from CLI args
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Network {
    Mainnet,
    Testnet,
}

impl Network {
    /// Parse from CLI args. Returns Mainnet if `--mainnet` is present,
    /// Testnet if `--testnet` is present, or None to auto-detect from RPC URL.
    pub fn from_args() -> Option<Self> {
        let args: Vec<String> = std::env::args().collect();
        if args.iter().any(|a| a == "--mainnet") {
            Some(Network::Mainnet)
        } else if args.iter().any(|a| a == "--testnet") {
            Some(Network::Testnet)
        } else {
            None
        }
    }
}

/// Contract addresses for DEXes on Base
pub struct DexAddresses {
    pub uniswap_v2_factory: Address,
    pub uniswap_v2_router: Address,
    pub uniswap_v3_factory: Address,
    pub uniswap_v3_quoter: Address,
    pub aerodrome_factory: Address,
    pub aerodrome_router: Address,
}

impl DexAddresses {
    /// Base Mainnet addresses
    pub fn base_mainnet() -> Self {
        Self {
            uniswap_v2_factory: "0x8909Dc15e40173Ff4699343b6eB8132c65e18eC6"
                .parse()
                .unwrap(),
            uniswap_v2_router: "0x4752ba5dbc23f44d87826276bf6fd6b1c372ad24"
                .parse()
                .unwrap(),
            uniswap_v3_factory: "0x33128a8fC17869897dcE68Ed026d694621f6FDfD"
                .parse()
                .unwrap(),
            uniswap_v3_quoter: "0x3d4e44Eb1374240CE5F1B871ab261CD16335B76a"
                .parse()
                .unwrap(),
            aerodrome_factory: "0x420DD381b31aEf6683db6B902084cB0FFECe40Da"
                .parse()
                .unwrap(),
            aerodrome_router: "0xcF77a3Ba9A5CA399B7c97c74d54e5b1Beb874E43"
                .parse()
                .unwrap(),
        }
    }

    /// Base Sepolia addresses (our own deployment — V3 not deployed)
    pub fn base_sepolia() -> Self {
        Self {
            uniswap_v2_factory: "0x3f28b72322134c2b722b5bda2690e66de027c8c3"
                .parse()
                .unwrap(),
            uniswap_v2_router: "0xd3cea7d9c29ce936b5e0109f4b46ab94e114506f"
                .parse()
                .unwrap(),
            uniswap_v3_factory: Address::ZERO,
            uniswap_v3_quoter: Address::ZERO,
            aerodrome_factory: Address::ZERO,
            aerodrome_router: Address::ZERO,
        }
    }

    /// Returns list of factory addresses to watch (non-zero only)
    pub fn factory_addresses(&self) -> Vec<Address> {
        let mut addrs = vec![self.uniswap_v2_factory];
        if self.uniswap_v3_factory != Address::ZERO {
            addrs.push(self.uniswap_v3_factory);
        }
        if self.aerodrome_factory != Address::ZERO {
            addrs.push(self.aerodrome_factory);
        }
        addrs
    }
}

/// Application configuration loaded from environment
#[derive(Debug, Clone)]
pub struct Config {
    pub rpc_ws_url: String,
    pub rpc_http_url: String,
    pub rpc_logs_url: String, // Secondary RPC for log queries (no block limit)
    pub min_liquidity_eth: f64,
    pub max_buy_tax_pct: f64,
    pub max_sell_tax_pct: f64,
    pub safety_score_threshold: u8,
    pub is_testnet: bool,
}

impl Config {
    /// Load config from environment variables.
    /// Network can be forced via `--mainnet` or `--testnet` CLI flags,
    /// otherwise auto-detected from the RPC URL.
    pub fn from_env() -> Result<Self> {
        let network_override = Network::from_args();

        let is_testnet = match network_override {
            Some(Network::Mainnet) => false,
            Some(Network::Testnet) => true,
            None => {
                // Auto-detect from RPC URL
                std::env::var("RPC_WS_URL")
                    .unwrap_or_default()
                    .contains("sepolia")
            }
        };

        // Select env var keys based on network
        let (ws_key, http_key) = if is_testnet {
            ("RPC_WS_URL", "RPC_HTTP_URL")
        } else {
            // Allow separate mainnet vars, fall back to default vars
            let ws = if std::env::var("RPC_WS_URL_MAINNET").is_ok() {
                "RPC_WS_URL_MAINNET"
            } else {
                "RPC_WS_URL"
            };
            let http = if std::env::var("RPC_HTTP_URL_MAINNET").is_ok() {
                "RPC_HTTP_URL_MAINNET"
            } else {
                "RPC_HTTP_URL"
            };
            (ws, http)
        };

        let rpc_ws_url = std::env::var(ws_key)
            .wrap_err_with(|| format!("{ws_key} not set"))?;
        let rpc_http_url = std::env::var(http_key)
            .wrap_err_with(|| format!("{http_key} not set"))?;

        // Secondary RPC for log queries — defaults to Ankr (no block limit on free tier)
        let default_logs_rpc = if is_testnet {
            "https://rpc.ankr.com/base_sepolia"
        } else {
            "https://rpc.ankr.com/base"
        };
        let rpc_logs_url = std::env::var("RPC_LOGS_URL")
            .unwrap_or_else(|_| default_logs_rpc.to_string());

        Ok(Self {
            rpc_ws_url,
            rpc_http_url,
            rpc_logs_url,
            min_liquidity_eth: parse_env_or("MIN_LIQUIDITY_ETH", 0.5),
            max_buy_tax_pct: parse_env_or("MAX_BUY_TAX_PCT", 10.0),
            max_sell_tax_pct: parse_env_or("MAX_SELL_TAX_PCT", 10.0),
            safety_score_threshold: parse_env_or("SAFETY_SCORE_THRESHOLD", 60),
            is_testnet,
        })
    }

    /// Get DEX addresses for the current network
    pub fn dex_addresses(&self) -> DexAddresses {
        if self.is_testnet {
            DexAddresses::base_sepolia()
        } else {
            DexAddresses::base_mainnet()
        }
    }
}

fn parse_env_or<T: FromStr>(key: &str, default: T) -> T {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}
