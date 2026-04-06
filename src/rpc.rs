use alloy::providers::{Provider, ProviderBuilder};
use alloy::rpc::types::{Filter, Log};
use eyre::Result;
use tracing::{debug, warn};

type BoxProvider = Box<dyn Provider + Send + Sync>;

/// An RPC provider chain that tries multiple endpoints in order.
/// Ordered by capability: best getLogs range first, public fallbacks last.
pub struct RpcChain {
    providers: Vec<(BoxProvider, &'static str)>,
}

impl RpcChain {
    /// Build from a list of (url, label) pairs. Ordered by preference.
    pub fn new(endpoints: Vec<(&str, &'static str)>) -> Self {
        let mut providers: Vec<(BoxProvider, &'static str)> = Vec::new();

        for (url, label) in endpoints {
            match url.parse() {
                Ok(parsed) => {
                    let provider = ProviderBuilder::new().connect_http(parsed);
                    providers.push((Box::new(provider), label));
                }
                Err(e) => {
                    warn!("Failed to parse RPC URL {url}: {e}");
                }
            }
        }

        Self { providers }
    }

    /// Number of available providers
    pub fn len(&self) -> usize {
        self.providers.len()
    }

    /// Get logs, trying each provider in order until one succeeds
    pub async fn get_logs(&self, filter: &Filter) -> Result<Vec<Log>> {
        for (provider, label) in &self.providers {
            match provider.get_logs(filter).await {
                Ok(logs) => {
                    debug!("get_logs succeeded via {label}");
                    return Ok(logs);
                }
                Err(e) => {
                    warn!("get_logs failed via {label}: {e}");
                }
            }
        }
        eyre::bail!("All RPC providers failed for get_logs")
    }

    /// Get block number from the first available provider
    pub async fn get_block_number(&self) -> Result<u64> {
        for (provider, label) in &self.providers {
            match provider.get_block_number().await {
                Ok(n) => return Ok(n),
                Err(e) => {
                    warn!("get_block_number failed via {label}: {e}");
                }
            }
        }
        eyre::bail!("All RPC providers failed for get_block_number")
    }
}
