use reqwest::Client;
use tracing::{debug, error, warn};

/// Telegram alert sender. If not configured (no token/chat_id), all sends are no-ops.
#[derive(Clone)]
pub struct Telegram {
    client: Client,
    bot_token: Option<String>,
    chat_id: Option<String>,
}

impl Telegram {
    /// Create from environment variables. Returns a no-op sender if not configured.
    pub fn from_env() -> Self {
        let bot_token = std::env::var("TELEGRAM_BOT_TOKEN").ok().filter(|s| !s.is_empty());
        let chat_id = std::env::var("TELEGRAM_CHAT_ID").ok().filter(|s| !s.is_empty());

        if bot_token.is_some() && chat_id.is_some() {
            tracing::info!("Telegram alerts enabled");
        } else {
            debug!("Telegram not configured — alerts disabled");
        }

        Self {
            client: Client::new(),
            bot_token,
            chat_id,
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.bot_token.is_some() && self.chat_id.is_some()
    }

    /// Send a text message. Silently fails if not configured.
    pub async fn send(&self, message: &str) {
        let (Some(token), Some(chat_id)) = (&self.bot_token, &self.chat_id) else {
            return;
        };

        let url = format!("https://api.telegram.org/bot{token}/sendMessage");

        let result = self
            .client
            .post(&url)
            .json(&serde_json::json!({
                "chat_id": chat_id,
                "text": message,
                "parse_mode": "HTML",
                "disable_web_page_preview": true,
            }))
            .send()
            .await;

        match result {
            Ok(resp) if resp.status().is_success() => {
                debug!("Telegram alert sent");
            }
            Ok(resp) => {
                warn!("Telegram API error: {}", resp.status());
            }
            Err(e) => {
                error!("Failed to send Telegram alert: {e}");
            }
        }
    }

    /// Send a "would buy" alert with token details.
    pub async fn alert_would_buy(
        &self,
        token: &str,
        dex: &str,
        safety_score: u8,
        liquidity_eth: f64,
        buy_tax: f64,
        sell_tax: f64,
    ) {
        let short_addr = &token[..10];
        let msg = format!(
            "<b>WOULD BUY</b> on {dex}\n\
             Token: <code>{token}</code>\n\
             Score: {safety_score}/100\n\
             Liquidity: {liquidity_eth:.2} ETH\n\
             Buy tax: {buy_tax:.1}% | Sell tax: {sell_tax:.1}%\n\
             <a href=\"https://basescan.org/address/{token}\">BaseScan</a> | \
             <a href=\"https://dexscreener.com/base/{token}\">DexScreener</a>"
        );
        self.send(&msg).await;
    }

    /// Send a rejection alert (optional, for debugging).
    pub async fn alert_rejected(
        &self,
        token: &str,
        reason: &str,
    ) {
        let msg = format!(
            "REJECTED <code>{token}</code>\n{reason}"
        );
        self.send(&msg).await;
    }

    /// Send a honeypot detection alert.
    pub async fn alert_honeypot(
        &self,
        token: &str,
        dex: &str,
    ) {
        let msg = format!(
            "HONEYPOT detected on {dex}\n\
             Token: <code>{token}</code>\n\
             Sell simulation failed"
        );
        self.send(&msg).await;
    }

    /// Send periodic stats summary.
    pub async fn alert_stats(
        &self,
        total: u64,
        would_buy: u64,
        honeypots: u64,
        avg_pnl: Option<f64>,
    ) {
        let pnl_str = avg_pnl
            .map(|p| format!("{p:+.1}%"))
            .unwrap_or_else(|| "N/A".into());

        let msg = format!(
            "<b>Stats Update</b>\n\
             Tokens: {total} | Buy: {would_buy} | Honeypots: {honeypots}\n\
             Avg P&L: {pnl_str}"
        );
        self.send(&msg).await;
    }
}
