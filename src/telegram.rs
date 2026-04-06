use parking_lot::RwLock;
use reqwest::Client;
use serde::Deserialize;
use std::sync::Arc;
use tracing::{debug, error, info, warn};

/// Alert verbosity level, configurable via Telegram commands
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlertLevel {
    Off,         // No alerts
    Quiet,       // Only WOULD BUY (final verdict)
    Normal,      // CANDIDATE + WOULD BUY/REJECTED
    Loud,        // Everything including rejections and stats
}

impl AlertLevel {
    fn as_str(&self) -> &'static str {
        match self {
            AlertLevel::Off => "off",
            AlertLevel::Quiet => "quiet",
            AlertLevel::Normal => "normal",
            AlertLevel::Loud => "loud",
        }
    }
}

/// Live-configurable settings, modifiable via Telegram commands
pub struct AlertConfig {
    pub level: AlertLevel,
    pub min_liquidity_eth: f64,
    pub safety_score_threshold: u8,
    pub max_buy_tax_pct: f64,
    pub max_sell_tax_pct: f64,
}

impl AlertConfig {
    pub fn from_env() -> Self {
        Self {
            level: AlertLevel::Normal,
            min_liquidity_eth: parse_env_or("MIN_LIQUIDITY_ETH", 0.5),
            safety_score_threshold: parse_env_or("SAFETY_SCORE_THRESHOLD", 60),
            max_buy_tax_pct: parse_env_or("MAX_BUY_TAX_PCT", 10.0),
            max_sell_tax_pct: parse_env_or("MAX_SELL_TAX_PCT", 10.0),
        }
    }
}

fn parse_env_or<T: std::str::FromStr>(key: &str, default: T) -> T {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Telegram bot with live-configurable alerts and command handling
#[derive(Clone)]
pub struct Telegram {
    client: Client,
    bot_token: Option<String>,
    chat_id: Option<String>,
    pub config: Arc<RwLock<AlertConfig>>,
    pub last_stats: Arc<RwLock<String>>,
}

impl Telegram {
    pub fn from_env() -> Self {
        let bot_token = std::env::var("TELEGRAM_BOT_TOKEN").ok().filter(|s| !s.is_empty());
        let chat_id = std::env::var("TELEGRAM_CHAT_ID").ok().filter(|s| !s.is_empty());

        if bot_token.is_some() && chat_id.is_some() {
            info!("Telegram alerts enabled");
        } else {
            debug!("Telegram not configured — alerts disabled");
        }

        Self {
            client: Client::new(),
            bot_token,
            chat_id,
            config: Arc::new(RwLock::new(AlertConfig::from_env())),
            last_stats: Arc::new(RwLock::new("No stats yet — observer just started.".into())),
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.bot_token.is_some() && self.chat_id.is_some()
    }

    // ---- Sending ----

    /// Send raw message (always, regardless of alert level)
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

    /// Send if alert level permits candidates
    pub async fn send_candidate(&self, message: &str) {
        let level = self.config.read().level;
        if matches!(level, AlertLevel::Normal | AlertLevel::Loud) {
            self.send(message).await;
        }
    }

    /// Send if alert level permits final verdicts (WOULD BUY)
    pub async fn send_verdict(&self, message: &str) {
        let level = self.config.read().level;
        if !matches!(level, AlertLevel::Off) {
            self.send(message).await;
        }
    }

    /// Send if alert level is loud (stats, rejections)
    pub async fn send_stats(&self, message: &str) {
        let level = self.config.read().level;
        if matches!(level, AlertLevel::Loud) {
            self.send(message).await;
        }
    }

    // ---- Command polling ----

    /// Poll for incoming Telegram commands and handle them.
    /// Runs forever in a background task.
    pub async fn run_command_listener(self: Arc<Self>) {
        if !self.is_enabled() {
            return;
        }

        let token = self.bot_token.as_ref().unwrap();
        let expected_chat_id = self.chat_id.as_ref().unwrap();
        let mut last_update_id: i64 = 0;

        info!("Telegram command listener started");

        loop {
            let url = format!(
                "https://api.telegram.org/bot{token}/getUpdates?offset={}&timeout=30",
                last_update_id + 1
            );

            match self.client.get(&url).send().await {
                Ok(resp) => {
                    if let Ok(body) = resp.json::<TelegramUpdates>().await {
                        for update in body.result {
                            last_update_id = last_update_id.max(update.update_id);

                            if let Some(msg) = update.message {
                                // Only respond to our configured chat
                                let chat_id_str = msg.chat.id.to_string();
                                if chat_id_str != *expected_chat_id {
                                    continue;
                                }

                                if let Some(text) = msg.text {
                                    let reply = self.handle_command(&text).await;
                                    self.send(&reply).await;
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    warn!("Telegram getUpdates failed: {e}");
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                }
            }
        }
    }

    async fn handle_command(&self, text: &str) -> String {
        let parts: Vec<&str> = text.trim().split_whitespace().collect();
        let cmd = parts.first().map(|s| s.to_lowercase()).unwrap_or_default();

        match cmd.as_str() {
            "/start" | "/help" => {
                "Available commands:\n\
                 /status — current observer stats\n\
                 /alerts — show alert settings\n\
                 /set quiet — only WOULD BUY alerts\n\
                 /set normal — CANDIDATE + verdict\n\
                 /set loud — everything incl. stats\n\
                 /set off — pause all alerts\n\
                 /minliq 1.0 — set min liquidity (ETH)\n\
                 /threshold 70 — set safety score threshold\n\
                 /maxtax 5.0 — set max buy/sell tax %".to_string()
            }

            "/alerts" => {
                let cfg = self.config.read();
                format!(
                    "Alert settings:\n\
                     Level: {}\n\
                     Min liquidity: {} ETH\n\
                     Safety threshold: {}/100\n\
                     Max tax: {}%",
                    cfg.level.as_str(),
                    cfg.min_liquidity_eth,
                    cfg.safety_score_threshold,
                    cfg.max_buy_tax_pct,
                )
            }

            "/set" => {
                let level_str = parts.get(1).map(|s| s.to_lowercase()).unwrap_or_default();
                let new_level = match level_str.as_str() {
                    "off" => Some(AlertLevel::Off),
                    "quiet" => Some(AlertLevel::Quiet),
                    "normal" => Some(AlertLevel::Normal),
                    "loud" => Some(AlertLevel::Loud),
                    _ => None,
                };

                match new_level {
                    Some(level) => {
                        self.config.write().level = level;
                        format!("Alert level set to: {}", level.as_str())
                    }
                    None => "Usage: /set quiet|normal|loud|off".to_string(),
                }
            }

            "/minliq" => {
                match parts.get(1).and_then(|s| s.parse::<f64>().ok()) {
                    Some(val) if val >= 0.0 => {
                        self.config.write().min_liquidity_eth = val;
                        format!("Min liquidity set to: {val} ETH")
                    }
                    _ => "Usage: /minliq 0.5".to_string(),
                }
            }

            "/threshold" => {
                match parts.get(1).and_then(|s| s.parse::<u8>().ok()) {
                    Some(val) if val <= 100 => {
                        self.config.write().safety_score_threshold = val;
                        format!("Safety threshold set to: {val}/100")
                    }
                    _ => "Usage: /threshold 60".to_string(),
                }
            }

            "/maxtax" => {
                match parts.get(1).and_then(|s| s.parse::<f64>().ok()) {
                    Some(val) if val >= 0.0 => {
                        let mut cfg = self.config.write();
                        cfg.max_buy_tax_pct = val;
                        cfg.max_sell_tax_pct = val;
                        format!("Max tax set to: {val}%")
                    }
                    _ => "Usage: /maxtax 10.0".to_string(),
                }
            }

            "/status" => {
                self.last_stats.read().clone()
            }

            _ => {
                "Unknown command. Send /help for available commands.".to_string()
            }
        }
    }

    /// Read current config values (for use in main processing loop)
    pub fn get_min_liquidity(&self) -> f64 {
        self.config.read().min_liquidity_eth
    }

    pub fn get_safety_threshold(&self) -> u8 {
        self.config.read().safety_score_threshold
    }

    pub fn get_max_buy_tax(&self) -> f64 {
        self.config.read().max_buy_tax_pct
    }

    pub fn get_max_sell_tax(&self) -> f64 {
        self.config.read().max_sell_tax_pct
    }
}

// ---- Telegram API response types ----

#[derive(Deserialize)]
struct TelegramUpdates {
    result: Vec<TelegramUpdate>,
}

#[derive(Deserialize)]
struct TelegramUpdate {
    update_id: i64,
    message: Option<TelegramMessage>,
}

#[derive(Deserialize)]
struct TelegramMessage {
    chat: TelegramChat,
    text: Option<String>,
}

#[derive(Deserialize)]
struct TelegramChat {
    id: i64,
}
