use eyre::{Result, WrapErr};
use parking_lot::Mutex;
use rusqlite::{Connection, params};
use std::path::Path;
use tracing::info;

use crate::types::{BytecodeAnalysis, PriceCheckType, SimulationResult};

/// Thread-safe database wrapper
pub struct Database {
    conn: Mutex<Connection>,
}

impl Database {
    /// Open or create the database
    pub fn open(path: &Path) -> Result<Self> {
        let conn = Connection::open(path)
            .wrap_err_with(|| format!("Failed to open database at {}", path.display()))?;

        // Enable WAL mode for better concurrent read performance
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;

        let db = Self {
            conn: Mutex::new(conn),
        };
        db.run_migrations()?;

        info!("Database opened at {}", path.display());
        Ok(db)
    }

    /// Open in-memory database (for testing)
    pub fn open_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        let db = Self {
            conn: Mutex::new(conn),
        };
        db.run_migrations()?;
        Ok(db)
    }

    fn run_migrations(&self) -> Result<()> {
        let conn = self.conn.lock();
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS tokens (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                token_address TEXT NOT NULL UNIQUE,
                pool_address TEXT NOT NULL,
                dex TEXT NOT NULL,
                deployer TEXT,
                block_number INTEGER NOT NULL,
                discovered_at TEXT NOT NULL,

                -- bytecode analysis
                bytecode_size INTEGER,
                has_proxy INTEGER DEFAULT 0,
                dangerous_selectors TEXT,
                ownership_renounced INTEGER,

                -- liquidity
                initial_liquidity_eth REAL,

                -- simulation
                sell_simulation_passed INTEGER,
                estimated_buy_tax REAL,
                estimated_sell_tax REAL,

                -- price tracking
                price_at_discovery REAL,
                price_at_5m REAL,
                price_at_30m REAL,
                price_at_1h REAL,
                price_at_24h REAL,
                peak_price REAL,
                peak_time TEXT,

                -- liquidity tracking at checkpoints
                liquidity_at_5m REAL,
                liquidity_at_30m REAL,
                liquidity_at_1h REAL,
                liquidity_at_24h REAL,

                -- swap analysis (at discovery)
                swap_total INTEGER,
                swap_buys INTEGER,
                swap_sells INTEGER,
                swap_buy_pct REAL,
                swap_unique_wallets INTEGER,
                swap_sell_vol_pct REAL,
                swap_repeat_buyers INTEGER,
                swap_manipulation_score INTEGER,

                -- LP lock status
                lp_locked INTEGER,
                deployer_lp_pct REAL,

                -- rug detection
                liquidity_removed INTEGER DEFAULT 0,
                liquidity_removed_at TEXT,

                -- overall
                safety_score INTEGER,
                would_have_bought INTEGER DEFAULT 0,
                hypothetical_pnl REAL
            );

            CREATE INDEX IF NOT EXISTS idx_tokens_discovered
                ON tokens(discovered_at);
            CREATE INDEX IF NOT EXISTS idx_tokens_safety
                ON tokens(safety_score);
            CREATE INDEX IF NOT EXISTS idx_tokens_would_buy
                ON tokens(would_have_bought);",
        )
        .wrap_err("Failed to run migrations")?;

        info!("Database migrations complete");
        Ok(())
    }

    /// Insert a newly discovered token
    pub fn insert_token(
        &self,
        token_address: &str,
        pool_address: &str,
        dex: &str,
        block_number: u64,
        discovered_at: &str,
    ) -> Result<()> {
        let conn = self.conn.lock();
        conn.execute(
            "INSERT OR IGNORE INTO tokens (token_address, pool_address, dex, block_number, discovered_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![token_address, pool_address, dex, block_number, discovered_at],
        )?;
        Ok(())
    }

    /// Update bytecode analysis results
    pub fn update_bytecode_analysis(
        &self,
        token_address: &str,
        analysis: &BytecodeAnalysis,
    ) -> Result<()> {
        let conn = self.conn.lock();
        let selectors_json = serde_json::to_string(&analysis.dangerous_selectors)?;

        conn.execute(
            "UPDATE tokens SET
                bytecode_size = ?1,
                has_proxy = ?2,
                dangerous_selectors = ?3,
                ownership_renounced = ?4,
                safety_score = ?5
             WHERE token_address = ?6",
            params![
                analysis.bytecode_size as i64,
                analysis.is_proxy as i32,
                selectors_json,
                analysis.ownership_renounced as i32,
                analysis.safety_score as i32,
                token_address,
            ],
        )?;
        Ok(())
    }

    /// Update simulation results
    pub fn update_simulation(
        &self,
        token_address: &str,
        sim: &SimulationResult,
    ) -> Result<()> {
        let conn = self.conn.lock();
        conn.execute(
            "UPDATE tokens SET
                sell_simulation_passed = ?1,
                estimated_buy_tax = ?2,
                estimated_sell_tax = ?3
             WHERE token_address = ?4",
            params![
                sim.sell_simulation_passed as i32,
                sim.estimated_buy_tax,
                sim.estimated_sell_tax,
                token_address,
            ],
        )?;
        Ok(())
    }

    /// Update LP lock status
    pub fn update_lp_lock(
        &self,
        token_address: &str,
        is_locked: bool,
        deployer_lp_pct: f64,
    ) -> Result<()> {
        let conn = self.conn.lock();
        conn.execute(
            "UPDATE tokens SET lp_locked = ?1, deployer_lp_pct = ?2 WHERE token_address = ?3",
            params![is_locked as i32, deployer_lp_pct, token_address],
        )?;
        Ok(())
    }

    /// Mark a rug signal detected by the sentinel
    pub fn mark_rug_signal(&self, token_address: &str) -> Result<()> {
        let conn = self.conn.lock();
        let time_str = chrono::Utc::now().to_rfc3339();
        conn.execute(
            "UPDATE tokens SET liquidity_removed = 1, liquidity_removed_at = ?1 WHERE token_address = ?2 AND liquidity_removed = 0",
            params![time_str, token_address],
        )?;
        Ok(())
    }

    /// Update swap analysis results
    pub fn update_swap_analysis(
        &self,
        token_address: &str,
        swap: &crate::swaps::SwapAnalysis,
    ) -> Result<()> {
        let conn = self.conn.lock();
        conn.execute(
            "UPDATE tokens SET
                swap_total = ?1,
                swap_buys = ?2,
                swap_sells = ?3,
                swap_buy_pct = ?4,
                swap_unique_wallets = ?5,
                swap_sell_vol_pct = ?6,
                swap_repeat_buyers = ?7,
                swap_manipulation_score = ?8
             WHERE token_address = ?9",
            params![
                swap.total_swaps as i32,
                swap.buys as i32,
                swap.sells as i32,
                swap.buy_pct,
                swap.unique_wallets as i32,
                swap.sell_volume_pct,
                swap.repeat_buyers as i32,
                swap.manipulation_score as i32,
                token_address,
            ],
        )?;
        Ok(())
    }

    /// Update liquidity
    pub fn update_liquidity(
        &self,
        token_address: &str,
        liquidity_eth: f64,
    ) -> Result<()> {
        let conn = self.conn.lock();
        conn.execute(
            "UPDATE tokens SET initial_liquidity_eth = ?1 WHERE token_address = ?2",
            params![liquidity_eth, token_address],
        )?;
        Ok(())
    }

    /// Update liquidity at a checkpoint
    pub fn update_liquidity_at(
        &self,
        token_address: &str,
        check_type: PriceCheckType,
        liquidity_eth: f64,
    ) -> Result<()> {
        let conn = self.conn.lock();
        let column = check_type.liquidity_column_name();
        let sql = format!(
            "UPDATE tokens SET {column} = ?1 WHERE token_address = ?2"
        );
        conn.execute(&sql, params![liquidity_eth, token_address])?;

        // Detect liquidity removal (>90% drop from initial)
        let initial: Option<f64> = conn.query_row(
            "SELECT initial_liquidity_eth FROM tokens WHERE token_address = ?1",
            params![token_address],
            |row| row.get(0),
        )?;

        if let Some(initial) = initial {
            if initial > 0.0 && liquidity_eth < initial * 0.1 {
                let time_str = chrono::Utc::now().to_rfc3339();
                conn.execute(
                    "UPDATE tokens SET liquidity_removed = 1, liquidity_removed_at = ?1 WHERE token_address = ?2 AND liquidity_removed = 0",
                    params![time_str, token_address],
                )?;
            }
        }

        Ok(())
    }

    /// Update a price checkpoint
    pub fn update_price(
        &self,
        token_address: &str,
        check_type: PriceCheckType,
        price: f64,
    ) -> Result<()> {
        let conn = self.conn.lock();
        let column = check_type.column_name();
        // Safe because column_name returns a static string from a known enum
        let sql = format!(
            "UPDATE tokens SET {column} = ?1 WHERE token_address = ?2"
        );
        conn.execute(&sql, params![price, token_address])?;
        Ok(())
    }

    /// Update discovery price
    pub fn update_discovery_price(
        &self,
        token_address: &str,
        price: f64,
    ) -> Result<()> {
        let conn = self.conn.lock();
        conn.execute(
            "UPDATE tokens SET price_at_discovery = ?1 WHERE token_address = ?2",
            params![price, token_address],
        )?;
        Ok(())
    }

    /// Update peak price
    pub fn update_peak_price(
        &self,
        token_address: &str,
        price: f64,
        time: &str,
    ) -> Result<()> {
        let conn = self.conn.lock();
        conn.execute(
            "UPDATE tokens SET
                peak_price = CASE WHEN ?1 > COALESCE(peak_price, 0) THEN ?1 ELSE peak_price END,
                peak_time = CASE WHEN ?1 > COALESCE(peak_price, 0) THEN ?2 ELSE peak_time END
             WHERE token_address = ?3",
            params![price, time, token_address],
        )?;
        Ok(())
    }

    /// Update would_have_bought flag and calculate hypothetical P&L
    pub fn update_trade_decision(
        &self,
        token_address: &str,
        would_buy: bool,
        safety_score: u8,
    ) -> Result<()> {
        let conn = self.conn.lock();
        conn.execute(
            "UPDATE tokens SET
                would_have_bought = ?1,
                safety_score = ?2
             WHERE token_address = ?3",
            params![would_buy as i32, safety_score as i32, token_address],
        )?;
        Ok(())
    }

    /// Calculate and store hypothetical P&L for a token
    pub fn update_hypothetical_pnl(
        &self,
        token_address: &str,
    ) -> Result<()> {
        let conn = self.conn.lock();
        // P&L = (price_at_1h - price_at_discovery) / price_at_discovery * 100
        conn.execute(
            "UPDATE tokens SET
                hypothetical_pnl = CASE
                    WHEN price_at_discovery > 0 AND price_at_1h > 0
                    THEN (price_at_1h - price_at_discovery) / price_at_discovery * 100
                    ELSE NULL
                END
             WHERE token_address = ?1",
            params![token_address],
        )?;
        Ok(())
    }

    /// Get the last processed block number (for gap detection on restart)
    pub fn last_block(&self) -> Result<Option<u64>> {
        let conn = self.conn.lock();
        let result: Option<i64> = conn.query_row(
            "SELECT MAX(block_number) FROM tokens",
            [],
            |row| row.get(0),
        )?;
        Ok(result.map(|b| b as u64))
    }

    /// Get summary statistics
    pub fn get_stats(&self) -> Result<Stats> {
        let conn = self.conn.lock();

        let total: i64 = conn.query_row(
            "SELECT COUNT(*) FROM tokens",
            [],
            |row| row.get(0),
        )?;

        let would_buy: i64 = conn.query_row(
            "SELECT COUNT(*) FROM tokens WHERE would_have_bought = 1",
            [],
            |row| row.get(0),
        )?;

        let honeypots: i64 = conn.query_row(
            "SELECT COUNT(*) FROM tokens WHERE sell_simulation_passed = 0",
            [],
            |row| row.get(0),
        )?;

        let avg_pnl: Option<f64> = conn.query_row(
            "SELECT AVG(hypothetical_pnl) FROM tokens WHERE would_have_bought = 1 AND hypothetical_pnl IS NOT NULL",
            [],
            |row| row.get(0),
        )?;

        Ok(Stats {
            total_tokens: total as u64,
            would_have_bought: would_buy as u64,
            honeypots_detected: honeypots as u64,
            avg_hypothetical_pnl: avg_pnl,
        })
    }
}

#[derive(Debug)]
pub struct Stats {
    pub total_tokens: u64,
    pub would_have_bought: u64,
    pub honeypots_detected: u64,
    pub avg_hypothetical_pnl: Option<f64>,
}

impl std::fmt::Display for Stats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Tokens: {} | Would buy: {} | Honeypots: {} | Avg P&L: {}",
            self.total_tokens,
            self.would_have_bought,
            self.honeypots_detected,
            self.avg_hypothetical_pnl
                .map(|p| format!("{p:.1}%"))
                .unwrap_or_else(|| "N/A".into())
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_insert_and_query() {
        let db = Database::open_memory().unwrap();
        db.insert_token(
            "0xabc",
            "0xdef",
            "uniswap_v2",
            12345,
            "2026-04-05T00:00:00Z",
        )
        .unwrap();

        let stats = db.get_stats().unwrap();
        assert_eq!(stats.total_tokens, 1);
    }

    #[test]
    fn test_update_bytecode() {
        let db = Database::open_memory().unwrap();
        db.insert_token("0xabc", "0xdef", "uniswap_v2", 1, "2026-04-05T00:00:00Z")
            .unwrap();

        let analysis = BytecodeAnalysis {
            bytecode_size: 5000,
            is_proxy: false,
            dangerous_selectors: vec!["pause()".to_string()],
            ownership_renounced: true,
            safety_score: 70,
        };

        db.update_bytecode_analysis("0xabc", &analysis).unwrap();
    }

    #[test]
    fn test_duplicate_insert_ignored() {
        let db = Database::open_memory().unwrap();
        db.insert_token("0xabc", "0xdef", "uniswap_v2", 1, "2026-04-05T00:00:00Z")
            .unwrap();
        // Same token again — should be ignored (INSERT OR IGNORE)
        db.insert_token("0xabc", "0xghi", "uniswap_v2", 2, "2026-04-05T01:00:00Z")
            .unwrap();

        let stats = db.get_stats().unwrap();
        assert_eq!(stats.total_tokens, 1);
    }
}
