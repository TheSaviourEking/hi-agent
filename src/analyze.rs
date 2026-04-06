use eyre::{Result, WrapErr};
use rusqlite::{Connection, params};
use std::path::PathBuf;

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let db_path = args
        .iter()
        .position(|a| a == "--db")
        .and_then(|i| args.get(i + 1))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("hi-agent.db"));

    let conn = Connection::open(&db_path)
        .wrap_err_with(|| format!("Failed to open database at {}", db_path.display()))?;

    let command = args.get(1).map(|s| s.as_str()).unwrap_or("summary");

    match command {
        "summary" => cmd_summary(&conn)?,
        "honeypots" => cmd_honeypots(&conn)?,
        "scores" => cmd_score_analysis(&conn)?,
        "timing" => cmd_timing_analysis(&conn)?,
        "liquidity" => cmd_liquidity_analysis(&conn)?,
        "rugpull" => cmd_rugpull_analysis(&conn)?,
        "selectors" => cmd_selector_analysis(&conn)?,
        "tokens" => cmd_list_tokens(&conn, &args)?,
        "export" => cmd_export_csv(&conn)?,
        "help" | "--help" | "-h" => print_help(),
        _ => {
            eprintln!("Unknown command: {command}");
            print_help();
        }
    }

    Ok(())
}

fn print_help() {
    println!(
        r#"hi-agent analyze — query the observer dataset

USAGE:
    analyze [COMMAND] [OPTIONS]

COMMANDS:
    summary      Overall stats (default)
    honeypots    Honeypot detection breakdown
    scores       Safety score vs P&L analysis
    timing       Optimal exit timing (5m vs 30m vs 1h vs 24h)
    liquidity    Liquidity threshold analysis
    rugpull      Liquidity drain tracking at each checkpoint
    selectors    Which dangerous selectors correlate with rugs
    tokens       List observed tokens (use --buy-only for filtered)
    export       Export all data as CSV

OPTIONS:
    --db PATH    Path to database (default: hi-agent.db)
    --buy-only   Only show tokens that passed safety checks (for 'tokens' command)"#
    );
}

fn cmd_summary(conn: &Connection) -> Result<()> {
    let total: i64 = conn.query_row("SELECT COUNT(*) FROM tokens", [], |r| r.get(0))?;

    if total == 0 {
        println!("No tokens observed yet. Run the observer first.");
        return Ok(());
    }

    let with_simulation: i64 = conn.query_row(
        "SELECT COUNT(*) FROM tokens WHERE sell_simulation_passed IS NOT NULL",
        [],
        |r| r.get(0),
    )?;

    let honeypots: i64 = conn.query_row(
        "SELECT COUNT(*) FROM tokens WHERE sell_simulation_passed = 0",
        [],
        |r| r.get(0),
    )?;

    let would_buy: i64 = conn.query_row(
        "SELECT COUNT(*) FROM tokens WHERE would_have_bought = 1",
        [],
        |r| r.get(0),
    )?;

    let with_pnl: i64 = conn.query_row(
        "SELECT COUNT(*) FROM tokens WHERE hypothetical_pnl IS NOT NULL",
        [],
        |r| r.get(0),
    )?;

    let avg_pnl: Option<f64> = conn.query_row(
        "SELECT AVG(hypothetical_pnl) FROM tokens WHERE would_have_bought = 1 AND hypothetical_pnl IS NOT NULL",
        [],
        |r| r.get(0),
    )?;

    let avg_safety: Option<f64> = conn.query_row(
        "SELECT AVG(safety_score) FROM tokens WHERE safety_score IS NOT NULL",
        [],
        |r| r.get(0),
    )?;

    let avg_liquidity: Option<f64> = conn.query_row(
        "SELECT AVG(initial_liquidity_eth) FROM tokens WHERE initial_liquidity_eth IS NOT NULL AND initial_liquidity_eth > 0",
        [],
        |r| r.get(0),
    )?;

    println!("=== OBSERVER SUMMARY ===");
    println!("Total tokens observed:    {total}");
    println!("Simulated (buy+sell):     {with_simulation}");
    println!("Honeypots detected:       {honeypots} ({:.1}%)", if with_simulation > 0 { honeypots as f64 / with_simulation as f64 * 100.0 } else { 0.0 });
    println!("Would have bought:        {would_buy} ({:.1}%)", if total > 0 { would_buy as f64 / total as f64 * 100.0 } else { 0.0 });
    println!("With P&L data:            {with_pnl}");
    println!("Avg hypothetical P&L:     {}", fmt_pnl(avg_pnl));
    println!("Avg safety score:         {}", avg_safety.map(|s| format!("{s:.0}")).unwrap_or_else(|| "N/A".into()));
    println!("Avg initial liquidity:    {}", avg_liquidity.map(|l| format!("{l:.4} ETH")).unwrap_or_else(|| "N/A".into()));

    Ok(())
}

fn cmd_honeypots(conn: &Connection) -> Result<()> {
    let total: i64 = conn.query_row(
        "SELECT COUNT(*) FROM tokens WHERE sell_simulation_passed IS NOT NULL",
        [],
        |r| r.get(0),
    )?;
    let honeypots: i64 = conn.query_row(
        "SELECT COUNT(*) FROM tokens WHERE sell_simulation_passed = 0",
        [],
        |r| r.get(0),
    )?;
    let clean: i64 = conn.query_row(
        "SELECT COUNT(*) FROM tokens WHERE sell_simulation_passed = 1",
        [],
        |r| r.get(0),
    )?;

    println!("=== HONEYPOT ANALYSIS ===");
    println!("Total simulated:  {total}");
    println!("Honeypots:        {honeypots} ({:.1}%)", pct(honeypots, total));
    println!("Clean (sellable): {clean} ({:.1}%)", pct(clean, total));

    // Honeypots by tax range
    println!("\nBuy tax distribution (honeypots):");
    let mut stmt = conn.prepare(
        "SELECT
            CASE
                WHEN estimated_buy_tax < 5 THEN '0-5%'
                WHEN estimated_buy_tax < 10 THEN '5-10%'
                WHEN estimated_buy_tax < 25 THEN '10-25%'
                WHEN estimated_buy_tax < 50 THEN '25-50%'
                ELSE '50%+'
            END as bracket,
            COUNT(*)
         FROM tokens
         WHERE sell_simulation_passed = 0 AND estimated_buy_tax IS NOT NULL
         GROUP BY bracket
         ORDER BY estimated_buy_tax",
    )?;

    let rows = stmt.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
    })?;

    for row in rows {
        let (bracket, count) = row?;
        println!("  {bracket:<10} {count}");
    }

    Ok(())
}

fn cmd_score_analysis(conn: &Connection) -> Result<()> {
    println!("=== SAFETY SCORE vs P&L ===");
    println!("{:<15} {:>8} {:>8} {:>10} {:>10}", "Score Range", "Count", "Buy", "Avg P&L", "Win Rate");
    println!("{}", "-".repeat(55));

    let ranges = [(0, 20), (20, 40), (40, 60), (60, 80), (80, 100)];

    for (lo, hi) in ranges {
        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM tokens WHERE safety_score >= ?1 AND safety_score < ?2",
            params![lo, hi],
            |r| r.get(0),
        )?;

        let would_buy: i64 = conn.query_row(
            "SELECT COUNT(*) FROM tokens WHERE safety_score >= ?1 AND safety_score < ?2 AND would_have_bought = 1",
            params![lo, hi],
            |r| r.get(0),
        )?;

        let avg_pnl: Option<f64> = conn.query_row(
            "SELECT AVG(hypothetical_pnl) FROM tokens WHERE safety_score >= ?1 AND safety_score < ?2 AND hypothetical_pnl IS NOT NULL",
            params![lo, hi],
            |r| r.get(0),
        )?;

        let winners: i64 = conn.query_row(
            "SELECT COUNT(*) FROM tokens WHERE safety_score >= ?1 AND safety_score < ?2 AND hypothetical_pnl > 0",
            params![lo, hi],
            |r| r.get(0),
        )?;

        let with_pnl: i64 = conn.query_row(
            "SELECT COUNT(*) FROM tokens WHERE safety_score >= ?1 AND safety_score < ?2 AND hypothetical_pnl IS NOT NULL",
            params![lo, hi],
            |r| r.get(0),
        )?;

        let label = format!("{lo}-{hi}");
        println!(
            "{:<15} {:>8} {:>8} {:>10} {:>10}",
            label,
            count,
            would_buy,
            fmt_pnl(avg_pnl),
            if with_pnl > 0 {
                format!("{:.0}%", pct(winners, with_pnl))
            } else {
                "N/A".into()
            }
        );
    }

    Ok(())
}

fn cmd_timing_analysis(conn: &Connection) -> Result<()> {
    println!("=== EXIT TIMING ANALYSIS ===");
    println!("(For tokens that would_have_bought = 1 with price data)\n");
    println!("{:<12} {:>8} {:>12} {:>12} {:>10}", "Interval", "Count", "Avg Change", "Median", "Win Rate");
    println!("{}", "-".repeat(58));

    let intervals = [
        ("5m", "price_at_5m"),
        ("30m", "price_at_30m"),
        ("1h", "price_at_1h"),
        ("24h", "price_at_24h"),
    ];

    for (label, column) in intervals {
        // Can't parameterize column names, but these are static strings
        let sql = format!(
            "SELECT
                COUNT(*),
                AVG(({col} - price_at_discovery) / price_at_discovery * 100),
                SUM(CASE WHEN {col} > price_at_discovery THEN 1 ELSE 0 END)
             FROM tokens
             WHERE would_have_bought = 1
               AND price_at_discovery > 0
               AND {col} IS NOT NULL
               AND {col} > 0",
            col = column
        );

        let (count, avg_change, winners): (i64, Option<f64>, Option<i64>) =
            conn.query_row(&sql, [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?;
        let winners = winners.unwrap_or(0);

        println!(
            "{:<12} {:>8} {:>11} {:>12} {:>10}",
            label,
            count,
            fmt_pnl(avg_change),
            "—", // Median requires sorting, skip for now
            if count > 0 {
                format!("{:.0}%", pct(winners, count))
            } else {
                "N/A".into()
            }
        );
    }

    Ok(())
}

fn cmd_liquidity_analysis(conn: &Connection) -> Result<()> {
    println!("=== LIQUIDITY THRESHOLD ANALYSIS ===");
    println!("(What if we required minimum X ETH liquidity?)\n");
    println!("{:<15} {:>8} {:>8} {:>10} {:>10}", "Min Liq (ETH)", "Tokens", "Buy", "Avg P&L", "Win Rate");
    println!("{}", "-".repeat(55));

    let thresholds = [0.0, 0.1, 0.5, 1.0, 2.0, 5.0, 10.0];

    for threshold in thresholds {
        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM tokens WHERE initial_liquidity_eth >= ?1",
            params![threshold],
            |r| r.get(0),
        )?;

        let would_buy: i64 = conn.query_row(
            "SELECT COUNT(*) FROM tokens WHERE initial_liquidity_eth >= ?1 AND would_have_bought = 1",
            params![threshold],
            |r| r.get(0),
        )?;

        let avg_pnl: Option<f64> = conn.query_row(
            "SELECT AVG(hypothetical_pnl) FROM tokens WHERE initial_liquidity_eth >= ?1 AND would_have_bought = 1 AND hypothetical_pnl IS NOT NULL",
            params![threshold],
            |r| r.get(0),
        )?;

        let winners: i64 = conn.query_row(
            "SELECT COUNT(*) FROM tokens WHERE initial_liquidity_eth >= ?1 AND would_have_bought = 1 AND hypothetical_pnl > 0",
            params![threshold],
            |r| r.get(0),
        )?;

        let with_pnl: i64 = conn.query_row(
            "SELECT COUNT(*) FROM tokens WHERE initial_liquidity_eth >= ?1 AND would_have_bought = 1 AND hypothetical_pnl IS NOT NULL",
            params![threshold],
            |r| r.get(0),
        )?;

        println!(
            "{:<15} {:>8} {:>8} {:>10} {:>10}",
            format!("{threshold:.1}"),
            count,
            would_buy,
            fmt_pnl(avg_pnl),
            if with_pnl > 0 {
                format!("{:.0}%", pct(winners, with_pnl))
            } else {
                "N/A".into()
            }
        );
    }

    Ok(())
}

fn cmd_rugpull_analysis(conn: &Connection) -> Result<()> {
    println!("=== LIQUIDITY DRAIN / RUG PULL ANALYSIS ===");
    println!("(Tracks liquidity at each checkpoint for would-buy tokens)\n");

    println!("{:<12} {:>8} {:>12} {:>12} {:>10}", "Checkpoint", "Count", "Avg Liq ETH", "Avg Drop%", "Rugged%");
    println!("{}", "-".repeat(58));

    let checkpoints = [
        ("Initial", "initial_liquidity_eth", "initial_liquidity_eth"),
        ("5m", "liquidity_at_5m", "initial_liquidity_eth"),
        ("30m", "liquidity_at_30m", "initial_liquidity_eth"),
        ("1h", "liquidity_at_1h", "initial_liquidity_eth"),
        ("24h", "liquidity_at_24h", "initial_liquidity_eth"),
    ];

    for (label, col, initial_col) in checkpoints {
        let sql = format!(
            "SELECT
                COUNT(*),
                AVG({col}),
                AVG(CASE WHEN {initial_col} > 0 THEN ({col} - {initial_col}) / {initial_col} * 100 ELSE NULL END),
                SUM(CASE WHEN {initial_col} > 0 AND {col} < {initial_col} * 0.1 THEN 1 ELSE 0 END)
             FROM tokens
             WHERE would_have_bought = 1
               AND {col} IS NOT NULL"
        );

        let (count, avg_liq, avg_drop, rugged): (i64, Option<f64>, Option<f64>, Option<i64>) =
            conn.query_row(&sql, [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
            })?;

        let rugged = rugged.unwrap_or(0);

        println!(
            "{:<12} {:>8} {:>12} {:>12} {:>10}",
            label,
            count,
            avg_liq.map(|l| format!("{l:.4}")).unwrap_or_else(|| "N/A".into()),
            avg_drop.map(|d| format!("{d:+.1}%")).unwrap_or_else(|| "N/A".into()),
            if count > 0 { format!("{:.0}%", pct(rugged, count)) } else { "N/A".into() }
        );
    }

    // Show individual rug pulls
    let rugged_count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM tokens WHERE liquidity_removed = 1",
        [],
        |r| r.get(0),
    )?;

    println!("\nTokens with >90% liquidity removed: {rugged_count}");

    if rugged_count > 0 {
        let mut stmt = conn.prepare(
            "SELECT token_address,
                    printf('%.4f', initial_liquidity_eth) as initial_liq,
                    liquidity_removed_at
             FROM tokens
             WHERE liquidity_removed = 1
             ORDER BY liquidity_removed_at DESC
             LIMIT 10"
        )?;

        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })?;

        println!("\n{:<44} {:>10} {:>20}", "Token", "Init Liq", "Rugged At");
        for row in rows {
            let (addr, liq, time) = row?;
            println!("{:<44} {:>10} {:>20}", addr, liq, time.unwrap_or_else(|| "?".into()));
        }
    }

    Ok(())
}

fn cmd_selector_analysis(conn: &Connection) -> Result<()> {
    println!("=== DANGEROUS SELECTOR CORRELATION ===");
    println!("(How often does each selector appear, and what's the P&L?)\n");

    // Get all tokens with dangerous selectors
    let mut stmt = conn.prepare(
        "SELECT dangerous_selectors, hypothetical_pnl, sell_simulation_passed
         FROM tokens
         WHERE dangerous_selectors IS NOT NULL AND dangerous_selectors != '[]'"
    )?;

    let mut selector_stats: std::collections::HashMap<String, SelectorStat> =
        std::collections::HashMap::new();

    let rows = stmt.query_map([], |row| {
        let selectors_json: String = row.get(0)?;
        let pnl: Option<f64> = row.get(1)?;
        let sell_ok: Option<i32> = row.get(2)?;
        Ok((selectors_json, pnl, sell_ok))
    })?;

    for row in rows {
        let (json, pnl, sell_ok) = row?;
        let selectors: Vec<String> = serde_json::from_str(&json).unwrap_or_default();

        for sel in selectors {
            let stat = selector_stats.entry(sel).or_insert(SelectorStat::default());
            stat.count += 1;
            if sell_ok == Some(0) {
                stat.honeypots += 1;
            }
            if let Some(p) = pnl {
                stat.pnl_sum += p;
                stat.pnl_count += 1;
            }
        }
    }

    println!("{:<35} {:>6} {:>10} {:>10}", "Selector", "Count", "Honeypot%", "Avg P&L");
    println!("{}", "-".repeat(65));

    let mut sorted: Vec<_> = selector_stats.into_iter().collect();
    sorted.sort_by(|a, b| b.1.count.cmp(&a.1.count));

    for (name, stat) in sorted {
        let hp_pct = if stat.count > 0 {
            stat.honeypots as f64 / stat.count as f64 * 100.0
        } else {
            0.0
        };
        let avg_pnl = if stat.pnl_count > 0 {
            Some(stat.pnl_sum / stat.pnl_count as f64)
        } else {
            None
        };

        println!(
            "{:<35} {:>6} {:>9.0}% {:>10}",
            truncate(&name, 34),
            stat.count,
            hp_pct,
            fmt_pnl(avg_pnl)
        );
    }

    Ok(())
}

fn cmd_list_tokens(conn: &Connection, args: &[String]) -> Result<()> {
    let buy_only = args.iter().any(|a| a == "--buy-only");

    let sql = if buy_only {
        "SELECT token_address, dex, safety_score, sell_simulation_passed,
                estimated_buy_tax, estimated_sell_tax, initial_liquidity_eth,
                hypothetical_pnl, discovered_at
         FROM tokens WHERE would_have_bought = 1
         ORDER BY discovered_at DESC LIMIT 50"
    } else {
        "SELECT token_address, dex, safety_score, sell_simulation_passed,
                estimated_buy_tax, estimated_sell_tax, initial_liquidity_eth,
                hypothetical_pnl, discovered_at
         FROM tokens
         ORDER BY discovered_at DESC LIMIT 50"
    };

    let mut stmt = conn.prepare(sql)?;
    let rows = stmt.query_map([], |row| {
        Ok(TokenRow {
            address: row.get(0)?,
            dex: row.get(1)?,
            safety_score: row.get(2)?,
            sell_ok: row.get(3)?,
            buy_tax: row.get(4)?,
            sell_tax: row.get(5)?,
            liquidity: row.get(6)?,
            pnl: row.get(7)?,
            discovered: row.get(8)?,
        })
    })?;

    println!(
        "{:<44} {:>5} {:>5} {:>6} {:>6} {:>8} {:>8}",
        "Token", "Score", "Sell?", "BuyTx", "SellTx", "Liq ETH", "P&L"
    );
    println!("{}", "-".repeat(90));

    for row in rows {
        let t = row?;
        println!(
            "{:<44} {:>5} {:>5} {:>5.1}% {:>5.1}% {:>8} {:>8}",
            t.address.unwrap_or_else(|| "?".into()),
            t.safety_score.map(|s| format!("{s}")).unwrap_or_else(|| "—".into()),
            match t.sell_ok {
                Some(1) => "Y",
                Some(0) => "N",
                _ => "—",
            },
            t.buy_tax.unwrap_or(0.0),
            t.sell_tax.unwrap_or(0.0),
            t.liquidity.map(|l| format!("{l:.3}")).unwrap_or_else(|| "—".into()),
            fmt_pnl(t.pnl),
        );
    }

    Ok(())
}

fn cmd_export_csv(conn: &Connection) -> Result<()> {
    let mut stmt = conn.prepare(
        "SELECT token_address, pool_address, dex, block_number, discovered_at,
                bytecode_size, has_proxy, dangerous_selectors, ownership_renounced,
                initial_liquidity_eth, sell_simulation_passed,
                estimated_buy_tax, estimated_sell_tax,
                price_at_discovery, price_at_5m, price_at_30m, price_at_1h, price_at_24h,
                peak_price, peak_time,
                liquidity_at_5m, liquidity_at_30m, liquidity_at_1h, liquidity_at_24h,
                swap_total, swap_buys, swap_sells, swap_buy_pct,
                swap_unique_wallets, swap_sell_vol_pct, swap_repeat_buyers, swap_manipulation_score,
                lp_locked, deployer_lp_pct,
                liquidity_removed, liquidity_removed_at,
                safety_score, would_have_bought, hypothetical_pnl
         FROM tokens ORDER BY discovered_at"
    )?;

    println!("token_address,pool_address,dex,block_number,discovered_at,bytecode_size,has_proxy,dangerous_selectors,ownership_renounced,initial_liquidity_eth,sell_simulation_passed,estimated_buy_tax,estimated_sell_tax,price_at_discovery,price_at_5m,price_at_30m,price_at_1h,price_at_24h,peak_price,peak_time,liquidity_at_5m,liquidity_at_30m,liquidity_at_1h,liquidity_at_24h,swap_total,swap_buys,swap_sells,swap_buy_pct,swap_unique_wallets,swap_sell_vol_pct,swap_repeat_buyers,swap_manipulation_score,lp_locked,deployer_lp_pct,liquidity_removed,liquidity_removed_at,safety_score,would_have_bought,hypothetical_pnl");

    let col_count = 39;
    let rows = stmt.query_map([], |row| {
        let mut cols = Vec::new();
        for i in 0..col_count {
            let val: rusqlite::Result<String> = row.get(i);
            cols.push(val.unwrap_or_default());
        }
        Ok(cols)
    })?;

    for row in rows {
        let cols = row?;
        println!("{}", cols.join(","));
    }

    Ok(())
}

// --- Helpers ---

#[derive(Default)]
struct SelectorStat {
    count: u32,
    honeypots: u32,
    pnl_sum: f64,
    pnl_count: u32,
}

#[allow(dead_code)]
struct TokenRow {
    address: Option<String>,
    dex: Option<String>,
    safety_score: Option<i32>,
    sell_ok: Option<i32>,
    buy_tax: Option<f64>,
    sell_tax: Option<f64>,
    liquidity: Option<f64>,
    pnl: Option<f64>,
    discovered: Option<String>,
}

fn fmt_pnl(pnl: Option<f64>) -> String {
    match pnl {
        Some(p) if p >= 0.0 => format!("+{p:.1}%"),
        Some(p) => format!("{p:.1}%"),
        None => "N/A".into(),
    }
}

fn pct(part: i64, total: i64) -> f64 {
    if total > 0 {
        part as f64 / total as f64 * 100.0
    } else {
        0.0
    }
}

fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        s.to_string()
    } else {
        format!("{}...", &s[..max - 3])
    }
}
