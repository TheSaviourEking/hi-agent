use alloy::primitives::{Address, keccak256};
use alloy::providers::Provider;
use eyre::Result;
use tracing::{debug, warn};

use crate::types::BytecodeAnalysis;

/// 4-byte function selectors for dangerous functions
/// Computed as first 4 bytes of keccak256(signature)
struct DangerousSelector {
    name: &'static str,
    selector: [u8; 4],
    severity: u8, // 1-10
}

/// Build the list of dangerous selectors at startup
fn dangerous_selectors() -> Vec<DangerousSelector> {
    let signatures: Vec<(&str, u8)> = vec![
        // Blacklisting
        ("blacklist(address)", 9),
        ("addToBlacklist(address)", 9),
        ("setBlacklist(address,bool)", 9),
        ("isBlacklisted(address)", 5), // read-only but suspicious
        // Fee manipulation
        ("setFee(uint256)", 7),
        ("setTaxFee(uint256)", 7),
        ("setLiquidityFee(uint256)", 7),
        ("setBuyFee(uint256)", 7),
        ("setSellFee(uint256)", 7),
        ("setFees(uint256,uint256)", 7),
        ("updateFees(uint256,uint256)", 7),
        ("setTaxFeePercent(uint256)", 7),
        // Max transaction limits (can trap buyers)
        ("setMaxTxAmount(uint256)", 6),
        ("setMaxWalletSize(uint256)", 6),
        ("setMaxTxPercent(uint256)", 6),
        // Pause (can freeze trading)
        ("pause()", 8),
        ("unpause()", 3), // having unpause is fine
        ("setPaused(bool)", 8),
        // Trading control
        ("setTradingEnabled(bool)", 7),
        ("enableTrading()", 3), // this alone is fine
        ("disableTrading()", 9),
        // Mint (inflation)
        ("mint(address,uint256)", 8),
        ("mint(uint256)", 8),
        // Proxy/upgrade (can change all logic)
        ("upgradeTo(address)", 10),
        ("upgradeToAndCall(address,bytes)", 10),
    ];

    signatures
        .into_iter()
        .map(|(sig, severity)| {
            let hash = keccak256(sig.as_bytes());
            let mut selector = [0u8; 4];
            selector.copy_from_slice(&hash[..4]);
            DangerousSelector {
                name: sig,
                selector,
                severity,
            }
        })
        .collect()
}

/// Analyze token bytecode for dangerous patterns
pub async fn analyze_bytecode<P: Provider>(
    provider: &P,
    token: Address,
) -> Result<BytecodeAnalysis> {
    let bytecode = provider
        .get_code_at(token)
        .await?;

    let code = bytecode.as_ref();

    if code.is_empty() {
        warn!("Token {token} has no bytecode (EOA or self-destructed)");
        return Ok(BytecodeAnalysis {
            safety_score: 0,
            ..Default::default()
        });
    }

    let bytecode_size = code.len();
    let mut found_dangerous: Vec<String> = Vec::new();
    let mut max_severity: u8 = 0;

    // Walk bytecode once: find dangerous selectors, opcodes, and proxy patterns
    let selectors = dangerous_selectors();
    let scan = full_bytecode_scan(code, &selectors);

    for ds in &selectors {
        if scan.found_selectors.contains(&ds.selector) {
            debug!(
                "Token {token}: found dangerous selector {} (severity {})",
                ds.name, ds.severity
            );
            found_dangerous.push(ds.name.to_string());
            max_severity = max_severity.max(ds.severity);
        }
    }

    let is_proxy = scan.delegatecall_count > 0;
    if is_proxy {
        found_dangerous.push("PROXY_PATTERN".to_string());
        max_severity = max_severity.max(9);
    }

    if scan.has_selfdestruct {
        found_dangerous.push("SELFDESTRUCT".to_string());
        max_severity = max_severity.max(10);
    }

    // Calculate safety score (100 = perfectly safe, 0 = definitely malicious)
    let safety_score = calculate_safety_score(
        bytecode_size,
        &found_dangerous,
        max_severity,
        is_proxy,
    );

    // Check ownership (simplified — look for renounceOwnership selector via PUSH4)
    let renounce_selector = {
        let hash = keccak256(b"renounceOwnership()");
        let mut sel = [0u8; 4];
        sel.copy_from_slice(&hash[..4]);
        sel
    };
    let renounce_check = [DangerousSelector {
        name: "renounceOwnership()",
        selector: renounce_selector,
        severity: 0,
    }];
    let has_renounce = full_bytecode_scan(code, &renounce_check)
        .found_selectors
        .contains(&renounce_selector);

    Ok(BytecodeAnalysis {
        bytecode_size,
        is_proxy,
        dangerous_selectors: found_dangerous,
        ownership_renounced: has_renounce, // Note: having the function doesn't mean it was called
        safety_score,
    })
}

/// Result of a full bytecode scan
struct BytecodeScan {
    found_selectors: Vec<[u8; 4]>,
    has_selfdestruct: bool,
    delegatecall_count: usize,
}

/// Walk bytecode once, properly skipping PUSH operands, to find:
/// - Function selectors (PUSH4 followed by 4 bytes matching a known selector)
/// - Dangerous opcodes (SELFDESTRUCT, DELEGATECALL)
///
/// This avoids false positives from data bytes inside PUSH operands.
fn full_bytecode_scan(bytecode: &[u8], selectors: &[DangerousSelector]) -> BytecodeScan {
    let mut scan = BytecodeScan {
        found_selectors: Vec::new(),
        has_selfdestruct: false,
        delegatecall_count: 0,
    };

    let mut i = 0;
    while i < bytecode.len() {
        let op = bytecode[i];

        match op {
            0xFF => scan.has_selfdestruct = true,  // SELFDESTRUCT
            0xF4 => scan.delegatecall_count += 1,  // DELEGATECALL
            0x63 => {
                // PUSH4 — check if the next 4 bytes match a known selector
                if i + 4 < bytecode.len() {
                    let mut sel = [0u8; 4];
                    sel.copy_from_slice(&bytecode[i + 1..i + 5]);
                    if selectors.iter().any(|ds| ds.selector == sel)
                        && !scan.found_selectors.contains(&sel)
                    {
                        scan.found_selectors.push(sel);
                    }
                }
            }
            _ => {}
        }

        // PUSH1 (0x60) through PUSH32 (0x7F) — skip their operand bytes
        if (0x60..=0x7F).contains(&op) {
            let push_size = (op - 0x60 + 1) as usize;
            i += 1 + push_size;
        } else {
            i += 1;
        }
    }

    scan
}

/// Calculate overall safety score
fn calculate_safety_score(
    bytecode_size: usize,
    dangerous: &[String],
    _max_severity: u8,
    _is_proxy: bool,
) -> u8 {
    let mut score: i32 = 100;

    // Penalize for dangerous selectors
    for d in dangerous {
        match d.as_str() {
            "PROXY_PATTERN" => score -= 30,
            "SELFDESTRUCT" => score -= 40,
            _ => score -= 10,
        }
    }

    // Penalize for very small bytecode (likely a proxy or minimal contract)
    if bytecode_size < 500 {
        score -= 20;
    }

    // Penalize for very large bytecode (could be obfuscated)
    if bytecode_size > 25000 {
        score -= 5;
    }

    score.clamp(0, 100) as u8
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_selector_computation() {
        // Verify known selector: pause() = 0x8456cb59
        let hash = keccak256(b"pause()");
        assert_eq!(hash[0], 0x84);
        assert_eq!(hash[1], 0x56);
        assert_eq!(hash[2], 0xcb);
        assert_eq!(hash[3], 0x59);
    }

    #[test]
    fn test_full_scan_finds_selector() {
        let selectors = dangerous_selectors();
        let pause_sel = {
            let hash = keccak256(b"pause()");
            let mut s = [0u8; 4];
            s.copy_from_slice(&hash[..4]);
            s
        };

        // Bytecode with PUSH4 pause()
        let bytecode = vec![0x60, 0x80, 0x63, pause_sel[0], pause_sel[1], pause_sel[2], pause_sel[3], 0x14];
        let scan = full_bytecode_scan(&bytecode, &selectors);
        assert!(scan.found_selectors.contains(&pause_sel));
    }

    #[test]
    fn test_full_scan_no_false_positive_in_push_data() {
        let selectors = dangerous_selectors();
        let pause_sel = {
            let hash = keccak256(b"pause()");
            let mut s = [0u8; 4];
            s.copy_from_slice(&hash[..4]);
            s
        };

        // pause() selector bytes hidden inside a PUSH5 operand — should NOT match
        let mut bytecode = vec![0x64]; // PUSH5
        bytecode.extend_from_slice(&[0x63]); // looks like PUSH4 but is data
        bytecode.extend_from_slice(&pause_sel);
        bytecode.push(0x50); // POP
        let scan = full_bytecode_scan(&bytecode, &selectors);
        assert!(!scan.found_selectors.contains(&pause_sel));
    }

    #[test]
    fn test_safety_score_clean_contract() {
        let score = calculate_safety_score(5000, &[], 0, false);
        assert!(score >= 80);
    }

    #[test]
    fn test_safety_score_dangerous_contract() {
        let dangerous = vec![
            "blacklist(address)".to_string(),
            "pause()".to_string(),
            "PROXY_PATTERN".to_string(),
        ];
        let score = calculate_safety_score(300, &dangerous, 9, true);
        assert!(score < 50);
    }

    #[test]
    fn test_selfdestruct_real_opcode_detected() {
        let bytecode = vec![0x60, 0x00, 0xFF]; // PUSH1 0x00, SELFDESTRUCT
        let scan = full_bytecode_scan(&bytecode, &[]);
        assert!(scan.has_selfdestruct);
    }

    #[test]
    fn test_selfdestruct_false_positive_in_push_data() {
        let bytecode = vec![0x60, 0xFF, 0x50]; // PUSH1 0xFF, POP
        let scan = full_bytecode_scan(&bytecode, &[]);
        assert!(!scan.has_selfdestruct);
    }

    #[test]
    fn test_selfdestruct_false_positive_in_push32_data() {
        let mut bytecode = vec![0x7F]; // PUSH32
        bytecode.extend_from_slice(&[0xFF; 32]);
        bytecode.push(0x50); // POP
        let scan = full_bytecode_scan(&bytecode, &[]);
        assert!(!scan.has_selfdestruct);
    }

    #[test]
    fn test_delegatecall_real_opcode_detected() {
        let bytecode = vec![0x60, 0x00, 0xF4]; // PUSH1 0x00, DELEGATECALL
        let scan = full_bytecode_scan(&bytecode, &[]);
        assert_eq!(scan.delegatecall_count, 1);
    }

    #[test]
    fn test_delegatecall_false_positive_in_push_data() {
        let bytecode = vec![0x60, 0xF4, 0x50]; // PUSH1 0xF4, POP
        let scan = full_bytecode_scan(&bytecode, &[]);
        assert_eq!(scan.delegatecall_count, 0);
    }
}
