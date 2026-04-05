# hi-agent

Memecoin sniper observer bot on Base chain, written in Rust.

## Project Context

- **Phase**: Phase 1 — Observer (no real trading yet)
- **Chain**: Base (L2), testnet-first on Base Sepolia
- **Goal**: Watch for new DEX pool creation, run safety checks, log hypothetical P&L to build a dataset that informs what to build in Phase 2
- **Capital**: Limited — testnet only until proven edge exists
- **Hosting**: Hetzner (Nuremberg/Falkenstein) in production, local for dev

## Architecture

```
WebSocket -> Event Decoder -> Safety Checks -> SQLite Logger
                                    |
                                    +-- Bytecode selector scan (<5ms)
                                    +-- Proxy detection (<1ms)
                                    +-- Liquidity check with retry (<12s)
                                    +-- Sell simulation via eth_call (<200ms, 10s timeout)

Price Tracker (background) -> polls prices at +5m, +30m, +1h, +24h
WebSocket auto-reconnects with exponential backoff on disconnect.
```

## Key Decisions

- **alloy** over ethers-rs (ethers is deprecated, alloy is its successor)
- **SQLite** for Phase 1 (simple, no infrastructure). Postgres later if needed.
- **Uniswap V2** as primary DEX (Aerodrome detected but simulation skipped — different router ABI)
- **No Claude API integration** in Phase 1 — adds latency without proven edge
- **No real trading** until observer data proves a strategy works
- Bytecode analysis uses correct **keccak256 4-byte selectors** via proper EVM opcode walking
- Sell simulation via **eth_call** before any future real buy
- **parking_lot::Mutex** for DB (no poisoning on panic)
- Non-WETH pairs are skipped (we only care about ETH-paired tokens)

## DEX Addresses

### Base Mainnet
- Uniswap V2 Factory: `0x8909Dc15e40173Ff4699343b6eB8132c65e18eC6`
- Uniswap V2 Router: `0x4752ba5dbc23f44d87826276bf6fd6b1c372ad24`
- Aerodrome Factory: `0x420DD381b31aEf6683db6B902084cB0FFECe40Da`
- Aerodrome Router: `0xcF77a3Ba9A5CA399B7c97c74d54e5b1Beb874E43`

### Base Sepolia (our deployment)
- Uniswap V2 Factory: `0x3f28b72322134c2b722b5bda2690e66de027c8c3`
- Uniswap V2 Router: `0xd3cea7d9c29ce936b5e0109f4b46ab94e114506f`
- WETH: `0x4200000000000000000000000000000000000006`

## RPC

- Primary: Alchemy (free tier, WebSocket + HTTP)
- Fallback: Base public RPC (`wss://mainnet.flashblocks.base.org/ws`)

## Running

```bash
cp .env.example .env
# Add Alchemy API key to .env

# Testnet (default)
cargo run

# Mainnet
cargo run -- --mainnet

# Explicit testnet
cargo run -- --testnet
```

When using `--mainnet`, set `RPC_WS_URL_MAINNET` and `RPC_HTTP_URL_MAINNET` in `.env` (falls back to `RPC_WS_URL`/`RPC_HTTP_URL` if not set).

## Testing

```bash
cargo test
```

## Module Overview

- `main.rs` — entry point, event loop, processing pipeline, WebSocket reconnection
- `config.rs` — env vars, CLI flags (`--mainnet`/`--testnet`), DEX contract addresses
- `types.rs` — shared structs (NewPool, BytecodeAnalysis, SimulationResult)
- `listener.rs` — WebSocket PairCreated event subscription
- `bytecode.rs` — single-pass EVM opcode walker for selector scanning, proxy/selfdestruct detection
- `simulator.rs` — eth_call buy/sell simulation, tax estimation, price queries (10s timeout)
- `db.rs` — SQLite with WAL mode, parking_lot::Mutex
- `price.rs` — background price polling at intervals

## Contracts (Foundry)

Test contracts live in `contracts/`:
- `src/CleanToken.sol` — standard ERC20 for testing (should pass all checks)
- `src/HoneypotToken.sol` — ERC20 that blocks sells to DEX pools (should be flagged)
- `script/deploy.sh` — deploys everything to Base Sepolia

## Phase Roadmap

1. **Phase 1 (current)**: Observer — detect pools, run safety checks, log hypothetical P&L
2. **Phase 2**: Dust sniper — buy 0.001 ETH of passing tokens, test real execution
3. **Phase 3**: Analyze data, build heuristics from evidence
4. **Phase 4**: Scale what works (only if Phase 2-3 show edge)
