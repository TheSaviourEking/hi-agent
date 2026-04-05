#!/bin/bash
set -e

# Load env
source /Users/dev/.zshenv
RPC_URL="https://base-sepolia.g.alchemy.com/v2/kTNmKBxk-XEji-477kBL1"
PRIVATE_KEY="0xf8d023e7eccbb78a2b1100cee22674776e759b074471704409051539735a6878"
DEPLOYER="0x2fd3Aef60f2E5bEBb6d69D0DFE699Ed16949dD96"
WETH="0x4200000000000000000000000000000000000006"

cd /Users/dev/Workspace/hi-agent/contracts

echo "=== Step 1: Deploy UniswapV2Factory ==="
OUTPUT=$(forge create lib/v2-core/contracts/UniswapV2Factory.sol:UniswapV2Factory \
  --rpc-url "$RPC_URL" \
  --private-key "$PRIVATE_KEY" \
  --constructor-args "$DEPLOYER" \
  --broadcast 2>&1)
echo "$OUTPUT"
FACTORY=$(echo "$OUTPUT" | grep "Deployed to:" | awk '{print $3}')
echo "Factory: $FACTORY"

echo ""
echo "=== Step 2: Deploy UniswapV2Router02 ==="
OUTPUT=$(forge create lib/v2-periphery/contracts/UniswapV2Router02.sol:UniswapV2Router02 \
  --rpc-url "$RPC_URL" \
  --private-key "$PRIVATE_KEY" \
  --constructor-args "$FACTORY" "$WETH" \
  --broadcast 2>&1)
echo "$OUTPUT"
ROUTER=$(echo "$OUTPUT" | grep "Deployed to:" | awk '{print $3}')
echo "Router: $ROUTER"

echo ""
echo "=== Step 3: Deploy CleanToken ==="
OUTPUT=$(forge create src/CleanToken.sol:CleanToken \
  --rpc-url "$RPC_URL" \
  --private-key "$PRIVATE_KEY" \
  --constructor-args "CleanCoin" "CLEAN" 1000000 \
  --broadcast 2>&1)
echo "$OUTPUT"
CLEAN=$(echo "$OUTPUT" | grep "Deployed to:" | awk '{print $3}')
echo "CleanToken: $CLEAN"

echo ""
echo "=== Step 4: Deploy HoneypotToken ==="
OUTPUT=$(forge create src/HoneypotToken.sol:HoneypotToken \
  --rpc-url "$RPC_URL" \
  --private-key "$PRIVATE_KEY" \
  --constructor-args "HoneypotCoin" "HONEY" 1000000 \
  --broadcast 2>&1)
echo "$OUTPUT"
HONEYPOT=$(echo "$OUTPUT" | grep "Deployed to:" | awk '{print $3}')
echo "HoneypotToken: $HONEYPOT"

echo ""
echo "=== Step 5: Approve CleanToken for Router ==="
cast send "$CLEAN" "approve(address,uint256)" "$ROUTER" "$(cast max-uint)" \
  --rpc-url "$RPC_URL" \
  --private-key "$PRIVATE_KEY"
echo "CleanToken approved"

echo ""
echo "=== Step 6: Add liquidity for CleanToken (0.002 ETH + 100k tokens) ==="
cast send "$ROUTER" \
  "addLiquidityETH(address,uint256,uint256,uint256,address,uint256)" \
  "$CLEAN" \
  "$(cast to-wei 100000)" \
  "0" "0" "$DEPLOYER" \
  "$(( $(date +%s) + 600 ))" \
  --rpc-url "$RPC_URL" \
  --private-key "$PRIVATE_KEY" \
  --value "$(cast to-wei 0.002)"
CLEAN_PAIR=$(cast call "$FACTORY" "getPair(address,address)(address)" "$CLEAN" "$WETH" --rpc-url "$RPC_URL")
echo "CleanToken Pool: $CLEAN_PAIR"

echo ""
echo "=== Step 7: Approve HoneypotToken for Router ==="
cast send "$HONEYPOT" "approve(address,uint256)" "$ROUTER" "$(cast max-uint)" \
  --rpc-url "$RPC_URL" \
  --private-key "$PRIVATE_KEY"
echo "HoneypotToken approved"

echo ""
echo "=== Step 8: Add liquidity for HoneypotToken (0.002 ETH + 100k tokens) ==="
cast send "$ROUTER" \
  "addLiquidityETH(address,uint256,uint256,uint256,address,uint256)" \
  "$HONEYPOT" \
  "$(cast to-wei 100000)" \
  "0" "0" "$DEPLOYER" \
  "$(( $(date +%s) + 600 ))" \
  --rpc-url "$RPC_URL" \
  --private-key "$PRIVATE_KEY" \
  --value "$(cast to-wei 0.002)"
HONEYPOT_PAIR=$(cast call "$FACTORY" "getPair(address,address)(address)" "$HONEYPOT" "$WETH" --rpc-url "$RPC_URL")
echo "HoneypotToken Pool: $HONEYPOT_PAIR"

echo ""
echo "=== Step 9: Mark pool on HoneypotToken (enable sell blocking) ==="
cast send "$HONEYPOT" "setPool(address,bool)" "$HONEYPOT_PAIR" "true" \
  --rpc-url "$RPC_URL" \
  --private-key "$PRIVATE_KEY"
echo "Honeypot pool marked"

echo ""
echo "==============================="
echo "  DEPLOYMENT COMPLETE"
echo "==============================="
echo "Factory:          $FACTORY"
echo "Router:           $ROUTER"
echo "WETH:             $WETH"
echo "CleanToken:       $CLEAN"
echo "CleanToken Pool:  $CLEAN_PAIR"
echo "HoneypotToken:    $HONEYPOT"
echo "Honeypot Pool:    $HONEYPOT_PAIR"
echo "==============================="
