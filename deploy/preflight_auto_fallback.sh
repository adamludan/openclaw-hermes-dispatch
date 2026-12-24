#!/bin/bash
# P2-B Real Automatic Fallback N=1 — Tokyo Pre-Flight
# Read-only checks only. No deployment, no model calls.

set -e
SSH_KEY="/root/.openclaw/workspace/downloads/1a298772-46c2-8ca3-8000-0000589cbaad_telecom.pem"
HOST="root@100.104.188.93"
REMOTE_DIR="/opt/p2b_gateway/gateway"

echo "=== P2-B Real Auto-Fallback Pre-Flight ==="
echo "Time: $(date '+%Y-%m-%d %H:%M:%S %Z')"
echo ""

PASS=0
FAIL=0

check() {
    local name="$1" result="$2"
    if [ "$result" = "PASS" ]; then
        echo "  [PASS] $name"
        PASS=$((PASS+1))
    else
        echo "  [FAIL] $name"
        FAIL=$((FAIL+1))
    fi
}

# 1. No residual p2b Gateway processes (exclude self/ssh)
GW_PROCS=$(ssh -i "$SSH_KEY" "$HOST" "ps aux | grep 'gateway_server.py' | grep -v grep | grep -v ssh | wc -l" 2>/dev/null || echo "0")
check "1. No residual Gateway procs ($GW_PROCS)" "$([ "$GW_PROCS" = "0" ] && echo PASS || echo FAIL)"

# 2. No residual netns
NETNS=$(ssh -i "$SSH_KEY" "$HOST" "ip netns list 2>/dev/null | grep p2b | wc -l" 2>/dev/null || echo "0")
check "2. No residual p2b netns ($NETNS)" "$([ "$NETNS" = "0" ] && echo PASS || echo FAIL)"

# 3. Port 9090 free
PORT9090=$(ssh -i "$SSH_KEY" "$HOST" "ss -ltn | grep ':9090 ' | wc -l" 2>/dev/null || echo "0")
check "3. Port 9090 free ($PORT9090)" "$([ "$PORT9090" = "0" ] && echo PASS || echo FAIL)"

# 4. SHA256 match
LOCAL_GW=$(sha256sum /root/.openclaw/workspace/p2a_fix/provider_gateway.py | awk '{print $1}')
REMOTE_GW=$(ssh -i "$SSH_KEY" "$HOST" "sha256sum $REMOTE_DIR/provider_gateway.py 2>/dev/null | awk '{print \$1}'" 2>/dev/null || echo "none")
check "4. provider_gateway.py SHA match" "$([ "$LOCAL_GW" = "$REMOTE_GW" ] && echo PASS || echo FAIL)"

LOCAL_GS=$(sha256sum /root/.openclaw/workspace/p2a_fix/gateway_server.py | awk '{print $1}')
REMOTE_GS=$(ssh -i "$SSH_KEY" "$HOST" "sha256sum $REMOTE_DIR/gateway_server.py 2>/dev/null | awk '{print \$1}'" 2>/dev/null || echo "none")
check "5. gateway_server.py SHA match" "$([ "$LOCAL_GS" = "$REMOTE_GS" ] && echo PASS || echo FAIL)"

# 6. Production baseline
HERMES_PID=$(ssh -i "$SSH_KEY" "$HOST" "pgrep -f 'hermes.*worker' | head -1" 2>/dev/null || echo "0")
CW_PID=$(ssh -i "$SSH_KEY" "$HOST" "pgrep -f 'command-worker' | head -1" 2>/dev/null || echo "0")
check "6. Hermes PID=$HERMES_PID (expect 398235)" "$([ "$HERMES_PID" = "398235" ] && echo PASS || echo FAIL)"
check "7. CW PID=$CW_PID (expect 250393)" "$([ "$CW_PID" = "250393" ] && echo PASS || echo FAIL)"

# 8. nft available
NFT_VER=$(ssh -i "$SSH_KEY" "$HOST" "nft --version 2>/dev/null | head -1" 2>/dev/null || echo "none")
check "8. nft available ($NFT_VER)" "$([ "$NFT_VER" != "none" ] && echo PASS || echo FAIL)"

# 9. ip_forward=0
IPFWD=$(ssh -i "$SSH_KEY" "$HOST" "cat /proc/sys/net/ipv4/ip_forward" 2>/dev/null || echo "1")
check "9. ip_forward=0 ($IPFWD)" "$([ "$IPFWD" = "0" ] && echo PASS || echo FAIL)"

# 10. Runtime Guard cap=5 SHA
GUARD_SHA=$(ssh -i "$SSH_KEY" "$HOST" "sha256sum /opt/p2b_gateway/runtime_guard_v2.py 2>/dev/null | awk '{print \$1}'" 2>/dev/null || echo "none")
EXPECTED_GUARD="493c60eebd936aab138fe92001c56285f50382f670b30b32151cea6b005f1c42"
check "10. Runtime Guard SHA match" "$([ "$GUARD_SHA" = "$EXPECTED_GUARD" ] && echo PASS || echo FAIL)"

echo ""
echo "=== Summary: $PASS PASS / $FAIL FAIL ==="
[ "$FAIL" = "0" ] && echo "PRE-FLIGHT: ALL PASS — Ready for authorization" || echo "PRE-FLIGHT: HAS FAILURES — Do NOT proceed"
