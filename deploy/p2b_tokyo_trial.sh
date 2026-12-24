#!/bin/bash
# P2-B Tokyo Infrastructure Trial — Full Deployment + Smoke Test
# Executed on Tokyo host via SSH
set -euo pipefail

INSTALL_DIR="/opt/p2b_gateway"
GW_NETNS="p2b_gw"
WORKER_NETNS="p2b_worker"
VETH_GW="veth_p2b_gw"
VETH_WORKER="veth_p2b_worker"
GW_VETH_IP="10.200.0.1/24"
WORKER_VETH_IP="10.200.0.2/24"
GW_PORT="9090"
MOCK_PORT="8443"

echo "=== P2-B Tokyo Infrastructure Trial ==="
echo "Time: $(date '+%Y-%m-%d %H:%M:%S')"

# ===== Step 0: Baseline capture =====
echo "[0/12] Capturing baseline..."
HERMES_PID=$(pgrep -f "hermes-worker" | head -1)
CW_PID=$(pgrep -f "command-worker/worker.py" | head -1)
echo "  Production Hermes PID: $HERMES_PID"
echo "  Production command-worker PID: $CW_PID"
BASELINE_NFT=$(nft list ruleset 2>/dev/null | wc -l)
BASELINE_NETNS=$(ip netns list 2>/dev/null | wc -l)
echo "  Baseline nft rules: $BASELINE_NFT lines"
echo "  Baseline netns count: $BASELINE_NETNS"

# ===== Step 1: Create install directory =====
echo "[1/12] Creating install directory..."
mkdir -p "$INSTALL_DIR"/{gateway,nft,state,scripts,hermes}

# ===== Step 2: Copy files =====
echo "[2/12] Copying files..."
cp /root/.openclaw/workspace/p2a_fix/provider_gateway.py "$INSTALL_DIR/gateway/"
cp /root/.openclaw/workspace/p2a_fix/gateway_server.py "$INSTALL_DIR/gateway/"
cp /root/.openclaw/workspace/p2a_fix/mock_provider.py "$INSTALL_DIR/gateway/"
cp /root/.openclaw/workspace/p2a_fix/p2b_gw_rules.nft "$INSTALL_DIR/nft/"
cp /root/.openclaw/workspace/p2a_fix/p2b_worker_rules.nft "$INSTALL_DIR/nft/"
cp /root/.openclaw/workspace/p2a_fix/hermes_config_template.yaml "$INSTALL_DIR/hermes/config.yaml"
echo "  Files copied to $INSTALL_DIR"

# ===== Step 3: Create netns =====
echo "[3/12] Creating netns..."
ip netns add "$GW_NETNS"
ip netns add "$WORKER_NETNS"
ip netns exec "$GW_NETNS" ip link set lo up
ip netns exec "$WORKER_NETNS" ip link set lo up
echo "  Netns created: $GW_NETNS, $WORKER_NETNS"

# ===== Step 4: Create veth pair =====
echo "[4/12] Creating veth pair..."
ip link add "$VETH_GW" type veth peer name "$VETH_WORKER"
ip link set "$VETH_GW" netns "$GW_NETNS"
ip link set "$VETH_WORKER" netns "$WORKER_NETNS"
ip netns exec "$GW_NETNS" ip addr add "$GW_VETH_IP" dev "$VETH_GW"
ip netns exec "$GW_NETNS" ip link set "$VETH_GW" up
ip netns exec "$WORKER_NETNS" ip addr add "$WORKER_VETH_IP" dev "$VETH_WORKER"
ip netns exec "$WORKER_NETNS" ip link set "$VETH_WORKER" up
echo "  Veth pair: $VETH_GW (gw) <-> $VETH_WORKER (worker)"

# ===== Step 5: Apply nft rules =====
echo "[5/12] Applying nft rules..."
# Gateway rules: allow localhost (mock provider) + veth (worker) + DNS
# For mock provider on localhost:8443, we need to allow localhost egress
cat > /tmp/p2b_gw_rules_runtime.nft << 'NFT'
#!/usr/sbin/nft -f
table inet p2b_gw_egress {
    chain output {
        type filter hook output priority 0; policy drop;
        iifname "lo" counter accept
        ct state established,related counter accept
        ip daddr 10.200.0.2 counter accept
        udp dport 53 counter accept
        tcp dport 53 counter accept
    }
    chain input {
        type filter hook input priority 0; policy accept;
        ct state established,related counter accept
    }
}
NFT
ip netns exec "$GW_NETNS" nft -f /tmp/p2b_gw_rules_runtime.nft

# Worker rules: only allow Gateway veth IP, DROP everything else
cat > /tmp/p2b_worker_rules_runtime.nft << 'NFT'
#!/usr/sbin/nft -f
table inet p2b_worker_egress {
    chain output {
        type filter hook output priority 0; policy drop;
        iifname "lo" counter accept
        ct state established,related counter accept
        ip daddr 10.200.0.1 tcp dport 9090 counter accept
        ip daddr 10.200.0.1 tcp dport 8443 counter drop
    }
    chain input {
        type filter hook input priority 0; policy accept;
        ct state established,related counter accept
    }
}
NFT
ip netns exec "$WORKER_NETNS" nft -f /tmp/p2b_worker_rules_runtime.nft
echo "  nft rules applied"

# ===== Step 6: Start mock provider =====
echo "[6/12] Starting mock provider..."
ip netns exec "$GW_NETNS" python3 "$INSTALL_DIR/gateway/mock_provider.py" $MOCK_PORT &
MOCK_PID=$!
sleep 1
if ! ip netns exec "$GW_NETNS" ss -ltn | grep -q ":$MOCK_PORT"; then
    echo "  ERROR: Mock provider not listening"
    exit 1
fi
echo "  Mock provider PID: $MOCK_PID (port $MOCK_PORT)"

# ===== Step 7: Start Gateway =====
echo "[7/12] Starting Gateway..."
# Gateway config: primary upstream = mock provider (localhost:8443)
# No PIN (mock provider is local, no DNS needed)
# Capability secret for trusted role binding
export P2B_STATE_DIR="$INSTALL_DIR/state/gateway_state"
export P2B_CAP=5
export P2B_PORT=$GW_PORT
export P2B_LISTEN_HOST="0.0.0.0"
export P2B_PRIMARY_UPSTREAM="http://127.0.0.1:$MOCK_PORT/v1"
export P2B_BACKUP_UPSTREAM="http://127.0.0.1:$MOCK_PORT/v1"
export P2B_PRIMARY_PIN=""
export P2B_BACKUP_PIN=""
export P2B_CAPABILITY_SECRET="your-capability-secret-here"
mkdir -p "$P2B_STATE_DIR"
ip netns exec "$GW_NETNS" python3 "$INSTALL_DIR/gateway/gateway_server.py" &
GW_PID=$!
sleep 2
if ! ip netns exec "$GW_NETNS" ss -ltn | grep -q ":$GW_PORT"; then
    echo "  ERROR: Gateway not listening"
    exit 1
fi
echo "  Gateway PID: $GW_PID (port $GW_PORT)"

# ===== Step 8: Smoke test — HTTP requests =====
echo "[8/12] Running smoke tests..."
RESULTS=""

# Test 1: Valid capability, primary role, stream=true (attempt)
TOKEN=$(ip netns exec "$GW_NETNS" python3 -c "
import sys; sys.path.insert(0, '$INSTALL_DIR/gateway')
from provider_gateway import ProviderGateway
gw = ProviderGateway('$P2B_STATE_DIR', cap=5,
    primary_upstream='http://127.0.0.1:$MOCK_PORT/v1',
    backup_upstream='http://127.0.0.1:$MOCK_PORT/v1',
    capability_secret='your-capability-secret-here')
import hashlib, time
token = gw.issue_capability('primary', 'ltid1', 'tid1', 'w1', 'agnes', 'agnes-3.0-flash', expires_at=int(time.time())+3600)
print(token)
" 2>/dev/null)

# Send request via curl from worker netns
RESP=$(ip netns exec "$WORKER_NETNS" curl -s -X POST http://10.200.0.1:$GW_PORT/v1/chat/completions \
    -H "Content-Type: application/json" \
    -H "X-P2B-Role: primary" \
    -H "X-P2B-Ltid: ltid1" \
    -H "X-P2B-Tid: tid1" \
    -H "X-P2B-Capability: $TOKEN" \
    -H "X-P2B-Window-Id: w1" \
    -H "X-P2B-Provider: agnes" \
    -H "X-P2B-Model: agnes-3.0-flash" \
    -d '{"model":"agnes-3.0-flash","messages":[{"role":"user","content":"hi"}],"stream":true}' 2>&1)
echo "  Test 1 (primary stream): $RESP" | head -1
if echo "$RESP" | grep -q "mock response"; then
    RESULTS="${RESULTS}T1_PRIMARY_STREAM: PASS\n"
else
    RESULTS="${RESULTS}T1_PRIMARY_STREAM: FAIL ($RESP)\n"
fi

# Test 2: Backup role, non-stream
TOKEN2=$(ip netns exec "$GW_NETNS" python3 -c "
import sys; sys.path.insert(0, '$INSTALL_DIR/gateway')
from provider_gateway import ProviderGateway
gw = ProviderGateway('$P2B_STATE_DIR', cap=5,
    primary_upstream='http://127.0.0.1:$MOCK_PORT/v1',
    backup_upstream='http://127.0.0.1:$MOCK_PORT/v1',
    capability_secret='your-capability-secret-here')
import time
token = gw.issue_capability('backup', 'ltid1', 'tid2', 'w1', 'sensenova', 'sensenova-6.9-flash', expires_at=int(time.time())+3600)
print(token)
" 2>/dev/null)

RESP2=$(ip netns exec "$WORKER_NETNS" curl -s -X POST http://10.200.0.1:$GW_PORT/v1/chat/completions \
    -H "Content-Type: application/json" \
    -H "X-P2B-Role: backup" \
    -H "X-P2B-Ltid: ltid1" \
    -H "X-P2B-Tid: tid2" \
    -H "X-P2B-Capability: $TOKEN2" \
    -H "X-P2B-Window-Id: w1" \
    -H "X-P2B-Provider: sensenova" \
    -H "X-P2B-Model: sensenova-6.9-flash" \
    -d '{"model":"sensenova-6.9-flash","messages":[{"role":"user","content":"hi"}],"stream":false}' 2>&1)
echo "  Test 2 (backup non-stream): $RESP2" | head -1
if echo "$RESP2" | grep -q "mock response"; then
    RESULTS="${RESULTS}T2_BACKUP_NONSTREAM: PASS\n"
else
    RESULTS="${RESULTS}T2_BACKUP_NONSTREAM: FAIL ($RESP2)\n"
fi

# Test 3: Invalid capability rejected
RESP3=$(ip netns exec "$WORKER_NETNS" curl -s -X POST http://10.200.0.1:$GW_PORT/v1/chat/completions \
    -H "Content-Type: application/json" \
    -H "X-P2B-Role: primary" \
    -H "X-P2B-Ltid: ltid1" \
    -H "X-P2B-Tid: tid3" \
    -H "X-P2B-Capability: invalid_token" \
    -d '{"model":"test","messages":[{"role":"user","content":"hi"}],"stream":true}' 2>&1)
if echo "$RESP3" | grep -q "CAPABILITY_INVALID"; then
    RESULTS="${RESULTS}T3_INVALID_CAP: PASS\n"
else
    RESULTS="${RESULTS}T3_INVALID_CAP: FAIL ($RESP3)\n"
fi

# Test 4: Unknown role rejected
RESP4=$(ip netns exec "$WORKER_NETNS" curl -s -X POST http://10.200.0.1:$GW_PORT/v1/chat/completions \
    -H "Content-Type: application/json" \
    -H "X-P2B-Role: unknown" \
    -H "X-P2B-Ltid: ltid1" \
    -H "X-P2B-Tid: tid4" \
    -H "X-P2B-Capability: $TOKEN" \
    -d '{"model":"test","messages":[{"role":"user","content":"hi"}],"stream":true}' 2>&1)
if echo "$RESP4" | grep -q "UNKNOWN_ROLE"; then
    RESULTS="${RESULTS}T4_UNKNOWN_ROLE: PASS\n"
else
    RESULTS="${RESULTS}T4_UNKNOWN_ROLE: FAIL ($RESP4)\n"
fi

# ===== Step 9: Budget test — 6th request zero upstream =====
echo "[9/12] Testing budget (6th request zero upstream)..."
# Send 5 more requests (total 6 with test 1 already consumed 1)
for i in 1 2 3 4 5; do
    T=$(ip netns exec "$GW_NETNS" python3 -c "
import sys; sys.path.insert(0, '$INSTALL_DIR/gateway')
from provider_gateway import ProviderGateway
gw = ProviderGateway('$P2B_STATE_DIR', cap=5,
    primary_upstream='http://127.0.0.1:$MOCK_PORT/v1',
    backup_upstream='http://127.0.0.1:$MOCK_PORT/v1',
    capability_secret='your-capability-secret-here')
import time
token = gw.issue_capability('primary', 'ltid1', 'tid_bulk_$i', 'w1', 'agnes', 'agnes-3.0-flash', expires_at=int(time.time())+3600)
print(token)
" 2>/dev/null)
    ip netns exec "$WORKER_NETNS" curl -s -o /dev/null -X POST http://10.200.0.1:$GW_PORT/v1/chat/completions \
        -H "Content-Type: application/json" \
        -H "X-P2B-Role: primary" \
        -H "X-P2B-Ltid: ltid1" \
        -H "X-P2B-Tid: tid_bulk_$i" \
        -H "X-P2B-Capability: $T" \
        -H "X-P2B-Window-Id: w1" \
        -H "X-P2B-Provider: agnes" \
        -H "X-P2B-Model: agnes-3.0-flash" \
        -d '{"model":"agnes-3.0-flash","messages":[{"role":"user","content":"hi"}],"stream":true}' 2>&1
done

# 7th request should be rejected
T7=$(ip netns exec "$GW_NETNS" python3 -c "
import sys; sys.path.insert(0, '$INSTALL_DIR/gateway')
from provider_gateway import ProviderGateway
gw = ProviderGateway('$P2B_STATE_DIR', cap=5,
    primary_upstream='http://127.0.0.1:$MOCK_PORT/v1',
    backup_upstream='http://127.0.0.1:$MOCK_PORT/v1',
    capability_secret='your-capability-secret-here')
import time
token = gw.issue_capability('primary', 'ltid1', 'tid_7', 'w1', 'agnes', 'agnes-3.0-flash', expires_at=int(time.time())+3600)
print(token)
" 2>/dev/null)

RESP7=$(ip netns exec "$WORKER_NETNS" curl -s -X POST http://10.200.0.1:$GW_PORT/v1/chat/completions \
    -H "Content-Type: application/json" \
    -H "X-P2B-Role: primary" \
    -H "X-P2B-Ltid: ltid1" \
    -H "X-P2B-Tid: tid_7" \
    -H "X-P2B-Capability: $T7" \
    -H "X-P2B-Window-Id: w1" \
    -H "X-P2B-Provider: agnes" \
    -H "X-P2B-Model: agnes-3.0-flash" \
    -d '{"model":"agnes-3.0-flash","messages":[{"role":"user","content":"hi"}],"stream":true}' 2>&1)
if echo "$RESP7" | grep -q "LOCAL_BUDGET_EXHAUSTED"; then
    RESULTS="${RESULTS}T5_6TH_ZERO_UPSTREAM: PASS\n"
else
    RESULTS="${RESULTS}T5_6TH_ZERO_UPSTREAM: FAIL ($RESP7)\n"
fi

# ===== Step 10: nft isolation test =====
echo "[10/12] Testing nft isolation..."
# Worker should NOT be able to reach mock provider directly (only via Gateway)
# Worker → mock provider IP:8443 should be DROPped
# Since mock is on localhost in gw netns, worker can't reach it directly anyway
# Test: Worker tries to reach a non-approved IP (should timeout/DROP)
DROP_TEST=$(ip netns exec "$WORKER_NETNS" timeout 3 curl -s -o /dev/null -w "%{http_code}" http://10.200.0.1:8443/ 2>&1 || echo "DROP")
if [ "$DROP_TEST" = "DROP" ] || [ "$DROP_TEST" = "000" ]; then
    RESULTS="${RESULTS}T6_NFT_WORKER_BLOCK: PASS (port 8443 blocked)\n"
else
    RESULTS="${RESULTS}T6_NFT_WORKER_BLOCK: FAIL (got $DROP_TEST)\n"
fi

# Verify nft rules are active
NFT_CHECK=$(ip netns exec "$WORKER_NETNS" nft list ruleset 2>/dev/null | grep "policy drop" | wc -l)
if [ "$NFT_CHECK" -ge 1 ]; then
    RESULTS="${RESULTS}T7_NFT_RULES_ACTIVE: PASS\n"
else
    RESULTS="${RESULTS}T7_NFT_RULES_ACTIVE: FAIL\n"
fi

# ===== Step 11: Production baseline verification =====
echo "[11/12] Verifying production baseline..."
HERMES_PID_NOW=$(pgrep -f "hermes-worker" | head -1)
CW_PID_NOW=$(pgrep -f "command-worker/worker.py" | head -1)
if [ "$HERMES_PID" = "$HERMES_PID_NOW" ]; then
    RESULTS="${RESULTS}T8_PROD_HERMES_UNTOUCHED: PASS (PID $HERMES_PID unchanged)\n"
else
    RESULTS="${RESULTS}T8_PROD_HERMES_UNTOUCHED: FAIL (PID changed: $HERMES_PID -> $HERMES_PID_NOW)\n"
fi
if [ "$CW_PID" = "$CW_PID_NOW" ]; then
    RESULTS="${RESULTS}T9_PROD_CW_UNTOUCHED: PASS (PID $CW_PID unchanged)\n"
else
    RESULTS="${RESULTS}T9_PROD_CW_UNTOUCHED: FAIL (PID changed: $CW_PID -> $CW_PID_NOW)\n"
fi

# ===== Step 12: Cleanup =====
echo "[12/12] Cleaning up..."
# Stop Gateway
kill $GW_PID 2>/dev/null || true
sleep 1
# Stop mock provider
kill $MOCK_PID 2>/dev/null || true
sleep 1
# Remove nft rules
ip netns exec "$GW_NETNS" nft delete table inet p2b_gw_egress 2>/dev/null || true
ip netns exec "$WORKER_NETNS" nft delete table inet p2b_worker_egress 2>/dev/null || true
# Delete veth
ip link delete "$VETH_GW" 2>/dev/null || true
ip link delete "$VETH_WORKER" 2>/dev/null || true
# Delete netns
ip netns del "$GW_NETNS" 2>/dev/null || true
ip netns del "$WORKER_NETNS" 2>/dev/null || true

# Verify cleanup
CLEAN_NETNS=$(ip netns list 2>/dev/null | grep -c "p2b_" || echo 0)
if [ "$CLEAN_NETNS" = "0" ]; then
    RESULTS="${RESULTS}T10_CLEANUP: PASS (netns deleted)\n"
else
    RESULTS="${RESULTS}T10_CLEANUP: FAIL (netns still exist)\n"
fi

# Final production check
HERMES_FINAL=$(pgrep -f "hermes-worker" | head -1)
CW_FINAL=$(pgrep -f "command-worker/worker.py" | head -1)
if [ "$HERMES_PID" = "$HERMES_FINAL" ] && [ "$CW_PID" = "$CW_FINAL" ]; then
    RESULTS="${RESULTS}T11_PROD_FINAL_OK: PASS\n"
else
    RESULTS="${RESULTS}T11_PROD_FINAL_OK: FAIL\n"
fi

# ===== Summary =====
echo ""
echo "=== Infrastructure Trial Results ==="
echo -e "$RESULTS"
echo ""
echo "=== SHA256 (Tokyo files) ==="
sha256sum $INSTALL_DIR/gateway/provider_gateway.py $INSTALL_DIR/gateway/gateway_server.py $INSTALL_DIR/gateway/mock_provider.py $INSTALL_DIR/nft/p2b_gw_rules.nft $INSTALL_DIR/nft/p2b_worker_rules.nft 2>/dev/null

echo ""
echo "=== Final State ==="
echo "  Production Hermes PID: $HERMES_FINAL (baseline: $HERMES_PID)"
echo "  Production CW PID: $CW_FINAL (baseline: $CW_PID)"
echo "  Netns: $(ip netns list 2>/dev/null | wc -l) (baseline: $BASELINE_NETNS)"
echo "  Time: $(date '+%Y-%m-%d %H:%M:%S')"
echo "=== Done ==="
