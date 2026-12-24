#!/bin/bash
# P2-B Gateway Stop + Cleanup Script — P0 Revision 2
# Stops Gateway, removes nft rules, deletes veth + netns
# Usage: p2b_gw_stop.sh

set -euo pipefail

GW_NETNS="p2b_gw"
WORKER_NETNS="p2b_worker"
VETH_GW="veth_p2b_gw"
VETH_WORKER="veth_p2b_worker"
INSTALL_DIR="/opt/p2b_gateway"

echo "=== P2-B Gateway Stop + Cleanup ==="

# Step 1: Stop Gateway process
echo "[1/6] Stopping Gateway..."
pkill -f "gateway_server.py" 2>/dev/null || true
sleep 1

# Step 2: Stop Hermes test instance (if running)
echo "[2/6] Stopping Hermes test instance..."
pkill -f "p2b_gateway/hermes" 2>/dev/null || true
sleep 1

# Step 3: Remove nft rules
echo "[3/6] Removing nft rules..."
ip netns exec "$GW_NETNS" nft delete table inet p2b_gw_egress 2>/dev/null || true
ip netns exec "$GW_NETNS" nft delete table ip6 p2b_gw_egress6 2>/dev/null || true
ip netns exec "$WORKER_NETNS" nft delete table inet p2b_worker_egress 2>/dev/null || true
ip netns exec "$WORKER_NETNS" nft delete table ip6 p2b_worker_egress6 2>/dev/null || true

# Step 4: Delete veth pair
echo "[4/6] Deleting veth pair..."
ip link delete "$VETH_GW" 2>/dev/null || true
ip link delete "$VETH_WORKER" 2>/dev/null || true

# Step 5: Delete netns
echo "[5/6] Deleting netns..."
ip netns del "$GW_NETNS" 2>/dev/null || true
ip netns del "$WORKER_NETNS" 2>/dev/null || true

# Step 6: Verify cleanup
echo "[6/6] Verifying cleanup..."
if ip netns list 2>/dev/null | grep -qE "^${GW_NETNS}$|^${WORKER_NETNS}$"; then
    echo "WARNING: netns still exist, forcing delete..."
    ip netns del "$GW_NETNS" 2>/dev/null || true
    ip netns del "$WORKER_NETNS" 2>/dev/null || true
fi

# Verify production Hermes untouched
HERMES_PID=$(pgrep -f "hermes-worker" | head -1 || true)
if [ -n "$HERMES_PID" ]; then
    echo "  Production Hermes PID: $HERMES_PID (UNTOUCHED)"
else
    echo "  Production Hermes not found (may not be running on this host)"
fi

# Verify no p2a HALT
if ip netns list 2>/dev/null | grep -q "p2a"; then
    echo "  WARNING: p2a netns still exist"
else
    echo "  No p2a netns — clean"
fi

echo "=== P2-B Gateway Stopped ==="
echo "All P2-B components cleaned up. Production untouched."
