#!/bin/bash
# P2-B Gateway Start Script — P0 Revision 2
# Creates netns, veth pair, applies nft rules, starts Gateway + Hermes
# Usage: p2b_gw_start.sh [--verify]

set -euo pipefail

# Config
GW_NETNS="p2b_gw"
WORKER_NETNS="p2b_worker"
VETH_GW="veth_p2b_gw"
VETH_WORKER="veth_p2b_worker"
GW_VETH_IP="10.200.0.1/24"
WORKER_VETH_IP="10.200.0.2/24"
GW_PORT="9090"
INSTALL_DIR="/opt/p2b_gateway"
STATE_DIR="$INSTALL_DIR/state/gateway_state"

# Check if already running
if ip netns list 2>/dev/null | grep -q "^${GW_NETNS}$"; then
    echo "ERROR: ${GW_NETNS} netns already exists. Run p2b_gw_stop.sh first."
    exit 1
fi

echo "=== P2-B Gateway Start (P0 Revision 2) ==="

# Step 1: Create netns
echo "[1/8] Creating netns..."
ip netns add "$GW_NETNS"
ip netns add "$WORKER_NETNS"

# Step 2: Create veth pair
echo "[2/8] Creating veth pair..."
ip link add "$VETH_GW" type veth peer name "$VETH_WORKER"

# Step 3: Move veth to netns
echo "[3/8] Moving veth to netns..."
ip link set "$VETH_GW" netns "$GW_NETNS"
ip link set "$VETH_WORKER" netns "$WORKER_NETNS"

# Step 4: Assign IPs
echo "[4/8] Assigning IPs..."
ip netns exec "$GW_NETNS" ip addr add "$GW_VETH_IP" dev "$VETH_GW"
ip netns exec "$GW_NETNS" ip link set "$VETH_GW" up
ip netns exec "$GW_NETNS" ip link set lo up

ip netns exec "$WORKER_NETNS" ip addr add "$WORKER_VETH_IP" dev "$VETH_WORKER"
ip netns exec "$WORKER_NETNS" ip link set "$VETH_WORKER" up
ip netns exec "$WORKER_NETNS" ip link set lo up

# Step 5: Apply nft rules
echo "[5/8] Applying nft rules..."
GW_RULES="$INSTALL_DIR/nft/p2b_gw_rules.nft"
WORKER_RULES="$INSTALL_DIR/nft/p2b_worker_rules.nft"

# Render worker rules with actual GW veth IP
sed "s/\$GW_VETH_IP/${GW_VETH_IP%%/*}/" "$WORKER_RULES" > /tmp/p2b_worker_rules_rendered.nft

ip netns exec "$GW_NETNS" nft -f "$GW_RULES"
ip netns exec "$WORKER_NETNS" nft -f /tmp/p2b_worker_rules_rendered.nft

# Step 6: Start Gateway in p2b_gw netns
echo "[6/8] Starting Gateway..."
mkdir -p "$STATE_DIR"

# Copy gateway files to install dir
mkdir -p "$INSTALL_DIR/gateway"
cp -r /root/.openclaw/workspace/p2a_fix/provider_gateway.py "$INSTALL_DIR/gateway/"
cp -r /root/.openclaw/workspace/p2a_fix/gateway_server.py "$INSTALL_DIR/gateway/"

# Start Gateway (env vars for config)
ip netns exec "$GW_NETNS" python3 "$INSTALL_DIR/gateway/gateway_server.py" &
GW_PID=$!
echo "  Gateway PID: $GW_PID"

# Wait for Gateway to listen
sleep 2
if ! ip netns exec "$GW_NETNS" ss -ltn | grep -q ":${GW_PORT}"; then
    echo "ERROR: Gateway not listening on port ${GW_PORT}"
    exit 1
fi
echo "  Gateway listening on ${GW_NETNS}:${GW_PORT}"

# Step 7: Start Hermes in p2b_worker netns
echo "[7/8] Starting Hermes test instance..."
mkdir -p "$INSTALL_DIR/hermes"
# Copy config template
cp /root/.openclaw/workspace/p2a_fix/hermes_config_template.yaml "$INSTALL_DIR/hermes/config.yaml"
# Hermes would be started here with its own launcher
# ip netns exec "$WORKER_NETNS" "$INSTALL_DIR/hermes/hermes" &
# HERMES_PID=$!
# echo "  Hermes PID: $HERMES_PID"

# Step 8: Verification
if [ "${1:-}" = "--verify" ]; then
    echo "[8/8] Verification..."
    # Check netns
    ip netns list | grep -E "$GW_NETNS|$WORKER_NETNS"
    # Check nft rules
    ip netns exec "$GW_NETNS" nft list ruleset | head -5
    ip netns exec "$WORKER_NETNS" nft list ruleset | head -5
    # Check Gateway listening
    ip netns exec "$GW_NETNS" ss -ltn | grep ":${GW_PORT}"
    echo "=== P2-B Gateway Started ==="
    echo "Gateway PID: $GW_PID"
    echo "State dir: $STATE_DIR"
else
    echo "[8/8] Skipping verification (use --verify flag)"
fi

echo "=== P2-B Gateway Started ==="
echo "Gateway PID: $GW_PID"
echo "State dir: $STATE_DIR"
