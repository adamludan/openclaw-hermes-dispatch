#!/usr/bin/env bash
# RC1-F Real N=1 Pilot — Tokyo Independent RC
# One fixed Agnes request, Global cap=1, no retry/fallback

set -e

KEY="/root/.openclaw/workspace/downloads/1a298772-46c2-8ca3-8000-0000589cbaad_telecom.pem"
TS_IP="100.104.188.93"
RC_DIR="/opt/rc1f_gateway"
STATE_DIR="$RC_DIR/state_n1"
PYTHON="/root/.hermes/tools/python-3.14.9+20261021-linux-x64/bin/python3"

AGNES_API="https://apihub.agnes-ai.com"
AGNES_KEY="sk-Qa85mR01yOzShu5G3r05UDMSPqwKvKDvWO6NQI3ZZNxEWbCW"
AGNES_PIN="104.18.18.62,104.18.19.62,2606:4700::6812:123e,2606:4700::133e"
SECRET="rc1f_n1_pilot"
GW_PORT=19090

echo "=== Step 0: Stop systemd RC service ==="
ssh -i "$KEY" root@$TS_IP "systemctl stop rc1f-gateway.service 2>/dev/null; systemctl reset-failed rc1f-gateway.service 2>/dev/null; echo stopped"

echo ""
echo "=== Step 1: Clean state dir ==="
ssh -i "$KEY" root@$TS_IP "rm -rf $STATE_DIR; mkdir -p $STATE_DIR; echo cleaned"

echo ""
echo "=== Step 2: Start Gateway with N=1 config (real Agnes) ==="
ssh -i "$KEY" root@$TS_IP "
export P2B_PORT=$GW_PORT
export P2B_LISTEN_HOST=127.0.0.1
export P2B_STATE_DIR=$STATE_DIR
export P2B_CAP=5
export P2B_MAX_DEPTH=1
export P2B_PRIMARY_UPSTREAM=$AGNES_API
export P2B_PRIMARY_PIN=$AGNES_PIN
export P2B_CAPABILITY_SECRET=$SECRET
export P2B_WINDOW_ID=n1_pilot_window
export P2B_GLOBAL_CAP=1
export P2B_GLOBAL_COST_CEILING=0.0002
export P2B_GLOBAL_EST_COST_PER_CALL=0.001
export P2B_N1_INPUT_TOKENS=100
export P2B_N1_MAX_TOKENS=50
export P2B_AGNES_API_KEY=$AGNES_KEY
export P2B_SENSENOVA_API_KEY=''
nohup $PYTHON -I $RC_DIR/gateway_server.py > /tmp/n1_pilot_gw.log 2>&1 &
echo \$!
sleep 3
# Verify listening
ss -ltnp | grep $GW_PORT && echo 'GATEWAY_LISTENING' || echo 'GATEWAY_NOT_LISTENING'
"

echo ""
echo "=== Step 3: Issue Capability + Send Fixed Payload ==="
ssh -i "$KEY" root@$TS_IP "
export P2B_STATE_DIR=$STATE_DIR
export P2B_PRIMARY_UPSTREAM=$AGNES_API
export P2B_CAPABILITY_SECRET=$SECRET
export P2B_CAP=5
export P2B_MAX_DEPTH=1
export P2B_AGNES_API_KEY=$AGNES_KEY

$PYTHON -I -c \"
import sys, json, time, http.client, hashlib
sys.path.insert(0, '$RC_DIR')
from provider_gateway import ProviderGateway

STATE_DIR = '$STATE_DIR'
SECRET = '$SECRET'
UPSTREAM = '$AGNES_API'
GW_PORT = $GW_PORT

# Initialize gateway for capability issuance
gw = ProviderGateway(STATE_DIR, cap=5, max_depth=1,
    primary_upstream=UPSTREAM, capability_secret=SECRET)
gw.authorize_window('n1_pilot_window')
cap = gw.issue_capability('primary', 'ltid_n1', 'tid_n1', 'n1_pilot_window', 'agnes', 'agnes-3.0-flash')
print('CAPABILITY:', cap[:30] + '...')

# Fixed N=1 payload
payload = json.dumps({
    'model': 'agnes-3.0-flash',
    'messages': [{'role': 'user', 'content': 'Hello'}],
    'max_tokens': 50,
    'stream': False,
    'n': 1,
})
payload_sha = hashlib.sha256(payload.encode()).hexdigest()
print('PAYLOAD_SHA256:', payload_sha[:16] + '...')

# Send request
conn = http.client.HTTPConnection('127.0.0.1', GW_PORT, timeout=30)
headers = {
    'Content-Type': 'application/json',
    'X-P2B-Role': 'primary',
    'X-P2B-Ltid': 'ltid_n1',
    'X-P2B-Tid': 'tid_n1',
    'X-P2B-Capability': cap,
    'X-P2B-Model': 'agnes-3.0-flash',
    'X-P2B-Provider': 'agnes',
    'X-P2B-Window-Id': 'n1_pilot_window',
}
conn.request('POST', '/v1/chat/completions', body=payload, headers=headers)
resp = conn.getresponse()
body = resp.read().decode()
conn.close()
print('STATUS:', resp.status)
try:
    b = json.loads(body)
    print('RESPONSE:', json.dumps(b)[:500])
    if 'usage' in b:
        print('USAGE:', b['usage'])
except:
    print('RAW_BODY:', body[:500])
\" 2>&1
"

echo ""
echo "=== Step 4: Collect Evidence ==="
echo "--- Global Budget Ledger ---"
ssh -i "$KEY" root@$TS_IP "cat $STATE_DIR/gateway_global_budget.json 2>/dev/null || echo 'no budget file'"
echo ""
echo "--- Gateway Log (last 20 lines) ---"
ssh -i "$KEY" root@$TS_IP "tail -20 /tmp/n1_pilot_gw.log 2>/dev/null || echo 'no log'"
echo ""
echo "--- Depth Ledger ---"
ssh -i "$KEY" root@$TS_IP "cat $STATE_DIR/gateway_depth.json 2>/dev/null || echo 'no depth file'"
echo ""
echo "--- Capability Token (issued) ---"
ssh -i "$KEY" root@$TS_IP "cat $STATE_DIR/capabilities.json 2>/dev/null | python3 -c 'import sys,json; d=json.load(sys.stdin); print(json.dumps(d,indent=2)[:500])' 2>/dev/null || echo 'no cap file'"

echo ""
echo "=== Step 5: Stop Gateway ==="
ssh -i "$KEY" root@$TS_IP "pkill -f 'gateway_server.py' 2>/dev/null; sleep 1; ss -ltnp | grep $GW_PORT && echo 'STILL_LISTENING' || echo 'STOPPED'"

echo ""
echo "=== Step 6: Production Hermes Still Active ==="
ssh -i "$KEY" root@$TS_IP "systemctl is-active hermes-gateway.service; systemctl is-active hermes-worker.service"

echo ""
echo "=== Step 7: Environment Restore ==="
ssh -i "$KEY" root@$TS_IP "ls $STATE_DIR/ 2>/dev/null && echo 'STATE_DIR_EXISTS' || echo 'STATE_DIR_CLEAN'; rm -rf $STATE_DIR; echo 'STATE_REMOVED'"
ssh -i "$KEY" root@$TS_IP "ss -ltnp | grep $GW_PORT && echo 'PORT_STILL_USED' || echo 'PORT_FREE'"
