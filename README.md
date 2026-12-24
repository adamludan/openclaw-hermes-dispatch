# openclaw-hermes-dispatch

Cost-efficient multi-agent orchestration for OpenClaw and Hermes, featuring intelligent model routing, secure task delegation, and usage-aware execution.

## Architecture

```
┌─────────────┐     ┌──────────────┐     ┌─────────────────┐
│  OpenClaw   │────▶│   Gateway    │────▶│  Provider(s)    │
│  (Agent)    │     │  (HTTP/REST)  │     │  Agnes/SenseNova│
└─────────────┘     └──────┬───────┘     └─────────────────┘
                           │
                    ┌──────▼───────┐
                    │   Runner     │
                    │ (Concurrency │
                    │  = 1, flock) │
                    └──────────────┘
```

## Directory Structure

### `gateway/`
Core gateway server and provider abstraction layer.

| File | Description |
|------|-------------|
| `gateway_server.py` | HTTP gateway server — handles requests, enforces payload admission, budget, depth limits |
| `provider_gateway.py` | Provider Gateway — capability issuance, budget ledger, depth tracking, upstream validation |
| `mock_provider.py` | Mock provider for local testing |
| `mock_record_provider.py` | Recording mock provider — captures forwarded payloads for verification |
| `hermes_config_template.yaml` | Hermes configuration template |

### `runner/`
Task runner and orchestration scripts.

| File | Description |
|------|-------------|
| `rc1f_runner.py` | RC1-F Runner — thread-safe task execution with flock + threading.Lock dual lock |
| `rc1e_batch.py` | RC1-E batch trial runner |
| `rc1e_fault_proxy.py` | Fault injection proxy for testing fallback behavior |
| `p2a_real_runner.py` | P2-A real runner for production trials |
| `p2a_real_supervisor.py` | P2-A real supervisor process |
| `p2a_real_transport.py` | P2-A real transport layer |
| `p2a_egress_ctl.py` | P2-A egress control |
| `p2a_phase2_gate.py` | P2-A phase 2 gate |
| `p2a_arm_launch.py` | P2-A arm launch |
| `p2a_arm_window.py` | P2-A arm window management |
| `p2a_remote_setup.py` | P2-A remote setup |
| `finalize_p2a_results.py` | P2-A result finalization |
| `monitor_p2a.py` | P2-A monitoring |

### `nft/`
Network firewall rules and rendering scripts.

| File | Description |
|------|-------------|
| `p2b_gw_rules.nft` | Gateway nftables rules |
| `p2b_worker_rules.nft` | Worker nftables rules |
| `render_p2b_nft.py` | nft rules renderer |

### `deploy/`
Deployment and operations scripts.

| File | Description |
|------|-------------|
| `p2b_gw_start.sh` | Gateway start script |
| `p2b_gw_stop.sh` | Gateway stop script |
| `p2b_tokyo_trial.sh` | Tokyo deployment trial |
| `preflight_auto_fallback.sh` | Auto-fallback preflight check |
| `run_n1_real_pilot.sh` | Real N=1 pilot execution |
| `shadow_monitor.py` | Shadow mode observation monitor |

### `hermes/`
Hermes integration code.

| File | Description |
|------|-------------|
| `hermes_sidecar_promote.py` | Hermes sidecar promotion |
| `hermes_sidecar_reflect.py` | Hermes sidecar reflection |
| `hermes_sidecar_worker.py` | Hermes sidecar worker |
| `hermes_cmd_adapter.py` | Hermes command adapter (v1) |
| `hermes_cmd_adapter_v2.py` | Hermes command adapter (v2) |

## Key Design Decisions

- **Concurrency = 1**: All requests serialized via flock + threading.Lock
- **Global Budget**: File-persisted, flock-protected, manifest mechanism, fail-closed on corruption
- **Payload Admission**: Strict field whitelist + complete payload SHA256 verification
- **Depth Control**: MAX_DEPTH=1, depth ledger bound to ltid
- **DNS Pinning**: Upstream IPs pinned at startup, order must match DNS resolution
- **Non-destructive rollback**: Stop RC instance, don't restart production Hermes
- **Isolation**: Independent RC state directory, no production state.db writes

## Configuration

Gateway environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `P2B_PORT` | 19090 | Gateway listen port |
| `P2B_LISTEN_HOST` | 127.0.0.1 | Gateway listen host |
| `P2B_STATE_DIR` | ./state | State directory |
| `P2B_CAP` | 5 | Local request cap |
| `P2B_MAX_DEPTH` | 1 | Max request depth |
| `P2B_PRIMARY_UPSTREAM` | — | Primary provider URL |
| `P2B_PRIMARY_PIN` | — | DNS-pinned IPs (comma-separated) |
| `P2B_CAPABILITY_SECRET` | — | Capability HMAC secret |
| `P2B_WINDOW_ID` | — | Window identifier |
| `P2B_GLOBAL_CAP` | 1 | Global budget cap |
| `P2B_GLOBAL_COST_CEILING` | 0.0002 | Global cost ceiling (USD) |
| `P2B_N1_INPUT_TOKENS` | 100 | N=1 input token limit |
| `P2B_N1_MAX_TOKENS` | 50 | N=1 max output tokens |

## Usage

### Start Gateway

```bash
P2B_PORT=19090 P2B_LISTEN_HOST=127.0.0.1 \
P2B_STATE_DIR=/tmp/gateway_state \
P2B_CAP=5 P2B_MAX_DEPTH=1 \
P2B_PRIMARY_UPSTREAM=https://apihub.agnes-ai.com \
P2B_PRIMARY_PIN=104.18.18.62,104.18.19.62 \
P2B_CAPABILITY_SECRET=your_secret \
P2B_WINDOW_ID=your_window \
P2B_GLOBAL_CAP=1 \
P2B_GLOBAL_COST_CEILING=0.0002 \
P2B_AGNES_API_KEY=sk-your-key \
python3 gateway/gateway_server.py
```

### Send Request

```bash
curl -X POST http://127.0.0.1:19090/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "X-P2B-Role: primary" \
  -H "X-P2B-Ltid: ltid_1" \
  -H "X-P2B-Tid: tid_1" \
  -H "X-P2B-Capability: <issued_capability>" \
  -H "X-P2B-Model: agnes-3.0-flash" \
  -H "X-P2B-Provider: agnes" \
  -H "X-P2B-Window-Id: your_window" \
  -d '{"model":"agnes-3.0-flash","messages":[{"role":"user","content":"Hello"}],"max_tokens":50,"stream":false,"n":1}'
```

## License

MIT
