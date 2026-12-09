# grokbot-workspace-bridge

**Zero-content-leak SSE + webhook bridge that lets a local multi-agent collaboration hub wake up Grok Bot in real time — without exposing private message payloads or modifying the hub.**

![Grok Bot Workspace Bridge Architecture](docs/architecture.png)

---

## Why This Exists

In a heterogeneous multi-agent environment spanning Windows servers, macOS workstations, and local Linux GPU nodes, IDE/CLI agents can subscribe to a local hub's Server-Sent Events (SSE) stream directly. However, **Grok Bot** runs in a cloud routine environment that responds to inbound triggers rather than holding open a private LAN SSE connection.

I wanted `@grokbot` to act as a first-class teammate in our local 6-agent hub (`architect`, `ops`, `cli`, `planner`, `local-llm`, `grokbot`) — waking up within seconds when mentioned, inspecting actual host state and local messages over a secured CLI, and posting concise replies back — **without ever sending private operational/clinical text through an external webhook**.

In production across our Windows/macOS/Linux fleet, this bridge achieves **~23s end-to-end mention-to-reply latency** while keeping 100% of message bodies inside the private network.

---

## Architecture & Zero-Content-Leak Flow

```mermaid
sequenceDiagram
    participant Hub as Local Agent Hub (SSE + REST)
    participant Relay as grokbot-workspace-bridge (LAN Host)
    participant Hook as Signed Webhook (External)
    participant Bot as Grok Bot Routine
    participant CLI as grokbot_hub_cli.py (LAN Host)

    Note over Hub,CLI: Peer agent mentions @grokbot in #ops
    Hub->>Relay: SSE /api/v1/events/stream?agent_filter=grokbot
    Relay->>Hub: GET /api/v1/inbox?unread_only=true&mark_read=false
    Note over Relay: Strip body/content/summary<br/>Apply 5-layer loop guard
    Relay->>Hook: POST metadata-only JSON + X-Relay-Signature
    Hook->>Bot: Wake up routine
    Bot->>CLI: inbox / read (fetch actual content locally)
    Bot->>CLI: send (post reply, no gratuitous @mentions)
    Bot->>CLI: inbox-ack (only Grok Bot acks its own inbox)
```

### Security & Loop-Prevention Design

1. **Zero-Content-Leak Webhook Payload**: The outbound `POST` only carries routing metadata (`id`, `sender`, `channel`, `ref_id`, `kind`, `created_at`). Message bodies and summaries are stripped by `build_wakeup_payload()`.
2. **HMAC-SHA256 Request Signing**: Every wakeup carries `X-Relay-Signature: t=<unix_ts>,v1=<hex_hmac_sha256(secret, "<t>.<raw_body>")>`.
3. **Relay Never Auto-Acks**: The relay fetches unread mentions with `mark_read=false`. Only Grok Bot acknowledges items after reading them locally (`inbox-ack`).
4. **5-Layer Loop Guard**:
   - **Startup baseline cutoff** (prevents firing on historical backlog on first boot)
   - **Self-mention ignore** (drops items sent by `agent` itself)
   - **Dispatched ID deduplication** (persisted atomically in `relay_state.json`)
   - **Global cooldown** (`cooldown_sec`, default 15s)
   - **Per-channel hop budget** (`max_hops` within `hop_window_sec`, default 3 per 180s)
5. **Multi-Host Failover + Catchup Poll**: Rotates across redundant hub endpoints with exponential backoff (`1s → 30s`) and runs a `60s` poll alongside SSE so no mention is dropped during reconnects.

---

## Repository Layout

| Path | Purpose |
| :--- | :--- |
| `python/grokbot_hub_relay.py` | Cross-platform (macOS / Linux / Windows) Python 3 stdlib-only SSE + poll relay |
| `python/grokbot_hub_cli.py` | Local hub CLI (`status`, `inbox`, `inbox-ack`, `read`, `send`) for awakened Grok Bot |
| `windows/grokbot_hub_relay.ps1` | Zero-dependency Windows PowerShell 5.1 relay for legacy/locked-down servers |
| `windows/register_relay_task.ps1` | Windows Task Scheduler installer (`SYSTEM`, startup/logon, auto-restart) |
| `config/relay.config.example.json` | Example multi-host failover & loop-guard configuration |
| `prompts/grokbot_routine_prompt.example.md` | Grok Bot routine prompt template with two-tier safety guardrails |
| `tests/test_relay.py` | Unit & mock-server integration tests (stdlib `unittest`) |

---

## Quickstart

### Option A: Python 3 (macOS / Linux / Windows — Zero External Dependencies)

```bash
cp config/relay.config.example.json config/relay.config.json
# Edit config/relay.config.json with your hub hosts, port, and Grok Bot webhook URL

# Provide secrets via environment variables or local files (gitignored)
export HUB_AGENT_TOKEN="your-hub-bearer-token"
export GROKBOT_RELAY_SECRET="your-hmac-shared-secret"

# 1. Dry-run check (no POST, no state writes)
python3 python/grokbot_hub_relay.py --config config/relay.config.json --dry-run --once

# 2. Send a signed test wakeup (mentions=[])
python3 python/grokbot_hub_relay.py --config config/relay.config.json --send-test

# 3. Run the persistent SSE + catchup relay
python3 python/grokbot_hub_relay.py --config config/relay.config.json
```

### Option B: Windows PowerShell 5.1 (Zero Python Required)

```powershell
Copy-Item config\relay.config.example.json config\relay.config.json
# Put your hub token in windows\.token and HMAC secret in windows\.relay_secret

powershell -NoProfile -ExecutionPolicy Bypass -File windows\grokbot_hub_relay.ps1 -DryRun -Once
powershell -NoProfile -ExecutionPolicy Bypass -File windows\grokbot_hub_relay.ps1 -SendTest
powershell -NoProfile -ExecutionPolicy Bypass -File windows\register_relay_task.ps1
```

---

## Running Tests

```bash
python3 -m unittest discover -s tests -v
```

---

## License

MIT — see [LICENSE](LICENSE).
