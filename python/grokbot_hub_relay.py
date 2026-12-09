#!/usr/bin/env python3
"""
Cross-platform (macOS / Linux / Windows) Python 3 stdlib-only hub -> Grok Bot webhook relay.

Watches a local collaboration hub SSE stream (/api/v1/events/stream?agent_filter=<agent>)
plus periodic catchup polling. Dispatches zero-content HMAC-SHA256 signed wakeups for new
unread mentions and enforces a 5-layer loop guard. Never auto-acknowledges the inbox.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


ALLOWED_MENTION_FIELDS = ("id", "sender", "channel", "ref_id", "kind", "created_at")


def sign_payload(secret_bytes: bytes, timestamp: int, body_bytes: bytes) -> str:
    """Compute hex HMAC-SHA256 over '<timestamp>.<raw_body_bytes>'."""
    msg = f"{timestamp}.".encode("utf-8") + body_bytes
    return hmac.new(secret_bytes, msg, hashlib.sha256).hexdigest()


def build_wakeup_payload(agent: str, items: List[Dict[str, Any]], test: bool = False) -> Dict[str, Any]:
    """
    Build a strictly Zero-Content-Leak wakeup payload.
    Only routing metadata is included; message content/body/summary are always stripped.
    """
    mentions: List[Dict[str, Any]] = []
    for item in items:
        mentions.append(
            {
                "id": int(item["id"]),
                "sender": str(item.get("sender", "")),
                "channel": str(item.get("channel") or "general"),
                "ref_id": str(item.get("ref_id", "")),
                "kind": str(item.get("kind", "mention")),
                "created_at": str(item.get("created_at", "")),
            }
        )
    payload: Dict[str, Any] = {
        "source": "grokbot-workspace-bridge",
        "agent": agent,
        "mentions": mentions,
    }
    if test:
        payload["test"] = True
    return payload


@dataclass
class RelayState:
    dispatched_ids: List[int] = field(default_factory=list)
    last_dispatch_ts: float = 0.0
    hops: List[Dict[str, Any]] = field(default_factory=list)
    baseline_done: bool = False
    baseline_max_id: int = 0

    @classmethod
    def load(cls, path: Path) -> "RelayState":
        if not path.exists():
            return cls()
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
            return cls(
                dispatched_ids=[int(x) for x in raw.get("dispatched_ids", [])],
                last_dispatch_ts=float(raw.get("last_dispatch_ts", 0.0)),
                hops=[
                    {"ch": str(h.get("ch", "general")), "ts": float(h.get("ts", 0.0))}
                    for h in raw.get("hops", [])
                    if isinstance(h, dict)
                ],
                baseline_done=bool(raw.get("baseline_done", False)),
                baseline_max_id=int(raw.get("baseline_max_id", 0)),
            )
        except Exception:
            return cls()

    def save(self, path: Path, dry_run: bool = False) -> None:
        if dry_run:
            return
        self.dispatched_ids = self.dispatched_ids[-1000:]
        tmp = path.with_suffix(path.suffix + ".tmp")
        data = {
            "dispatched_ids": self.dispatched_ids,
            "last_dispatch_ts": self.last_dispatch_ts,
            "hops": self.hops,
            "baseline_done": self.baseline_done,
            "baseline_max_id": self.baseline_max_id,
        }
        tmp.write_text(json.dumps(data, indent=2), encoding="utf-8")
        os.replace(tmp, path)


def _parse_iso_dt(value: str) -> Optional[datetime]:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except ValueError:
        return None


def filter_actionable_items(
    items: List[Dict[str, Any]],
    state: RelayState,
    agent: str,
    now_ts: float,
    start_time: datetime,
    cooldown_sec: int = 15,
    max_hops: int = 3,
    hop_window_sec: int = 180,
    ignore_cooldown: bool = False,
) -> Tuple[List[Dict[str, Any]], bool, List[str]]:
    """
    Apply the 5-layer loop guard to unread inbox items:
      1) Baseline cutoff on first startup
      2) Ignore self-sent mentions
      3) Deduplicate dispatched IDs
      4) Global dispatch cooldown
      5) Per-channel hop budget (max_hops within hop_window_sec)
    Returns (allowed_items, has_deferred_pending, rate_limited_channels).
    """
    if not state.baseline_done:
        max_id = 0
        for item in items:
            created_dt = _parse_iso_dt(str(item.get("created_at", "")))
            item_id = int(item["id"])
            if created_dt is not None and created_dt <= start_time and item_id > max_id:
                max_id = item_id
        state.baseline_max_id = max_id
        state.baseline_done = True

    candidates: List[Dict[str, Any]] = []
    dispatched_set = set(state.dispatched_ids)
    for item in items:
        item_id = int(item["id"])
        if str(item.get("sender", "")) == agent:
            continue
        if item_id <= state.baseline_max_id:
            continue
        if item_id in dispatched_set:
            continue
        candidates.append(item)

    if not candidates:
        return [], False, []

    if not ignore_cooldown and (now_ts - state.last_dispatch_ts) < cooldown_sec:
        return [], True, []

    state.hops = [h for h in state.hops if (now_ts - float(h["ts"])) <= hop_window_sec]
    allowed: List[Dict[str, Any]] = []
    blocked_channels: List[str] = []
    for item in candidates:
        ch = str(item.get("channel") or "general")
        used = sum(1 for h in state.hops if h["ch"] == ch) + sum(
            1 for a in allowed if str(a.get("channel") or "general") == ch
        )
        if used < max_hops:
            allowed.append(item)
        else:
            if ch not in blocked_channels:
                blocked_channels.append(ch)

    return allowed, bool(blocked_channels), blocked_channels


class MultiHostHubClient:
    """HTTP client with round-robin multi-host failover."""

    def __init__(self, hosts: List[str], port: int, token: str, timeout: int = 15) -> None:
        self.hosts = list(hosts)
        self.port = int(port)
        self.token = token
        self.timeout = timeout
        self.active_idx = 0

    def get_json(self, api_path: str) -> Dict[str, Any]:
        last_err: Optional[Exception] = None
        for offset in range(len(self.hosts)):
            idx = (self.active_idx + offset) % len(self.hosts)
            url = f"http://{self.hosts[idx]}:{self.port}{api_path}"
            req = urllib.request.Request(
                url,
                headers={"Authorization": f"Bearer {self.token}", "Accept": "application/json"},
                method="GET",
            )
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    body = resp.read().decode("utf-8")
                    self.active_idx = idx
                    return json.loads(body)
            except Exception as exc:
                last_err = exc
        raise RuntimeError(f"hub unreachable across all hosts: {last_err}")

    def current_sse_url(self, agent: str) -> str:
        host = self.hosts[self.active_idx % len(self.hosts)]
        return f"http://{host}:{self.port}/api/v1/events/stream?agent_filter={urllib.parse.quote(agent)}"

    def rotate_host(self) -> None:
        self.active_idx = (self.active_idx + 1) % len(self.hosts)


def post_signed_webhook(
    webhook_url: str,
    secret_bytes: bytes,
    payload: Dict[str, Any],
    retry_waits: Tuple[int, ...] = (2, 5, 10),
    timeout: int = 20,
) -> Tuple[str, int]:
    """POST compact JSON payload with X-Relay-Signature header and bounded retries."""
    body_bytes = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    last_code = 0
    for attempt in range(len(retry_waits) + 1):
        ts = int(time.time())
        sig = sign_payload(secret_bytes, ts, body_bytes)
        req = urllib.request.Request(
            webhook_url,
            data=body_bytes,
            headers={
                "Content-Type": "application/json",
                "User-Agent": "grokbot-hub-relay/1.0",
                "X-Relay-Signature": f"t={ts},v1={sig}",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return "ok", int(resp.status)
        except urllib.error.HTTPError as exc:
            last_code = int(exc.code)
            if 400 <= last_code < 500:
                return "client_error", last_code
        except Exception:
            last_code = 0
        if attempt < len(retry_waits):
            time.sleep(retry_waits[attempt])
    return "retry", last_code


def sync_once(
    hub: MultiHostHubClient,
    state: RelayState,
    state_path: Path,
    cfg: Dict[str, Any],
    secret_bytes: Optional[bytes],
    start_time: datetime,
    reason: str,
    dry_run: bool = False,
    ignore_cooldown: bool = False,
) -> bool:
    """Sync unread inbox once and dispatch signed wakeup if actionable items exist."""
    inbox = hub.get_json("/api/v1/inbox?unread_only=true&mark_read=false&limit=200")
    items = inbox.get("items", []) or []
    now_ts = time.time()
    agent = str(cfg["agent"])

    prev_baseline = state.baseline_done
    allowed, pending, blocked = filter_actionable_items(
        items=items,
        state=state,
        agent=agent,
        now_ts=now_ts,
        start_time=start_time,
        cooldown_sec=int(cfg.get("cooldown_sec", 15)),
        max_hops=int(cfg.get("max_hops", 3)),
        hop_window_sec=int(cfg.get("hop_window_sec", 180)),
        ignore_cooldown=ignore_cooldown,
    )
    if not prev_baseline and state.baseline_done:
        print(f"[relay] BASELINE set up to id={state.baseline_max_id} (dry_run={dry_run})")
        state.save(state_path, dry_run=dry_run)

    if blocked:
        print(f"[relay] LOOP GUARD: rate-limited channel(s) {','.join(blocked)}")

    if not allowed:
        return pending

    payload = build_wakeup_payload(agent=agent, items=allowed)
    if dry_run:
        print(f"[relay] DRYRUN would POST ({len(allowed)} mention(s)): {json.dumps(payload)}")
        return pending

    assert secret_bytes is not None
    status, code = post_signed_webhook(str(cfg["webhook_url"]), secret_bytes, payload)
    if status in ("ok", "client_error"):
        ids_str = ",".join(str(x["id"]) for x in allowed)
        print(f"[relay] dispatched ids={ids_str} status={status} http={code} reason={reason}")
        for item in allowed:
            iid = int(item["id"])
            if iid not in state.dispatched_ids:
                state.dispatched_ids.append(iid)
            state.hops.append({"ch": str(item.get("channel") or "general"), "ts": now_ts})
        state.last_dispatch_ts = now_ts
        state.save(state_path, dry_run=False)
        return pending

    print(f"[relay] webhook delivery failed after retries (http={code}); will retry")
    return True


def _read_secret_file(path: Path, env_var: str) -> str:
    env_val = os.getenv(env_var, "").strip()
    if env_val:
        return env_val
    if path.exists():
        val = path.read_text(encoding="utf-8").strip()
        if val:
            return val
    raise FileNotFoundError(f"Secret not found in {env_var} or {path}")


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Local multi-agent hub -> Grok Bot signed webhook relay")
    parser.add_argument("--config", type=Path, default=Path("config/relay.config.json"))
    parser.add_argument("--token-file", type=Path, default=Path(".token"))
    parser.add_argument("--secret-file", type=Path, default=Path(".relay_secret"))
    parser.add_argument("--state-file", type=Path, default=Path("relay_state.json"))
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--send-test", action="store_true")
    args = parser.parse_args(argv)

    cfg = json.loads(args.config.read_text(encoding="utf-8"))
    agent = str(cfg.get("agent", "grokbot"))

    if args.send_test:
        secret = _read_secret_file(args.secret_file, "GROKBOT_RELAY_SECRET").encode("utf-8")
        payload = build_wakeup_payload(agent=agent, items=[], test=True)
        status, code = post_signed_webhook(str(cfg["webhook_url"]), secret, payload)
        print(f"[relay] TEST POST result: status={status} http={code}")
        return 0 if status == "ok" else 2

    token = _read_secret_file(args.token_file, "HUB_AGENT_TOKEN")
    secret_bytes = None if args.dry_run else _read_secret_file(args.secret_file, "GROKBOT_RELAY_SECRET").encode("utf-8")

    hub = MultiHostHubClient(hosts=list(cfg["hosts"]), port=int(cfg["port"]), token=token)
    state = RelayState.load(args.state_file)
    start_time = datetime.now(timezone.utc)

    st = hub.get_json("/api/v1/status")
    you = st.get("you", {})
    print(f"[relay] start hub auth=@{you.get('name', agent)} unread={you.get('unread_inbox_count', '?')} dry_run={args.dry_run}")

    pending = sync_once(
        hub, state, args.state_file, cfg, secret_bytes, start_time, "startup",
        dry_run=args.dry_run, ignore_cooldown=args.once,
    )
    if args.once:
        return 0

    catchup_sec = int(cfg.get("catchup_sec", 60))
    debounce_sec = int(cfg.get("debounce_ms", 2500)) / 1000.0
    cooldown_sec = int(cfg.get("cooldown_sec", 15))
    last_sync = time.monotonic()
    backoff = 1

    while True:
        sse_url = hub.current_sse_url(agent)
        req = urllib.request.Request(
            sse_url,
            headers={"Authorization": f"Bearer {token}", "Accept": "text/event-stream"},
            method="GET",
        )
        try:
            with urllib.request.urlopen(req, timeout=50) as resp:
                backoff = 1
                ev_name = "message"
                has_data = False
                for raw_line in resp:
                    line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
                    if line == "":
                        if has_data:
                            if ev_name not in ("heartbeat", "ping"):
                                time.sleep(debounce_sec)
                                pending = sync_once(
                                    hub, state, args.state_file, cfg, secret_bytes, start_time, f"sse-{ev_name}",
                                    dry_run=args.dry_run,
                                )
                                last_sync = time.monotonic()
                            has_data = False
                        ev_name = "message"
                    elif line.startswith("event:"):
                        ev_name = line[6:].strip()
                    elif line.startswith("data:"):
                        has_data = True

                    elapsed = time.monotonic() - last_sync
                    if elapsed >= catchup_sec or (pending and elapsed >= max(cooldown_sec, 20)):
                        pending = sync_once(
                            hub, state, args.state_file, cfg, secret_bytes, start_time, "poll",
                            dry_run=args.dry_run,
                        )
                        last_sync = time.monotonic()
        except KeyboardInterrupt:
            print("[relay] stopped by user")
            return 0
        except Exception as exc:
            print(f"[relay] SSE disconnected ({exc}); fallback poll, retry in {backoff}s")
            try:
                pending = sync_once(
                    hub, state, args.state_file, cfg, secret_bytes, start_time, "fallback-poll",
                    dry_run=args.dry_run,
                )
            except Exception as sync_exc:
                print(f"[relay] fallback poll failed: {sync_exc}")
            last_sync = time.monotonic()
            hub.rotate_host()
            time.sleep(backoff)
            backoff = min(backoff * 2, 30)


if __name__ == "__main__":
    sys.exit(main())
