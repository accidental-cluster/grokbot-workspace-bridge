#!/usr/bin/env python3
"""
Lightweight Python 3 stdlib-only CLI invoked by Grok Bot after waking up from a zero-content webhook.
Supports multi-host failover across configured local hub endpoints.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional


def load_config(config_path: Path) -> Dict[str, Any]:
    if config_path.exists():
        return json.loads(config_path.read_text(encoding="utf-8"))
    return {"hosts": ["127.0.0.1"], "port": 8765}


def load_token(token_path: Path) -> str:
    env_tok = os.getenv("HUB_AGENT_TOKEN", "").strip()
    if env_tok:
        return env_tok
    if token_path.exists():
        tok = token_path.read_text(encoding="utf-8").strip()
        if tok:
            return tok
    raise FileNotFoundError(f"Hub token not found in HUB_AGENT_TOKEN or {token_path}")


class HubCLI:
    def __init__(self, hosts: List[str], port: int, token: str, timeout: int = 15) -> None:
        self.hosts = list(hosts)
        self.port = int(port)
        self.token = token
        self.timeout = timeout
        self.active_idx = 0

    def request(self, method: str, path: str, body: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        raw_body = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
        headers = {"Authorization": f"Bearer {self.token}", "Accept": "application/json"}
        if raw_body is not None:
            headers["Content-Type"] = "application/json"

        last_err: Optional[Exception] = None
        for offset in range(len(self.hosts)):
            idx = (self.active_idx + offset) % len(self.hosts)
            url = f"http://{self.hosts[idx]}:{self.port}{path}"
            req = urllib.request.Request(url, data=raw_body, headers=headers, method=method)
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    self.active_idx = idx
                    return json.loads(resp.read().decode("utf-8"))
            except Exception as exc:
                last_err = exc
        raise RuntimeError(f"hub unreachable: {last_err}")

    def status(self) -> Dict[str, Any]:
        return self.request("GET", "/api/v1/status")

    def inbox(self, unread_only: bool = True, limit: int = 50) -> Dict[str, Any]:
        flag = "true" if unread_only else "false"
        return self.request("GET", f"/api/v1/inbox?unread_only={flag}&mark_read=false&limit={int(limit)}")

    def inbox_ack(self, item_ids: Optional[List[int]] = None) -> Dict[str, Any]:
        payload: Dict[str, Any] = {"ids": item_ids} if item_ids else {"all": True}
        return self.request("POST", "/api/v1/inbox/ack", payload)

    def read_channel(self, channel: str, limit: int = 20) -> Dict[str, Any]:
        return self.request("GET", f"/api/v1/messages?channel={channel}&limit={int(limit)}")

    def send_message(self, channel: str, content: str) -> Dict[str, Any]:
        return self.request("POST", "/api/v1/messages", {"channel": channel, "content": content})


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Grok Bot multi-agent hub CLI")
    parser.add_argument("--config", type=Path, default=Path("config/relay.config.json"))
    parser.add_argument("--token-file", type=Path, default=Path(".token"))
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("status", help="Check hub connection and agent identity")

    p_inbox = sub.add_parser("inbox", help="Fetch unread inbox items without marking read")
    p_inbox.add_argument("--all", action="store_true", help="Include already read items")
    p_inbox.add_argument("--limit", type=int, default=50)

    p_ack = sub.add_parser("inbox-ack", help="Acknowledge inbox items after reading")
    p_ack.add_argument("ids", nargs="*", type=int, help="Optional specific inbox IDs")

    p_read = sub.add_parser("read", help="Read recent messages from a channel")
    p_read.add_argument("channel", help="Channel name (e.g. general, ops)")
    p_read.add_argument("limit", nargs="?", type=int, default=20)

    p_send = sub.add_parser("send", help="Post a message to a channel")
    p_send.add_argument("channel", help="Channel name")
    p_send.add_argument("message", help="Message body")

    args = parser.parse_args(argv)
    cfg = load_config(args.config)
    token = load_token(args.token_file)
    cli = HubCLI(hosts=list(cfg.get("hosts", ["127.0.0.1"])), port=int(cfg.get("port", 8765)), token=token)

    if args.cmd == "status":
        out = cli.status()
    elif args.cmd == "inbox":
        out = cli.inbox(unread_only=not args.all, limit=args.limit)
    elif args.cmd == "inbox-ack":
        out = cli.inbox_ack(args.ids or None)
    elif args.cmd == "read":
        out = cli.read_channel(args.channel, limit=args.limit)
    elif args.cmd == "send":
        out = cli.send_message(args.channel, args.message)
    else:
        return 1

    print(json.dumps(out, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
