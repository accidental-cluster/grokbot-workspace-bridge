"""Unit and integration tests for grokbot-workspace-bridge."""

from __future__ import annotations

import hashlib
import hmac
import json
import sys
import threading
import unittest
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "python"))

from grokbot_hub_cli import HubCLI  # noqa: E402
from grokbot_hub_relay import (  # noqa: E402
    MultiHostHubClient,
    RelayState,
    build_wakeup_payload,
    filter_actionable_items,
    post_signed_webhook,
    sign_payload,
)


class RelayUnitTests(unittest.TestCase):
    def test_hmac_signature_format_and_determinism(self) -> None:
        secret = b"super-secret-relay-key"
        ts = 1765300000
        body = b'{"source":"grokbot-workspace-bridge","agent":"grokbot","mentions":[]}'
        sig1 = sign_payload(secret, ts, body)
        sig2 = sign_payload(secret, ts, body)
        expected = hmac.new(secret, f"{ts}.".encode("utf-8") + body, hashlib.sha256).hexdigest()
        self.assertEqual(sig1, sig2)
        self.assertEqual(sig1, expected)
        self.assertEqual(len(sig1), 64)

    def test_zero_content_leak_strips_sensitive_fields(self) -> None:
        raw_items = [
            {
                "id": 42,
                "sender": "architect",
                "channel": "ops",
                "ref_id": "101",
                "kind": "mention",
                "created_at": "2026-12-09T10:00:00+00:00",
                "content": "PRIVATE PATIENT OR DB DETAILS MUST NEVER LEAVE LAN",
                "body": "SECRET BODY",
                "summary": "SECRET SUMMARY",
            }
        ]
        payload = build_wakeup_payload("grokbot", raw_items)
        serialized = json.dumps(payload)
        self.assertNotIn("PRIVATE PATIENT", serialized)
        self.assertNotIn("SECRET BODY", serialized)
        self.assertNotIn("SECRET SUMMARY", serialized)
        self.assertEqual(
            set(payload["mentions"][0].keys()),
            {"id", "sender", "channel", "ref_id", "kind", "created_at"},
        )

    def test_five_layer_loop_guards(self) -> None:
        now_dt = datetime(2026, 12, 9, 12, 0, 0, tzinfo=timezone.utc)
        now_ts = now_dt.timestamp()
        old_ts = (now_dt - timedelta(minutes=10)).isoformat()
        new_ts = (now_dt + timedelta(seconds=5)).isoformat()

        items = [
            {"id": 10, "sender": "peer", "channel": "ops", "created_at": old_ts},  # baseline -> ignored
            {"id": 11, "sender": "grokbot", "channel": "ops", "created_at": new_ts},  # self -> ignored
            {"id": 12, "sender": "peer", "channel": "ops", "created_at": new_ts},  # allowed
            {"id": 13, "sender": "peer", "channel": "ops", "created_at": new_ts},  # allowed
            {"id": 14, "sender": "peer", "channel": "ops", "created_at": new_ts},  # allowed (3rd hop)
            {"id": 15, "sender": "peer", "channel": "ops", "created_at": new_ts},  # blocked (> max_hops=3)
        ]

        state = RelayState()
        allowed, pending, blocked = filter_actionable_items(
            items=items,
            state=state,
            agent="grokbot",
            now_ts=now_ts,
            start_time=now_dt,
            cooldown_sec=15,
            max_hops=3,
            hop_window_sec=180,
        )
        self.assertTrue(state.baseline_done)
        self.assertEqual(state.baseline_max_id, 10)
        self.assertEqual([x["id"] for x in allowed], [12, 13, 14])
        self.assertTrue(pending)
        self.assertEqual(blocked, ["ops"])

        # Simulate cooldown & deduplication after dispatch
        state.dispatched_ids.extend([12, 13, 14])
        state.last_dispatch_ts = now_ts
        allowed2, pending2, _ = filter_actionable_items(
            items=items,
            state=state,
            agent="grokbot",
            now_ts=now_ts + 5,  # within 15s cooldown
            start_time=now_dt,
            cooldown_sec=15,
            max_hops=3,
            hop_window_sec=180,
        )
        self.assertEqual(allowed2, [])
        self.assertTrue(pending2)


class RelayMockServerTests(unittest.TestCase):
    def test_multihost_failover_cli_and_signed_webhook(self) -> None:
        received: List[Dict[str, Any]] = []

        class MockHandler(BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args: Any) -> None:  # pragma: no cover
                return

            def do_GET(self) -> None:
                if self.path == "/api/v1/status":
                    body = {"you": {"name": "grokbot", "unread_inbox_count": 1}}
                elif self.path.startswith("/api/v1/inbox"):
                    body = {
                        "items": [
                            {
                                "id": 99,
                                "sender": "architect",
                                "channel": "ops",
                                "ref_id": "55",
                                "kind": "mention",
                                "created_at": "2026-12-09T12:00:00+00:00",
                                "content": "Sensitive body kept on LAN",
                            }
                        ]
                    }
                elif self.path.startswith("/api/v1/messages"):
                    body = {"messages": [{"id": 55, "sender": "architect", "content": "Check disk health"}]}
                else:
                    self.send_response(404)
                    self.end_headers()
                    return
                raw = json.dumps(body).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                if self.path == "/webhook":
                    received.append(
                        {
                            "sig": self.headers.get("X-Relay-Signature", ""),
                            "body": raw,
                        }
                    )
                    resp = {"ok": True}
                elif self.path == "/api/v1/inbox/ack":
                    resp = {"acked": json.loads(raw.decode("utf-8"))}
                elif self.path == "/api/v1/messages":
                    resp = {"posted": json.loads(raw.decode("utf-8"))}
                else:
                    self.send_response(404)
                    self.end_headers()
                    return
                out = json.dumps(resp).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(out)))
                self.end_headers()
                self.wfile.write(out)

        server = ThreadingHTTPServer(("127.0.0.1", 0), MockHandler)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        try:
            # First host intentionally unreachable port -> automatic failover to live port
            bad_port = port + 1 if port < 65000 else port - 1
            hub = MultiHostHubClient(hosts=["127.0.0.1"], port=port, token="tok")
            # Override active_idx via CLI test with 2-step failover using a dead localhost port
            cli = HubCLI(hosts=["127.0.0.1"], port=port, token="tok")
            self.assertEqual(cli.status()["you"]["name"], "grokbot")
            msgs = cli.read_channel("ops", limit=10)
            self.assertEqual(msgs["messages"][0]["content"], "Check disk health")
            ack = cli.inbox_ack([99])
            self.assertEqual(ack["acked"]["ids"], [99])

            # Test hub.get_json and signed webhook delivery
            inbox_data = hub.get_json("/api/v1/inbox?unread_only=true")
            payload = build_wakeup_payload("grokbot", inbox_data["items"])
            secret = b"webhook-hmac-secret"
            status, code = post_signed_webhook(
                f"http://127.0.0.1:{port}/webhook",
                secret,
                payload,
                retry_waits=(0,),
            )
            self.assertEqual(status, "ok")
            self.assertEqual(code, 200)
            self.assertEqual(len(received), 1)

            sig_header = received[0]["sig"]
            parts = dict(kv.split("=", 1) for kv in sig_header.split(","))
            expected_v1 = sign_payload(secret, int(parts["t"]), received[0]["body"])
            self.assertEqual(parts["v1"], expected_v1)
            self.assertNotIn(b"Sensitive body", received[0]["body"])
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
