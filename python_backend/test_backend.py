"""Comprehensive unit & HTTP integration tests for Python Primary Backend."""

from __future__ import annotations

import hashlib
import http.client
import json
import os
import sys
import tempfile
import threading
import time
import unittest
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from auth import DEFAULT_ADMIN_EMAIL, DEFAULT_ADMIN_PASSWORD, hash_password, verify_password  # noqa: E402
from server import TerminalBackendContext, _DaemonThreadingHTTPServer, make_handler  # noqa: E402


SAMPLE_SIGNAL = {
    "id": "SIG-TEST-XAU-1",
    "symbol": "XAUUSD",
    "entryTimeframe": "15m",
    "htfTimeframe": "4H",
    "direction": "BUY",
    "state": "CONFIRMED",
    "source": "strategy_basket",
    "strategyName": "Institutional Liquidity Sweep",
    "confidence": 86,
    "score": 86,
    "scoreLabel": "Strong",
    "confidenceLabel": "Strong",
    "entryPrice": 2650.0,
    "entryZone": {"min": 2649.0, "max": 2651.0},
    "stopLoss": 2640.0,
    "invalidationLevel": 2642.0,
    "takeProfits": [
        {"label": "TP1", "price": 2665.0, "riskReward": 1.5, "hit": False},
        {"label": "TP2", "price": 2675.0, "riskReward": 2.5, "hit": False},
        {"label": "TP3", "price": 2690.0, "riskReward": 4.0, "hit": False},
    ],
    "riskReward": 1.5,
    "primaryRR": 1.5,
    "reasons": ["London sweep + displacement"],
    "htfAlignment": "Aligned Bullish",
    "createdAt": 1732600000000,
    "updatedAt": 1732600000000,
}


def _make_stub_quant_handler(broadcasts: list[dict], signal_ref: dict):
    class StubQuantHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args) -> None:
            return

        def _reply(self, status: int, data: dict) -> None:
            raw = json.dumps(data).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            if self.path == "/internal/quant/health-meta":
                self._reply(200, {"providers": [{"symbol": "XAUUSD", "connected": True}], "workerPool": {"maxWorkers": 4}})
                return
            if self.path == "/internal/quant/overview-market":
                self._reply(
                    200,
                    {
                        "instruments": ["XAUUSD", "XAGUSD", "BTCUSDT", "ETHUSDT"],
                        "quotes": [{"symbol": "XAUUSD", "price": 2650.5, "bid": 2650.3, "ask": 2650.7}],
                        "providers": [],
                        "settings": {},
                        "events": [],
                        "signals": [signal_ref["signal"]],
                        "signalDiagnostics": [],
                        "signalPerformance": {},
                        "signalSettings": {},
                        "signalNotifications": [],
                        "liveStrategyBasket": None,
                    },
                )
                return
            if self.path.startswith("/internal/quant/quote/"):
                self._reply(200, {"price": 2650.5, "bid": 2650.3, "ask": 2650.7})
                return
            if self.path == f"/internal/quant/signals/{SAMPLE_SIGNAL['id']}/execution-context":
                self._reply(
                    200,
                    {
                        "signal": signal_ref["signal"],
                        "currentPrice": 2650.5,
                        "rejectionReason": None,
                        "mt5RejectionReason": None,
                        "integrityBlockedReason": None,
                    },
                )
                return
            self._reply(404, {"error": "not found"})

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8")) if length > 0 else {}
            if self.path == "/internal/quant/broadcast":
                broadcasts.append(body)
                self._reply(200, {"ok": True})
                return
            self._reply(200, {"ok": True})

        def do_PUT(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            if length > 0:
                self.rfile.read(length)
            self._reply(200, {"ok": True})

    return StubQuantHandler


class PythonPrimaryBackendTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmpdir.name, "test_analytics.sqlite")
        self.broadcasts: list[dict] = []
        self.signal_ref = {"signal": dict(SAMPLE_SIGNAL)}

        self.quant_server = ThreadingHTTPServer(
            ("127.0.0.1", 0), _make_stub_quant_handler(self.broadcasts, self.signal_ref)
        )
        self.quant_port = self.quant_server.server_address[1]
        self.quant_thread = threading.Thread(target=self.quant_server.serve_forever, daemon=True)
        self.quant_thread.start()

        self.ctx = TerminalBackendContext(
            sqlite_path=self.db_path,
            max_workers=2,
            quant_url=f"http://127.0.0.1:{self.quant_port}/internal/quant",
        )
        self.api_server = _DaemonThreadingHTTPServer(("127.0.0.1", 0), make_handler(self.ctx))
        self.api_port = self.api_server.server_address[1]
        self.api_thread = threading.Thread(target=self.api_server.serve_forever, daemon=True)
        self.api_thread.start()

    def tearDown(self) -> None:
        self.api_server.shutdown()
        self.api_server.server_close()
        self.ctx.close()
        self.quant_server.shutdown()
        self.quant_server.server_close()
        self.tmpdir.cleanup()

    def _req(
        self,
        method: str,
        path: str,
        body: dict | None = None,
        token: str | None = None,
    ) -> tuple[int, dict, dict[str, str]]:
        conn = http.client.HTTPConnection("127.0.0.1", self.api_port, timeout=10)
        headers: dict[str, str] = {}
        raw: bytes | None = None
        if body is not None:
            raw = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if token:
            headers["Authorization"] = f"Bearer {token}"
        conn.request(method, path, body=raw, headers=headers)
        resp = conn.getresponse()
        resp_bytes = resp.read()
        resp_headers = {k.lower(): v for k, v in resp.getheaders()}
        conn.close()
        parsed = json.loads(resp_bytes.decode("utf-8")) if resp_bytes else {}
        return resp.status, parsed, resp_headers

    def test_scrypt_parity_with_node_format(self) -> None:
        salt = "a1b2c3d4e5f60718293a4b5c6d7e8f90"
        pw = "Secret!Pass#99"
        stored = hash_password(pw, salt_hex=salt)
        expected = hashlib.scrypt(
            pw.encode("utf-8"), salt=salt.encode("utf-8"), n=16384, r=8, p=1, dklen=64
        ).hex()
        self.assertEqual(stored, f"{salt}:{expected}")
        self.assertTrue(verify_password(pw, stored))
        self.assertFalse(verify_password("wrong", stored))

    def test_auth_lifecycle_alerts_paper_trade_and_mt5_demo_bridge(self) -> None:
        # 1. Health endpoint
        st, health, _ = self._req("GET", "/api/health")
        self.assertEqual(st, 200)
        self.assertEqual(health["engine"], "python-primary")
        self.assertEqual(health["backend"], "python")

        # 2. Protected route rejects unauthenticated access
        st, _, _ = self._req("GET", "/api/overview")
        self.assertEqual(st, 401)

        # 3. Invalid login rejected
        st, _, _ = self._req(
            "POST",
            "/api/auth/login",
            {"email": DEFAULT_ADMIN_EMAIL, "password": "wrong-password"},
        )
        self.assertEqual(st, 401)

        # 4. Valid login sets HttpOnly session cookie + token
        st, login_data, hdrs = self._req(
            "POST",
            "/api/auth/login",
            {"email": DEFAULT_ADMIN_EMAIL, "password": DEFAULT_ADMIN_PASSWORD},
        )
        self.assertEqual(st, 200)
        self.assertTrue(login_data.get("ok"))
        token = login_data["token"]
        self.assertIn("gbt_session=", hdrs.get("set-cookie", ""))

        # 5. Session check + Overview
        st, sess, _ = self._req("GET", "/api/auth/session", token=token)
        self.assertEqual(st, 200)
        self.assertTrue(sess["authenticated"])

        st, ov, _ = self._req("GET", "/api/overview", token=token)
        self.assertEqual(st, 200)
        self.assertEqual(ov["instruments"], ["XAUUSD", "XAGUSD", "BTCUSDT", "ETHUSDT"])
        self.assertEqual(ov["riskSnapshot"]["currentEquity"], 10000.0)

        # 6. Alerts test, toggle, reset, clear
        st, alert_res, _ = self._req("POST", "/api/alerts/test", {"symbol": "XAUUSD", "timeframe": "15m"}, token=token)
        self.assertEqual(st, 200)
        self.assertTrue(alert_res["alert"]["id"].startswith("alert:test:"))

        st, _en, _ = self._req("PUT", "/api/alerts/enabled", {"enabled": False}, token=token)
        self.assertEqual(st, 200)
        self.assertFalse(_en["enabled"])

        st, _rst, _ = self._req("POST", "/api/alerts/rules/reset", {}, token=token)
        self.assertEqual(st, 200)
        self.assertGreaterEqual(len(_rst["rules"]), 1)

        st, _clr, _ = self._req("DELETE", "/api/alerts/history", token=token)
        self.assertEqual(st, 200)
        self.assertEqual(_clr["history"], [])

        # 7. Kill switch blocks execution, then disengage allows paper execution
        st, ks, _ = self._req("POST", "/api/risk/kill-switch", {"engage": True, "reason": "Drill"}, token=token)
        self.assertEqual(st, 200)
        self.assertTrue(ks["riskSnapshot"]["settings"]["killSwitchEngaged"])
        self.assertTrue(ks["riskSnapshot"]["tradingLocked"])

        st, rej, _ = self._req("POST", f"/api/paper/execute/{SAMPLE_SIGNAL['id']}", {}, token=token)
        self.assertEqual(st, 400)
        self.assertIn("kill switch", rej["error"].lower())

        st, ks_off, _ = self._req("POST", "/api/risk/kill-switch", {"engage": False}, token=token)
        self.assertEqual(st, 200)
        self.assertFalse(ks_off["riskSnapshot"]["settings"]["killSwitchEngaged"])
        self.assertFalse(ks_off["riskSnapshot"]["tradingLocked"])

        # Execute paper trade -> simulate tick through TP1 and TP3 -> verify WIN in journal
        st, exec_res, _ = self._req("POST", f"/api/paper/execute/{SAMPLE_SIGNAL['id']}", {}, token=token)
        self.assertEqual(st, 200)
        self.assertEqual(exec_res["position"]["status"], "OPEN")
        self.assertEqual(exec_res["journalEntry"]["outcome"], "OPEN")

        # Hit TP1 (2665.0) -> partial + move SL to breakeven
        p1 = self.ctx.paper.process_price_update("XAUUSD", {"price": 2666.0, "bid": 2665.8, "ask": 2666.2})
        self.assertEqual(len(p1["updatedPositions"]), 1)
        self.assertEqual(p1["updatedPositions"][0]["status"], "PARTIAL")

        # Hit TP3 (2690.0) -> closed WIN
        p2 = self.ctx.paper.process_price_update("XAUUSD", {"price": 2691.0, "bid": 2690.8, "ask": 2691.2})
        self.assertEqual(len(p2["closedPositions"]), 1)
        self.assertEqual(p2["closedPositions"][0]["status"], "CLOSED")
        self.assertGreater(p2["closedPositions"][0]["realizedPnlUsd"], 0)

        st, j_res, _ = self._req("GET", "/api/journal", token=token)
        self.assertEqual(st, 200)
        self.assertEqual(j_res["entries"][0]["outcome"], "WIN")

        # 8. MT5 Demo Bridge: Enable MT5, enforce Demo-only lock, ingest heartbeat + tick, queue & ack trade
        st, _ms, _ = self._req(
            "PUT",
            "/api/mt5/execution/settings",
            {"enabled": True, "demoAccountOnly": True},
            token=token,
        )
        self.assertEqual(st, 200)

        # Ingest REAL account -> signal execution must be rejected
        st, ing_real, _ = self._req(
            "POST",
            "/api/mt5/bridge/ingest",
            {
                "type": "heartbeat",
                "login": 999111,
                "company": "LiveBroker",
                "tradeMode": "REAL",
                "balance": 50000,
                "equity": 50000,
            },
        )
        self.assertEqual(st, 200)
        st, real_rej, _ = self._req("POST", f"/api/mt5/execution/execute/{SAMPLE_SIGNAL['id']}", {}, token=token)
        self.assertEqual(st, 400)
        self.assertIn("DEMO", real_rej["error"].upper())

        # Ingest DEMO account + tick -> signal execution queues command
        self._req(
            "POST",
            "/api/mt5/bridge/ingest",
            {
                "type": "tick",
                "login": 123456,
                "company": "DemoBroker",
                "tradeMode": "DEMO",
                "balance": 25000,
                "equity": 25000,
                "symbol": "XAUUSD",
                "bid": 2650.2,
                "ask": 2650.6,
                "last": 2650.4,
                "time": int(time.time() * 1000),
            },
        )
        st, mt5_exec, _ = self._req("POST", f"/api/mt5/execution/execute/{SAMPLE_SIGNAL['id']}", {}, token=token)
        self.assertEqual(st, 200)
        cmd_id = mt5_exec["command"]["id"]
        trade_id = mt5_exec["trade"]["id"]

        # EA polls commands via ingest
        st, poll_res, _ = self._req("POST", "/api/mt5/bridge/ingest", {"type": "heartbeat", "tradeMode": "DEMO"})
        self.assertEqual(st, 200)
        self.assertEqual(len(poll_res["commands"]), 1)
        self.assertEqual(poll_res["commands"][0]["id"], cmd_id)

        # EA acknowledges fill
        st, ack_res, _ = self._req(
            "POST",
            "/api/mt5/bridge/ingest",
            {
                "type": "command_ack",
                "commandId": cmd_id,
                "success": True,
                "ticket": "778899",
                "executedPrice": 2650.6,
                "executedVolume": 0.1,
            },
        )
        self.assertEqual(st, 200)

        # Feed favorable tick so price clears entry + offset before manual breakeven
        self._req(
            "POST",
            "/api/mt5/bridge/ingest",
            {
                "type": "tick",
                "tradeMode": "DEMO",
                "symbol": "XAUUSD",
                "bid": 2655.0,
                "ask": 2655.4,
                "last": 2655.2,
                "time": int(time.time() * 1000),
            },
        )

        # Manual breakeven and close work on active MT5 trade
        st, be_res, _ = self._req("POST", f"/api/mt5/execution/trades/{trade_id}/breakeven", {}, token=token)
        self.assertEqual(st, 200)
        st, close_res, _ = self._req("POST", f"/api/mt5/execution/trades/{trade_id}/close", {}, token=token)
        self.assertEqual(st, 200)

        # 9. Logout revokes token
        st, _lo, _ = self._req("POST", "/api/auth/logout", {}, token=token)
        self.assertEqual(st, 200)
        st, _after, _ = self._req("GET", "/api/overview", token=token)
        self.assertEqual(st, 401)


if __name__ == "__main__":
    unittest.main()
