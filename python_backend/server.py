"""
Primary Python 3.11 Backend Server for GOLD BTC TERMINAL.

Serves all /api/* REST endpoints:
- Authentication & Session Management (scrypt + HttpOnly cookie / Bearer token)
- Institutional Risk Engine & Paper Trading Execution Engine
- Trade Journal CRUD & Real-time Position Sync
- Real-Time Alert Rules, Toggle & Alert History
- MetaTrader 5 Demo Bridge, Command Queueing & Automated Trailing/BE Management
- Backtest Archive & Multi-Process Out-of-Sample Strategy Discovery Engine
- Parameterized PostgreSQL / SQLite WAL Persistence
- Loopback Quant Sidecar Orchestration for live market feeds, snapshots & Socket.IO broadcasts
"""

from __future__ import annotations

import hmac
import json
import math
import os
import signal
import sys
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

# Ensure sibling imports work regardless of working directory
sys.path.insert(0, str(Path(__file__).resolve().parent))

from alerts import AlertManager  # noqa: E402
from auth import (  # noqa: E402
    AuthManager,
    build_session_cookie_string,
    extract_session_token,
)
from constants import (  # noqa: E402
    INSTRUMENTS,
    is_valid_instrument,
    is_valid_timeframe,
)
from db import AnalyticsRepository  # noqa: E402
from discovery_scorer import DiscoveryJobManager  # noqa: E402
from mt5_bridge import MT5BridgeManager  # noqa: E402
from quant_client import QuantSidecarClient  # noqa: E402
from risk_paper import PaperAndJournalManager  # noqa: E402

MAX_BODY_BYTES = 128 * 1024 * 1024


class _DaemonThreadingHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class TerminalBackendContext:
    def __init__(
        self,
        sqlite_path: str | None = None,
        max_workers: int | None = None,
        quant_url: str | None = None,
    ) -> None:
        self.repo = AnalyticsRepository(sqlite_path=sqlite_path)
        self.internal_token = os.environ.get("PY_INTERNAL_TOKEN", "").strip()
        self.auth = AuthManager(self.repo)
        self.alerts = AlertManager(self.repo)
        self.paper = PaperAndJournalManager(self.repo)
        self.mt5 = MT5BridgeManager(self.repo)
        self.jobs = DiscoveryJobManager(max_workers=max_workers)
        self.quant = QuantSidecarClient(base_url=quant_url, internal_token=self.internal_token)
        self._last_paper_broadcast_at = 0
        self._paper_broadcast_lock = threading.Lock()

    def close(self) -> None:
        self.jobs.shutdown()
        self.repo.close()

    def broadcast_paper_state(self, force: bool = False) -> None:
        now = int(time.time() * 1000)
        with self._paper_broadcast_lock:
            if not force and (now - self._last_paper_broadcast_at) < 1000:
                return
            self._last_paper_broadcast_at = now
        self.quant.broadcast(
            "paper:updated",
            {
                "positions": self.paper.get_all_positions(),
                "orders": self.paper.get_orders(),
                "riskSnapshot": self.paper.get_risk_snapshot(),
            },
        )

    def broadcast_mt5_execution(self) -> None:
        self.quant.broadcast("mt5:execution", self.mt5.get_execution_overview())

    def broadcast_mt5_status(self, status: dict[str, Any] | None = None) -> None:
        self.quant.broadcast("mt5:status", status or self.mt5.get_status())

    def execute_signal_paper_with_context(
        self, signal_obj: dict[str, Any], current_price: float, blocked_reason: str | None = None
    ) -> dict[str, Any]:
        if blocked_reason:
            now = int(time.time() * 1000)
            self.repo.log_audit(
                {
                    "id": f"audit:{now}:int",
                    "category": "INTEGRITY",
                    "action": "PAPER_TRADE_BLOCKED_INTEGRITY",
                    "actor": "DataIntegrityGuard",
                    "details": f"Blocked paper execution for {signal_obj.get('symbol')}: {blocked_reason}",
                    "severity": "warning",
                    "timestamp": now,
                }
            )
            return {
                "success": False,
                "rejectionReason": f"Market data integrity blocked execution: {blocked_reason}",
            }

        res = self.paper.execute_signal(signal_obj, current_price)
        if res.get("success"):
            if res.get("journalEntry"):
                self.quant.broadcast("journal:updated", res["journalEntry"])
            self.broadcast_paper_state(force=True)
        return res

    def execute_signal_mt5_with_context(
        self, signal_obj: dict[str, Any], current_price: float, is_auto: bool = False
    ) -> dict[str, Any]:
        # Prefer live MT5 tick price if available for this symbol
        mt5_status = self.mt5.get_status()
        mt5_quote = next(
            (q for q in mt5_status.get("syncedTicks", []) if q.get("normalizedSymbol") == signal_obj.get("symbol")),
            None,
        )
        is_buy = signal_obj.get("direction") == "BUY"
        effective_price = current_price
        if mt5_quote:
            side_p = mt5_quote.get("ask" if is_buy else "bid")
            effective_price = float(side_p or mt5_quote.get("last") or current_price)
        res = self.mt5.dispatch_signal_trade(signal_obj, effective_price, is_auto=is_auto)
        if res.get("success"):
            self.broadcast_mt5_execution()
        return res


# Backward-compatible alias for existing tests
AnalyticsAppContext = TerminalBackendContext


def make_handler(ctx: TerminalBackendContext):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            return

        def _origin_url(self) -> str:
            proto_hdr = self.headers.get("X-Forwarded-Proto") or "http"
            proto = proto_hdr.split(",")[0].strip() or "http"
            host = self.headers.get("X-Forwarded-Host") or self.headers.get("Host") or "localhost:3000"
            return f"{proto}://{host}"

        def _is_https(self) -> bool:
            proto_hdr = (self.headers.get("X-Forwarded-Proto") or "").lower()
            return "https" in proto_hdr

        def _client_ip(self) -> str:
            fwd = self.headers.get("X-Forwarded-For")
            if isinstance(fwd, str) and fwd.strip():
                return fwd.split(",")[0].strip()
            return str(self.client_address[0] if self.client_address else "unknown")

        def _send_bytes(
            self,
            status: int,
            raw: bytes,
            content_type: str,
            extra_headers: dict[str, str] | None = None,
        ) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("X-XSS-Protection", "1; mode=block")
            if extra_headers:
                for k, v in extra_headers.items():
                    self.send_header(k, v)
            self.end_headers()
            self.wfile.write(raw)

        def _send_json(
            self,
            status: int,
            payload: Any,
            extra_headers: dict[str, str] | None = None,
        ) -> None:
            raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            self._send_bytes(status, raw, "application/json; charset=utf-8", extra_headers)

        def _is_internal_authorized(self) -> bool:
            if not ctx.internal_token:
                return True
            supplied = (self.headers.get("X-Internal-Token") or "").strip()
            return bool(supplied) and hmac.compare_digest(supplied, ctx.internal_token)

        def _require_user(self) -> dict[str, Any] | None:
            token = extract_session_token(self.headers)
            if not token:
                self._send_json(
                    HTTPStatus.UNAUTHORIZED,
                    {"error": "Authentication required. Please sign in."},
                )
                return None
            user = ctx.auth.verify_session(token)
            if not user:
                self._send_json(
                    HTTPStatus.UNAUTHORIZED,
                    {"error": "Session invalid or expired. Please sign in again."},
                )
                return None
            return user

        def _read_json_body(self) -> dict[str, Any]:
            length_raw = self.headers.get("Content-Length", "0")
            try:
                length = int(length_raw)
            except ValueError as exc:
                raise ValueError("Invalid Content-Length") from exc
            if length < 0 or length > MAX_BODY_BYTES:
                raise ValueError("Payload size exceeds limit")
            if length == 0:
                return {}
            data = self.rfile.read(length)
            parsed = json.loads(data.decode("utf-8"))
            if not isinstance(parsed, dict):
                raise ValueError("JSON object expected")
            return parsed

        def _proxy_quant(self, method: str, quant_path: str, body: Any = None, timeout: float = 35.0) -> None:
            status, data = ctx.quant.request(method, quant_path, body=body, timeout=timeout)
            self._send_json(status, data)

        # --------------------------------------------------------------------
        # GET Routes
        # --------------------------------------------------------------------

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            raw_qs = f"?{parsed.query}" if parsed.query else ""

            try:
                # 1. Health endpoints (public)
                if path in ("/health", "/api/health"):
                    health_payload: dict[str, Any] = {
                        "status": "ok",
                        "engine": "python-primary",
                        "timestamp": int(time.time() * 1000),
                        "pythonBackend": {
                            "status": "ok",
                            "backend": "python",
                            "pythonVersion": sys.version.split()[0],
                            "workers": ctx.jobs.max_workers,
                            "dbDialect": ctx.repo.dialect,
                            "pgSchemaReady": True,
                        },
                        "backend": "python",
                        "pythonVersion": sys.version.split()[0],
                        "workers": ctx.jobs.max_workers,
                        "dbDialect": ctx.repo.dialect,
                        "pgSchemaReady": True,
                    }
                    if path == "/api/health" and ctx.quant.configured:
                        st, qdata = ctx.quant.request("GET", "/health-meta", timeout=2.5)
                        if st == 200 and isinstance(qdata, dict):
                            health_payload["providers"] = qdata.get("providers", [])
                            health_payload["workerPool"] = qdata.get("workerPool", {})
                    else:
                        health_payload.setdefault("providers", [])
                    self._send_json(HTTPStatus.OK, health_payload)
                    return

                # 2. Public Auth session check
                if path == "/api/auth/session":
                    token = extract_session_token(self.headers)
                    user = ctx.auth.verify_session(token)
                    if not user:
                        self._send_json(HTTPStatus.OK, {"authenticated": False, "user": None})
                    else:
                        self._send_json(HTTPStatus.OK, {"authenticated": True, "user": user})
                    return

                # 3. Internal legacy Discovery / Backtest GET routes (loopback token guarded)
                if not path.startswith("/api/"):
                    if not self._is_internal_authorized():
                        self._send_json(HTTPStatus.UNAUTHORIZED, {"error": "Unauthorized"})
                        return
                    if path == "/discovery/runs":
                        self._send_json(HTTPStatus.OK, {"runs": ctx.repo.list_discovery_runs(25)})
                        return
                    if path.startswith("/discovery/runs/"):
                        run_id = unquote(path[len("/discovery/runs/") :]).strip()
                        if not run_id:
                            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Missing run id"})
                            return
                        run = ctx.repo.get_discovery_run(run_id)
                        if run is None:
                            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Discovery run not found"})
                            return
                        self._send_json(HTTPStatus.OK, run)
                        return
                    if path == "/backtest/runs":
                        self._send_json(HTTPStatus.OK, {"runs": ctx.repo.list_backtest_runs(40)})
                        return
                    if path == "/internal/overview":
                        self._send_json(
                            HTTPStatus.OK,
                            {
                                "alertsEnabled": ctx.alerts.is_enabled(),
                                "alertRules": ctx.alerts.get_rules(),
                                "alertHistory": ctx.alerts.get_history(),
                                "journalEntries": ctx.paper.get_journal_entries(),
                                "paperPositions": ctx.paper.get_all_positions(),
                                "paperOrders": ctx.paper.get_orders(),
                                "riskSnapshot": ctx.paper.get_risk_snapshot(),
                                "mt5Status": ctx.mt5.get_status(),
                                "mt5Execution": ctx.mt5.get_execution_overview(),
                            },
                        )
                        return
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})
                    return

                # 4. Protected /api/* GET routes
                if not self._require_user():
                    return

                if path == "/api/overview":
                    st, qdata = ctx.quant.request("GET", "/overview-market", timeout=15.0)
                    base = qdata if (st == 200 and isinstance(qdata, dict)) else {
                        "instruments": INSTRUMENTS,
                        "quotes": [],
                        "providers": [],
                        "settings": {},
                        "events": [],
                        "signals": [],
                        "signalDiagnostics": [],
                        "signalPerformance": {},
                        "signalSettings": {},
                        "signalNotifications": [],
                        "liveStrategyBasket": None,
                    }
                    overview = {
                        **base,
                        "alertsEnabled": ctx.alerts.is_enabled(),
                        "alertRules": ctx.alerts.get_rules(),
                        "alertHistory": ctx.alerts.get_history(),
                        "journalEntries": ctx.paper.get_journal_entries(),
                        "paperPositions": ctx.paper.get_all_positions(),
                        "paperOrders": ctx.paper.get_orders(),
                        "riskSnapshot": ctx.paper.get_risk_snapshot(),
                        "mt5Status": ctx.mt5.get_status(),
                        "mt5Execution": ctx.mt5.get_execution_overview(),
                    }
                    self._send_json(HTTPStatus.OK, overview)
                    return

                if path == "/api/alerts":
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "enabled": ctx.alerts.is_enabled(),
                            "rules": ctx.alerts.get_rules(),
                            "history": ctx.alerts.get_history(),
                        },
                    )
                    return

                if path == "/api/journal":
                    self._send_json(HTTPStatus.OK, {"entries": ctx.paper.get_journal_entries()})
                    return

                if path == "/api/paper/positions":
                    self._send_json(HTTPStatus.OK, {"positions": ctx.paper.get_all_positions()})
                    return

                if path == "/api/paper/orders":
                    self._send_json(HTTPStatus.OK, {"orders": ctx.paper.get_orders()})
                    return

                if path == "/api/risk/snapshot":
                    self._send_json(HTTPStatus.OK, ctx.paper.get_risk_snapshot())
                    return

                if path == "/api/mt5/status":
                    self._send_json(HTTPStatus.OK, ctx.mt5.get_status())
                    return

                if path == "/api/mt5/execution":
                    self._send_json(HTTPStatus.OK, ctx.mt5.get_execution_overview())
                    return

                if path == "/api/mt5/ea/download":
                    ea_path = Path.cwd() / "mt5" / "GoldBtcTerminalBridge.mq5"
                    if not ea_path.exists():
                        self._send_json(HTTPStatus.NOT_FOUND, {"error": "GoldBtcTerminalBridge.mq5 not found on server"})
                        return
                    target_url = f"{self._origin_url()}/api/mt5/bridge/ingest"
                    raw_text = ea_path.read_text(encoding="utf-8")
                    configured = raw_text.replace("http://localhost:3000/api/mt5/bridge/ingest", target_url)
                    self._send_bytes(
                        HTTPStatus.OK,
                        configured.encode("utf-8"),
                        "text/plain; charset=utf-8",
                        {"Content-Disposition": 'attachment; filename="GoldBtcTerminalBridge.mq5"'},
                    )
                    return

                if path == "/api/backtest/strategies":
                    status, data = ctx.quant.get_backtest_strategies()
                    self._send_json(status, data)
                    return

                if path == "/api/backtest/runs":
                    self._send_json(HTTPStatus.OK, {"runs": ctx.repo.list_backtest_runs(40)})
                    return

                if path.startswith("/api/backtest/runs/"):
                    run_id = unquote(path[len("/api/backtest/runs/") :]).strip()
                    run = ctx.repo.get_backtest_run(run_id)
                    if not run:
                        st, fallback = ctx.quant.request("GET", f"/backtest/runs/{run_id}", timeout=10.0)
                        if st == 200:
                            self._send_json(HTTPStatus.OK, fallback)
                            return
                        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Backtest run not found"})
                        return
                    self._send_json(HTTPStatus.OK, run)
                    return

                if path == "/api/discovery/runs":
                    self._send_json(HTTPStatus.OK, {"runs": ctx.repo.list_discovery_runs(25)})
                    return

                if path.startswith("/api/discovery/runs/") and "/combinations/" in path:
                    sub = path[len("/api/discovery/runs/") :]
                    run_id_raw, combo_raw = sub.split("/combinations/", 1)
                    run_id = unquote(run_id_raw).strip()
                    self._proxy_quant("GET", f"/discovery/runs/{run_id}/combinations/{combo_raw}", timeout=60.0)
                    return

                if path.startswith("/api/discovery/runs/"):
                    run_id = unquote(path[len("/api/discovery/runs/") :]).strip()
                    run = ctx.repo.get_discovery_run(run_id)
                    if not run:
                        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Discovery scan run not found"})
                        return
                    self._send_json(HTTPStatus.OK, run)
                    return

                # Delegated quant / market-feed GET endpoints
                quant_get_prefixes = (
                    "/api/providers/status",
                    "/api/snapshot/",
                    "/api/mtf/",
                    "/api/settings",
                    "/api/events",
                    "/api/signals",
                    "/api/discovery/status",
                    "/api/live-market-strategy/",
                    "/api/integrity/",
                )
                if path in ("/api/providers/status", "/api/settings", "/api/events", "/api/discovery/status") or path.startswith(quant_get_prefixes):
                    sub_path = path[len("/api") :] + raw_qs
                    self._proxy_quant("GET", sub_path, timeout=45.0)
                    return

                self._send_json(HTTPStatus.NOT_FOUND, {"error": "API endpoint not found"})
            except Exception as exc:
                print(f"[PythonBackend] GET {path} error: {exc}", file=sys.stderr)
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "Internal server error"})

        # --------------------------------------------------------------------
        # POST Routes
        # --------------------------------------------------------------------

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path

            try:
                body = self._read_json_body()
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return
            except Exception:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Malformed JSON payload"})
                return

            try:
                # 1. Public Auth routes
                if path == "/api/auth/login":
                    if not ctx.auth.rate_limiter.allow(self._client_ip()):
                        self._send_json(HTTPStatus.TOO_MANY_REQUESTS, {"error": "Too many login attempts. Please wait briefly."})
                        return
                    email_raw = (
                        body["email"]
                        if isinstance(body.get("email"), str)
                        else (body["username"] if isinstance(body.get("username"), str) else "")
                    )
                    password = body["password"] if isinstance(body.get("password"), str) else ""
                    if not email_raw.strip() or not password:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Username/email and password are required."})
                        return
                    result = ctx.auth.login(email_raw, password)
                    if not result:
                        self._send_json(HTTPStatus.UNAUTHORIZED, {"error": "Invalid username or password."})
                        return
                    max_age = max(60, int((int(result["expiresAt"]) - int(time.time() * 1000)) // 1000))
                    cookie_str = build_session_cookie_string(result["token"], max_age, self._is_https())
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "user": result["user"],
                            "token": result["token"],
                            "expiresAt": result["expiresAt"],
                        },
                        {"Set-Cookie": cookie_str},
                    )
                    return

                if path == "/api/auth/logout":
                    token = extract_session_token(self.headers)
                    if token:
                        ctx.auth.logout(token)
                    cookie_str = build_session_cookie_string("", 0, self._is_https())
                    self._send_json(HTTPStatus.OK, {"ok": True}, {"Set-Cookie": cookie_str})
                    return

                # 2. MT5 EA Ingest (public/token-guarded)
                if path == "/api/mt5/bridge/ingest":
                    ok_tok, err_code, err_msg = ctx.auth.is_authorized_mt5_token(self.headers)
                    if not ok_tok:
                        self._send_json(err_code, {"error": err_msg})
                        return
                    res = ctx.mt5.handle_ingest(body)
                    commands = ctx.mt5.collect_pending_commands()
                    if res.get("shouldBroadcastStatus"):
                        ctx.broadcast_mt5_status(res["status"])
                    if res.get("execUpdated") or commands:
                        ctx.broadcast_mt5_execution()
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "receivedType": body.get("type") if isinstance(body.get("type"), str) else "heartbeat",
                            "connected": res["status"]["connected"],
                            "timestamp": int(time.time() * 1000),
                            "commands": commands,
                        },
                    )
                    return

                # 3. Internal Sidecar / Legacy Worker Endpoints
                if not path.startswith("/api/"):
                    if not self._is_internal_authorized():
                        self._send_json(HTTPStatus.UNAUTHORIZED, {"error": "Unauthorized"})
                        return

                    if path == "/auth/verify":
                        tok = body.get("token") if isinstance(body.get("token"), str) else None
                        user = ctx.auth.verify_session(tok)
                        self._send_json(HTTPStatus.OK, {"authenticated": bool(user), "user": user})
                        return

                    if path == "/internal/market-tick":
                        sym = str(body.get("symbol") or "").upper()
                        price_info = body.get("priceInfo") if isinstance(body.get("priceInfo"), dict) else {}
                        atr = float(body.get("atr") or 0.0)
                        if is_valid_instrument(sym) and price_info:
                            p_res = ctx.paper.process_price_update(sym, price_info)
                            for je in p_res.get("syncedJournal", []):
                                ctx.quant.broadcast("journal:updated", je)
                            if p_res.get("updatedPositions") or p_res.get("closedPositions"):
                                ctx.broadcast_paper_state(force=bool(p_res.get("closedPositions")))
                            m_res = ctx.mt5.evaluate_price_update(sym, price_info, atr=atr)
                            if m_res.get("updatedTrades") or m_res.get("createdCommands"):
                                ctx.broadcast_mt5_execution()
                        self._send_json(HTTPStatus.OK, {"ok": True})
                        return

                    if path == "/internal/signal-auto-execute":
                        signal_obj = body.get("signal")
                        price = float(body.get("currentPrice") or 0.0)
                        blocked_reason = body.get("blockedReason")
                        if isinstance(signal_obj, dict):
                            risk_settings = ctx.paper.risk_engine.get_settings()
                            if (
                                risk_settings.get("autoExecuteConfirmedSignals")
                                and signal_obj.get("state") in ("CONFIRMED", "ACTIVE")
                                and not ctx.paper.has_executed_signal(signal_obj["id"])
                            ):
                                ctx.execute_signal_paper_with_context(
                                    signal_obj,
                                    price,
                                    str(blocked_reason) if blocked_reason else None,
                                )
                            mt5_settings = ctx.mt5.get_settings()
                            mt5_status = ctx.mt5.get_status()
                            if mt5_settings.get("enabled") and mt5_settings.get("autoExecuteSignals") and mt5_status.get("connected"):
                                eligible = signal_obj.get("state") in ("CONFIRMED", "ACTIVE") or (
                                    mt5_settings.get("allowWatchingSignals") and signal_obj.get("state") == "WATCHING"
                                )
                                if eligible and not ctx.mt5.has_active_or_executed_signal(signal_obj["id"]):
                                    ctx.execute_signal_mt5_with_context(signal_obj, price, is_auto=True)
                        self._send_json(HTTPStatus.OK, {"ok": True})
                        return

                    if path == "/internal/alert-save":
                        alert = body.get("alert")
                        if isinstance(alert, dict):
                            ctx.alerts.ingest_external_alert(alert)
                        self._send_json(HTTPStatus.OK, {"ok": True})
                        return

                    if path == "/discovery/jobs":
                        job_id = str(body.get("jobId") or "").strip()
                        config = body.get("config")
                        strategies = body.get("strategies")
                        if not job_id or not isinstance(config, dict) or not isinstance(strategies, list):
                            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "jobId, config, and strategies required"})
                            return
                        res = ctx.jobs.create_job(job_id, config, strategies, body.get("startedAt"))
                        self._send_json(HTTPStatus.CREATED, res)
                        return

                    if path.startswith("/discovery/jobs/") and path.endswith("/series"):
                        job_id = unquote(path[len("/discovery/jobs/") : -len("/series")]).strip()
                        res = ctx.jobs.score_and_ingest_series(job_id, body)
                        self._send_json(HTTPStatus.OK, res)
                        return

                    if path.startswith("/discovery/jobs/") and path.endswith("/finalize"):
                        job_id = unquote(path[len("/discovery/jobs/") : -len("/finalize")]).strip()
                        run = ctx.jobs.finalize_job(job_id)
                        if body.get("persist", True) is not False:
                            ctx.repo.save_discovery_run(run)
                        self._send_json(HTTPStatus.OK, run)
                        return

                    if path == "/backtest/runs":
                        if not isinstance(body.get("id"), str):
                            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Backtest run id required"})
                            return
                        ctx.repo.save_backtest_run(body)
                        self._send_json(HTTPStatus.OK, {"ok": True, "id": body["id"]})
                        return

                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})
                    return

                # 4. Protected /api/* POST routes
                if not self._require_user():
                    return

                if path == "/api/alerts/rules/reset":
                    rules = ctx.alerts.reset_rules()
                    ctx.quant.request("PUT", "/alerts/rules-sync", body={"rules": rules}, timeout=3.0)
                    ctx.quant.broadcast("alert:rules", rules)
                    self._send_json(HTTPStatus.OK, {"rules": rules})
                    return

                if path == "/api/alerts/test":
                    sym_raw = body["symbol"].upper() if isinstance(body.get("symbol"), str) else "XAUUSD"
                    tf_raw = body["timeframe"] if isinstance(body.get("timeframe"), str) else "15m"
                    rule_id = body["ruleId"] if isinstance(body.get("ruleId"), str) else None
                    sym = sym_raw if is_valid_instrument(sym_raw) else "XAUUSD"
                    tf = tf_raw if is_valid_timeframe(tf_raw) else "15m"
                    st, q = ctx.quant.request("GET", f"/quote/{sym}/{tf}", timeout=4.0)
                    price = float(q.get("price") or 0.0) if (st == 200 and isinstance(q, dict)) else 0.0
                    alert = ctx.alerts.trigger_test_alert(sym, tf, price, rule_id)
                    ctx.quant.broadcast("alert:triggered", alert)
                    self._send_json(HTTPStatus.OK, {"ok": True, "alert": alert})
                    return

                if path == "/api/paper/execute/" or path.startswith("/api/paper/execute/"):
                    signal_id = unquote(path[len("/api/paper/execute/") :]).strip()
                    st, qctx = ctx.quant.request("GET", f"/signals/{signal_id}/execution-context", timeout=10.0)
                    if st == 404:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Signal not found"})
                        return
                    if st != 200 or not isinstance(qctx, dict):
                        self._send_json(HTTPStatus.BAD_GATEWAY, {"error": qctx.get("error", "Unable to inspect signal")})
                        return
                    if qctx.get("rejectionReason"):
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": qctx["rejectionReason"]})
                        return
                    sig_obj = qctx["signal"]
                    price = float(qctx["currentPrice"])
                    blocked_reason = qctx.get("integrityBlockedReason")
                    res = ctx.execute_signal_paper_with_context(sig_obj, price, blocked_reason)
                    if not res.get("success"):
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": res.get("rejectionReason") or "Paper execution failed"})
                        return
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "order": res["order"],
                            "position": res["position"],
                            "journalEntry": res["journalEntry"],
                            "positions": ctx.paper.get_all_positions(),
                            "orders": ctx.paper.get_orders(),
                            "riskSnapshot": ctx.paper.get_risk_snapshot(),
                        },
                    )
                    return

                if path.startswith("/api/paper/positions/") and path.endswith("/close"):
                    pos_id = unquote(path[len("/api/paper/positions/") : -len("/close")]).strip()
                    existing = next((p for p in ctx.paper.get_all_positions() if p["id"] == pos_id), None)
                    if not existing:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Paper position not found"})
                        return
                    sym = existing["symbol"]
                    tf = existing["timeframe"]
                    st, q = ctx.quant.request("GET", f"/quote/{sym}/{tf}", timeout=5.0)
                    market_price = float(existing["currentPrice"])
                    if st == 200 and isinstance(q, dict):
                        is_buy = existing["direction"] == "BUY"
                        candidate = q.get("bid" if is_buy else "ask") or q.get("price")
                        if isinstance(candidate, (int, float)) and candidate > 0:
                            market_price = float(candidate)
                    res = ctx.paper.close_position_manually(pos_id, market_price)
                    if not res.get("success"):
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": res.get("error") or "Unable to close paper position"})
                        return
                    if res.get("journalEntry"):
                        ctx.quant.broadcast("journal:updated", res["journalEntry"])
                    ctx.broadcast_paper_state(force=True)
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "position": res["position"],
                            "journalEntry": res.get("journalEntry"),
                            "positions": ctx.paper.get_all_positions(),
                            "orders": ctx.paper.get_orders(),
                            "riskSnapshot": ctx.paper.get_risk_snapshot(),
                        },
                    )
                    return

                if path == "/api/paper/reset":
                    raw_eq = body.get("startingEquity")
                    starting_eq = (
                        max(100.0, min(100_000_000.0, float(raw_eq)))
                        if isinstance(raw_eq, (int, float)) and not isinstance(raw_eq, bool) and math.isfinite(raw_eq)
                        else None
                    )
                    state = ctx.paper.reset_account(starting_eq)
                    ctx.broadcast_paper_state(force=True)
                    self._send_json(HTTPStatus.OK, {"ok": True, **state})
                    return

                if path == "/api/risk/kill-switch":
                    engage = body.get("engage") is not False
                    reason = (
                        body["reason"].strip()
                        if isinstance(body.get("reason"), str) and body["reason"].strip()
                        else "Operator triggered emergency kill switch"
                    )
                    snap = ctx.paper.engage_kill_switch(reason) if engage else ctx.paper.disengage_kill_switch()
                    ctx.broadcast_paper_state(force=True)
                    self._send_json(HTTPStatus.OK, {"ok": True, "riskSnapshot": snap})
                    return

                if path.startswith("/api/mt5/execution/execute/"):
                    signal_id = unquote(path[len("/api/mt5/execution/execute/") :]).strip()
                    st, qctx = ctx.quant.request("GET", f"/signals/{signal_id}/execution-context", timeout=10.0)
                    if st == 404:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Signal not found"})
                        return
                    if st != 200 or not isinstance(qctx, dict):
                        self._send_json(HTTPStatus.BAD_GATEWAY, {"error": qctx.get("error", "Unable to inspect signal")})
                        return
                    if qctx.get("mt5RejectionReason"):
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": qctx["mt5RejectionReason"]})
                        return
                    res = ctx.execute_signal_mt5_with_context(qctx["signal"], float(qctx["currentPrice"]), is_auto=False)
                    if not res.get("success"):
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": res.get("rejectionReason") or "MT5 signal execution rejected"})
                        return
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "trade": res["trade"],
                            "command": res["command"],
                            "overview": ctx.mt5.get_execution_overview(),
                        },
                    )
                    return

                if path.startswith("/api/mt5/execution/trades/") and path.endswith("/breakeven"):
                    tid = unquote(path[len("/api/mt5/execution/trades/") : -len("/breakeven")]).strip()
                    res = ctx.mt5.move_trade_to_breakeven_manual(tid)
                    if not res.get("success"):
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": res.get("error") or "Unable to move SL to breakeven"})
                        return
                    ctx.broadcast_mt5_execution()
                    self._send_json(HTTPStatus.OK, {"ok": True, "overview": ctx.mt5.get_execution_overview()})
                    return

                if path.startswith("/api/mt5/execution/trades/") and path.endswith("/trail-tp1"):
                    tid = unquote(path[len("/api/mt5/execution/trades/") : -len("/trail-tp1")]).strip()
                    res = ctx.mt5.trail_trade_to_tp1_manual(tid)
                    if not res.get("success"):
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": res.get("error") or "Unable to trail SL to TP1"})
                        return
                    ctx.broadcast_mt5_execution()
                    self._send_json(HTTPStatus.OK, {"ok": True, "overview": ctx.mt5.get_execution_overview()})
                    return

                if path == "/api/mt5/execution/trades/close-all":
                    ctx.mt5.close_all_trades()
                    ctx.broadcast_mt5_execution()
                    self._send_json(HTTPStatus.OK, {"ok": True, "overview": ctx.mt5.get_execution_overview()})
                    return

                if path.startswith("/api/mt5/execution/trades/") and path.endswith("/close"):
                    tid = unquote(path[len("/api/mt5/execution/trades/") : -len("/close")]).strip()
                    res = ctx.mt5.close_trade_manual(tid)
                    if not res.get("success"):
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": res.get("error") or "Unable to close MT5 trade"})
                        return
                    ctx.broadcast_mt5_execution()
                    self._send_json(HTTPStatus.OK, {"ok": True, "overview": ctx.mt5.get_execution_overview()})
                    return

                if path.startswith("/api/mt5/execution/commands/") and path.endswith("/cancel"):
                    cid = unquote(path[len("/api/mt5/execution/commands/") : -len("/cancel")]).strip()
                    cmd = ctx.mt5.cancel_pending_command(cid)
                    if not cmd:
                        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Pending command not found"})
                        return
                    ctx.broadcast_mt5_execution()
                    self._send_json(
                        HTTPStatus.OK,
                        {"ok": True, "command": cmd, "overview": ctx.mt5.get_execution_overview()},
                    )
                    return

                if path == "/api/mt5/test-ping":
                    origin = self._origin_url()
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "endpointReachable": True,
                            "allowedOrigin": origin,
                            "ingestUrl": f"{origin}/api/mt5/bridge/ingest",
                            "requiresApiToken": bool(os.environ.get("TERMINAL_API_TOKEN")),
                            "status": ctx.mt5.get_status(),
                            "timestamp": int(time.time() * 1000),
                        },
                    )
                    return

                if path == "/api/backtest/run":
                    save_to_archive = body.get("saveToArchive") is not False
                    st, result = ctx.quant.request("POST", "/backtest/run", body={**body, "saveToArchive": False}, timeout=120.0)
                    if st == 200 and isinstance(result, dict) and save_to_archive and isinstance(result.get("id"), str):
                        try:
                            ctx.repo.save_backtest_run(result)
                        except Exception as persist_err:
                            print(f"[PythonBackend] Backtest save warning: {persist_err}", file=sys.stderr)
                    self._send_json(st, result)
                    return

                # Delegated quant / signal / discovery POST endpoints
                if (
                    path.startswith("/api/dealing-range/")
                    or path.startswith("/api/signals")
                    or path in ("/api/backtest/basket", "/api/discovery/scan")
                ):
                    sub_path = path[len("/api") :]
                    self._proxy_quant("POST", sub_path, body=body, timeout=120.0)
                    return

                self._send_json(HTTPStatus.NOT_FOUND, {"error": "API endpoint not found"})
            except KeyError as exc:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": str(exc)})
            except Exception as exc:
                print(f"[PythonBackend] POST {path} error: {exc}", file=sys.stderr)
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "Internal server error"})

        # --------------------------------------------------------------------
        # PUT Routes
        # --------------------------------------------------------------------

        def do_PUT(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path

            if not path.startswith("/api/"):
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})
                return
            if not self._require_user():
                return

            try:
                body = self._read_json_body()
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return
            except Exception:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Malformed JSON payload"})
                return

            try:
                if path == "/api/alerts/enabled":
                    enabled = ctx.alerts.set_enabled(bool(body.get("enabled")))
                    ctx.quant.request("PUT", "/alerts/enabled-sync", body={"enabled": enabled}, timeout=3.0)
                    ctx.quant.broadcast("alert:enabled", {"enabled": enabled})
                    self._send_json(HTTPStatus.OK, {"ok": True, "enabled": enabled})
                    return

                if path == "/api/alerts/rules":
                    rules_raw = body.get("rules")
                    if not isinstance(rules_raw, list):
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": "rules array required"})
                        return
                    rules = ctx.alerts.update_rules(rules_raw)
                    ctx.quant.request("PUT", "/alerts/rules-sync", body={"rules": rules}, timeout=3.0)
                    ctx.quant.broadcast("alert:rules", rules)
                    self._send_json(HTTPStatus.OK, {"rules": rules})
                    return

                if path == "/api/risk/settings":
                    snap = ctx.paper.update_risk_settings(body)
                    ctx.broadcast_paper_state(force=True)
                    self._send_json(HTTPStatus.OK, {"ok": True, "riskSnapshot": snap})
                    return

                if path == "/api/mt5/execution/settings":
                    settings = ctx.mt5.update_settings(body)
                    overview = ctx.mt5.get_execution_overview()
                    ctx.quant.broadcast("mt5:execution", overview)
                    self._send_json(HTTPStatus.OK, {"ok": True, "settings": settings, "overview": overview})
                    return

                if path in ("/api/settings", "/api/signals/settings", "/api/signals/basket"):
                    self._proxy_quant("PUT", path[len("/api") :], body=body, timeout=30.0)
                    return

                self._send_json(HTTPStatus.NOT_FOUND, {"error": "API endpoint not found"})
            except Exception as exc:
                print(f"[PythonBackend] PUT {path} error: {exc}", file=sys.stderr)
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "Internal server error"})

        # --------------------------------------------------------------------
        # PATCH Routes
        # --------------------------------------------------------------------

        def do_PATCH(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path

            if not path.startswith("/api/"):
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})
                return
            if not self._require_user():
                return

            try:
                body = self._read_json_body()
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return
            except Exception:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Malformed JSON payload"})
                return

            try:
                if path.startswith("/api/journal/"):
                    entry_id = unquote(path[len("/api/journal/") :]).strip()
                    updated = ctx.paper.update_journal_entry(entry_id, body)
                    if not updated:
                        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Journal entry not found"})
                        return
                    ctx.quant.broadcast("journal:updated", updated)
                    self._send_json(
                        HTTPStatus.OK,
                        {"entry": updated, "entries": ctx.paper.get_journal_entries()},
                    )
                    return

                self._send_json(HTTPStatus.NOT_FOUND, {"error": "API endpoint not found"})
            except Exception as exc:
                print(f"[PythonBackend] PATCH {path} error: {exc}", file=sys.stderr)
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "Internal server error"})

        # --------------------------------------------------------------------
        # DELETE Routes
        # --------------------------------------------------------------------

        def do_DELETE(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            raw_qs = f"?{parsed.query}" if parsed.query else ""

            try:
                # 1. Internal legacy Discovery DELETE routes
                if not path.startswith("/api/"):
                    if not self._is_internal_authorized():
                        self._send_json(HTTPStatus.UNAUTHORIZED, {"error": "Unauthorized"})
                        return
                    if path.startswith("/discovery/jobs/"):
                        job_id = unquote(path[len("/discovery/jobs/") :]).strip()
                        ctx.jobs.abort_job(job_id)
                        self._send_json(HTTPStatus.OK, {"ok": True})
                        return
                    if path.startswith("/discovery/runs/"):
                        run_id = unquote(path[len("/discovery/runs/") :]).strip()
                        deleted = ctx.repo.delete_discovery_run(run_id)
                        self._send_json(HTTPStatus.OK if deleted else HTTPStatus.NOT_FOUND, {"ok": deleted})
                        return
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})
                    return

                # 2. Protected /api/* DELETE routes
                if not self._require_user():
                    return

                if path == "/api/alerts/history":
                    ctx.alerts.clear_history()
                    ctx.quant.broadcast("alert:cleared", {})
                    self._send_json(HTTPStatus.OK, {"ok": True, "history": []})
                    return

                if path == "/api/journal":
                    count = ctx.paper.clear_journal_entries()
                    self._send_json(HTTPStatus.OK, {"ok": True, "deletedCount": count, "entries": []})
                    return

                if path.startswith("/api/journal/"):
                    entry_id = unquote(path[len("/api/journal/") :]).strip()
                    deleted = ctx.paper.delete_journal_entry(entry_id)
                    if not deleted:
                        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Journal entry not found"})
                        return
                    self._send_json(
                        HTTPStatus.OK,
                        {"ok": True, "deletedId": entry_id, "entries": ctx.paper.get_journal_entries()},
                    )
                    return

                if path.startswith("/api/backtest/runs/"):
                    run_id = unquote(path[len("/api/backtest/runs/") :]).strip()
                    deleted = ctx.repo.delete_backtest_run(run_id)
                    ctx.quant.request("DELETE", f"/backtest/runs/{run_id}", timeout=5.0)
                    if not deleted:
                        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Backtest run not found"})
                        return
                    self._send_json(HTTPStatus.OK, {"ok": True, "runs": ctx.repo.list_backtest_runs(40)})
                    return

                if path.startswith("/api/discovery/runs/"):
                    run_id = unquote(path[len("/api/discovery/runs/") :]).strip()
                    deleted = ctx.repo.delete_discovery_run(run_id)
                    ctx.quant.request("DELETE", f"/discovery/runs/{run_id}", timeout=5.0)
                    if not deleted:
                        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Discovery scan run not found"})
                        return
                    self._send_json(HTTPStatus.OK, {"ok": True, "runs": ctx.repo.list_discovery_runs(25)})
                    return

                if path == "/api/signals" or path.startswith("/api/signals/"):
                    self._proxy_quant("DELETE", path[len("/api") :] + raw_qs, timeout=20.0)
                    return

                self._send_json(HTTPStatus.NOT_FOUND, {"error": "API endpoint not found"})
            except Exception as exc:
                print(f"[PythonBackend] DELETE {path} error: {exc}", file=sys.stderr)
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "Internal server error"})

    return Handler


def main() -> None:
    host = os.environ.get("PY_BACKEND_HOST", "127.0.0.1").strip() or "127.0.0.1"
    if host not in ("127.0.0.1", "localhost", "::1"):
        host = "127.0.0.1"
    port = int(os.environ.get("PY_BACKEND_PORT", "8001"))

    ctx = TerminalBackendContext()
    server = _DaemonThreadingHTTPServer((host, port), make_handler(ctx))

    def _shutdown(_signum: int, _frame: Any) -> None:
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    print(
        f"[PythonBackend] primary API listening on http://{host}:{port} "
        f"(workers={ctx.jobs.max_workers}, db={ctx.repo.dialect})",
        flush=True,
    )
    try:
        server.serve_forever()
    finally:
        server.server_close()
        ctx.close()


if __name__ == "__main__":
    main()
