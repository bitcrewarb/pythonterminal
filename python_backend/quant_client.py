"""
Loopback HTTP client communicating exclusively with the local Node Quant / Market-Data /
Socket.IO sidecar on 127.0.0.1 using the shared ephemeral X-Internal-Token header.
"""

from __future__ import annotations

import http.client
import json
import os
import threading
from typing import Any
from urllib.parse import urlparse


class QuantSidecarClient:
    def __init__(self, base_url: str | None = None, internal_token: str = "") -> None:
        self.base_url = (base_url or os.environ.get("QUANT_SIDECAR_URL") or "").strip().rstrip("/")
        self.internal_token = internal_token or os.environ.get("PY_INTERNAL_TOKEN", "").strip()
        self._strategies_cache: list[dict[str, Any]] | None = None
        self._cache_lock = threading.Lock()

        parsed = urlparse(self.base_url) if self.base_url else None
        self.host = "127.0.0.1"
        self.port = int(parsed.port) if (parsed and parsed.port) else 3000
        self.prefix = (parsed.path if parsed else "") or "/internal/quant"

    @property
    def configured(self) -> bool:
        return bool(self.base_url)

    def request(
        self,
        method: str,
        path: str,
        body: Any = None,
        timeout: float = 30.0,
    ) -> tuple[int, Any]:
        if not self.configured:
            return (503, {"error": "Market data & quant sidecar not attached"})
        full_path = f"{self.prefix}{path}"
        headers: dict[str, str] = {
            "Accept": "application/json",
        }
        if self.internal_token:
            headers["X-Internal-Token"] = self.internal_token
        raw_body: bytes | None = None
        if body is not None:
            raw_body = json.dumps(body, separators=(",", ":")).encode("utf-8")
            headers["Content-Type"] = "application/json"
            headers["Content-Length"] = str(len(raw_body))

        conn = http.client.HTTPConnection(self.host, self.port, timeout=timeout)
        try:
            conn.request(method.upper(), full_path, body=raw_body, headers=headers)
            resp = conn.getresponse()
            raw = resp.read()
            status = resp.status
            if not raw:
                return (status, {})
            try:
                return (status, json.loads(raw.decode("utf-8")))
            except Exception:
                return (status, {"raw": raw.decode("utf-8", errors="replace")})
        except Exception as exc:
            return (502, {"error": f"Quant sidecar error: {exc}"})
        finally:
            conn.close()

    def broadcast(self, event: str, payload: Any) -> None:
        if not self.configured:
            return
        # Fire-and-forget safe loopback push
        try:
            self.request("POST", "/broadcast", {"event": event, "payload": payload}, timeout=3.0)
        except Exception:
            pass

    def get_backtest_strategies(self) -> tuple[int, Any]:
        with self._cache_lock:
            if self._strategies_cache is not None:
                return (200, {"strategies": self._strategies_cache})
        status, data = self.request("GET", "/backtest/strategies", timeout=15.0)
        if status == 200 and isinstance(data, dict) and isinstance(data.get("strategies"), list):
            with self._cache_lock:
                self._strategies_cache = data["strategies"]
        return (status, data)
