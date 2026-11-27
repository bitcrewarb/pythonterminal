"""
Real-time Alert Rules & History Manager for GOLD BTC TERMINAL (Python Primary Backend).
"""

from __future__ import annotations

import threading
import time
from typing import Any

from constants import (
    clone_default_alert_rules,
    get_instrument_meta,
    is_valid_instrument,
    is_valid_timeframe,
)
from db import AnalyticsRepository


def sanitize_alert_rules(rules: list[Any]) -> list[dict[str, Any]]:
    sanitized: list[dict[str, Any]] = []
    for r in rules:
        if not isinstance(r, dict):
            continue
        rid = r.get("id")
        rtype = r.get("type")
        if not isinstance(rid, str) or not isinstance(rtype, str):
            continue
        try:
            dist = float(r.get("distanceThresholdPercent", 0.25))
            if not (dist > 0):
                dist = 0.25
        except (TypeError, ValueError):
            dist = 0.25
        dist = min(5.0, max(0.01, dist))

        label_raw = r.get("label")
        label = label_raw.strip() if isinstance(label_raw, str) and label_raw.strip() else rtype

        symbols = [s for s in (r.get("symbols") or []) if isinstance(s, str)]
        timeframes = [tf for tf in (r.get("timeframes") or []) if isinstance(tf, str)]

        sanitized.append(
            {
                **r,
                "id": rid,
                "type": rtype,
                "label": label,
                "enabled": bool(r.get("enabled")),
                "symbols": symbols,
                "timeframes": timeframes,
                "distanceThresholdPercent": dist,
                "browserNotify": bool(r.get("browserNotify")),
                "soundEnabled": bool(r.get("soundEnabled")),
            }
        )
    return sanitized


class AlertManager:
    def __init__(self, repo: AnalyticsRepository) -> None:
        self.repo = repo
        self._lock = threading.RLock()
        saved_rules = repo.load_alert_rules()
        self._rules: list[dict[str, Any]] = (
            sanitize_alert_rules(saved_rules) if saved_rules else clone_default_alert_rules()
        )
        self._history: list[dict[str, Any]] = repo.get_alert_history(80)
        self._enabled: bool = repo.get_alert_system_enabled()

    def is_enabled(self) -> bool:
        with self._lock:
            return self._enabled

    def set_enabled(self, enabled: bool) -> bool:
        with self._lock:
            self._enabled = bool(enabled)
            self.repo.set_alert_system_enabled(self._enabled)
            return self._enabled

    def get_rules(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._rules)

    def update_rules(self, rules: list[Any]) -> list[dict[str, Any]]:
        with self._lock:
            self._rules = sanitize_alert_rules(rules)
            self.repo.save_alert_rules(self._rules)
            return list(self._rules)

    def reset_rules(self) -> list[dict[str, Any]]:
        with self._lock:
            self._rules = clone_default_alert_rules()
            self.repo.save_alert_rules(self._rules)
            return list(self._rules)

    def get_history(self, limit: int = 80) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._history[:limit])

    def clear_history(self) -> None:
        with self._lock:
            self._history = []
            self.repo.clear_alert_history()

    def ingest_external_alert(self, alert: dict[str, Any]) -> None:
        if not isinstance(alert, dict) or not alert.get("id"):
            return
        with self._lock:
            if any(a.get("id") == alert["id"] for a in self._history):
                return
            self._history.insert(0, alert)
            if len(self._history) > 100:
                self._history = self._history[:100]
            self.repo.save_alert_notification(alert)

    def trigger_test_alert(
        self,
        symbol: str = "XAUUSD",
        timeframe: str = "15m",
        price: float = 0.0,
        rule_id: str | None = None,
    ) -> dict[str, Any]:
        sym = symbol.upper() if is_valid_instrument(symbol) else "XAUUSD"
        tf = timeframe if is_valid_timeframe(timeframe) else "15m"
        with self._lock:
            matched = None
            if rule_id:
                matched = next((r for r in self._rules if r.get("id") == rule_id), None)
            if matched is None:
                matched = next((r for r in self._rules if r.get("enabled")), None)
            if matched is None and self._rules:
                matched = self._rules[0]

            now = int(time.time() * 1000)
            precision = int(get_instrument_meta(sym)["pricePrecision"])
            price_str = f"{price:.{precision}f}" if price > 0 else "Live Market"
            alert = {
                "id": f"alert:test:{sym}:{tf}:{now}",
                "type": (matched or {}).get("type", "approaching_support"),
                "symbol": sym,
                "timeframe": tf,
                "title": f"TEST ALERT · {(matched or {}).get('label', 'Live Alert Verification')}",
                "message": f"{sym} {tf} @ {price_str} — alert pipeline, sound & popup verified.",
                "direction": "bullish",
                "price": float(price or 0.0),
                "timestamp": now,
            }
            self._history.insert(0, alert)
            if len(self._history) > 100:
                self._history = self._history[:100]
            self.repo.save_alert_notification(alert)
            return alert
