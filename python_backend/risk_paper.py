"""
Centralized Institutional Risk Engine, Paper Execution Adapter & Trade Journal
for GOLD BTC TERMINAL (Python Primary Backend).
"""

from __future__ import annotations

import copy
import datetime as dt
import math
import secrets
import threading
import time
from typing import Any

from constants import (
    clone_default_risk_settings,
    get_contract_spec,
    round_to_step,
)
from db import AnalyticsRepository

CLOSED_SIGNAL_STATES = frozenset(["TP3_HIT", "STOPPED", "INVALIDATED", "EXPIRED", "CANCELLED"])


def _utc_day_key(now_ms: int | None = None) -> str:
    ts = (now_ms if now_ms is not None else int(time.time() * 1000)) / 1000.0
    return dt.datetime.fromtimestamp(ts, tz=dt.timezone.utc).strftime("%Y-%m-%d")


def _utc_week_key(now_ms: int | None = None) -> str:
    ts = (now_ms if now_ms is not None else int(time.time() * 1000)) / 1000.0
    iso = dt.datetime.fromtimestamp(ts, tz=dt.timezone.utc).isocalendar()
    return f"{iso.year}-W{iso.week:02d}"


def _derive_journal_outcome(position: dict[str, Any]) -> str:
    if position.get("status") != "CLOSED":
        return "OPEN"
    pnl = float(position.get("realizedPnlUsd", 0.0))
    if pnl > 0.01:
        return "WIN"
    if pnl < -0.01:
        return "LOSS"
    return "BREAKEVEN"


class CentralizedRiskEngine:
    def __init__(self, initial_settings: dict[str, Any] | None = None) -> None:
        self.settings: dict[str, Any] = copy.deepcopy(
            initial_settings if initial_settings is not None else clone_default_risk_settings()
        )
        self.current_equity: float = float(self.settings["accountEquity"])
        self.daily_realized_pnl_usd: float = 0.0
        self.weekly_realized_pnl_usd: float = 0.0
        self.trades_today_count: int = 0
        self.last_reset_day: str = _utc_day_key()
        self.last_reset_week: str = _utc_week_key()

    def _check_date_rollover(self, now_ms: int | None = None) -> None:
        day_key = _utc_day_key(now_ms)
        week_key = _utc_week_key(now_ms)
        if day_key != self.last_reset_day:
            self.daily_realized_pnl_usd = 0.0
            self.trades_today_count = 0
            self.last_reset_day = day_key
        if week_key != self.last_reset_week:
            self.weekly_realized_pnl_usd = 0.0
            self.last_reset_week = week_key

    def export_state(self) -> dict[str, Any]:
        self._check_date_rollover()
        return {
            "settings": copy.deepcopy(self.settings),
            "currentEquity": round(self.current_equity, 2),
            "dailyRealizedPnlUsd": round(self.daily_realized_pnl_usd, 2),
            "weeklyRealizedPnlUsd": round(self.weekly_realized_pnl_usd, 2),
            "tradesTodayCount": int(self.trades_today_count),
            "lastResetDay": self.last_reset_day,
            "lastResetWeek": self.last_reset_week,
        }

    def hydrate_state(self, state: dict[str, Any] | None) -> None:
        if not state or not isinstance(state, dict):
            return
        if isinstance(state.get("settings"), dict):
            self.settings = {**self.settings, **state["settings"]}
        eq = state.get("currentEquity")
        if isinstance(eq, (int, float)) and math.isfinite(eq) and eq > 0:
            self.current_equity = float(eq)
        dpnl = state.get("dailyRealizedPnlUsd")
        if isinstance(dpnl, (int, float)) and math.isfinite(dpnl):
            self.daily_realized_pnl_usd = float(dpnl)
        wpnl = state.get("weeklyRealizedPnlUsd")
        if isinstance(wpnl, (int, float)) and math.isfinite(wpnl):
            self.weekly_realized_pnl_usd = float(wpnl)
        tcnt = state.get("tradesTodayCount")
        if isinstance(tcnt, (int, float)) and math.isfinite(tcnt):
            self.trades_today_count = int(tcnt)
        if state.get("lastResetDay"):
            self.last_reset_day = str(state["lastResetDay"])
        if state.get("lastResetWeek"):
            self.last_reset_week = str(state["lastResetWeek"])
        self._check_date_rollover()

    def get_settings(self) -> dict[str, Any]:
        return copy.deepcopy(self.settings)

    def get_current_equity(self) -> float:
        return round(self.current_equity, 2)

    def update_settings(self, patch: dict[str, Any]) -> dict[str, Any]:
        prev_base = float(self.settings.get("accountEquity", 10000.0))
        self.settings = {**self.settings, **patch}
        next_eq = patch.get("accountEquity")
        if (
            isinstance(next_eq, (int, float))
            and math.isfinite(next_eq)
            and next_eq >= 100
            and abs(self.current_equity - prev_base) < 0.01
        ):
            self.current_equity = float(next_eq)
        return copy.deepcopy(self.settings)

    def reset_account(self, starting_equity: float | None = None) -> None:
        eq = (
            float(starting_equity)
            if isinstance(starting_equity, (int, float))
            and math.isfinite(starting_equity)
            and starting_equity >= 100
            else float(self.settings["accountEquity"])
        )
        self.settings["accountEquity"] = eq
        self.current_equity = eq
        self.daily_realized_pnl_usd = 0.0
        self.weekly_realized_pnl_usd = 0.0
        self.trades_today_count = 0
        self.last_reset_day = _utc_day_key()
        self.last_reset_week = _utc_week_key()

    def engage_kill_switch(self, reason: str) -> None:
        self.settings["killSwitchEngaged"] = True
        self.settings["killSwitchReason"] = reason

    def disengage_kill_switch(self) -> None:
        self.settings["killSwitchEngaged"] = False
        self.settings.pop("killSwitchReason", None)

    def record_trade_opened(self) -> None:
        self._check_date_rollover()
        self.trades_today_count += 1

    def record_trade_closed(self, net_pnl_usd: float) -> None:
        self._check_date_rollover()
        self.daily_realized_pnl_usd += float(net_pnl_usd)
        self.weekly_realized_pnl_usd += float(net_pnl_usd)
        self.current_equity = max(0.0, self.current_equity + float(net_pnl_usd))

    def _build_rejection(self, reasons: list[str], warnings: list[str], now_ms: int) -> dict[str, Any]:
        return {
            "approved": False,
            "rejectionReasons": reasons,
            "warnings": warnings,
            "calculatedVolume": 0,
            "riskAmountUsd": 0,
            "riskPercent": 0,
            "estimatedSpreadCostUsd": 0,
            "estimatedCommissionUsd": 0,
            "estimatedSlippageUsd": 0,
            "plannedNetRR": 0,
            "totalOpenRiskAfterPercent": 0,
            "checkedAt": now_ms,
        }

    def evaluate_trade_risk(
        self,
        signal: dict[str, Any],
        open_positions: list[dict[str, Any]],
    ) -> dict[str, Any]:
        now_ms = int(time.time() * 1000)
        self._check_date_rollover(now_ms)
        rejection_reasons: list[str] = []
        warnings: list[str] = []

        if self.settings.get("killSwitchEngaged"):
            rejection_reasons.append(
                f"Emergency Kill Switch engaged: {self.settings.get('killSwitchReason') or 'Manual lock'}"
            )
            return self._build_rejection(rejection_reasons, warnings, now_ms)

        daily_limit = self.current_equity * (float(self.settings["maxDailyLossPercent"]) / 100.0)
        if self.daily_realized_pnl_usd <= -daily_limit and daily_limit > 0:
            rejection_reasons.append(
                f"Daily loss limit reached (-${abs(self.daily_realized_pnl_usd):.2f} vs limit -${daily_limit:.2f})"
            )

        weekly_limit = self.current_equity * (float(self.settings["maxWeeklyLossPercent"]) / 100.0)
        if self.weekly_realized_pnl_usd <= -weekly_limit and weekly_limit > 0:
            rejection_reasons.append(
                f"Weekly loss limit reached (-${abs(self.weekly_realized_pnl_usd):.2f})"
            )

        max_daily_trades = int(self.settings["maxDailyTrades"])
        if self.trades_today_count >= max_daily_trades:
            rejection_reasons.append(
                f"Max daily trades limit reached ({self.trades_today_count}/{max_daily_trades})"
            )

        same_symbol_open = sum(1 for p in open_positions if p.get("symbol") == signal.get("symbol"))
        max_per_inst = int(self.settings["maxOpenPositionsPerInstrument"])
        if same_symbol_open >= max_per_inst:
            rejection_reasons.append(
                f"Max open positions per instrument reached ({same_symbol_open}/{max_per_inst} for {signal.get('symbol')})"
            )

        primary_rr = float(signal.get("primaryRR", 0.0))
        min_planned_rr = float(self.settings["minPlannedNetRR"])
        if primary_rr < min_planned_rr:
            rejection_reasons.append(
                f"Planned R:R 1:{primary_rr:.2f} below minimum 1:{min_planned_rr}"
            )

        contract = get_contract_spec(signal["symbol"])
        risk_pct = min(
            float(self.settings["maxRiskPerTradePercent"]),
            float(self.settings["riskPerTradePercent"]),
        )
        risk_amount_usd = self.current_equity * (risk_pct / 100.0)

        entry_price = float(signal["entryPrice"])
        stop_loss = float(signal["stopLoss"])
        price_distance = abs(entry_price - stop_loss)
        if not math.isfinite(price_distance) or price_distance <= 0:
            rejection_reasons.append("Invalid entry price or stop-loss distance")
            return self._build_rejection(rejection_reasons, warnings, now_ms)

        ticks_at_risk = price_distance / float(contract["tickSize"])
        risk_per_lot = ticks_at_risk * float(contract["tickValuePerLot"])

        calc_vol = risk_amount_usd / risk_per_lot if risk_per_lot > 0 else float(contract["minVolume"])
        calc_vol = max(float(contract["minVolume"]), min(float(contract["maxVolume"]), calc_vol))
        step = float(contract["volumeStep"])
        calc_vol = round_to_step(calc_vol, step)
        calc_vol = max(float(contract["minVolume"]), round(calc_vol, 4))

        existing_open_risk_usd = sum(float(p.get("riskAmountUsd", 0.0)) for p in open_positions)
        total_open_risk_after_usd = existing_open_risk_usd + risk_amount_usd
        total_open_risk_after_pct = (
            (total_open_risk_after_usd / self.current_equity) * 100.0
            if self.current_equity > 0
            else 100.0
        )

        max_total_open_pct = float(self.settings["maxTotalOpenRiskPercent"])
        if total_open_risk_after_pct > max_total_open_pct:
            rejection_reasons.append(
                f"Total open risk {total_open_risk_after_pct:.2f}% would exceed max allowed {max_total_open_pct}%"
            )

        spread_cost = calc_vol * float(contract["contractSize"]) * entry_price * (float(contract["defaultSpreadBps"]) / 10000.0)
        commission_usd = calc_vol * float(contract["commissionPerLotUsd"])
        slippage_usd = calc_vol * price_distance * (float(contract["slippageBps"]) / 10000.0)

        return {
            "approved": len(rejection_reasons) == 0,
            "rejectionReasons": rejection_reasons,
            "warnings": warnings,
            "calculatedVolume": round(calc_vol, 3),
            "riskAmountUsd": round(risk_amount_usd, 2),
            "riskPercent": risk_pct,
            "estimatedSpreadCostUsd": round(spread_cost, 2),
            "estimatedCommissionUsd": round(commission_usd, 2),
            "estimatedSlippageUsd": round(slippage_usd, 2),
            "plannedNetRR": primary_rr,
            "totalOpenRiskAfterPercent": round(total_open_risk_after_pct, 2),
            "checkedAt": now_ms,
        }

    def get_account_snapshot(
        self, open_positions_count: int, total_open_risk_percent: float = 0.0
    ) -> dict[str, Any]:
        self._check_date_rollover()
        daily_loss_pct = (
            (abs(min(0.0, self.daily_realized_pnl_usd)) / self.current_equity) * 100.0
            if self.current_equity > 0
            else 0.0
        )
        weekly_loss_pct = (
            (abs(min(0.0, self.weekly_realized_pnl_usd)) / self.current_equity) * 100.0
            if self.current_equity > 0
            else 0.0
        )
        kill_engaged = bool(self.settings.get("killSwitchEngaged"))
        max_daily = float(self.settings["maxDailyLossPercent"])
        trading_locked = kill_engaged or daily_loss_pct >= max_daily
        lock_reasons: list[str] = []
        if kill_engaged:
            lock_reasons.append(f"Kill switch: {self.settings.get('killSwitchReason') or 'Engaged'}")
        if daily_loss_pct >= max_daily:
            lock_reasons.append(f"Daily loss limit reached ({daily_loss_pct:.2f}%)")

        return {
            "settings": copy.deepcopy(self.settings),
            "currentEquity": round(self.current_equity, 2),
            "openPositionsCount": int(open_positions_count),
            "totalOpenRiskPercent": round(float(total_open_risk_percent), 2),
            "dailyRealizedPnlUsd": round(self.daily_realized_pnl_usd, 2),
            "dailyLossPercent": round(daily_loss_pct, 2),
            "weeklyRealizedPnlUsd": round(self.weekly_realized_pnl_usd, 2),
            "weeklyLossPercent": round(weekly_loss_pct, 2),
            "tradesTodayCount": int(self.trades_today_count),
            "tradingLocked": trading_locked,
            "lockReasons": lock_reasons,
        }


class PaperAndJournalManager:
    """Thread-safe Paper Execution + Risk Engine + Trade Journal coordinator backed by AnalyticsRepository."""

    def __init__(self, repo: AnalyticsRepository) -> None:
        self.repo = repo
        self._lock = threading.RLock()
        self.risk_engine = CentralizedRiskEngine()
        self.risk_engine.hydrate_state(repo.load_risk_engine_state())

        self._orders: dict[str, dict[str, Any]] = {}
        self._positions: dict[str, dict[str, Any]] = {}
        self._idempotency_keys: set[str] = set()

        for ord_item in repo.get_all_paper_orders():
            self._orders[ord_item["id"]] = ord_item
            if ord_item.get("idempotencyKey"):
                self._idempotency_keys.add(ord_item["idempotencyKey"])
        for pos in repo.get_all_paper_positions():
            self._positions[pos["id"]] = pos

    def has_executed_signal(self, signal_id: str) -> bool:
        with self._lock:
            return f"idem:{signal_id}" in self._idempotency_keys

    def get_open_positions(self) -> list[dict[str, Any]]:
        with self._lock:
            return [
                copy.deepcopy(p)
                for p in self._positions.values()
                if p.get("status") in ("OPEN", "PARTIAL")
            ]

    def get_all_positions(self) -> list[dict[str, Any]]:
        with self._lock:
            return sorted(
                (copy.deepcopy(p) for p in self._positions.values()),
                key=lambda p: int(p.get("openedAt", 0)),
                reverse=True,
            )

    def get_orders(self) -> list[dict[str, Any]]:
        with self._lock:
            return sorted(
                (copy.deepcopy(o) for o in self._orders.values()),
                key=lambda o: int(o.get("createdAt", 0)),
                reverse=True,
            )

    def get_risk_snapshot(self) -> dict[str, Any]:
        with self._lock:
            open_positions = [
                p for p in self._positions.values() if p.get("status") in ("OPEN", "PARTIAL")
            ]
            total_risk_usd = sum(float(p.get("riskAmountUsd", 0.0)) for p in open_positions)
            eq = self.risk_engine.get_current_equity()
            total_risk_pct = (total_risk_usd / eq) * 100.0 if eq > 0 else 0.0
            return self.risk_engine.get_account_snapshot(len(open_positions), total_risk_pct)

    def update_risk_settings(self, raw_patch: dict[str, Any]) -> dict[str, Any]:
        def clamp_num(val: Any, lo: float, hi: float) -> float | None:
            if isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val):
                return min(hi, max(lo, float(val)))
            return None

        patch: dict[str, Any] = {}
        for key, lo, hi, as_int in (
            ("accountEquity", 100.0, 100_000_000.0, False),
            ("riskPerTradePercent", 0.05, 10.0, False),
            ("maxRiskPerTradePercent", 0.05, 15.0, False),
            ("maxTotalOpenRiskPercent", 0.1, 25.0, False),
            ("maxDailyLossPercent", 0.2, 25.0, False),
            ("maxOpenPositionsPerInstrument", 1.0, 10.0, True),
            ("minPlannedNetRR", 0.5, 10.0, False),
        ):
            v = clamp_num(raw_patch.get(key), lo, hi)
            if v is not None:
                patch[key] = int(round(v)) if as_int else v
        if isinstance(raw_patch.get("autoExecuteConfirmedSignals"), bool):
            patch["autoExecuteConfirmedSignals"] = raw_patch["autoExecuteConfirmedSignals"]

        with self._lock:
            self.risk_engine.update_settings(patch)
            self.repo.save_risk_engine_state(self.risk_engine.export_state())
            return self.get_risk_snapshot()

    def engage_kill_switch(self, reason: str) -> dict[str, Any]:
        with self._lock:
            self.risk_engine.engage_kill_switch(reason)
            self.repo.save_risk_engine_state(self.risk_engine.export_state())
            now = int(time.time() * 1000)
            self.repo.log_audit(
                {
                    "id": f"audit:{now}:{secrets.token_hex(2)}",
                    "category": "RISK",
                    "action": "KILL_SWITCH_ENGAGED",
                    "actor": "TerminalOperator",
                    "details": reason,
                    "severity": "critical",
                    "timestamp": now,
                }
            )
            return self.get_risk_snapshot()

    def disengage_kill_switch(self) -> dict[str, Any]:
        with self._lock:
            self.risk_engine.disengage_kill_switch()
            self.repo.save_risk_engine_state(self.risk_engine.export_state())
            now = int(time.time() * 1000)
            self.repo.log_audit(
                {
                    "id": f"audit:{now}:{secrets.token_hex(2)}",
                    "category": "RISK",
                    "action": "KILL_SWITCH_DISENGAGED",
                    "actor": "TerminalOperator",
                    "details": "Kill switch manually released",
                    "severity": "warning",
                    "timestamp": now,
                }
            )
            return self.get_risk_snapshot()

    def reset_account(self, starting_equity: float | None = None) -> dict[str, Any]:
        with self._lock:
            self._orders.clear()
            self._positions.clear()
            self._idempotency_keys.clear()
            self.repo.clear_paper_orders_and_positions()
            self.risk_engine.reset_account(starting_equity)
            self.repo.save_risk_engine_state(self.risk_engine.export_state())
            now = int(time.time() * 1000)
            self.repo.log_audit(
                {
                    "id": f"audit:{now}:{secrets.token_hex(2)}",
                    "category": "RISK",
                    "action": "PAPER_ACCOUNT_RESET",
                    "actor": "TerminalOperator",
                    "details": f"Paper trading account reset to ${self.risk_engine.get_current_equity()}",
                    "severity": "warning",
                    "timestamp": now,
                }
            )
            return {
                "positions": [],
                "orders": [],
                "riskSnapshot": self.get_risk_snapshot(),
            }

    def execute_signal(self, signal: dict[str, Any], current_price: float) -> dict[str, Any]:
        with self._lock:
            state = signal.get("state")
            if state in CLOSED_SIGNAL_STATES:
                return {
                    "success": False,
                    "rejectionReason": f"Signal is already closed ({state}) and cannot be executed",
                }

            idem_key = f"idem:{signal['id']}"
            if idem_key in self._idempotency_keys:
                return {
                    "success": False,
                    "rejectionReason": f"Paper trade already executed for signal {signal['symbol']} ({signal['entryTimeframe']})",
                }

            if not isinstance(current_price, (int, float)) or not math.isfinite(current_price) or current_price <= 0:
                return {"success": False, "rejectionReason": f"Invalid current market price ({current_price})"}

            is_buy = signal["direction"] == "BUY"
            stop_loss = float(signal["stopLoss"])
            if is_buy and current_price <= stop_loss:
                return {
                    "success": False,
                    "rejectionReason": f"Current market price ({current_price}) is already at or below BUY stop-loss ({stop_loss})",
                }
            if not is_buy and current_price >= stop_loss:
                return {
                    "success": False,
                    "rejectionReason": f"Current market price ({current_price}) is already at or above SELL stop-loss ({stop_loss})",
                }

            open_positions = [
                {"symbol": p["symbol"], "riskAmountUsd": p["riskAmountUsd"]}
                for p in self._positions.values()
                if p.get("status") in ("OPEN", "PARTIAL")
            ]
            approval = self.risk_engine.evaluate_trade_risk(signal, open_positions)
            if not approval["approved"]:
                return {"success": False, "rejectionReason": "; ".join(approval["rejectionReasons"])}

            now = int(time.time() * 1000)
            self._idempotency_keys.add(idem_key)

            contract = get_contract_spec(signal["symbol"])
            approved_volume = float(approval["calculatedVolume"])
            slip_bps = float(contract["slippageBps"])
            fill_price = (
                current_price * (1.0 + slip_bps / 10000.0)
                if is_buy
                else current_price * (1.0 - slip_bps / 10000.0)
            )
            order_id = f"ord:paper:{signal['id']}:{now}"
            position_id = f"pos:paper:{signal['id']}:{now}"
            spread_cost_usd = (
                approved_volume * float(contract["contractSize"]) * fill_price * (float(contract["defaultSpreadBps"]) / 10000.0)
            )
            commission_usd = approved_volume * float(contract["commissionPerLotUsd"])
            slippage_usd = abs(fill_price - current_price) * approved_volume * float(contract["contractSize"])
            total_fees_usd = round(commission_usd + spread_cost_usd, 2)

            take_profits = copy.deepcopy(signal.get("takeProfits") or [])
            order = {
                "id": order_id,
                "idempotencyKey": idem_key,
                "signalId": signal["id"],
                "strategyId": signal.get("strategyId") or "unknown",
                "strategyName": signal.get("strategyName") or "Strategy Signal",
                "strategyVersion": signal.get("strategyVersion") or "v1.0",
                "symbol": signal["symbol"],
                "timeframe": signal["entryTimeframe"],
                "direction": signal["direction"],
                "volume": approved_volume,
                "requestedPrice": current_price,
                "fillPrice": fill_price,
                "stopLoss": stop_loss,
                "takeProfits": take_profits,
                "plannedRR": signal["primaryRR"],
                "status": "FILLED",
                "spreadCostUsd": round(spread_cost_usd, 2),
                "commissionUsd": round(commission_usd, 2),
                "slippageUsd": round(slippage_usd, 2),
                "createdAt": now,
                "filledAt": now,
            }

            actual_risk_usd = round(
                abs(fill_price - stop_loss) * approved_volume * float(contract["contractSize"]),
                2,
            )

            position = {
                "id": position_id,
                "orderId": order_id,
                "signalId": signal["id"],
                "journalId": f"jnl:{position_id}",
                "strategyId": signal.get("strategyId") or "unknown",
                "strategyName": signal.get("strategyName") or "Strategy Signal",
                "strategyVersion": signal.get("strategyVersion") or "v1.0",
                "symbol": signal["symbol"],
                "timeframe": signal["entryTimeframe"],
                "direction": signal["direction"],
                "entryPrice": fill_price,
                "currentPrice": fill_price,
                "stopLoss": stop_loss,
                "initialStopLoss": stop_loss,
                "takeProfits": copy.deepcopy(take_profits),
                "volumeTotal": approved_volume,
                "volumeRemaining": approved_volume,
                "riskAmountUsd": actual_risk_usd,
                "unrealizedPnlUsd": -total_fees_usd,
                "realizedPnlUsd": 0.0,
                "realizedR": 0.0,
                "feesUsd": total_fees_usd,
                "slippageUsd": round(slippage_usd, 2),
                "status": "OPEN",
                "exitPrice": None,
                "exitReason": None,
                "openedAt": now,
                "closedAt": None,
            }

            self._orders[order_id] = order
            self._positions[position_id] = position
            self.risk_engine.record_trade_opened()

            self.repo.upsert_paper_order(order)
            self.repo.upsert_paper_position(position)
            self.repo.save_risk_engine_state(self.risk_engine.export_state())

            journal_entry = self._create_journal_entry_from_position(signal, position, now)
            self.repo.log_audit(
                {
                    "id": f"audit:{now}:{secrets.token_hex(2)}",
                    "category": "EXECUTION",
                    "action": "PAPER_TRADE_EXECUTED",
                    "actor": "TerminalTrader",
                    "details": f"Executed paper trade for signal {signal['id']} ({signal['symbol']} {signal['direction']} @ {position['entryPrice']})",
                    "severity": "info",
                    "timestamp": now,
                }
            )
            return {
                "success": True,
                "order": copy.deepcopy(order),
                "position": copy.deepcopy(position),
                "journalEntry": journal_entry,
            }

    def _realize_partial_leg(
        self,
        pos: dict[str, Any],
        exit_price: float,
        volume_to_close: float,
        contract_size: float,
    ) -> None:
        is_buy = pos["direction"] == "BUY"
        gross_pnl = (
            (exit_price - pos["entryPrice"] if is_buy else pos["entryPrice"] - exit_price)
            * volume_to_close
            * contract_size
        )
        fee_share = (
            pos["feesUsd"] * (volume_to_close / pos["volumeTotal"])
            if pos["volumeTotal"] > 0
            else 0.0
        )
        net_leg = gross_pnl - fee_share
        pos["volumeRemaining"] = round(max(0.0, pos["volumeRemaining"] - volume_to_close), 4)
        pos["realizedPnlUsd"] = round(pos["realizedPnlUsd"] + net_leg, 2)
        pos["realizedR"] = (
            round(pos["realizedPnlUsd"] / pos["riskAmountUsd"], 2)
            if pos["riskAmountUsd"] > 0
            else 0.0
        )

    def _close_remaining_volume(
        self,
        pos: dict[str, Any],
        exit_price: float,
        exit_reason: str,
        contract_size: float,
        now_ms: int,
    ) -> None:
        is_buy = pos["direction"] == "BUY"
        vol = float(pos["volumeRemaining"])
        gross_pnl = (
            (exit_price - pos["entryPrice"] if is_buy else pos["entryPrice"] - exit_price)
            * vol
            * contract_size
        )
        fee_share = pos["feesUsd"] * (vol / pos["volumeTotal"]) if pos["volumeTotal"] > 0 else 0.0
        net_leg = gross_pnl - fee_share

        pos["volumeRemaining"] = 0.0
        pos["currentPrice"] = exit_price
        pos["exitPrice"] = exit_price
        pos["exitReason"] = exit_reason
        pos["unrealizedPnlUsd"] = 0.0
        pos["realizedPnlUsd"] = round(pos["realizedPnlUsd"] + net_leg, 2)
        pos["realizedR"] = (
            round(pos["realizedPnlUsd"] / pos["riskAmountUsd"], 2)
            if pos["riskAmountUsd"] > 0
            else 0.0
        )
        pos["status"] = "CLOSED"
        pos["closedAt"] = now_ms

    def process_price_update(
        self, symbol: str, price_info: dict[str, Any], now_ms: int | None = None
    ) -> dict[str, Any]:
        now = int(now_ms if now_ms is not None else time.time() * 1000)
        with self._lock:
            updated: list[dict[str, Any]] = []
            closed: list[dict[str, Any]] = []
            synced_journal: list[dict[str, Any]] = []
            contract = get_contract_spec(symbol)
            contract_size = float(contract["contractSize"])
            slip_bps = float(contract["slippageBps"])
            tick_size = float(contract["tickSize"])
            vol_step = float(contract["volumeStep"])
            min_vol = float(contract["minVolume"])

            for pos in self._positions.values():
                if pos.get("symbol") != symbol or pos.get("status") not in ("OPEN", "PARTIAL"):
                    continue
                is_buy = pos["direction"] == "BUY"
                mark_price = price_info.get("bid" if is_buy else "ask")
                if mark_price is None:
                    mark_price = price_info.get("price")
                if not isinstance(mark_price, (int, float)) or not math.isfinite(mark_price) or mark_price <= 0:
                    continue
                mark_price = float(mark_price)

                low_val = price_info.get("low")
                high_val = price_info.get("high")
                check_low = min(mark_price, float(low_val)) if isinstance(low_val, (int, float)) else mark_price
                check_high = max(mark_price, float(high_val)) if isinstance(high_val, (int, float)) else mark_price
                pos["currentPrice"] = mark_price

                sl_hit = check_low <= pos["stopLoss"] if is_buy else check_high >= pos["stopLoss"]
                if sl_hit:
                    exit_slip = 1.0 + (slip_bps / 10000.0) * 0.5
                    exit_price = (
                        min(pos["stopLoss"], mark_price) / exit_slip
                        if is_buy
                        else max(pos["stopLoss"], mark_price) * exit_slip
                    )
                    is_be = abs(pos["stopLoss"] - pos["entryPrice"]) <= tick_size * 2.0
                    self._close_remaining_volume(
                        pos,
                        exit_price,
                        "BREAKEVEN_STOP" if is_be else "STOP_LOSS",
                        contract_size,
                        now,
                    )
                    self.risk_engine.record_trade_closed(pos["realizedPnlUsd"])
                    updated.append(pos)
                    closed.append(pos)
                    continue

                sorted_tps = sorted(pos.get("takeProfits") or [], key=lambda t: int(t.get("level", 1)))
                for idx, tp in enumerate(sorted_tps):
                    if tp.get("hit"):
                        continue
                    tp_price = float(tp["price"])
                    tp_hit = check_high >= tp_price if is_buy else check_low <= tp_price
                    if not tp_hit:
                        break
                    tp["hit"] = True
                    tp["hitTime"] = now
                    has_more = idx < len(sorted_tps) - 1
                    if not has_more:
                        self._close_remaining_volume(
                            pos,
                            tp_price,
                            f"TP{tp.get('level', idx + 1)}_FULL",
                            contract_size,
                            now,
                        )
                        self.risk_engine.record_trade_closed(pos["realizedPnlUsd"])
                        closed.append(pos)
                        break
                    half_vol = round(round((pos["volumeRemaining"] * 0.5) / vol_step) * vol_step, 4) if vol_step > 0 else round(pos["volumeRemaining"] * 0.5, 4)
                    rem_after = round(pos["volumeRemaining"] - half_vol, 4)
                    if half_vol >= min_vol and rem_after >= min_vol:
                        self._realize_partial_leg(pos, tp_price, half_vol, contract_size)
                    lvl = int(tp.get("level", idx + 1))
                    if lvl == 1:
                        if is_buy and pos["stopLoss"] < pos["entryPrice"]:
                            pos["stopLoss"] = pos["entryPrice"]
                        elif not is_buy and pos["stopLoss"] > pos["entryPrice"]:
                            pos["stopLoss"] = pos["entryPrice"]
                    elif lvl == 2 and sorted_tps:
                        tp1_price = float(sorted_tps[0]["price"])
                        if is_buy and pos["stopLoss"] < tp1_price:
                            pos["stopLoss"] = tp1_price
                        elif not is_buy and pos["stopLoss"] > tp1_price:
                            pos["stopLoss"] = tp1_price
                    pos["status"] = "PARTIAL"

                if pos["status"] in ("OPEN", "PARTIAL"):
                    gross_open = (
                        (mark_price - pos["entryPrice"] if is_buy else pos["entryPrice"] - mark_price)
                        * pos["volumeRemaining"]
                        * contract_size
                    )
                    rem_fee = (
                        pos["feesUsd"] * (pos["volumeRemaining"] / pos["volumeTotal"])
                        if pos["volumeTotal"] > 0
                        else 0.0
                    )
                    pos["unrealizedPnlUsd"] = round(gross_open - rem_fee, 2)

                updated.append(pos)

            for pos in updated:
                self.repo.upsert_paper_position(pos)
                j_entry = self._sync_position_to_journal(pos, now)
                if j_entry:
                    synced_journal.append(j_entry)

            if closed:
                self.repo.save_risk_engine_state(self.risk_engine.export_state())
                for c in closed:
                    sign = "+" if c["realizedPnlUsd"] >= 0 else ""
                    self.repo.log_audit(
                        {
                            "id": f"audit:{now}:{secrets.token_hex(2)}",
                            "category": "EXECUTION",
                            "action": "PAPER_TRADE_CLOSED",
                            "actor": "PaperExecutionEngine",
                            "details": f"Closed paper {c['symbol']} {c['direction']} via {c['exitReason']} @ {c['exitPrice']} | Net {sign}${c['realizedPnlUsd']} ({c['realizedR']}R)",
                            "severity": "info",
                            "timestamp": now,
                        }
                    )

            return {
                "updatedPositions": [copy.deepcopy(p) for p in updated],
                "closedPositions": [copy.deepcopy(p) for p in closed],
                "syncedJournal": synced_journal,
            }

    def close_position_manually(self, position_id: str, market_price: float) -> dict[str, Any]:
        with self._lock:
            pos = self._positions.get(position_id)
            if not pos:
                return {"success": False, "error": "Paper position not found"}
            if pos.get("status") not in ("OPEN", "PARTIAL"):
                return {"success": False, "error": f"Position is already {pos.get('status')}"}

            now = int(time.time() * 1000)
            contract = get_contract_spec(pos["symbol"])
            self._close_remaining_volume(
                pos,
                float(market_price),
                "MANUAL_CLOSE",
                float(contract["contractSize"]),
                now,
            )
            self.risk_engine.record_trade_closed(pos["realizedPnlUsd"])
            self.repo.upsert_paper_position(pos)
            self.repo.save_risk_engine_state(self.risk_engine.export_state())
            j_entry = self._sync_position_to_journal(pos, now)
            sign = "+" if pos["realizedPnlUsd"] >= 0 else ""
            self.repo.log_audit(
                {
                    "id": f"audit:{now}:{secrets.token_hex(2)}",
                    "category": "EXECUTION",
                    "action": "PAPER_TRADE_MANUAL_CLOSE",
                    "actor": "TerminalOperator",
                    "details": f"Manually closed {pos['symbol']} {pos['direction']} @ {pos['exitPrice']} ({sign}${pos['realizedPnlUsd']})",
                    "severity": "info",
                    "timestamp": now,
                }
            )
            return {
                "success": True,
                "position": copy.deepcopy(pos),
                "journalEntry": j_entry,
            }

    # --- Journal Helpers ---

    def _create_journal_entry_from_position(
        self, signal: dict[str, Any], position: dict[str, Any], now_ms: int
    ) -> dict[str, Any]:
        tps = signal.get("takeProfits") or []
        tp1 = tps[0]["price"] if len(tps) > 0 else position["entryPrice"] * (1.01 if signal["direction"] == "BUY" else 0.99)
        tp2 = tps[1]["price"] if len(tps) > 1 else None
        tp3 = tps[2]["price"] if len(tps) > 2 else None
        reasons = signal.get("confluenceReasons") or []
        entry = {
            "id": position.get("journalId") or f"jnl:{position['id']}",
            "signalId": signal["id"],
            "executionId": position["orderId"],
            "positionId": position["id"],
            "symbol": signal["symbol"],
            "timeframe": signal["entryTimeframe"],
            "direction": signal["direction"],
            "strategyId": signal.get("strategyId") or "unknown",
            "strategyName": signal.get("strategyName") or "Strategy Signal",
            "strategyVersion": signal.get("strategyVersion") or "v1.0",
            "marketRegime": signal.get("marketRegime") or "Transitional",
            "entryPrice": position["entryPrice"],
            "exitPrice": position.get("exitPrice"),
            "stopLoss": position["stopLoss"],
            "takeProfit1": tp1,
            "takeProfit2": tp2,
            "takeProfit3": tp3,
            "volume": position["volumeTotal"],
            "riskAmountUsd": position["riskAmountUsd"],
            "realizedPnlUsd": position["realizedPnlUsd"],
            "realizedR": position["realizedR"],
            "feesUsd": position["feesUsd"],
            "status": position["status"],
            "outcome": _derive_journal_outcome(position),
            "entryReason": signal.get("generationSummary") or (reasons[0] if reasons else "Strategy signal execution"),
            "exitReason": position.get("exitReason"),
            "reflectionNotes": "",
            "lessonsLearned": "",
            "tags": [signal["symbol"], signal["direction"], signal.get("strategyName") or "Strategy"],
            "rating": None,
            "executedAt": position["openedAt"],
            "closedAt": position.get("closedAt"),
            "updatedAt": now_ms,
        }
        self.repo.upsert_journal_entry(entry)
        return entry

    def _sync_position_to_journal(self, position: dict[str, Any], now_ms: int) -> dict[str, Any] | None:
        jid = position.get("journalId") or f"jnl:{position['id']}"
        existing = self.repo.get_journal_entry_by_id(jid)
        if not existing:
            return None
        existing["exitPrice"] = position.get("exitPrice")
        existing["stopLoss"] = position["stopLoss"]
        existing["realizedPnlUsd"] = position["realizedPnlUsd"]
        existing["realizedR"] = position["realizedR"]
        existing["feesUsd"] = position["feesUsd"]
        existing["status"] = position["status"]
        existing["outcome"] = _derive_journal_outcome(position)
        existing["exitReason"] = position.get("exitReason")
        existing["closedAt"] = position.get("closedAt")
        existing["updatedAt"] = now_ms
        self.repo.upsert_journal_entry(existing)
        return existing

    def get_journal_entries(self) -> list[dict[str, Any]]:
        return self.repo.get_all_journal_entries()

    def update_journal_entry(self, entry_id: str, updates: dict[str, Any]) -> dict[str, Any] | None:
        entry = self.repo.get_journal_entry_by_id(entry_id)
        if not entry:
            return None
        if "reflectionNotes" in updates and isinstance(updates["reflectionNotes"], str):
            entry["reflectionNotes"] = updates["reflectionNotes"]
        if "lessonsLearned" in updates and isinstance(updates["lessonsLearned"], str):
            entry["lessonsLearned"] = updates["lessonsLearned"]
        if "tags" in updates and isinstance(updates["tags"], list):
            entry["tags"] = [str(t) for t in updates["tags"]]
        if "rating" in updates:
            entry["rating"] = updates["rating"]
        entry["updatedAt"] = int(time.time() * 1000)
        self.repo.upsert_journal_entry(entry)
        return entry

    def delete_journal_entry(self, entry_id: str) -> bool:
        return self.repo.delete_journal_entry(entry_id)

    def clear_journal_entries(self) -> int:
        return self.repo.delete_all_journal_entries()
