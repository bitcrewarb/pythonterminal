"""
MetaTrader 5 Demo Bridge & Automated Trade Manager (Python Primary Backend).

Handles EA heartbeats, tick ingestion, position reconciliation, command queueing,
acknowledgements, Demo-only enforcement, partial closes, breakeven moves,
TP1 trailing, and dynamic FIXED_R / ATR_MULTIPLE trailing stops.
"""

from __future__ import annotations

import copy
import math
import os
import secrets
import threading
import time
from typing import Any

from constants import (
    INSTRUMENT_CONTRACT_SPECS,
    clone_default_mt5_settings,
    floor_to_step,
    get_contract_spec,
    round_to_step,
)
from db import AnalyticsRepository

CLOSED_SIGNAL_STATES = frozenset(["TP3_HIT", "STOPPED", "INVALIDATED", "EXPIRED", "CANCELLED"])


def normalize_mt5_symbol(raw: str) -> str | None:
    clean = raw.strip().upper()
    for sym, spec in INSTRUMENT_CONTRACT_SPECS.items():
        aliases = [a.upper() for a in spec["defaultBrokerAliases"]]
        if clean == sym or clean in aliases or clean.startswith(sym):
            return sym
    if "XAU" in clean or "GOLD" in clean:
        return "XAUUSD"
    if "XAG" in clean or "SILVER" in clean:
        return "XAGUSD"
    if "BTC" in clean:
        return "BTCUSDT"
    if "ETH" in clean:
        return "ETHUSDT"
    return None


def _clamp_num(val: Any, fallback: float, lo: float, hi: float) -> float:
    if isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val):
        return min(hi, max(lo, float(val)))
    return fallback


def sanitize_mt5_execution_settings(raw: dict[str, Any], base: dict[str, Any] | None = None) -> dict[str, Any]:
    prev = copy.deepcopy(base if base is not None else clone_default_mt5_settings())
    mapping_raw = raw.get("symbolMapping") if isinstance(raw.get("symbolMapping"), dict) else {}
    prev_map = prev["symbolMapping"]

    allowed = raw.get("allowedSymbols")
    if isinstance(allowed, list) and len(allowed) > 0:
        allowed_symbols = [
            s for s in allowed if s in ("XAUUSD", "XAGUSD", "BTCUSDT", "ETHUSDT")
        ] or list(prev["allowedSymbols"])
    else:
        allowed_symbols = list(prev["allowedSymbols"])

    max_lot = round(_clamp_num(raw.get("maxLotSize"), float(prev["maxLotSize"]), 0.01, 5.0), 3)
    fixed_lot = min(max_lot, round(_clamp_num(raw.get("fixedLotSize"), float(prev["fixedLotSize"]), 0.001, 2.0), 3))

    init_tp = raw.get("initialTpLevel")
    initial_tp_level = init_tp if init_tp in (1, 2, 3) else int(prev["initialTpLevel"])

    be_trig = raw.get("breakevenTrigger")
    breakeven_trigger = be_trig if be_trig in ("TP1_HIT", "R_MULTIPLE") else prev["breakevenTrigger"]

    tr_mode = raw.get("trailingMode")
    trailing_mode = tr_mode if tr_mode in ("OFF", "TP_STEP", "FIXED_R", "ATR_MULTIPLE") else prev["trailingMode"]

    sizing_mode = "FIXED_LOT" if raw.get("sizingMode") == "FIXED_LOT" else (
        "RISK_PERCENT" if raw.get("sizingMode") == "RISK_PERCENT" else prev["sizingMode"]
    )

    return {
        "enabled": raw["enabled"] if isinstance(raw.get("enabled"), bool) else prev["enabled"],
        "autoExecuteSignals": raw["autoExecuteSignals"] if isinstance(raw.get("autoExecuteSignals"), bool) else prev["autoExecuteSignals"],
        "demoAccountOnly": raw["demoAccountOnly"] if isinstance(raw.get("demoAccountOnly"), bool) else prev["demoAccountOnly"],
        "allowWatchingSignals": raw["allowWatchingSignals"] if isinstance(raw.get("allowWatchingSignals"), bool) else prev["allowWatchingSignals"],
        "minSignalScore": int(round(_clamp_num(raw.get("minSignalScore"), float(prev["minSignalScore"]), 50, 99))),
        "allowedSymbols": allowed_symbols,
        "sizingMode": sizing_mode,
        "riskPercentPerTrade": round(_clamp_num(raw.get("riskPercentPerTrade"), float(prev["riskPercentPerTrade"]), 0.05, 5.0), 2),
        "fixedLotSize": fixed_lot,
        "maxLotSize": max_lot,
        "maxOpenPositionsTotal": int(round(_clamp_num(raw.get("maxOpenPositionsTotal"), float(prev["maxOpenPositionsTotal"]), 1, 20))),
        "maxOpenPositionsPerSymbol": int(round(_clamp_num(raw.get("maxOpenPositionsPerSymbol"), float(prev["maxOpenPositionsPerSymbol"]), 1, 5))),
        "magicNumber": int(round(_clamp_num(raw.get("magicNumber"), float(prev["magicNumber"]), 1, 99999999))),
        "deviationPoints": int(round(_clamp_num(raw.get("deviationPoints"), float(prev["deviationPoints"]), 5, 500))),
        "symbolMapping": {
            "XAUUSD": str(mapping_raw["XAUUSD"]).strip() if isinstance(mapping_raw.get("XAUUSD"), str) and mapping_raw["XAUUSD"].strip() else prev_map["XAUUSD"],
            "XAGUSD": str(mapping_raw["XAGUSD"]).strip() if isinstance(mapping_raw.get("XAGUSD"), str) and mapping_raw["XAGUSD"].strip() else prev_map["XAGUSD"],
            "BTCUSDT": str(mapping_raw["BTCUSDT"]).strip() if isinstance(mapping_raw.get("BTCUSDT"), str) and mapping_raw["BTCUSDT"].strip() else prev_map["BTCUSDT"],
            "ETHUSDT": str(mapping_raw["ETHUSDT"]).strip() if isinstance(mapping_raw.get("ETHUSDT"), str) and mapping_raw["ETHUSDT"].strip() else prev_map["ETHUSDT"],
        },
        "initialTpLevel": initial_tp_level,
        "partialCloseEnabled": raw["partialCloseEnabled"] if isinstance(raw.get("partialCloseEnabled"), bool) else prev["partialCloseEnabled"],
        "tp1ClosePercent": int(round(_clamp_num(raw.get("tp1ClosePercent"), float(prev["tp1ClosePercent"]), 0, 90))),
        "tp2ClosePercent": int(round(_clamp_num(raw.get("tp2ClosePercent"), float(prev["tp2ClosePercent"]), 0, 90))),
        "moveSlToBreakeven": raw["moveSlToBreakeven"] if isinstance(raw.get("moveSlToBreakeven"), bool) else prev["moveSlToBreakeven"],
        "breakevenTrigger": breakeven_trigger,
        "breakevenTriggerR": round(_clamp_num(raw.get("breakevenTriggerR"), float(prev["breakevenTriggerR"]), 0.3, 5.0), 2),
        "breakevenOffsetPoints": int(round(_clamp_num(raw.get("breakevenOffsetPoints"), float(prev["breakevenOffsetPoints"]), 0, 500))),
        "trailSlToTp1OnTp2": raw["trailSlToTp1OnTp2"] if isinstance(raw.get("trailSlToTp1OnTp2"), bool) else prev["trailSlToTp1OnTp2"],
        "trailingMode": trailing_mode,
        "trailingActivationR": round(_clamp_num(raw.get("trailingActivationR"), float(prev["trailingActivationR"]), 0.3, 10.0), 2),
        "trailingDistanceR": round(_clamp_num(raw.get("trailingDistanceR"), float(prev["trailingDistanceR"]), 0.1, 5.0), 2),
        "trailingAtrMultiplier": round(_clamp_num(raw.get("trailingAtrMultiplier"), float(prev["trailingAtrMultiplier"]), 0.3, 5.0), 2),
        "trailingMinStepPoints": int(round(_clamp_num(raw.get("trailingMinStepPoints"), float(prev["trailingMinStepPoints"]), 5, 500))),
    }


class MT5BridgeManager:
    def __init__(self, repo: AnalyticsRepository) -> None:
        self.repo = repo
        self._lock = threading.RLock()

        saved_settings = repo.load_mt5_execution_settings()
        self._settings = (
            sanitize_mt5_execution_settings(saved_settings)
            if saved_settings
            else clone_default_mt5_settings()
        )
        self._commands: dict[str, dict[str, Any]] = {}
        self._trades: dict[str, dict[str, Any]] = {}
        self._ticks_map: dict[str, dict[str, Any]] = {}

        for cmd in reversed(repo.get_mt5_trade_commands(120)):
            self._commands[cmd["id"]] = cmd
        for tr in reversed(repo.get_all_mt5_managed_trades()):
            self._trades[tr["id"]] = tr

        saved_snap = repo.load_mt5_bridge_snapshot()
        if saved_snap:
            self._status = {
                **saved_snap,
                "connected": False,
                "statusLabel": "STALE" if float(saved_snap.get("lastHeartbeat", 0)) > 0 else "DISCONNECTED",
                "paperMode": True,
                "requiresApiToken": bool(os.environ.get("TERMINAL_API_TOKEN")),
                "openPositions": list(saved_snap.get("openPositions") or []),
                "syncedTicks": list(saved_snap.get("syncedTicks") or []),
            }
        else:
            self._status = {
                "connected": False,
                "statusLabel": "DISCONNECTED",
                "latencyMs": 0,
                "lastHeartbeat": 0,
                "lastTickAt": None,
                "messagesReceived": 0,
                "paperMode": True,
                "requiresApiToken": bool(os.environ.get("TERMINAL_API_TOKEN")),
                "openPositions": [],
                "syncedTicks": [],
                "lastError": None,
            }
        for t in self._status["syncedTicks"]:
            if isinstance(t, dict) and t.get("rawSymbol"):
                self._ticks_map[str(t["rawSymbol"])] = t
        self._last_broadcast_at = 0

    def get_settings(self) -> dict[str, Any]:
        with self._lock:
            return copy.deepcopy(self._settings)

    def update_settings(self, patch: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            self._settings = sanitize_mt5_execution_settings(patch, self._settings)
            self.repo.save_mt5_execution_settings(self._settings)
            return copy.deepcopy(self._settings)

    def get_status(self) -> dict[str, Any]:
        with self._lock:
            now = int(time.time() * 1000)
            last_hb = int(self._status.get("lastHeartbeat") or 0)
            age_ms = now - last_hb if last_hb > 0 else float("inf")
            connected = age_ms <= 20_000
            status_label = "CONNECTED" if connected else ("STALE" if last_hb > 0 else "DISCONNECTED")
            return {
                **copy.deepcopy(self._status),
                "connected": connected,
                "statusLabel": status_label,
                "paperMode": True,
                "requiresApiToken": bool(os.environ.get("TERMINAL_API_TOKEN")),
            }

    def get_managed_trades(self) -> list[dict[str, Any]]:
        with self._lock:
            return sorted(
                (copy.deepcopy(t) for t in self._trades.values()),
                key=lambda t: int(t.get("openedAt", 0)),
                reverse=True,
            )

    def get_active_managed_trades(self) -> list[dict[str, Any]]:
        with self._lock:
            return [
                copy.deepcopy(t)
                for t in self._trades.values()
                if t.get("status") in ("QUEUED", "OPEN", "PARTIAL")
            ]

    def get_commands(self, limit: int = 80) -> list[dict[str, Any]]:
        with self._lock:
            return sorted(
                (copy.deepcopy(c) for c in self._commands.values()),
                key=lambda c: int(c.get("createdAt", 0)),
                reverse=True,
            )[:limit]

    def get_execution_overview(self) -> dict[str, Any]:
        with self._lock:
            return {
                "settings": self.get_settings(),
                "managedTrades": self.get_managed_trades(),
                "commands": self.get_commands(100),
                "mt5Status": self.get_status(),
            }

    def has_active_or_executed_signal(self, signal_id: str) -> bool:
        with self._lock:
            for tr in self._trades.values():
                if tr.get("signalId") == signal_id and tr.get("status") != "FAILED":
                    return True
            return False

    def _has_in_flight_command(self, trade_id: str, cmd_type: str) -> bool:
        for c in self._commands.values():
            if c.get("managedTradeId") == trade_id and c.get("type") == cmd_type and c.get("status") in ("PENDING", "DISPATCHED"):
                return True
        return False

    def _enqueue_trade_command(
        self,
        trade: dict[str, Any],
        cmd_type: str,
        reason: str,
        now_ms: int,
        volume: float | None = None,
        stop_loss: float | None = None,
        take_profit: float | None = None,
    ) -> dict[str, Any]:
        cmd = {
            "id": f"mt5cmd:{cmd_type.lower()}:{now_ms}:{secrets.token_hex(2)}",
            "type": cmd_type,
            "symbol": trade["symbol"],
            "brokerSymbol": trade["brokerSymbol"],
            "side": trade["direction"],
            "volume": volume,
            "stopLoss": stop_loss,
            "takeProfit": take_profit,
            "deviationPoints": self._settings["deviationPoints"],
            "magic": self._settings["magicNumber"],
            "mt5Ticket": trade.get("mt5Ticket"),
            "signalId": trade.get("signalId"),
            "managedTradeId": trade["id"],
            "reason": reason,
            "comment": f"GBT_{cmd_type[:4]}",
            "status": "PENDING",
            "createdAt": now_ms,
        }
        self._commands[cmd["id"]] = cmd
        return cmd

    def _trim_commands(self) -> None:
        if len(self._commands) <= 250:
            return
        ordered = sorted(self._commands.values(), key=lambda c: int(c.get("createdAt", 0)), reverse=True)
        self._commands = {c["id"]: c for c in ordered[:250]}

    def dispatch_signal_trade(
        self,
        signal: dict[str, Any],
        current_price: float,
        is_auto: bool = False,
        now_ms: int | None = None,
    ) -> dict[str, Any]:
        now = int(now_ms if now_ms is not None else time.time() * 1000)
        with self._lock:
            status = self.get_status()
            if not self._settings.get("enabled"):
                return {"success": False, "rejectionReason": "MT5 Auto-Execution Bridge is disabled. Enable it in MT5 Execution settings."}
            if not status.get("connected"):
                return {"success": False, "rejectionReason": "MT5 Terminal EA is not connected. Attach GoldBtcTerminalBridge.mq5 first."}
            if self._settings.get("demoAccountOnly") and status.get("tradeMode") != "DEMO":
                mode = status.get("tradeMode") or "UNKNOWN"
                return {
                    "success": False,
                    "rejectionReason": f"Safety Lock: MT5 account tradeMode is {mode}. Demo-Only enforcement blocks non-DEMO accounts.",
                }
            if CLOSED_SIGNAL_STATES.__contains__(signal.get("state")):
                return {"success": False, "rejectionReason": f"Signal is closed ({signal.get('state')}) and cannot be executed."}
            if not self._settings.get("allowWatchingSignals") and signal.get("state") == "WATCHING":
                return {"success": False, "rejectionReason": "Signal is WATCHING; MT5 execution requires Confirmed or Active signals."}
            if float(signal.get("score", 0)) < float(self._settings.get("minSignalScore", 75)):
                return {
                    "success": False,
                    "rejectionReason": f"Signal score {signal.get('score')}/100 is below minimum threshold ({self._settings.get('minSignalScore')}).",
                }
            if signal["symbol"] not in self._settings.get("allowedSymbols", []):
                return {"success": False, "rejectionReason": f"Symbol {signal['symbol']} is disabled in MT5 execution settings."}
            if self.has_active_or_executed_signal(signal["id"]):
                return {"success": False, "rejectionReason": f"MT5 trade already queued/executed for signal {signal['symbol']} ({signal['entryTimeframe']})."}

            active_trades = [t for t in self._trades.values() if t.get("status") in ("QUEUED", "OPEN", "PARTIAL")]
            if len(active_trades) >= int(self._settings["maxOpenPositionsTotal"]):
                return {
                    "success": False,
                    "rejectionReason": f"Max total MT5 open positions reached ({len(active_trades)}/{self._settings['maxOpenPositionsTotal']}).",
                }
            same_sym = sum(1 for t in active_trades if t.get("symbol") == signal["symbol"])
            if same_sym >= int(self._settings["maxOpenPositionsPerSymbol"]):
                return {
                    "success": False,
                    "rejectionReason": f"Max open MT5 positions for {signal['symbol']} reached ({same_sym}/{self._settings['maxOpenPositionsPerSymbol']}).",
                }

            is_buy = signal["direction"] == "BUY"
            stop_loss = float(signal["stopLoss"])
            if not isinstance(current_price, (int, float)) or not math.isfinite(current_price) or current_price <= 0:
                return {"success": False, "rejectionReason": "Valid live market price unavailable for MT5 execution."}
            if is_buy and current_price <= stop_loss:
                return {"success": False, "rejectionReason": f"Current price ({current_price}) is already below BUY Stop Loss ({stop_loss})."}
            if not is_buy and current_price >= stop_loss:
                return {"success": False, "rejectionReason": f"Current price ({current_price}) is already above SELL Stop Loss ({stop_loss})."}

            spec = get_contract_spec(signal["symbol"])
            tick_size = float(spec["tickSize"])
            vol_step = float(spec["volumeStep"])
            min_vol = float(spec["minVolume"])
            max_vol = float(spec["maxVolume"])
            sl_dist = abs(current_price - stop_loss)

            mt5_quote = next((q for q in status.get("syncedTicks", []) if q.get("normalizedSymbol") == signal["symbol"]), None)
            if mt5_quote and float(mt5_quote.get("bid", 0)) > 0 and float(mt5_quote.get("ask", 0)) > 0:
                spread = float(mt5_quote["ask"]) - float(mt5_quote["bid"])
                if spread > sl_dist * 0.45:
                    return {
                        "success": False,
                        "rejectionReason": f"MT5 spread ({spread:.4f}) is too wide relative to stop distance ({sl_dist:.4f}).",
                    }

            if self._settings["sizingMode"] == "FIXED_LOT":
                volume = float(self._settings["fixedLotSize"])
            else:
                acct_eq = float(status.get("equity") or status.get("balance") or 10000.0)
                risk_usd = acct_eq * (float(self._settings["riskPercentPerTrade"]) / 100.0)
                ticks_at_risk = sl_dist / tick_size
                risk_per_lot = ticks_at_risk * float(spec["tickValuePerLot"])
                volume = risk_usd / risk_per_lot if risk_per_lot > 0 else min_vol

            volume = min(float(self._settings["maxLotSize"]), max_vol, volume)
            volume = max(min_vol, floor_to_step(volume, vol_step))

            broker_sym = (self._settings.get("symbolMapping") or {}).get(signal["symbol"]) or signal["symbol"]
            tps = signal.get("takeProfits") or []
            tp1 = round_to_step(float(tps[0]["price"]), tick_size) if len(tps) > 0 else round_to_step(
                current_price + sl_dist * 1.5 if is_buy else current_price - sl_dist * 1.5, tick_size
            )
            tp2 = round_to_step(float(tps[1]["price"]), tick_size) if len(tps) > 1 else None
            tp3 = round_to_step(float(tps[2]["price"]), tick_size) if len(tps) > 2 else None
            init_lvl = int(self._settings.get("initialTpLevel", 3))
            broker_tp = tp1 if init_lvl == 1 else ((tp2 or tp1) if init_lvl == 2 else (tp3 or tp2 or tp1))
            rounded_sl = round_to_step(stop_loss, tick_size)

            trade_id = f"mt5tr:{signal['id']}:{now}"
            cmd_id = f"mt5cmd:open:{now}:{secrets.token_hex(2)}"
            mode_tag = "AUTO" if is_auto else "MANUAL"
            strat_name = signal.get("strategyName") or "Strategy"

            managed_trade = {
                "id": trade_id,
                "signalId": signal["id"],
                "symbol": signal["symbol"],
                "brokerSymbol": broker_sym,
                "timeframe": signal["entryTimeframe"],
                "direction": signal["direction"],
                "strategyName": strat_name,
                "status": "QUEUED",
                "entryPrice": current_price,
                "currentPrice": current_price,
                "initialStopLoss": rounded_sl,
                "currentStopLoss": rounded_sl,
                "brokerTakeProfit": broker_tp,
                "tp1Price": tp1,
                "tp2Price": tp2,
                "tp3Price": tp3,
                "initialVolume": volume,
                "openVolume": volume,
                "tp1Done": False,
                "tp2Done": False,
                "breakevenDone": False,
                "slAtTp1Done": False,
                "highestFavorablePrice": current_price,
                "unrealizedProfit": 0.0,
                "lastManagementNote": f"{mode_tag} queued -> MT5 {broker_sym} ({volume} lot)",
                "openedAt": now,
                "closedAt": None,
            }

            open_cmd = {
                "id": cmd_id,
                "type": "OPEN_ORDER",
                "symbol": signal["symbol"],
                "brokerSymbol": broker_sym,
                "side": signal["direction"],
                "volume": volume,
                "stopLoss": rounded_sl,
                "takeProfit": broker_tp,
                "deviationPoints": self._settings["deviationPoints"],
                "magic": self._settings["magicNumber"],
                "signalId": signal["id"],
                "managedTradeId": trade_id,
                "reason": f"{mode_tag} {strat_name} ({signal.get('score')}/100)",
                "comment": f"GBT_{signal['entryTimeframe']}",
                "status": "PENDING",
                "createdAt": now,
            }

            self._trades[trade_id] = managed_trade
            self._commands[cmd_id] = open_cmd
            self._trim_commands()
            self.repo.upsert_mt5_managed_trade(managed_trade)
            self.repo.upsert_mt5_trade_command(open_cmd)
            self.repo.log_audit(
                {
                    "id": f"audit:{now}:{secrets.token_hex(2)}",
                    "category": "MT5_EXECUTION",
                    "action": "MT5_SIGNAL_AUTO_QUEUED" if is_auto else "MT5_SIGNAL_MANUAL_QUEUED",
                    "actor": "MT5AutoTrader" if is_auto else "TerminalOperator",
                    "details": f"Queued {open_cmd['side']} {open_cmd['brokerSymbol']} ({open_cmd['volume']} lot) for signal {signal['id']}",
                    "severity": "info",
                    "timestamp": now,
                }
            )
            return {"success": True, "trade": copy.deepcopy(managed_trade), "command": copy.deepcopy(open_cmd)}

    def collect_pending_commands(self, now_ms: int | None = None) -> list[dict[str, Any]]:
        now = int(now_ms if now_ms is not None else time.time() * 1000)
        with self._lock:
            commands_to_send: list[dict[str, Any]] = []
            expired: list[dict[str, Any]] = []
            updated_trades: list[dict[str, Any]] = []

            for cmd in self._commands.values():
                if cmd.get("status") == "DISPATCHED" and now - int(cmd.get("dispatchedAt") or cmd["createdAt"]) > 60_000:
                    cmd["status"] = "EXPIRED"
                    cmd["completedAt"] = now
                    cmd["errorMessage"] = "MT5 EA acknowledgement timeout (60s)"
                    expired.append(cmd)
                    if cmd["type"] == "OPEN_ORDER" and cmd.get("managedTradeId"):
                        tr = self._trades.get(cmd["managedTradeId"])
                        if tr and tr.get("status") == "QUEUED":
                            tr["status"] = "FAILED"
                            tr["closedAt"] = now
                            tr["lastManagementNote"] = "Order acknowledgement timed out (60s)"
                            updated_trades.append(tr)
                    continue

                if cmd.get("status") == "PENDING":
                    cmd["status"] = "DISPATCHED"
                    cmd["dispatchedAt"] = now
                    commands_to_send.append(cmd)

            for c in commands_to_send + expired:
                self.repo.upsert_mt5_trade_command(c)
            for tr in updated_trades:
                self.repo.upsert_mt5_managed_trade(tr)
            return [copy.deepcopy(c) for c in commands_to_send]

    def _process_command_ack(self, ack: dict[str, Any], now_ms: int) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        cmd = self._commands.get(ack["commandId"])
        if not cmd:
            return (None, None)
        cmd["completedAt"] = now_ms
        cmd["retcode"] = ack.get("retcode")
        cmd["errorMessage"] = ack.get("errorMessage")

        if not ack.get("success"):
            cmd["status"] = "FAILED"
            tr = self._trades.get(cmd.get("managedTradeId") or "")
            if tr and cmd["type"] == "OPEN_ORDER" and tr.get("status") == "QUEUED":
                tr["status"] = "FAILED"
                tr["closedAt"] = now_ms
                tr["lastManagementNote"] = ack.get("errorMessage") or f"MT5 retcode {ack.get('retcode', 'ERR')}"
            elif tr:
                tr["lastManagementNote"] = f"{cmd['type']} failed: {ack.get('errorMessage') or ack.get('retcode') or 'error'}"
            return (cmd, tr)

        cmd["status"] = "EXECUTED"
        tr = self._trades.get(cmd.get("managedTradeId") or "")
        if not tr:
            return (cmd, None)

        if cmd["type"] == "OPEN_ORDER":
            if ack.get("ticket"):
                tr["mt5Ticket"] = str(ack["ticket"])
            if isinstance(ack.get("executedPrice"), (int, float)) and ack["executedPrice"] > 0:
                tr["entryPrice"] = float(ack["executedPrice"])
                tr["currentPrice"] = float(ack["executedPrice"])
                tr["highestFavorablePrice"] = float(ack["executedPrice"])
            if isinstance(ack.get("executedVolume"), (int, float)) and ack["executedVolume"] > 0:
                tr["initialVolume"] = float(ack["executedVolume"])
                tr["openVolume"] = float(ack["executedVolume"])
            tr["status"] = "OPEN"
            tr["lastManagementNote"] = f"Filled on MT5 Demo #{tr.get('mt5Ticket') or ''} @ {tr['entryPrice']}"
        elif cmd["type"] == "MODIFY_SLTP":
            if isinstance(cmd.get("stopLoss"), (int, float)):
                tr["currentStopLoss"] = float(cmd["stopLoss"])
            if isinstance(cmd.get("takeProfit"), (int, float)):
                tr["brokerTakeProfit"] = float(cmd["takeProfit"])
            tr["lastManagementNote"] = f"{cmd['reason']} (SL -> {tr['currentStopLoss']})"
        elif cmd["type"] == "CLOSE_PARTIAL":
            closed_vol = float(ack.get("executedVolume") or cmd.get("volume") or 0.0)
            tr["openVolume"] = round(max(0.0, float(tr["openVolume"]) - closed_vol), 4)
            tr["status"] = "CLOSED" if tr["openVolume"] <= 0.0001 else "PARTIAL"
            if tr["status"] == "CLOSED":
                tr["closedAt"] = now_ms
            tr["lastManagementNote"] = f"{cmd['reason']} (remaining {tr['openVolume']} lot)"
        elif cmd["type"] == "CLOSE_POSITION":
            tr["openVolume"] = 0.0
            tr["status"] = "CLOSED"
            tr["closedAt"] = now_ms
            tr["lastManagementNote"] = f"{cmd['reason']} @ {ack.get('executedPrice') or tr['currentPrice']}"

        return (cmd, tr)

    def _reconcile_broker_positions(self, broker_positions: list[dict[str, Any]], now_ms: int) -> list[dict[str, Any]]:
        changed: list[dict[str, Any]] = []
        by_ticket = {str(bp["ticket"]): bp for bp in broker_positions if bp.get("ticket")}
        for tr in self._trades.values():
            if tr.get("status") not in ("OPEN", "PARTIAL"):
                continue
            ticket = tr.get("mt5Ticket")
            if not ticket:
                continue
            bp = by_ticket.get(str(ticket))
            if bp:
                dirty = False
                if abs(float(bp["volume"]) - float(tr["openVolume"])) > 0.0005:
                    tr["openVolume"] = float(bp["volume"])
                    if tr["openVolume"] < tr["initialVolume"]:
                        tr["status"] = "PARTIAL"
                    dirty = True
                if float(bp["sl"]) > 0 and abs(float(bp["sl"]) - float(tr["currentStopLoss"])) > 1e-6:
                    tr["currentStopLoss"] = float(bp["sl"])
                    dirty = True
                if float(bp["tp"]) > 0 and abs(float(bp["tp"]) - float(tr["brokerTakeProfit"])) > 1e-6:
                    tr["brokerTakeProfit"] = float(bp["tp"])
                    dirty = True
                if abs(float(bp["profit"]) - float(tr["unrealizedProfit"])) > 0.01:
                    tr["unrealizedProfit"] = float(bp["profit"])
                    tr["currentPrice"] = float(bp["currentPrice"])
                    dirty = True
                if dirty:
                    changed.append(tr)
            elif now_ms - int(tr["openedAt"]) > 15_000:
                tr["status"] = "CLOSED"
                tr["openVolume"] = 0.0
                tr["closedAt"] = now_ms
                tr["lastManagementNote"] = "Closed on MT5 terminal (SL/TP or manual exit)"
                changed.append(tr)
        return changed

    def evaluate_price_update(
        self, symbol: str, price_info: dict[str, Any], atr: float = 0.0, now_ms: int | None = None
    ) -> dict[str, Any]:
        now = int(now_ms if now_ms is not None else time.time() * 1000)
        with self._lock:
            updated: list[dict[str, Any]] = []
            created_cmds: list[dict[str, Any]] = []
            if not self._settings.get("enabled"):
                return {"updatedTrades": [], "createdCommands": []}

            spec = get_contract_spec(symbol)
            tick_size = float(spec["tickSize"])
            vol_step = float(spec["volumeStep"])
            min_vol = float(spec["minVolume"])

            for tr in self._trades.values():
                if tr.get("symbol") != symbol or tr.get("status") not in ("OPEN", "PARTIAL") or not tr.get("mt5Ticket"):
                    continue
                is_buy = tr["direction"] == "BUY"
                market_price = price_info.get("bid" if is_buy else "ask")
                if market_price is None:
                    market_price = price_info.get("price")
                if not isinstance(market_price, (int, float)) or not math.isfinite(market_price) or market_price <= 0:
                    continue
                market_price = float(market_price)
                tr["currentPrice"] = market_price
                tr["highestFavorablePrice"] = (
                    max(float(tr["highestFavorablePrice"]), market_price)
                    if is_buy
                    else min(float(tr["highestFavorablePrice"]), market_price)
                )

                initial_risk = abs(float(tr["entryPrice"]) - float(tr["initialStopLoss"]))
                if initial_risk <= 0:
                    continue
                current_r = (
                    (market_price - float(tr["entryPrice"])) / initial_risk
                    if is_buy
                    else (float(tr["entryPrice"]) - market_price) / initial_risk
                )
                tp1_reached = market_price >= float(tr["tp1Price"]) if is_buy else market_price <= float(tr["tp1Price"])
                tp2_reached = (
                    (market_price >= float(tr["tp2Price"]) if is_buy else market_price <= float(tr["tp2Price"]))
                    if tr.get("tp2Price") is not None
                    else False
                )

                desired_sl: float | None = None
                sl_reason = ""

                # 1. TP1 partial close
                if not tr.get("tp1Done") and tp1_reached:
                    tr["tp1Done"] = True
                    updated.append(tr)
                    if (
                        self._settings["partialCloseEnabled"]
                        and int(self._settings["tp1ClosePercent"]) > 0
                        and float(tr["openVolume"]) > min_vol
                        and not self._has_in_flight_command(tr["id"], "CLOSE_PARTIAL")
                    ):
                        close_vol = floor_to_step(
                            float(tr["openVolume"]) * (float(self._settings["tp1ClosePercent"]) / 100.0),
                            vol_step,
                        )
                        remaining = round_to_step(float(tr["openVolume"]) - close_vol, vol_step)
                        if close_vol >= min_vol and remaining >= min_vol:
                            cmd = self._enqueue_trade_command(
                                tr,
                                "CLOSE_PARTIAL",
                                f"Partial Close {self._settings['tp1ClosePercent']}% at TP1",
                                now,
                                volume=close_vol,
                            )
                            created_cmds.append(cmd)
                            tr["lastManagementNote"] = cmd["reason"]

                # 2. Breakeven Stop Move
                should_be = (
                    self._settings["moveSlToBreakeven"]
                    and not tr.get("breakevenDone")
                    and (
                        (self._settings["breakevenTrigger"] == "TP1_HIT" and tr.get("tp1Done"))
                        or (
                            self._settings["breakevenTrigger"] == "R_MULTIPLE"
                            and current_r >= float(self._settings["breakevenTriggerR"])
                        )
                    )
                )
                if should_be:
                    offset = float(self._settings["breakevenOffsetPoints"]) * tick_size
                    be_sl = round_to_step(
                        float(tr["entryPrice"]) + offset if is_buy else float(tr["entryPrice"]) - offset,
                        tick_size,
                    )
                    desired_sl = be_sl
                    sl_reason = (
                        "Move SL to Breakeven (TP1 Hit)"
                        if self._settings["breakevenTrigger"] == "TP1_HIT"
                        else f"Move SL to Breakeven (+{self._settings['breakevenTriggerR']}R)"
                    )
                    tr["breakevenDone"] = True
                    updated.append(tr)

                # 3. TP2 partial close + SL -> TP1
                if not tr.get("tp2Done") and tp2_reached and tr.get("tp2Price") is not None:
                    tr["tp2Done"] = True
                    updated.append(tr)
                    if (
                        self._settings["partialCloseEnabled"]
                        and int(self._settings["tp2ClosePercent"]) > 0
                        and tr.get("tp3Price") is not None
                        and float(tr["openVolume"]) > min_vol
                        and not self._has_in_flight_command(tr["id"], "CLOSE_PARTIAL")
                    ):
                        close_vol = floor_to_step(
                            float(tr["openVolume"]) * (float(self._settings["tp2ClosePercent"]) / 100.0),
                            vol_step,
                        )
                        remaining = round_to_step(float(tr["openVolume"]) - close_vol, vol_step)
                        if close_vol >= min_vol and remaining >= min_vol:
                            cmd = self._enqueue_trade_command(
                                tr,
                                "CLOSE_PARTIAL",
                                f"Partial Close {self._settings['tp2ClosePercent']}% at TP2",
                                now,
                                volume=close_vol,
                            )
                            created_cmds.append(cmd)
                            tr["lastManagementNote"] = cmd["reason"]

                if self._settings["trailSlToTp1OnTp2"] and tr.get("tp2Done") and not tr.get("slAtTp1Done"):
                    tp1_sl = round_to_step(float(tr["tp1Price"]), tick_size)
                    if desired_sl is None or (tp1_sl > desired_sl if is_buy else tp1_sl < desired_sl):
                        desired_sl = tp1_sl
                        sl_reason = "Trail SL to TP1 (TP2 Hit)"
                    tr["slAtTp1Done"] = True
                    tr["breakevenDone"] = True
                    updated.append(tr)

                # 4. Dynamic Trailing Stop
                mode = self._settings["trailingMode"]
                if mode in ("FIXED_R", "ATR_MULTIPLE") and current_r >= float(self._settings["trailingActivationR"]):
                    trail_dist = (
                        float(self._settings["trailingDistanceR"]) * initial_risk
                        if mode == "FIXED_R"
                        else (float(self._settings["trailingAtrMultiplier"]) * atr if atr > 0 else 0.0)
                    )
                    if trail_dist > 0:
                        raw_trail = round_to_step(
                            float(tr["highestFavorablePrice"]) - trail_dist
                            if is_buy
                            else float(tr["highestFavorablePrice"]) + trail_dist,
                            tick_size,
                        )
                        min_step = float(self._settings["trailingMinStepPoints"]) * tick_size
                        improves = (
                            raw_trail >= float(tr["currentStopLoss"]) + min_step
                            if is_buy
                            else raw_trail <= float(tr["currentStopLoss"]) - min_step
                        )
                        if improves and (desired_sl is None or (raw_trail > desired_sl if is_buy else raw_trail < desired_sl)):
                            desired_sl = raw_trail
                            sl_reason = (
                                f"Auto Trail SL ({self._settings['trailingDistanceR']}R)"
                                if mode == "FIXED_R"
                                else f"Auto Trail SL ({self._settings['trailingAtrMultiplier']}x ATR)"
                            )

                if desired_sl is not None and not self._has_in_flight_command(tr["id"], "MODIFY_SLTP"):
                    min_gap = tick_size * 2.0
                    is_tighter = (
                        desired_sl > float(tr["currentStopLoss"]) + tick_size * 0.5
                        if is_buy
                        else desired_sl < float(tr["currentStopLoss"]) - tick_size * 0.5
                    )
                    is_safe = (
                        desired_sl < market_price - min_gap
                        if is_buy
                        else desired_sl > market_price + min_gap
                    )
                    if is_tighter and is_safe:
                        cmd = self._enqueue_trade_command(
                            tr,
                            "MODIFY_SLTP",
                            sl_reason,
                            now,
                            stop_loss=desired_sl,
                            take_profit=tr.get("brokerTakeProfit"),
                        )
                        created_cmds.append(cmd)
                        tr["lastManagementNote"] = f"{sl_reason} queued ({desired_sl})"
                        updated.append(tr)

            self._trim_commands()
            deduped_trades = list({t["id"]: t for t in updated}.values())
            for t in deduped_trades:
                self.repo.upsert_mt5_managed_trade(t)
            for cmd in created_cmds:
                self.repo.upsert_mt5_trade_command(cmd)
                self.repo.log_audit(
                    {
                        "id": f"audit:{now}:{secrets.token_hex(2)}",
                        "category": "MT5_MANAGEMENT",
                        "action": f"MT5_{cmd['type']}",
                        "actor": "MT5TradeManager",
                        "details": f"{cmd['symbol']} (#{cmd.get('mt5Ticket') or ''}): {cmd['reason']}",
                        "severity": "info",
                        "timestamp": now,
                    }
                )
            return {
                "updatedTrades": [copy.deepcopy(t) for t in deduped_trades],
                "createdCommands": [copy.deepcopy(c) for c in created_cmds],
            }

    def handle_ingest(self, payload: dict[str, Any]) -> dict[str, Any]:
        now = int(time.time() * 1000)
        with self._lock:
            msg_type = payload.get("type") if isinstance(payload.get("type"), str) else "heartbeat"
            self._status["lastHeartbeat"] = now
            self._status["connected"] = True
            self._status["statusLabel"] = "CONNECTED"
            self._status["messagesReceived"] = int(self._status.get("messagesReceived") or 0) + 1
            self._status["paperMode"] = True
            self._status["requiresApiToken"] = bool(os.environ.get("TERMINAL_API_TOKEN"))
            self._status["lastError"] = None

            if isinstance(payload.get("terminalVersion"), str) and payload["terminalVersion"].strip():
                self._status["terminalVersion"] = payload["terminalVersion"].strip()
            login = payload.get("login")
            if isinstance(login, (int, float)) and math.isfinite(login) and login > 0:
                self._status["accountNumber"] = int(login)
            company = payload.get("company")
            broker = payload.get("broker")
            if isinstance(company, str) and company.strip():
                self._status["broker"] = company.strip()
            elif isinstance(broker, str) and broker.strip():
                self._status["broker"] = broker.strip()
            if isinstance(payload.get("server"), str) and payload["server"].strip():
                self._status["server"] = payload["server"].strip()
            if isinstance(payload.get("tradeMode"), str):
                tm = payload["tradeMode"].strip().upper()
                self._status["tradeMode"] = tm if tm in ("DEMO", "CONTEST", "REAL") else "UNKNOWN"
            if isinstance(payload.get("currency"), str) and payload["currency"].strip():
                self._status["currency"] = payload["currency"].strip()
            for num_field in ("leverage", "balance", "equity", "margin", "freeMargin"):
                val = payload.get(num_field)
                if isinstance(val, (int, float)) and math.isfinite(val):
                    self._status[num_field] = float(val)

            exec_updated = False
            if msg_type == "tick" and isinstance(payload.get("symbol"), str):
                raw_sym = payload["symbol"]
                bid = float(payload.get("bid") or 0)
                ask = float(payload.get("ask") or 0)
                default_last = (bid + ask) / 2.0 if (bid and ask) else (bid or ask)
                last = float(payload.get("last") if payload.get("last") is not None else default_last)
                tick_time = int(payload.get("time") or now)
                if abs(now - tick_time) < 60_000:
                    self._status["latencyMs"] = max(0, now - tick_time)
                self._status["lastTickAt"] = now
                norm_sym = normalize_mt5_symbol(raw_sym)
                quote_entry = {
                    "rawSymbol": raw_sym,
                    "normalizedSymbol": norm_sym,
                    "bid": bid,
                    "ask": ask,
                    "last": last,
                    "time": tick_time,
                    "receivedAt": now,
                }
                self._ticks_map[raw_sym] = quote_entry
                self._status["syncedTicks"] = list(self._ticks_map.values())
                if norm_sym:
                    ev_res = self.evaluate_price_update(norm_sym, {"price": last, "bid": bid, "ask": ask}, now_ms=now)
                    if ev_res["updatedTrades"] or ev_res["createdCommands"]:
                        exec_updated = True

            if msg_type == "positions" and isinstance(payload.get("positions"), list):
                parsed = []
                for row in payload["positions"]:
                    if not isinstance(row, dict):
                        continue
                    parsed.append(
                        {
                            "ticket": str(row.get("ticket") or ""),
                            "symbol": str(row.get("symbol") or ""),
                            "type": "SELL" if row.get("type") == "SELL" else "BUY",
                            "volume": float(row.get("volume") or 0),
                            "openPrice": float(row.get("openPrice") or 0),
                            "currentPrice": float(row.get("currentPrice") or 0),
                            "sl": float(row.get("sl") or 0),
                            "tp": float(row.get("tp") or 0),
                            "profit": float(row.get("profit") or 0),
                            "magic": row.get("magic") if isinstance(row.get("magic"), (int, float)) else None,
                            "comment": row.get("comment") if isinstance(row.get("comment"), str) else None,
                        }
                    )
                self._status["openPositions"] = parsed
                reconciled = self._reconcile_broker_positions(parsed, now)
                if reconciled:
                    for tr in reconciled:
                        self.repo.upsert_mt5_managed_trade(tr)
                    exec_updated = True

            if msg_type == "command_ack" and isinstance(payload.get("commandId"), str):
                ack_payload = {
                    "commandId": payload["commandId"],
                    "success": bool(payload.get("success")),
                    "ticket": str(payload["ticket"]) if payload.get("ticket") is not None else None,
                    "executedPrice": float(payload["executedPrice"]) if isinstance(payload.get("executedPrice"), (int, float)) else None,
                    "executedVolume": float(payload["executedVolume"]) if isinstance(payload.get("executedVolume"), (int, float)) else None,
                    "retcode": int(payload["retcode"]) if isinstance(payload.get("retcode"), (int, float)) else None,
                    "errorMessage": str(payload["errorMessage"]) if isinstance(payload.get("errorMessage"), str) else None,
                }
                cmd, tr = self._process_command_ack(ack_payload, now)
                if cmd:
                    self.repo.upsert_mt5_trade_command(cmd)
                if tr:
                    self.repo.upsert_mt5_managed_trade(tr)
                self.repo.log_audit(
                    {
                        "id": f"audit:{now}:{secrets.token_hex(2)}",
                        "category": "MT5_EXECUTION",
                        "action": "MT5_CMD_EXECUTED" if (cmd and cmd["status"] == "EXECUTED") else "MT5_CMD_FAILED",
                        "actor": "MT5BridgeEA",
                        "details": f"{(cmd or {}).get('type', 'CMD')} {(cmd or {}).get('brokerSymbol', '')}: {(cmd or {}).get('status', 'ACK')} {(cmd or {}).get('errorMessage') or ''}".strip(),
                        "severity": "warning" if (cmd and cmd.get("status") == "FAILED") else "info",
                        "timestamp": now,
                    }
                )
                exec_updated = True

            snapshot = self.get_status()
            should_save_snap = msg_type != "tick" or (now - self._last_broadcast_at >= 1000)
            if should_save_snap:
                self._last_broadcast_at = now
                self.repo.save_mt5_bridge_snapshot(snapshot)

            return {
                "status": snapshot,
                "shouldBroadcastStatus": should_save_snap,
                "execUpdated": exec_updated,
            }

    def move_trade_to_breakeven_manual(self, trade_id: str) -> dict[str, Any]:
        with self._lock:
            tr = self._trades.get(trade_id)
            if not tr or tr.get("status") not in ("OPEN", "PARTIAL") or not tr.get("mt5Ticket"):
                return {"success": False, "error": "Active MT5 trade with ticket not found"}
            spec = get_contract_spec(tr["symbol"])
            tick_size = float(spec["tickSize"])
            is_buy = tr["direction"] == "BUY"
            offset = float(self._settings["breakevenOffsetPoints"]) * tick_size
            be_sl = round_to_step(float(tr["entryPrice"]) + offset if is_buy else float(tr["entryPrice"]) - offset, tick_size)
            is_safe = be_sl < float(tr["currentPrice"]) if is_buy else be_sl > float(tr["currentPrice"])
            if not is_safe:
                return {"success": False, "error": f"Current price ({tr['currentPrice']}) has not cleared Breakeven ({be_sl})."}
            now = int(time.time() * 1000)
            tr["breakevenDone"] = True
            cmd = self._enqueue_trade_command(
                tr,
                "MODIFY_SLTP",
                "Manual Move SL to Breakeven",
                now,
                stop_loss=be_sl,
                take_profit=tr.get("brokerTakeProfit"),
            )
            tr["lastManagementNote"] = f"Manual SL -> Breakeven ({be_sl}) queued"
            self.repo.upsert_mt5_managed_trade(tr)
            self.repo.upsert_mt5_trade_command(cmd)
            return {"success": True, "command": copy.deepcopy(cmd), "trade": copy.deepcopy(tr)}

    def trail_trade_to_tp1_manual(self, trade_id: str) -> dict[str, Any]:
        with self._lock:
            tr = self._trades.get(trade_id)
            if not tr or tr.get("status") not in ("OPEN", "PARTIAL") or not tr.get("mt5Ticket"):
                return {"success": False, "error": "Active MT5 trade with ticket not found"}
            spec = get_contract_spec(tr["symbol"])
            tick_size = float(spec["tickSize"])
            is_buy = tr["direction"] == "BUY"
            tp1_sl = round_to_step(float(tr["tp1Price"]), tick_size)
            is_safe = tp1_sl < float(tr["currentPrice"]) if is_buy else tp1_sl > float(tr["currentPrice"])
            if not is_safe:
                return {"success": False, "error": f"Current price ({tr['currentPrice']}) must be beyond TP1 ({tp1_sl}) before moving SL to TP1."}
            now = int(time.time() * 1000)
            tr["slAtTp1Done"] = True
            tr["breakevenDone"] = True
            cmd = self._enqueue_trade_command(
                tr,
                "MODIFY_SLTP",
                "Manual Trail SL to TP1",
                now,
                stop_loss=tp1_sl,
                take_profit=tr.get("brokerTakeProfit"),
            )
            tr["lastManagementNote"] = f"Manual SL -> TP1 ({tp1_sl}) queued"
            self.repo.upsert_mt5_managed_trade(tr)
            self.repo.upsert_mt5_trade_command(cmd)
            return {"success": True, "command": copy.deepcopy(cmd), "trade": copy.deepcopy(tr)}

    def close_trade_manual(self, trade_id: str) -> dict[str, Any]:
        with self._lock:
            tr = self._trades.get(trade_id)
            if not tr or tr.get("status") not in ("OPEN", "PARTIAL", "QUEUED"):
                return {"success": False, "error": "Active MT5 trade not found"}
            now = int(time.time() * 1000)
            if not tr.get("mt5Ticket"):
                tr["status"] = "CLOSED"
                tr["openVolume"] = 0.0
                tr["closedAt"] = now
                tr["lastManagementNote"] = "Cancelled queued order before MT5 fill"
                for c in self._commands.values():
                    if c.get("managedTradeId") == tr["id"] and c.get("status") == "PENDING":
                        c["status"] = "CANCELLED"
                        c["completedAt"] = now
                        self.repo.upsert_mt5_trade_command(c)
                self.repo.upsert_mt5_managed_trade(tr)
                return {"success": True, "trade": copy.deepcopy(tr)}

            cmd = self._enqueue_trade_command(
                tr,
                "CLOSE_POSITION",
                "Manual Close from Terminal",
                now,
                volume=tr["openVolume"],
            )
            tr["lastManagementNote"] = "Close command queued to MT5 EA"
            self.repo.upsert_mt5_managed_trade(tr)
            self.repo.upsert_mt5_trade_command(cmd)
            return {"success": True, "command": copy.deepcopy(cmd), "trade": copy.deepcopy(tr)}

    def close_all_trades(self) -> dict[str, Any]:
        with self._lock:
            closed_trades: list[dict[str, Any]] = []
            created_cmds: list[dict[str, Any]] = []
            for tr in self.get_active_managed_trades():
                res = self.close_trade_manual(tr["id"])
                if res.get("success") and res.get("trade"):
                    closed_trades.append(res["trade"])
                if res.get("command"):
                    created_cmds.append(res["command"])
            return {"closedTrades": closed_trades, "createdCommands": created_cmds}

    def cancel_pending_command(self, command_id: str) -> dict[str, Any] | None:
        with self._lock:
            cmd = self._commands.get(command_id)
            if not cmd or cmd.get("status") != "PENDING":
                return None
            now = int(time.time() * 1000)
            cmd["status"] = "CANCELLED"
            cmd["completedAt"] = now
            self.repo.upsert_mt5_trade_command(cmd)
            if cmd["type"] == "OPEN_ORDER" and cmd.get("managedTradeId"):
                tr = self._trades.get(cmd["managedTradeId"])
                if tr and tr.get("status") == "QUEUED":
                    tr["status"] = "FAILED"
                    tr["closedAt"] = now
                    tr["lastManagementNote"] = "Cancelled by operator before EA dispatch"
                    self.repo.upsert_mt5_managed_trade(tr)
            return copy.deepcopy(cmd)
