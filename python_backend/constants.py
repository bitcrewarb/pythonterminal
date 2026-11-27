"""
Shared domain constants, instrument contract specifications, and default settings
for the Python primary backend of GOLD BTC TERMINAL.
"""

from __future__ import annotations

import copy
from typing import Any

INSTRUMENT_CONTRACT_SPECS: dict[str, dict[str, Any]] = {
    "XAUUSD": {
        "symbol": "XAUUSD",
        "assetClass": "METALS",
        "contractSize": 100.0,
        "tickSize": 0.01,
        "tickValuePerLot": 1.0,
        "minVolume": 0.01,
        "maxVolume": 50.0,
        "volumeStep": 0.01,
        "commissionPerLotUsd": 7.0,
        "commissionBps": 2.0,
        "defaultSpreadBps": 2.5,
        "slippageBps": 1.5,
        "swapLongBpsPerDay": -1.8,
        "swapShortBpsPerDay": 0.4,
        "leverageLimit": 20,
        "maxAllowedSpreadPercent": 0.12,
        "defaultBrokerAliases": ["XAUUSD", "XAUUSDm", "GOLD", "XAUUSD.a"],
        "notes": "Spot Gold CFD (100 oz/lot, $1.00 per $0.01 tick per 1.0 lot)",
    },
    "XAGUSD": {
        "symbol": "XAGUSD",
        "assetClass": "METALS",
        "contractSize": 5000.0,
        "tickSize": 0.001,
        "tickValuePerLot": 5.0,
        "minVolume": 0.01,
        "maxVolume": 30.0,
        "volumeStep": 0.01,
        "commissionPerLotUsd": 7.0,
        "commissionBps": 3.0,
        "defaultSpreadBps": 4.5,
        "slippageBps": 2.5,
        "swapLongBpsPerDay": -2.0,
        "swapShortBpsPerDay": 0.3,
        "leverageLimit": 20,
        "maxAllowedSpreadPercent": 0.25,
        "defaultBrokerAliases": ["XAGUSD", "XAGUSDm", "SILVER", "XAGUSD.a"],
        "notes": "Spot Silver CFD (5,000 oz/lot, $5.00 per $0.001 tick per 1.0 lot)",
    },
    "BTCUSDT": {
        "symbol": "BTCUSDT",
        "assetClass": "CRYPTO",
        "contractSize": 1.0,
        "tickSize": 0.01,
        "tickValuePerLot": 0.01,
        "minVolume": 0.001,
        "maxVolume": 20.0,
        "volumeStep": 0.001,
        "commissionPerLotUsd": 0.0,
        "commissionBps": 4.0,
        "defaultSpreadBps": 1.5,
        "slippageBps": 2.0,
        "swapLongBpsPerDay": -3.0,
        "swapShortBpsPerDay": -1.5,
        "leverageLimit": 10,
        "maxAllowedSpreadPercent": 0.15,
        "defaultBrokerAliases": ["BTCUSDT"],
        "notes": "Bitcoin/Tether (1 BTC/lot). Broker BTCUSD CFDs require explicit mapping verification.",
    },
    "ETHUSDT": {
        "symbol": "ETHUSDT",
        "assetClass": "CRYPTO",
        "contractSize": 1.0,
        "tickSize": 0.01,
        "tickValuePerLot": 0.01,
        "minVolume": 0.01,
        "maxVolume": 200.0,
        "volumeStep": 0.01,
        "commissionPerLotUsd": 0.0,
        "commissionBps": 4.0,
        "defaultSpreadBps": 2.0,
        "slippageBps": 2.5,
        "swapLongBpsPerDay": -3.0,
        "swapShortBpsPerDay": -1.5,
        "leverageLimit": 10,
        "maxAllowedSpreadPercent": 0.2,
        "defaultBrokerAliases": ["ETHUSDT"],
        "notes": "Ethereum/Tether (1 ETH/lot). Broker ETHUSD CFDs require explicit mapping verification.",
    },
}

INSTRUMENTS: list[dict[str, Any]] = [
    {
        "symbol": "XAUUSD",
        "name": "Gold / US Dollar",
        "assetClass": "METALS",
        "pricePrecision": 2,
        "minMove": 0.01,
    },
    {
        "symbol": "XAGUSD",
        "name": "Silver / US Dollar",
        "assetClass": "METALS",
        "pricePrecision": 3,
        "minMove": 0.001,
    },
    {
        "symbol": "BTCUSDT",
        "name": "Bitcoin / TetherUS",
        "assetClass": "CRYPTO",
        "pricePrecision": 2,
        "minMove": 0.01,
    },
    {
        "symbol": "ETHUSDT",
        "name": "Ethereum / TetherUS",
        "assetClass": "CRYPTO",
        "pricePrecision": 2,
        "minMove": 0.01,
    },
]

VALID_SYMBOLS = frozenset(INSTRUMENT_CONTRACT_SPECS.keys())

TIMEFRAMES: tuple[str, ...] = (
    "1m",
    "3m",
    "5m",
    "15m",
    "30m",
    "1H",
    "2H",
    "4H",
    "6H",
    "12H",
    "1D",
    "1W",
    "1M",
)

VALID_TIMEFRAMES = frozenset(TIMEFRAMES)

TIMEFRAME_SECONDS: dict[str, int] = {
    "1m": 60,
    "3m": 180,
    "5m": 300,
    "15m": 900,
    "30m": 1800,
    "1H": 3600,
    "2H": 7200,
    "4H": 14400,
    "6H": 21600,
    "12H": 43200,
    "1D": 86400,
    "1W": 604800,
    "1M": 2592000,
}

DEFAULT_RISK_SETTINGS: dict[str, Any] = {
    "accountEquity": 10000.0,
    "riskPerTradePercent": 0.25,
    "maxRiskPerTradePercent": 0.5,
    "maxTotalOpenRiskPercent": 1.0,
    "maxDailyLossPercent": 1.5,
    "maxWeeklyLossPercent": 3.0,
    "maxDailyTrades": 5,
    "maxOpenPositionsPerInstrument": 1,
    "minPlannedNetRR": 1.5,
    "maxAllowedSpreadBps": 25.0,
    "allowMartingale": False,
    "allowGrid": False,
    "allowAveragingDown": False,
    "killSwitchEngaged": False,
}

DEFAULT_MT5_EXECUTION_SETTINGS: dict[str, Any] = {
    "enabled": False,
    "autoExecuteSignals": False,
    "demoAccountOnly": True,
    "allowWatchingSignals": False,
    "minSignalScore": 75,
    "allowedSymbols": ["XAUUSD", "XAGUSD", "BTCUSDT", "ETHUSDT"],
    "sizingMode": "RISK_PERCENT",
    "riskPercentPerTrade": 0.5,
    "fixedLotSize": 0.01,
    "maxLotSize": 0.05,
    "maxOpenPositionsTotal": 4,
    "maxOpenPositionsPerSymbol": 1,
    "magicNumber": 202611,
    "deviationPoints": 30,
    "symbolMapping": {
        "XAUUSD": "XAUUSD",
        "XAGUSD": "XAGUSD",
        "BTCUSDT": "BTCUSD",
        "ETHUSDT": "ETHUSD",
    },
    "initialTpLevel": 3,
    "partialCloseEnabled": True,
    "tp1ClosePercent": 50,
    "tp2ClosePercent": 50,
    "moveSlToBreakeven": True,
    "breakevenTrigger": "TP1_HIT",
    "breakevenTriggerR": 1.0,
    "breakevenOffsetPoints": 10,
    "trailSlToTp1OnTp2": True,
    "trailingMode": "TP_STEP",
    "trailingActivationR": 1.2,
    "trailingDistanceR": 0.5,
    "trailingAtrMultiplier": 1.5,
    "trailingMinStepPoints": 20,
}

_ALL_ALERT_SYMBOLS = ["XAUUSD", "XAGUSD", "BTCUSDT", "ETHUSDT"]
_DEFAULT_ALERT_TFS = ["5m", "15m", "1H", "4H", "1D"]

DEFAULT_ALERT_RULES: list[dict[str, Any]] = [
    {
        "id": "rule:approaching_support",
        "type": "approaching_support",
        "label": "Approaching / Near Support & Resistance",
        "enabled": False,
        "symbols": list(_ALL_ALERT_SYMBOLS),
        "timeframes": list(_DEFAULT_ALERT_TFS),
        "distanceThresholdPercent": 0.25,
        "browserNotify": False,
        "soundEnabled": False,
    },
    {
        "id": "rule:touching_resistance",
        "type": "touching_resistance",
        "label": "Touching / Rejecting S/R Zone",
        "enabled": False,
        "symbols": list(_ALL_ALERT_SYMBOLS),
        "timeframes": list(_DEFAULT_ALERT_TFS),
        "distanceThresholdPercent": 0.15,
        "browserNotify": False,
        "soundEnabled": False,
    },
    {
        "id": "rule:demand_entry",
        "type": "demand_entry",
        "label": "Demand Zone Entry / Re-test",
        "enabled": False,
        "symbols": list(_ALL_ALERT_SYMBOLS),
        "timeframes": list(_DEFAULT_ALERT_TFS),
        "distanceThresholdPercent": 0.25,
        "browserNotify": False,
        "soundEnabled": False,
    },
    {
        "id": "rule:supply_entry",
        "type": "supply_entry",
        "label": "Supply Zone Entry / Re-test",
        "enabled": False,
        "symbols": list(_ALL_ALERT_SYMBOLS),
        "timeframes": list(_DEFAULT_ALERT_TFS),
        "distanceThresholdPercent": 0.25,
        "browserNotify": False,
        "soundEnabled": False,
    },
    {
        "id": "rule:bullish_bos",
        "type": "bullish_bos",
        "label": "Bullish Break of Structure (BOS)",
        "enabled": False,
        "symbols": list(_ALL_ALERT_SYMBOLS),
        "timeframes": list(_DEFAULT_ALERT_TFS),
        "distanceThresholdPercent": 0.25,
        "browserNotify": False,
        "soundEnabled": False,
    },
    {
        "id": "rule:bearish_bos",
        "type": "bearish_bos",
        "label": "Bearish Break of Structure (BOS)",
        "enabled": False,
        "symbols": list(_ALL_ALERT_SYMBOLS),
        "timeframes": list(_DEFAULT_ALERT_TFS),
        "distanceThresholdPercent": 0.25,
        "browserNotify": False,
        "soundEnabled": False,
    },
    {
        "id": "rule:bullish_choch",
        "type": "bullish_choch",
        "label": "Bullish CHoCH / MSS Reversal",
        "enabled": False,
        "symbols": list(_ALL_ALERT_SYMBOLS),
        "timeframes": list(_DEFAULT_ALERT_TFS),
        "distanceThresholdPercent": 0.25,
        "browserNotify": False,
        "soundEnabled": False,
    },
    {
        "id": "rule:bearish_choch",
        "type": "bearish_choch",
        "label": "Bearish CHoCH / MSS Reversal",
        "enabled": False,
        "symbols": list(_ALL_ALERT_SYMBOLS),
        "timeframes": list(_DEFAULT_ALERT_TFS),
        "distanceThresholdPercent": 0.25,
        "browserNotify": False,
        "soundEnabled": False,
    },
    {
        "id": "rule:liquidity_sweep",
        "type": "liquidity_sweep",
        "label": "Liquidity Sweep / Stop Hunt",
        "enabled": False,
        "symbols": list(_ALL_ALERT_SYMBOLS),
        "timeframes": list(_DEFAULT_ALERT_TFS),
        "distanceThresholdPercent": 0.2,
        "browserNotify": False,
        "soundEnabled": False,
    },
    {
        "id": "rule:ob_formation",
        "type": "ob_formation",
        "label": "Order Block Formation & Test",
        "enabled": False,
        "symbols": list(_ALL_ALERT_SYMBOLS),
        "timeframes": list(_DEFAULT_ALERT_TFS),
        "distanceThresholdPercent": 0.25,
        "browserNotify": False,
        "soundEnabled": False,
    },
    {
        "id": "rule:fvg_formation",
        "type": "fvg_formation",
        "label": "Fair Value Gap (FVG) Formation & Fill",
        "enabled": False,
        "symbols": list(_ALL_ALERT_SYMBOLS),
        "timeframes": list(_DEFAULT_ALERT_TFS),
        "distanceThresholdPercent": 0.25,
        "browserNotify": False,
        "soundEnabled": False,
    },
    {
        "id": "rule:pattern_confirmation",
        "type": "pattern_confirmation",
        "label": "Candlestick & Chart Pattern Confirmation",
        "enabled": False,
        "symbols": list(_ALL_ALERT_SYMBOLS),
        "timeframes": list(_DEFAULT_ALERT_TFS),
        "distanceThresholdPercent": 0.25,
        "browserNotify": False,
        "soundEnabled": False,
    },
    {
        "id": "rule:trendline_breakout",
        "type": "trendline_breakout",
        "label": "Trendline Touch & Breakout",
        "enabled": False,
        "symbols": list(_ALL_ALERT_SYMBOLS),
        "timeframes": list(_DEFAULT_ALERT_TFS),
        "distanceThresholdPercent": 0.25,
        "browserNotify": False,
        "soundEnabled": False,
    },
    {
        "id": "rule:htf_alignment",
        "type": "htf_alignment",
        "label": "Higher Timeframe (HTF) Bias Alignment",
        "enabled": False,
        "symbols": list(_ALL_ALERT_SYMBOLS),
        "timeframes": list(_DEFAULT_ALERT_TFS),
        "distanceThresholdPercent": 0.25,
        "browserNotify": False,
        "soundEnabled": False,
    },
]

VALID_STRATEGY_CATEGORIES = frozenset(
    [
        "SMC",
        "Price Action",
        "Chart Patterns",
        "Support & Resistance",
        "Hybrid SMC/PA",
    ]
)


def is_valid_instrument(symbol: str | None) -> bool:
    return bool(symbol) and symbol.upper() in VALID_SYMBOLS


def is_valid_timeframe(tf: str | None) -> bool:
    return bool(tf) and tf in VALID_TIMEFRAMES


def get_contract_spec(symbol: str) -> dict[str, Any]:
    return INSTRUMENT_CONTRACT_SPECS.get(symbol, INSTRUMENT_CONTRACT_SPECS["XAUUSD"])


def get_instrument_meta(symbol: str) -> dict[str, Any]:
    for item in INSTRUMENTS:
        if item["symbol"] == symbol:
            return item
    return INSTRUMENTS[0]


def clone_default_alert_rules() -> list[dict[str, Any]]:
    return copy.deepcopy(DEFAULT_ALERT_RULES)


def clone_default_risk_settings() -> dict[str, Any]:
    return copy.deepcopy(DEFAULT_RISK_SETTINGS)


def clone_default_mt5_settings() -> dict[str, Any]:
    return copy.deepcopy(DEFAULT_MT5_EXECUTION_SETTINGS)


def round_to_step(value: float, step: float) -> float:
    if step <= 0:
        return value
    inv = round(1.0 / step)
    if abs(inv * step - 1.0) < 1e-6:
        return round(round(value * inv) / inv, 6)
    return round(round(value / step) * step, 6)


def floor_to_step(value: float, step: float) -> float:
    if step <= 0:
        return value
    import math

    return round(math.floor(value / step + 1e-9) * step, 6)
