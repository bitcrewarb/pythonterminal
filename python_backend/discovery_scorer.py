"""
Multi-process Strategy Discovery Scoring & Walk-Forward Validation Engine (Python 3.11).

Matches TypeScript buildDiscoveryCombinationsFromSeries math 1-for-1 while running
across ProcessPoolExecutor worker processes and streaming Top-K pruning so even
3,400+ strategies across all instruments & timeframes never overload memory or
stall the main live Express/Socket.IO event loop.
"""

from __future__ import annotations

import math
import os
import random
import string
import threading
import time
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timezone
from typing import Any

ALL_MARKET_REGIMES = (
    "Trending",
    "Ranging",
    "High Volatility",
    "Low Volatility",
    "Transitional",
)

TIMEFRAME_SECONDS = {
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

SESSION_WINDOWS = (
    ("Asian (00–07 UTC)", 0, 7),
    ("London Open (07–12 UTC)", 7, 12),
    ("London/NY Overlap (12–16 UTC)", 12, 16),
    ("NY Afternoon (16–21 UTC)", 16, 21),
    ("Late / Rollover (21–00 UTC)", 21, 24),
)

STATUS_TIER = {
    "Validated": 3,
    "Preliminary Candidate": 2,
    "Insufficient Evidence": 1,
    "Failed Validation": 0,
}

MAX_KEPT_COMBOS = 600


def round_num(val: float, digits: int = 2) -> float:
    f = 10.0 ** digits
    # Match JS Math.round(val * f) / f for half-away-from-negative-infinity stability
    return math.floor(val * f + 0.5) / f


def _extract_trade_tuple(trade: Any) -> tuple[int, int, int, int, float]:
    """Supports both compact 5-element tuples [signalTime, entryTime, exitTime, barsHeld, realizedR] and dict records."""
    if isinstance(trade, (list, tuple)):
        r_val = float(trade[4])
        return (
            int(trade[0]),
            int(trade[1]),
            int(trade[2]),
            int(trade[3]),
            r_val if math.isfinite(r_val) else 0.0,
        )
    r_val = float(trade.get("realizedR", 0.0))
    return (
        int(trade["signalTime"]),
        int(trade["entryTime"]),
        int(trade["exitTime"]),
        int(trade.get("barsHeld", 1)),
        r_val if math.isfinite(r_val) else 0.0,
    )


def compute_isolated_segment_metrics(
    trades: list[tuple[int, int, int, int, float]],
    risk_per_trade_percent: float,
    timeframe: str,
    symbol: str,
) -> dict[str, Any]:
    total = len(trades)
    if total == 0:
        return {
            "trades": 0,
            "wins": 0,
            "losses": 0,
            "breakevenTrades": 0,
            "winRate": 0.0,
            "netReturnPercent": 0.0,
            "profitFactor": None,
            "expectancyR": 0.0,
            "avgR": 0.0,
            "avgWinR": 0.0,
            "avgLossR": 0.0,
            "rewardToRiskRatio": 0.0,
            "maxDrawdownPercent": 0.0,
            "sharpeRatio": 0.0,
            "avgBarsHeld": 0.0,
        }

    ordered = sorted(trades, key=lambda t: t[1])
    wins = 0
    losses = 0
    breakeven = 0
    gross_profit_r = 0.0
    gross_loss_r = 0.0
    sum_r = 0.0
    sum_bars = 0

    equity = 10000.0
    peak = 10000.0
    max_dd_pct = 0.0
    trade_returns: list[float] = []
    risk_frac = max(0.0005, risk_per_trade_percent / 100.0)

    for _sig_t, _ent_t, _ext_t, bars_held, r in ordered:
        sum_r += r
        sum_bars += bars_held

        if r > 0.02:
            wins += 1
            gross_profit_r += r
        elif r < -0.02:
            losses += 1
            gross_loss_r += abs(r)
        else:
            breakeven += 1

        ret_pct = r * risk_frac
        trade_returns.append(ret_pct)
        equity = max(0.0, equity * (1.0 + ret_pct))
        if equity > peak:
            peak = equity
        dd = ((peak - equity) / peak) * 100.0 if peak > 0 else 0.0
        if dd > max_dd_pct:
            max_dd_pct = dd

    net_return_percent = round_num(((equity - 10000.0) / 10000.0) * 100.0, 2)
    win_rate = round_num((wins / total) * 100.0, 1)
    profit_factor = (
        round_num(gross_profit_r / gross_loss_r, 2)
        if gross_loss_r > 0
        else (9.9 if gross_profit_r > 0 else None)
    )
    expectancy_r = round_num(sum_r / total, 2)
    avg_bars_held = round_num(sum_bars / total, 1)

    sharpe_ratio = 0.0
    if len(trade_returns) >= 2:
        mean = sum(trade_returns) / len(trade_returns)
        variance = sum((v - mean) ** 2 for v in trade_returns) / len(trade_returns)
        sd = math.sqrt(variance)
        if sd > 1e-8:
            span_sec = max(
                TIMEFRAME_SECONDS.get(timeframe, 900),
                ordered[-1][2] - ordered[0][1],
            )
            is_crypto = symbol in ("BTCUSDT", "ETHUSDT")
            sec_per_year = (365 if is_crypto else 252) * 86400
            trades_per_year = min(2500.0, max(1.0, (total / span_sec) * sec_per_year))
            sharpe_ratio = round_num((mean / sd) * math.sqrt(trades_per_year), 2)

    avg_win_r = round_num(gross_profit_r / wins, 2) if wins > 0 else 0.0
    avg_loss_r = round_num(gross_loss_r / losses, 2) if losses > 0 else 0.0
    reward_to_risk_ratio = (
        round_num(avg_win_r / avg_loss_r, 2)
        if avg_loss_r > 0
        else (round_num(avg_win_r, 2) if avg_win_r > 0 else 0.0)
    )

    return {
        "trades": total,
        "wins": wins,
        "losses": losses,
        "breakevenTrades": breakeven,
        "winRate": win_rate,
        "netReturnPercent": net_return_percent,
        "profitFactor": profit_factor,
        "expectancyR": expectancy_r,
        "avgR": expectancy_r,
        "avgWinR": avg_win_r,
        "avgLossR": avg_loss_r,
        "rewardToRiskRatio": reward_to_risk_ratio,
        "maxDrawdownPercent": round_num(max_dd_pct, 2),
        "sharpeRatio": sharpe_ratio,
        "avgBarsHeld": avg_bars_held,
    }


def classify_trade_split(signal_time: int, exit_time: int, is_end_time: int, oos_end_time: int) -> str:
    if signal_time < is_end_time and exit_time <= is_end_time:
        return "IS"
    if signal_time >= is_end_time and exit_time <= oos_end_time:
        return "OOS"
    return "HOLDOUT"


def compute_walk_forward_folds(
    pre_holdout_trades: list[tuple[int, int, int, int, float]],
    start_time: int,
    oos_end_time: int,
    risk_per_trade_percent: float,
    timeframe: str,
    symbol: str,
) -> dict[str, Any]:
    span = max(1, oos_end_time - start_time)
    tf_seconds = TIMEFRAME_SECONDS.get(timeframe, 900)
    embargo_sec = tf_seconds * 3
    fold_windows = (
        (0.0, 0.4, 0.4, 0.55),
        (0.15, 0.55, 0.55, 0.7),
        (0.3, 0.7, 0.7, 0.85),
        (0.45, 0.85, 0.85, 1.0),
    )

    folds = []
    active_folds = 0
    profitable_folds = 0

    for idx, (tr0, tr1, te0, te1) in enumerate(fold_windows):
        train_start = math.floor(start_time + span * tr0)
        train_end = math.floor(start_time + span * tr1)
        test_start = math.floor(start_time + span * te0)
        test_end = math.floor(start_time + span * te1)

        purged_train_end = max(train_start, min(train_end, test_start - embargo_sec))
        train_trades = [
            t
            for t in pre_holdout_trades
            if t[0] >= train_start and t[1] >= train_start and t[2] <= purged_train_end
        ]
        test_trades = [
            t
            for t in pre_holdout_trades
            if t[0] >= test_start and t[1] >= test_start and t[2] <= test_end
        ]

        train_metrics = compute_isolated_segment_metrics(
            train_trades, risk_per_trade_percent, timeframe, symbol
        )
        test_metrics = compute_isolated_segment_metrics(
            test_trades, risk_per_trade_percent, timeframe, symbol
        )

        active = test_metrics["trades"] >= 1
        positive_exp = active and test_metrics["expectancyR"] > 0
        profitable = (
            active
            and test_metrics["netReturnPercent"] > 0
            and (test_metrics["profitFactor"] or 0.0) >= 1.05
        )
        if active:
            active_folds += 1
            if positive_exp and profitable:
                profitable_folds += 1

        folds.append(
            {
                "foldIndex": idx + 1,
                "trainStartTime": train_start,
                "trainEndTime": train_end,
                "testStartTime": test_start,
                "testEndTime": test_end,
                "trainMetrics": train_metrics,
                "testMetrics": test_metrics,
                "active": active,
                "profitable": profitable,
                "positiveExpectancy": positive_exp,
            }
        )

    raw_rate = (profitable_folds / active_folds) if active_folds > 0 else 0.0
    coverage_factor = min(1.0, active_folds / 3.0)
    wf_consistency_percent = round_num(raw_rate * coverage_factor * 100.0, 1)

    return {
        "folds": folds,
        "activeFolds": active_folds,
        "profitableFolds": profitable_folds,
        "wfConsistencyPercent": wf_consistency_percent,
    }


def compute_oos_ranking_score(
    is_metrics: dict[str, Any],
    oos_metrics: dict[str, Any],
    wf_consistency_percent: float,
    wf_active_folds: int,
) -> float:
    if oos_metrics["trades"] == 0:
        return 0.0

    exp_comp = max(-15.0, min(28.0, oos_metrics["expectancyR"] * 35.0))
    pf_val = min(4.0, oos_metrics["profitFactor"] or 0.0)
    pf_comp = min(22.0, (pf_val / 2.2) * 22.0)
    ret_comp = max(-12.0, min(16.0, oos_metrics["netReturnPercent"] * 1.1))
    wf_comp = (wf_consistency_percent / 100.0) * 20.0
    win_comp = (oos_metrics["winRate"] / 100.0) * 10.0

    retention_bonus = 0.0
    if (
        is_metrics["trades"] >= 3
        and is_metrics["expectancyR"] > 0
        and oos_metrics["expectancyR"] > 0
    ):
        ratio = min(1.2, oos_metrics["expectancyR"] / is_metrics["expectancyR"])
        retention_bonus = ratio * 4.0

    dd_penalty = min(24.0, oos_metrics["maxDrawdownPercent"] * 1.25)
    sample_dampener = 0.35 + 0.65 * min(1.0, oos_metrics["trades"] / 10.0)
    wf_cov_dampener = 1.0 if wf_active_folds >= 2 else 0.72

    raw = (
        exp_comp + pf_comp + ret_comp + wf_comp + win_comp + retention_bonus - dd_penalty
    ) * sample_dampener * wf_cov_dampener

    return max(0.0, min(100.0, round_num(raw, 1)))


def evaluate_validation_gate(
    is_metrics: dict[str, Any],
    oos_metrics: dict[str, Any],
    wf_consistency_percent: float,
    wf_active_folds: int,
    wf_profitable_folds: int,
    config: dict[str, Any],
    poor_regimes: list[dict[str, Any]],
) -> tuple[str, list[str]]:
    min_oos = int(config.get("minOosTradesForValidation", 4))
    min_total = int(config.get("minTotalSampleForValidation", 10))
    total_is_oos = is_metrics["trades"] + oos_metrics["trades"]

    has_min_oos = oos_metrics["trades"] >= min_oos
    has_min_total = total_is_oos >= min_total
    has_min_wf = wf_active_folds >= 2

    reasons = [
        f"Sample size: {oos_metrics['trades']} OOS / {is_metrics['trades']} IS ({total_is_oos} combined, min {min_oos} OOS & {min_total} combined)",
        f"Walk-forward folds: {wf_profitable_folds}/{wf_active_folds} active test windows profitable ({wf_consistency_percent}% weighted consistency)",
        f"OOS Expectancy: {'+' if oos_metrics['expectancyR'] >= 0 else ''}{oos_metrics['expectancyR']}R | OOS PF: {oos_metrics['profitFactor'] if oos_metrics['profitFactor'] is not None else 'N/A'} | OOS MaxDD: {oos_metrics['maxDrawdownPercent']}%",
    ]
    if poor_regimes:
        worst = poor_regimes[0]
        reasons.append(
            f"Weakest condition: {worst['regime']} ({'+' if worst['oosExpectancyR'] >= 0 else ''}{worst['oosExpectancyR']}R across {worst['oosTrades']} OOS trades)"
        )

    if (
        oos_metrics["trades"] < max(3, min_oos - 1)
        or total_is_oos < max(6, min_total - 3)
        or wf_active_folds < 2
    ):
        reasons.insert(0, "Insufficient out-of-sample trades or walk-forward fold coverage to confirm edge")
        return ("Insufficient Evidence", reasons)

    if has_min_oos and (
        oos_metrics["expectancyR"] <= 0
        or oos_metrics["netReturnPercent"] <= 0
        or (oos_metrics["profitFactor"] or 0.0) < 1.0
        or wf_consistency_percent < 30
    ):
        reasons.insert(0, "Out-of-sample expectancy or profit factor collapsed below breakeven threshold")
        return ("Failed Validation", reasons)

    if (
        has_min_oos
        and has_min_total
        and has_min_wf
        and oos_metrics["expectancyR"] >= 0.08
        and (oos_metrics["profitFactor"] or 0.0) >= 1.2
        and oos_metrics["netReturnPercent"] > 0
        and is_metrics["expectancyR"] > 0
        and wf_consistency_percent >= 50
        and oos_metrics["maxDrawdownPercent"] <= 25
    ):
        reasons.insert(0, "Passed chronological IS + OOS + Walk-Forward consistency gates with zero holdout leakage")
        return ("Validated", reasons)

    reasons.insert(0, "Positive OOS edge observed, but below full sample, IS-retention, or WF consistency gate")
    return ("Preliminary Candidate", reasons)


def get_trading_session_for_timestamp(unix_sec: int) -> str:
    hour = datetime.fromtimestamp(unix_sec, tz=timezone.utc).hour
    for session, start_h, end_h in SESSION_WINDOWS:
        if start_h <= hour < end_h:
            return session
    return "Late / Rollover (21–00 UTC)"


def _approx_normal_cdf(z: float) -> float:
    t = 1.0 / (1.0 + 0.2316419 * abs(z))
    d = 0.3989423 * math.exp((-z * z) / 2.0)
    p = d * t * (0.3193815 + t * (-0.3565638 + t * (1.781478 + t * (-1.821256 + t * 1.330274))))
    return (1.0 - p) if z >= 0 else p


def compute_edge_confidence_percent(pre_holdout_trades: list[tuple[int, int, int, int, float]]) -> float:
    n = len(pre_holdout_trades)
    if n < 4:
        return 0.0
    rs = [t[4] for t in pre_holdout_trades]
    mean = sum(rs) / n
    if mean <= 0:
        return 0.0
    variance = sum((v - mean) ** 2 for v in rs) / max(1, n - 1)
    sd = math.sqrt(variance)
    if sd <= 1e-8:
        return 99.0
    t_stat = mean / (sd / math.sqrt(n))
    df_penalty = math.sqrt(max(1, n - 1) / (n + 2))
    cdf = _approx_normal_cdf(t_stat * df_penalty)
    return round_num(max(0.0, min(99.9, cdf * 100.0)), 1)


def compute_session_time_breakdown(
    pre_holdout_trades: list[tuple[int, int, int, int, float]],
    holdout_trades: list[tuple[int, int, int, int, float]],
    risk_per_trade_percent: float,
    timeframe: str,
    symbol: str,
) -> dict[str, Any]:
    pre_by_sess: dict[str, list[tuple[int, int, int, int, float]]] = {w[0]: [] for w in SESSION_WINDOWS}
    hold_by_sess: dict[str, list[tuple[int, int, int, int, float]]] = {w[0]: [] for w in SESSION_WINDOWS}
    for t in pre_holdout_trades:
        pre_by_sess[get_trading_session_for_timestamp(t[0])].append(t)
    for t in holdout_trades:
        hold_by_sess[get_trading_session_for_timestamp(t[0])].append(t)

    breakdown = []
    for session, start_h, end_h in SESSION_WINDOWS:
        pre_m = compute_isolated_segment_metrics(
            pre_by_sess[session], risk_per_trade_percent, timeframe, symbol
        )
        hold_m = compute_isolated_segment_metrics(
            hold_by_sess[session], risk_per_trade_percent, timeframe, symbol
        )
        breakdown.append(
            {
                "session": session,
                "utcStartHour": start_h,
                "utcEndHour": end_h,
                "preHoldoutTrades": pre_m["trades"],
                "winRate": pre_m["winRate"],
                "expectancyR": pre_m["expectancyR"],
                "profitFactor": pre_m["profitFactor"],
                "netReturnPercent": pre_m["netReturnPercent"],
                "holdoutTrades": hold_m["trades"],
                "holdoutExpectancyR": hold_m["expectancyR"],
            }
        )

    qualified = [
        b
        for b in breakdown
        if b["preHoldoutTrades"] >= 2 and b["expectancyR"] > 0 and b["netReturnPercent"] > 0
    ]
    qualified.sort(
        key=lambda b: b["expectancyR"] * math.sqrt(b["preHoldoutTrades"]),
        reverse=True,
    )
    best_row = qualified[0] if qualified else None
    best_session = best_row["session"] if best_row else None
    best_utc_hours = (
        f"{best_row['utcStartHour']:02d}:00–{best_row['utcEndHour'] % 24:02d}:00 UTC"
        if best_row
        else None
    )
    avoid_sessions = [
        b["session"]
        for b in breakdown
        if b["preHoldoutTrades"] >= 2
        and (
            b["expectancyR"] < 0
            or b["netReturnPercent"] < 0
            or (b["profitFactor"] or 0.0) < 0.95
        )
    ]
    return {
        "breakdown": breakdown,
        "bestSession": best_session,
        "bestUtcHours": best_utc_hours,
        "avoidSessions": avoid_sessions,
    }


def evaluate_production_audit(
    validation_status: str,
    is_metrics: dict[str, Any],
    oos_metrics: dict[str, Any],
    holdout_metrics: dict[str, Any],
    edge_confidence_percent: float,
) -> dict[str, Any]:
    is_oos_decay = (
        round_num(oos_metrics["expectancyR"] / is_metrics["expectancyR"], 2)
        if is_metrics["expectancyR"] > 0.02
        else None
    )
    holdout_confirmed = (
        holdout_metrics["trades"] >= 3
        and holdout_metrics["expectancyR"] > 0
        and holdout_metrics["netReturnPercent"] > 0
        and (holdout_metrics["profitFactor"] or 0.0) >= 1.05
    )
    holdout_collapsed = (
        holdout_metrics["trades"] >= 3
        and (holdout_metrics["expectancyR"] <= 0 or holdout_metrics["netReturnPercent"] <= 0)
    )

    readiness = "Not Ready"
    summary_note = "Insufficient unseen trades or negative test expectancy."

    if validation_status == "Validated" and holdout_confirmed and oos_metrics["trades"] >= 5:
        readiness = "Production Ready"
        summary_note = f"Passed IS + OOS + Walk-Forward AND stayed profitable on {holdout_metrics['trades']} untouched Final Check trades (+{holdout_metrics['netReturnPercent']}%)."
    elif validation_status in ("Validated", "Preliminary Candidate") and holdout_collapsed:
        readiness = "Overfit / Decayed"
        summary_note = f"Looked strong in Unseen Test, but lost {holdout_metrics['netReturnPercent']}% across {holdout_metrics['trades']} Final Check trades. Skip live trading."
    elif validation_status in ("Validated", "Preliminary Candidate"):
        readiness = "Verify Paper"
        summary_note = (
            f"Strong pre-holdout edge, only {holdout_metrics['trades']} Final Check trades so far. Verify on paper first."
            if holdout_metrics["trades"] < 3
            else f"Profitable overall, borderline sample or confidence ({edge_confidence_percent}%)."
        )

    return {
        "readiness": readiness,
        "holdoutConfirmed": holdout_confirmed,
        "edgeConfidencePercent": edge_confidence_percent,
        "isOosDecayRatio": is_oos_decay,
        "summaryNote": summary_note,
    }


def combo_sort_key(combo: dict[str, Any]) -> tuple[Any, ...]:
    return (
        -STATUS_TIER.get(combo["validationStatus"], 0),
        -float(combo["oosScore"]),
        -float(combo["oosMetrics"]["expectancyR"]),
        -float(combo["oosMetrics"]["profitFactor"] or 0.0),
        -float(combo["wfConsistencyPercent"]),
        -int(combo["oosMetrics"]["trades"]),
    )


def score_strategy_chunk(args: tuple[Any, ...]) -> list[dict[str, Any]]:
    """Worker-process pure scoring function over a slice of strategies for one series."""
    (
        strategy_entries,
        symbol,
        timeframe,
        htf_timeframe,
        start_time,
        is_end_time,
        oos_end_time,
        regime_by_time,
        regime_bar_counts,
        config,
    ) = args

    risk_pct = float(config.get("riskPerTradePercent", 1.0))
    min_oos_trades = int(config.get("minOosTradesForValidation", 4))
    out: list[dict[str, Any]] = []

    for strategy_def, raw_trades in strategy_entries:
        if not raw_trades:
            continue
        trades = [_extract_trade_tuple(t) for t in raw_trades]
        buckets: dict[str, dict[str, list[tuple[int, int, int, int, float]]]] = {
            r: {"is": [], "oos": [], "holdout": [], "preHoldout": []}
            for r in ALL_MARKET_REGIMES
        }
        all_pre_holdout: list[tuple[int, int, int, int, float]] = []
        all_holdout: list[tuple[int, int, int, int, float]] = []

        for t in trades:
            entry_regime = regime_by_time.get(t[0], "Transitional")
            split = classify_trade_split(t[0], t[2], is_end_time, oos_end_time)
            b = buckets.get(entry_regime) or buckets["Transitional"]
            if split == "IS":
                b["is"].append(t)
                b["preHoldout"].append(t)
                all_pre_holdout.append(t)
            elif split == "OOS":
                b["oos"].append(t)
                b["preHoldout"].append(t)
                all_pre_holdout.append(t)
            else:
                b["holdout"].append(t)
                all_holdout.append(t)

        all_regimes_breakdown = []
        for regime in ALL_MARKET_REGIMES:
            b = buckets[regime]
            all_regimes_breakdown.append(
                {
                    "regime": regime,
                    "barsInRegime": int(regime_bar_counts.get(regime, 0)),
                    "isMetrics": compute_isolated_segment_metrics(b["is"], risk_pct, timeframe, symbol),
                    "oosMetrics": compute_isolated_segment_metrics(b["oos"], risk_pct, timeframe, symbol),
                    "holdoutMetrics": compute_isolated_segment_metrics(b["holdout"], risk_pct, timeframe, symbol),
                    "fullPreHoldoutMetrics": compute_isolated_segment_metrics(b["preHoldout"], risk_pct, timeframe, symbol),
                }
            )

        poor_regimes = sorted(
            [
                {
                    "regime": rb["regime"],
                    "oosTrades": rb["oosMetrics"]["trades"],
                    "oosExpectancyR": rb["oosMetrics"]["expectancyR"],
                    "oosProfitFactor": rb["oosMetrics"]["profitFactor"],
                    "oosNetReturnPercent": rb["oosMetrics"]["netReturnPercent"],
                }
                for rb in all_regimes_breakdown
                if rb["oosMetrics"]["trades"] >= 2
                and (
                    rb["oosMetrics"]["expectancyR"] < 0
                    or rb["oosMetrics"]["netReturnPercent"] < 0
                    or (rb["oosMetrics"]["profitFactor"] or 0.0) < 1.0
                )
            ],
            key=lambda p: p["oosExpectancyR"],
        )

        for rb in all_regimes_breakdown:
            regime = rb["regime"]
            b = buckets[regime]
            total_is_oos = rb["isMetrics"]["trades"] + rb["oosMetrics"]["trades"]
            if total_is_oos < 2 or rb["oosMetrics"]["trades"] == 0:
                continue

            wf = compute_walk_forward_folds(
                b["preHoldout"], start_time, oos_end_time, risk_pct, timeframe, symbol
            )
            oos_score = compute_oos_ranking_score(
                rb["isMetrics"],
                rb["oosMetrics"],
                wf["wfConsistencyPercent"],
                wf["activeFolds"],
            )
            poor_other = [p for p in poor_regimes if p["regime"] != regime]
            val_status, val_reasons = evaluate_validation_gate(
                rb["isMetrics"],
                rb["oosMetrics"],
                wf["wfConsistencyPercent"],
                wf["activeFolds"],
                wf["profitableFolds"],
                config,
                poor_other,
            )

            strengths = []
            weaknesses = []
            recommended = []

            oos_m = rb["oosMetrics"]
            is_m = rb["isMetrics"]
            if oos_m["expectancyR"] > 0.15:
                strengths.append(f"Strong OOS expectancy (+{oos_m['expectancyR']}R / trade)")
            if (oos_m["profitFactor"] or 0.0) >= 1.4:
                strengths.append(f"Healthy OOS Profit Factor ({oos_m['profitFactor']})")
            if wf["wfConsistencyPercent"] >= 60:
                strengths.append(
                    f"Walk-forward stability ({wf['profitableFolds']}/{wf['activeFolds']} test windows profitable)"
                )
            if oos_m["maxDrawdownPercent"] <= 5:
                strengths.append(f"Contained OOS drawdown ({oos_m['maxDrawdownPercent']}%)")
            if is_m["expectancyR"] > 0 and oos_m["expectancyR"] >= is_m["expectancyR"] * 0.7:
                strengths.append("Low IS-to-OOS decay")

            if oos_m["expectancyR"] <= 0:
                weaknesses.append(f"Negative OOS expectancy ({oos_m['expectancyR']}R)")
            if oos_m["trades"] < min_oos_trades:
                weaknesses.append(f"Low OOS trade sample ({oos_m['trades']} < {min_oos_trades})")
            if oos_m["maxDrawdownPercent"] > 12:
                weaknesses.append(f"Elevated OOS drawdown ({oos_m['maxDrawdownPercent']}%)")
            if wf["activeFolds"] < 2 or wf["wfConsistencyPercent"] < 50:
                weaknesses.append(f"Uneven walk-forward consistency ({wf['wfConsistencyPercent']}%)")
            for pr in poor_regimes[:2]:
                if pr["regime"] != regime:
                    weaknesses.append(
                        f"Avoid {pr['regime']} ({'+' if pr['oosExpectancyR'] >= 0 else ''}{pr['oosExpectancyR']}R OOS over {pr['oosTrades']} trades)"
                    )

            use_regime_scope = len(b["preHoldout"]) >= 4
            pre_scope = b["preHoldout"] if use_regime_scope else all_pre_holdout
            hold_scope = b["holdout"] if use_regime_scope else all_holdout
            sess_stats = compute_session_time_breakdown(
                pre_scope, hold_scope, risk_pct, timeframe, symbol
            )
            edge_conf = compute_edge_confidence_percent(b["preHoldout"])
            prod_audit = evaluate_production_audit(
                val_status, is_m, oos_m, rb["holdoutMetrics"], edge_conf
            )

            recommended.append(
                f"Trade {strategy_def['name']} on {symbol} ({timeframe}, HTF {htf_timeframe}) during {regime} regime"
            )
            if sess_stats["bestSession"]:
                recommended.append(f"Best Time Window: {sess_stats['bestSession']}")
            if poor_regimes:
                recommended.append(
                    f"Stand aside or reduce risk during {', '.join(p['regime'] for p in poor_regimes)}"
                )
            if val_status != "Validated":
                recommended.append(
                    f"Status {val_status} — collect more closed historical samples before live allocation"
                )

            out.append(
                {
                    "comboKey": f"{strategy_def['id']}__{symbol}__{timeframe}__{regime}",
                    "rank": 0,
                    "strategy": strategy_def,
                    "symbol": symbol,
                    "timeframe": timeframe,
                    "htfTimeframe": htf_timeframe,
                    "regime": regime,
                    "validationStatus": val_status,
                    "validationReasons": val_reasons,
                    "oosScore": oos_score,
                    "wfConsistencyPercent": wf["wfConsistencyPercent"],
                    "wfProfitableFolds": wf["profitableFolds"],
                    "wfActiveFolds": wf["activeFolds"],
                    "barsInRegime": rb["barsInRegime"],
                    "totalIsOosTrades": total_is_oos,
                    "isMetrics": is_m,
                    "oosMetrics": oos_m,
                    "holdoutMetrics": rb["holdoutMetrics"],
                    "poorRegimes": poor_regimes,
                    "allRegimesBreakdown": all_regimes_breakdown,
                    "walkForwardFolds": wf["folds"],
                    "strengths": strengths,
                    "weaknesses": weaknesses,
                    "recommendedConditions": recommended,
                    "bestSession": sess_stats["bestSession"],
                    "bestUtcHours": sess_stats["bestUtcHours"],
                    "avoidSessions": sess_stats["avoidSessions"],
                    "sessionBreakdown": sess_stats["breakdown"],
                    "productionAudit": prod_audit,
                }
            )
    return out


class DiscoveryJobManager:
    """Manages multi-process Python scoring jobs with streaming Top-600 pruning."""

    def __init__(self, max_workers: int | None = None) -> None:
        cpu_n = os.cpu_count() or 2
        self.max_workers = max_workers or max(1, min(6, cpu_n - 1))
        self._lock = threading.RLock()
        self._jobs: dict[str, dict[str, Any]] = {}
        self._executor: ProcessPoolExecutor | None = (
            ProcessPoolExecutor(max_workers=self.max_workers) if self.max_workers > 1 else None
        )

    def shutdown(self) -> None:
        if self._executor is not None:
            self._executor.shutdown(wait=False, cancel_futures=True)
            self._executor = None

    def create_job(
        self,
        job_id: str,
        config: dict[str, Any],
        strategies: list[dict[str, Any]],
        started_at: int | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            job = {
                "jobId": job_id,
                "startedAt": int(started_at or time.time() * 1000),
                "config": config,
                "strategiesMap": {s["id"]: s for s in strategies},
                "strategiesCount": len(strategies),
                "marketCoverage": [],
                "instrumentsScanned": set(),
                "timeframesScanned": set(),
                "validatedAndPrelim": [],
                "restBuffer": [],
            }
            self._jobs[job_id] = job
            return {"jobId": job_id, "strategiesCount": len(strategies)}

    def abort_job(self, job_id: str) -> None:
        with self._lock:
            self._jobs.pop(job_id, None)

    def _get_job(self, job_id: str) -> dict[str, Any]:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise KeyError(f"Unknown discovery job: {job_id}")
            return job

    def score_and_ingest_series(self, job_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        job = self._get_job(job_id)
        strategies_map: dict[str, dict[str, Any]] = job["strategiesMap"]
        config: dict[str, Any] = job["config"]

        coverage = payload.get("coverage")
        symbol = payload["symbol"]
        timeframe = payload["timeframe"]
        htf_timeframe = payload["htfTimeframe"]

        if payload.get("error"):
            with self._lock:
                if coverage:
                    job["marketCoverage"].append(coverage)
            return {"combosScored": 0}

        start_time = int(payload["startTime"])
        is_end_time = int(payload["isEndTime"])
        oos_end_time = int(payload["oosEndTime"])
        regime_by_time_raw = payload.get("regimeByTime", {})
        regime_by_time = {int(k): v for k, v in regime_by_time_raw.items()}
        regime_bar_counts = payload.get("regimeDistribution", {})
        trades_by_strategy = payload.get("tradesByStrategy", {})

        active_entries: list[tuple[dict[str, Any], list[Any]]] = []
        for sid, raw_trades in trades_by_strategy.items():
            sdef = strategies_map.get(sid)
            if sdef and raw_trades:
                active_entries.append((sdef, raw_trades))

        scored_combos: list[dict[str, Any]] = []
        if active_entries:
            if self._executor is not None and len(active_entries) >= 120:
                chunk_size = max(40, math.ceil(len(active_entries) / self.max_workers))
                tasks = [
                    (
                        active_entries[i : i + chunk_size],
                        symbol,
                        timeframe,
                        htf_timeframe,
                        start_time,
                        is_end_time,
                        oos_end_time,
                        regime_by_time,
                        regime_bar_counts,
                        config,
                    )
                    for i in range(0, len(active_entries), chunk_size)
                ]
                for chunk_res in self._executor.map(score_strategy_chunk, tasks):
                    scored_combos.extend(chunk_res)
            else:
                scored_combos = score_strategy_chunk(
                    (
                        active_entries,
                        symbol,
                        timeframe,
                        htf_timeframe,
                        start_time,
                        is_end_time,
                        oos_end_time,
                        regime_by_time,
                        regime_bar_counts,
                        config,
                    )
                )

        with self._lock:
            if coverage:
                job["marketCoverage"].append(coverage)
            job["instrumentsScanned"].add(symbol)
            job["timeframesScanned"].add(timeframe)

            vp = job["validatedAndPrelim"]
            rb = job["restBuffer"]
            for c in scored_combos:
                if c["validationStatus"] in ("Validated", "Preliminary Candidate"):
                    vp.append(c)
                else:
                    rb.append(c)

            if len(vp) > MAX_KEPT_COMBOS * 2:
                vp.sort(key=combo_sort_key)
                job["validatedAndPrelim"] = vp[:MAX_KEPT_COMBOS]
            if len(rb) > MAX_KEPT_COMBOS:
                rb.sort(key=combo_sort_key)
                job["restBuffer"] = rb[:MAX_KEPT_COMBOS]

        return {"combosScored": len(scored_combos)}

    def finalize_job(self, job_id: str) -> dict[str, Any]:
        with self._lock:
            job = self._jobs.pop(job_id, None)
            if job is None:
                raise KeyError(f"Unknown discovery job: {job_id}")

        vp: list[dict[str, Any]] = job["validatedAndPrelim"]
        rb: list[dict[str, Any]] = job["restBuffer"]
        vp.sort(key=combo_sort_key)
        rb.sort(key=combo_sort_key)

        if len(vp) >= MAX_KEPT_COMBOS:
            kept = vp[:MAX_KEPT_COMBOS]
        else:
            kept = vp + rb[: MAX_KEPT_COMBOS - len(vp)]

        combinations = []
        validated_count = 0
        preliminary_count = 0
        insufficient_count = 0
        failed_count = 0

        for idx, c in enumerate(kept):
            c_copy = dict(c)
            c_copy["rank"] = idx + 1
            combinations.append(c_copy)
            st = c_copy["validationStatus"]
            if st == "Validated":
                validated_count += 1
            elif st == "Preliminary Candidate":
                preliminary_count += 1
            elif st == "Insufficient Evidence":
                insufficient_count += 1
            else:
                failed_count += 1

        now_ms = int(time.time() * 1000)
        started_at = int(job["startedAt"])
        suffix = "".join(random.choices(string.ascii_uppercase + string.digits, k=4))
        run_id = f"DISC-{started_at}-{suffix}"

        return {
            "id": run_id,
            "createdAt": started_at,
            "durationMs": max(1, now_ms - started_at),
            "config": job["config"],
            "strategiesEvaluatedCount": job["strategiesCount"],
            "marketCoverage": job["marketCoverage"],
            "summaryStats": {
                "totalCombinationsEvaluated": len(combinations),
                "validatedCount": validated_count,
                "preliminaryCount": preliminary_count,
                "insufficientCount": insufficient_count,
                "failedCount": failed_count,
                "instrumentsScanned": sorted(job["instrumentsScanned"]),
                "timeframesScanned": list(job["timeframesScanned"]),
            },
            "combinations": combinations,
        }
