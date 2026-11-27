"""Unit tests for the Python Discovery Scorer, Streaming Top-K Job Manager, and Normalized DB Repository."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from db import AnalyticsRepository  # noqa: E402
from discovery_scorer import (  # noqa: E402
    DiscoveryJobManager,
    compute_isolated_segment_metrics,
)


class TestDiscoveryScorerAndDb(unittest.TestCase):
    def test_schema_postgres_contains_normalized_tables(self) -> None:
        sql_path = Path(__file__).with_name("schema_postgres.sql")
        sql = sql_path.read_text(encoding="utf-8")
        for table in (
            "discovery_runs",
            "discovery_market_coverage",
            "discovery_combinations",
            "backtest_runs",
            "backtest_strategy_results",
            "live_strategy_basket",
            "signals",
        ):
            self.assertIn(f"CREATE TABLE IF NOT EXISTS {table}", sql)
        self.assertIn("ON DELETE CASCADE", sql)

    def test_isolated_segment_metrics_accuracy(self) -> None:
        trades = [
            (900, 1000, 2800, 2, 2.0),
            (3900, 4000, 5800, 2, 3.0),
            (6900, 7000, 8800, 2, -1.0),
            (9900, 10000, 11800, 2, -1.0),
        ]
        seg = compute_isolated_segment_metrics(trades, 1.0, "15m", "BTCUSDT")
        self.assertEqual(seg["trades"], 4)
        self.assertEqual(seg["wins"], 2)
        self.assertEqual(seg["losses"], 2)
        self.assertEqual(seg["avgWinR"], 2.5)
        self.assertEqual(seg["avgLossR"], 1.0)
        self.assertEqual(seg["rewardToRiskRatio"], 2.5)
        self.assertEqual(seg["winRate"], 50.0)

    def test_streaming_job_isolates_holdout_and_persists_normalized_sqlite(self) -> None:
        repo = AnalyticsRepository(sqlite_path=":memory:")
        self.assertEqual(repo.dialect, "sqlite")

        strategies = [
            {
                "id": f"STRAT_{i}",
                "name": f"Strategy {i}",
                "category": "SMC" if i % 2 == 0 else "Price Action",
                "summary": "Deterministic test strategy",
                "entryRules": ["Rule A"],
                "riskRules": ["Risk B"],
            }
            for i in range(150)
        ]

        start_time = 1_700_000_000
        is_end = start_time + 50 * 900
        oos_end = start_time + 90 * 900
        end_time = start_time + 120 * 900

        regime_by_time = {
            str(start_time + k * 900): ("Trending" if k % 2 == 0 else "Ranging")
            for k in range(121)
        }

        def build_trades(holdout_r: float) -> dict[str, list[list[float]]]:
            out: dict[str, list[list[float]]] = {}
            for idx, s in enumerate(strategies):
                tr: list[list[float]] = []
                # IS trades
                for k in range(0, 40, 8):
                    sig_t = start_time + k * 900
                    tr.append([sig_t, sig_t + 900, sig_t + 2700, 2, 1.8 if idx % 3 == 0 else -0.5])
                # OOS trades spanning across WF folds
                for k in range(52, 88, 6):
                    sig_t = start_time + k * 900
                    tr.append([sig_t, sig_t + 900, sig_t + 2700, 2, 1.6 if idx % 3 == 0 else -0.8])
                # Holdout trades (mutated in run B!)
                for k in range(94, 114, 4):
                    sig_t = start_time + k * 900
                    tr.append([sig_t, sig_t + 900, sig_t + 2700, 2, holdout_r])
                out[s["id"]] = tr
            return out

        cfg = {
            "symbols": ["BTCUSDT"],
            "timeframes": ["15m"],
            "barsPerTimeframe": 120,
            "initialCapital": 10000,
            "riskPerTradePercent": 1.0,
            "commissionBps": 4,
            "slippageBps": 2,
            "minRiskReward": 1.5,
            "moveStopToBreakevenAfterTp1": True,
            "strategyScope": "all",
            "minOosTradesForValidation": 4,
            "minTotalSampleForValidation": 8,
            "isRatio": 0.5,
            "oosRatio": 0.25,
        }

        mgr = DiscoveryJobManager(max_workers=2)
        try:
            mgr.create_job("JOB-A", cfg, strategies, 1_700_000_000_000)
            mgr.score_and_ingest_series(
                "JOB-A",
                {
                    "symbol": "BTCUSDT",
                    "timeframe": "15m",
                    "htfTimeframe": "4H",
                    "startTime": start_time,
                    "isEndTime": is_end,
                    "oosEndTime": oos_end,
                    "regimeByTime": regime_by_time,
                    "regimeDistribution": {"Trending": 60, "Ranging": 60, "High Volatility": 0, "Low Volatility": 0, "Transitional": 0},
                    "coverage": {
                        "symbol": "BTCUSDT",
                        "timeframe": "15m",
                        "htfTimeframe": "4H",
                        "totalBars": 120,
                        "evaluatedBars": 100,
                        "isBars": 50,
                        "oosBars": 40,
                        "holdoutBars": 30,
                        "startTime": start_time,
                        "isEndTime": is_end,
                        "oosEndTime": oos_end,
                        "endTime": end_time,
                        "provider": "Test",
                        "regimeDistribution": {"Trending": 60, "Ranging": 60, "High Volatility": 0, "Low Volatility": 0, "Transitional": 0},
                    },
                    "tradesByStrategy": build_trades(holdout_r=2.5),
                },
            )
            run_a = mgr.finalize_job("JOB-A")

            mgr.create_job("JOB-B", cfg, strategies, 1_700_000_001_000)
            mgr.score_and_ingest_series(
                "JOB-B",
                {
                    "symbol": "BTCUSDT",
                    "timeframe": "15m",
                    "htfTimeframe": "4H",
                    "startTime": start_time,
                    "isEndTime": is_end,
                    "oosEndTime": oos_end,
                    "regimeByTime": regime_by_time,
                    "regimeDistribution": {"Trending": 60, "Ranging": 60, "High Volatility": 0, "Low Volatility": 0, "Transitional": 0},
                    "coverage": {
                        "symbol": "BTCUSDT",
                        "timeframe": "15m",
                        "htfTimeframe": "4H",
                        "totalBars": 120,
                        "evaluatedBars": 100,
                        "isBars": 50,
                        "oosBars": 40,
                        "holdoutBars": 30,
                        "startTime": start_time,
                        "isEndTime": is_end,
                        "oosEndTime": oos_end,
                        "endTime": end_time,
                        "provider": "Test",
                        "regimeDistribution": {"Trending": 60, "Ranging": 60, "High Volatility": 0, "Low Volatility": 0, "Transitional": 0},
                    },
                    "tradesByStrategy": build_trades(holdout_r=-3.0),
                },
            )
            run_b = mgr.finalize_job("JOB-B")
        finally:
            mgr.shutdown()

        self.assertGreater(len(run_a["combinations"]), 20)
        self.assertEqual(len(run_a["combinations"]), len(run_b["combinations"]))

        # Verify zero holdout leakage: IS, OOS, oosScore, WF, validationStatus identical!
        for a, b in zip(run_a["combinations"][:30], run_b["combinations"][:30]):
            self.assertEqual(a["comboKey"], b["comboKey"])
            self.assertEqual(a["rank"], b["rank"])
            self.assertEqual(a["oosScore"], b["oosScore"])
            self.assertEqual(a["validationStatus"], b["validationStatus"])
            self.assertEqual(a["isMetrics"], b["isMetrics"])
            self.assertEqual(a["oosMetrics"], b["oosMetrics"])
            self.assertNotEqual(a["holdoutMetrics"]["netReturnPercent"], b["holdoutMetrics"]["netReturnPercent"])

        # Save, list, get, delete in normalized DB
        repo.save_discovery_run(run_a)
        listed = repo.list_discovery_runs()
        self.assertEqual(len(listed), 1)
        self.assertEqual(listed[0]["id"], run_a["id"])
        loaded = repo.get_discovery_run(run_a["id"])
        self.assertIsNotNone(loaded)
        assert loaded is not None
        self.assertEqual(len(loaded["combinations"]), len(run_a["combinations"]))
        self.assertTrue(repo.delete_discovery_run(run_a["id"]))
        self.assertEqual(repo.list_discovery_runs(), [])
        repo.close()


if __name__ == "__main__":
    unittest.main()
