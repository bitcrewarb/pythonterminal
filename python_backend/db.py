"""
Unified normalized relational database repository for GOLD BTC TERMINAL (Python Primary Backend).

Supports:
1. PostgreSQL via PGHOST/PGPORT/PGUSER/PGPASSWORD/PGDATABASE (or SQL_HOST/SQL_USER/SQL_PASSWORD/SQL_DB_NAME)
   using psycopg (v3) or psycopg2 when configured and installed.
2. Normalized SQLite WAL fallback (data/python_analytics.sqlite) with identical relational tables,
   foreign-key cascades, and indexed queries when running without an external PostgreSQL daemon.
3. One-time idempotent migration from legacy Node SQLite stores (data/platform.sqlite, data/backtests.sqlite)
   if present and non-empty.

All SQL statements are strictly parameterized to prevent SQL injection.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

MAX_DISCOVERY_RUNS = max(5, int(os.environ.get("MAX_DISCOVERY_RUNS", "15")))
MAX_BACKTEST_RUNS = max(5, int(os.environ.get("MAX_BACKTEST_RUNS", "25")))


def _detect_pg_config() -> dict[str, Any] | None:
    host = os.environ.get("PGHOST") or os.environ.get("SQL_HOST") or ""
    dbname = os.environ.get("PGDATABASE") or os.environ.get("SQL_DB_NAME") or ""
    user = os.environ.get("PGUSER") or os.environ.get("SQL_USER") or ""
    password = os.environ.get("PGPASSWORD") or os.environ.get("SQL_PASSWORD") or ""
    port_raw = os.environ.get("PGPORT") or os.environ.get("SQL_PORT") or "5432"
    if not (host.strip() and dbname.strip() and user.strip()):
        return None
    try:
        port = int(port_raw)
    except ValueError:
        port = 5432
    return {
        "host": host.strip(),
        "port": port,
        "dbname": dbname.strip(),
        "user": user.strip(),
        "password": password,
    }


def _try_import_pg_driver():
    try:
        import psycopg  # type: ignore

        return ("psycopg3", psycopg)
    except ImportError:
        pass
    try:
        import psycopg2  # type: ignore

        return ("psycopg2", psycopg2)
    except ImportError:
        return None


SQLITE_SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA busy_timeout = 5000;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS users (
  id TEXT PRIMARY KEY,
  email TEXT NOT NULL UNIQUE,
  password_hash TEXT NOT NULL,
  role TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  last_login_at INTEGER
);

CREATE TABLE IF NOT EXISTS auth_sessions (
  token TEXT PRIMARY KEY,
  user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  email TEXT NOT NULL,
  role TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  expires_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_auth_sessions_expires
  ON auth_sessions (expires_at);

CREATE TABLE IF NOT EXISTS audit_logs (
  id TEXT PRIMARY KEY,
  category TEXT NOT NULL,
  action TEXT NOT NULL,
  actor TEXT NOT NULL,
  details TEXT NOT NULL,
  severity TEXT NOT NULL,
  timestamp INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_timestamp
  ON audit_logs (timestamp DESC);

CREATE TABLE IF NOT EXISTS platform_settings (
  key TEXT PRIMARY KEY,
  payload_json TEXT NOT NULL,
  updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS alert_rules_state (
  id TEXT PRIMARY KEY,
  payload_json TEXT NOT NULL,
  updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS alert_history_records (
  id TEXT PRIMARY KEY,
  symbol TEXT NOT NULL,
  type TEXT NOT NULL,
  timestamp INTEGER NOT NULL,
  payload_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_alert_history_ts
  ON alert_history_records (timestamp DESC);

CREATE TABLE IF NOT EXISTS paper_order_records (
  id TEXT PRIMARY KEY,
  signal_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL UNIQUE,
  status TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  payload_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_paper_orders_created
  ON paper_order_records (created_at DESC);

CREATE TABLE IF NOT EXISTS paper_position_records (
  id TEXT PRIMARY KEY,
  signal_id TEXT NOT NULL,
  symbol TEXT NOT NULL,
  status TEXT NOT NULL,
  opened_at INTEGER NOT NULL,
  closed_at INTEGER,
  payload_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_paper_positions_status
  ON paper_position_records (status, opened_at DESC);

CREATE TABLE IF NOT EXISTS risk_engine_state (
  id TEXT PRIMARY KEY,
  payload_json TEXT NOT NULL,
  updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS trade_journal (
  id TEXT PRIMARY KEY,
  signal_id TEXT NOT NULL,
  symbol TEXT NOT NULL,
  direction TEXT NOT NULL,
  strategy_id TEXT NOT NULL,
  status TEXT NOT NULL,
  outcome TEXT NOT NULL,
  realized_r REAL NOT NULL,
  realized_pnl_usd REAL NOT NULL,
  executed_at INTEGER NOT NULL,
  closed_at INTEGER,
  updated_at INTEGER NOT NULL,
  payload_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_trade_journal_executed
  ON trade_journal (executed_at DESC);

CREATE TABLE IF NOT EXISTS broker_connections (
  id TEXT PRIMARY KEY,
  broker_name TEXT NOT NULL,
  server TEXT NOT NULL,
  login TEXT NOT NULL,
  is_demo INTEGER NOT NULL DEFAULT 1,
  connected INTEGER NOT NULL DEFAULT 0,
  read_only INTEGER NOT NULL DEFAULT 1,
  last_heartbeat_at INTEGER,
  created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS mt5_bridge_state (
  id TEXT PRIMARY KEY,
  payload_json TEXT NOT NULL,
  updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS mt5_execution_settings (
  id TEXT PRIMARY KEY,
  payload_json TEXT NOT NULL,
  updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS mt5_trade_commands (
  id TEXT PRIMARY KEY,
  status TEXT NOT NULL,
  signal_id TEXT,
  created_at INTEGER NOT NULL,
  payload_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_mt5_commands_created
  ON mt5_trade_commands (created_at DESC);

CREATE TABLE IF NOT EXISTS mt5_managed_trades (
  id TEXT PRIMARY KEY,
  signal_id TEXT NOT NULL,
  symbol TEXT NOT NULL,
  status TEXT NOT NULL,
  opened_at INTEGER NOT NULL,
  closed_at INTEGER,
  payload_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_mt5_managed_opened
  ON mt5_managed_trades (opened_at DESC);

CREATE TABLE IF NOT EXISTS discovery_runs (
  id TEXT PRIMARY KEY,
  created_at INTEGER NOT NULL,
  duration_ms INTEGER NOT NULL,
  strategies_evaluated_count INTEGER NOT NULL,
  instruments_count INTEGER NOT NULL,
  timeframes_count INTEGER NOT NULL,
  validated_count INTEGER NOT NULL,
  preliminary_count INTEGER NOT NULL,
  insufficient_count INTEGER NOT NULL DEFAULT 0,
  failed_count INTEGER NOT NULL DEFAULT 0,
  total_combinations INTEGER NOT NULL,
  top_combo_label TEXT,
  top_combo_oos_score REAL,
  top_combo_oos_return_percent REAL,
  config_json TEXT NOT NULL,
  summary_stats_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_discovery_runs_created
  ON discovery_runs (created_at DESC);

CREATE TABLE IF NOT EXISTS discovery_market_coverage (
  run_id TEXT NOT NULL REFERENCES discovery_runs(id) ON DELETE CASCADE,
  symbol TEXT NOT NULL,
  timeframe TEXT NOT NULL,
  htf_timeframe TEXT NOT NULL,
  total_bars INTEGER NOT NULL,
  evaluated_bars INTEGER NOT NULL,
  is_bars INTEGER NOT NULL,
  oos_bars INTEGER NOT NULL,
  holdout_bars INTEGER NOT NULL,
  start_time INTEGER NOT NULL,
  is_end_time INTEGER NOT NULL,
  oos_end_time INTEGER NOT NULL,
  end_time INTEGER NOT NULL,
  provider TEXT NOT NULL,
  regime_distribution_json TEXT NOT NULL,
  error TEXT,
  PRIMARY KEY (run_id, symbol, timeframe)
);

CREATE TABLE IF NOT EXISTS discovery_combinations (
  run_id TEXT NOT NULL REFERENCES discovery_runs(id) ON DELETE CASCADE,
  combo_key TEXT NOT NULL,
  rank INTEGER NOT NULL,
  strategy_id TEXT NOT NULL,
  strategy_name TEXT NOT NULL,
  strategy_category TEXT NOT NULL,
  symbol TEXT NOT NULL,
  timeframe TEXT NOT NULL,
  htf_timeframe TEXT NOT NULL,
  regime TEXT NOT NULL,
  validation_status TEXT NOT NULL,
  readiness TEXT,
  oos_score REAL NOT NULL,
  oos_return_percent REAL NOT NULL,
  oos_profit_factor REAL,
  oos_win_rate REAL NOT NULL,
  oos_expectancy_r REAL NOT NULL,
  wf_consistency_percent REAL NOT NULL,
  payload_json TEXT NOT NULL,
  PRIMARY KEY (run_id, combo_key)
);

CREATE INDEX IF NOT EXISTS idx_discovery_combos_run_rank
  ON discovery_combinations (run_id, rank ASC);

CREATE INDEX IF NOT EXISTS idx_discovery_combos_filter
  ON discovery_combinations (symbol, timeframe, validation_status, oos_score DESC);

CREATE TABLE IF NOT EXISTS backtest_runs (
  id TEXT PRIMARY KEY,
  created_at INTEGER NOT NULL,
  duration_ms INTEGER NOT NULL,
  symbol TEXT NOT NULL,
  timeframe TEXT NOT NULL,
  bars INTEGER NOT NULL,
  best_strategy_id TEXT,
  best_strategy_name TEXT,
  best_net_return_percent REAL,
  best_profit_factor REAL,
  best_win_rate REAL,
  strategy_count INTEGER NOT NULL,
  config_json TEXT NOT NULL,
  data_range_json TEXT NOT NULL,
  best_strategy_reason TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_backtest_runs_created
  ON backtest_runs (created_at DESC);

CREATE TABLE IF NOT EXISTS backtest_strategy_results (
  run_id TEXT NOT NULL REFERENCES backtest_runs(id) ON DELETE CASCADE,
  strategy_id TEXT NOT NULL,
  rank INTEGER NOT NULL,
  strategy_name TEXT NOT NULL,
  strategy_category TEXT NOT NULL,
  net_return_percent REAL NOT NULL,
  profit_factor REAL,
  win_rate REAL NOT NULL,
  composite_score REAL NOT NULL,
  total_trades INTEGER NOT NULL,
  payload_json TEXT NOT NULL,
  PRIMARY KEY (run_id, strategy_id)
);

CREATE INDEX IF NOT EXISTS idx_backtest_strategy_results_rank
  ON backtest_strategy_results (run_id, rank ASC);

CREATE TABLE IF NOT EXISTS live_strategy_basket (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  updated_at INTEGER NOT NULL,
  payload_json TEXT NOT NULL
);
"""


def _parse_json(val: Any) -> Any:
    if isinstance(val, (dict, list)):
        return val
    return json.loads(val)


def _dumps(val: Any) -> str:
    return json.dumps(val, separators=(",", ":"))


class AnalyticsRepository:
    def __init__(self, sqlite_path: str | None = None) -> None:
        self._lock = threading.RLock()
        self.dialect = "sqlite"
        self._pg_mod: Any = None
        self._pg_driver_name: str | None = None
        self._pg_cfg = _detect_pg_config()
        self._pg_conn: Any = None
        self._sqlite_conn: sqlite3.Connection | None = None

        default_path = os.environ.get(
            "PY_ANALYTICS_DB_PATH",
            str(Path.cwd() / "data" / "python_analytics.sqlite"),
        )
        self.sqlite_path = sqlite_path or default_path

        if self._pg_cfg is not None:
            drv = _try_import_pg_driver()
            if drv is not None:
                self._pg_driver_name, self._pg_mod = drv
                try:
                    self._connect_pg()
                    self.dialect = "postgresql"
                except Exception:
                    self._pg_conn = None
                    self.dialect = "sqlite"

        if self.dialect == "sqlite":
            if self.sqlite_path != ":memory:":
                Path(self.sqlite_path).parent.mkdir(parents=True, exist_ok=True)
            self._sqlite_conn = sqlite3.connect(self.sqlite_path, check_same_thread=False)
            self._sqlite_conn.row_factory = sqlite3.Row
            self._sqlite_conn.executescript(SQLITE_SCHEMA_SQL)
            self._sqlite_conn.commit()

        if self.sqlite_path != ":memory:":
            self._migrate_legacy_sqlite()

    def _connect_pg(self) -> None:
        assert self._pg_cfg is not None and self._pg_mod is not None
        self._pg_conn = self._pg_mod.connect(
            host=self._pg_cfg["host"],
            port=self._pg_cfg["port"],
            dbname=self._pg_cfg["dbname"],
            user=self._pg_cfg["user"],
            password=self._pg_cfg["password"],
        )
        schema_file = Path(__file__).with_name("schema_postgres.sql")
        schema_sql = schema_file.read_text(encoding="utf-8")
        with self._pg_conn.cursor() as cur:
            cur.execute(schema_sql)
        self._pg_conn.commit()

    def _ph(self, count: int) -> str:
        token = "%s" if self.dialect == "postgresql" else "?"
        return ", ".join([token] * count)

    def _p(self) -> str:
        return "%s" if self.dialect == "postgresql" else "?"

    def close(self) -> None:
        with self._lock:
            if self._pg_conn is not None:
                try:
                    self._pg_conn.close()
                except Exception:
                    pass
                self._pg_conn = None
            if self._sqlite_conn is not None:
                try:
                    self._sqlite_conn.close()
                except Exception:
                    pass
                self._sqlite_conn = None

    def _ensure_pg_conn(self) -> Any:
        if self._pg_conn is not None:
            closed = getattr(self._pg_conn, "closed", 0)
            if not closed:
                return self._pg_conn
        self._connect_pg()
        return self._pg_conn

    def _execute(self, sql: str, params: tuple[Any, ...] = ()) -> int:
        with self._lock:
            if self.dialect == "postgresql":
                conn = self._ensure_pg_conn()
                with conn.cursor() as cur:
                    cur.execute(sql, params)
                    rc = int(cur.rowcount or 0)
                conn.commit()
                return rc
            assert self._sqlite_conn is not None
            cur = self._sqlite_conn.execute(sql, params)
            self._sqlite_conn.commit()
            return int(cur.rowcount or 0)

    def _fetchone(self, sql: str, params: tuple[Any, ...] = ()) -> Any | None:
        with self._lock:
            if self.dialect == "postgresql":
                conn = self._ensure_pg_conn()
                with conn.cursor() as cur:
                    cur.execute(sql, params)
                    return cur.fetchone()
            assert self._sqlite_conn is not None
            return self._sqlite_conn.execute(sql, params).fetchone()

    def _fetchall(self, sql: str, params: tuple[Any, ...] = ()) -> list[Any]:
        with self._lock:
            if self.dialect == "postgresql":
                conn = self._ensure_pg_conn()
                with conn.cursor() as cur:
                    cur.execute(sql, params)
                    return cur.fetchall()
            assert self._sqlite_conn is not None
            return self._sqlite_conn.execute(sql, params).fetchall()

    # ========================================================================
    # Legacy SQLite Data Migration (one-time safe import when target is empty)
    # ========================================================================

    def _migrate_legacy_sqlite(self) -> None:
        data_dir = Path(self.sqlite_path).parent if self.sqlite_path != ":memory:" else Path.cwd() / "data"
        platform_db = Path(os.environ.get("PLATFORM_DB_PATH", str(data_dir / "platform.sqlite")))
        if platform_db.exists() and platform_db.stat().st_size > 0:
            try:
                src = sqlite3.connect(str(platform_db))
                src.row_factory = sqlite3.Row
                # Only import users if empty
                if not self._fetchone("SELECT id FROM users LIMIT 1"):
                    try:
                        for r in src.execute("SELECT * FROM users").fetchall():
                            self.create_user(
                                {
                                    "id": r["id"],
                                    "email": r["email"],
                                    "passwordHash": r["password_hash"],
                                    "role": r["role"],
                                    "createdAt": r["created_at"],
                                    "lastLoginAt": r["last_login_at"],
                                }
                            )
                    except Exception:
                        pass
                # Import journal if empty
                if not self._fetchone("SELECT id FROM trade_journal LIMIT 1"):
                    try:
                        for r in src.execute("SELECT payload_json FROM trade_journal").fetchall():
                            self.upsert_journal_entry(json.loads(r["payload_json"]))
                    except Exception:
                        pass
                # Import risk state if empty
                if not self._fetchone("SELECT id FROM risk_engine_state LIMIT 1"):
                    try:
                        r = src.execute("SELECT payload_json FROM risk_engine_state WHERE id = 'default'").fetchone()
                        if r:
                            self.save_risk_engine_state(json.loads(r["payload_json"]))
                    except Exception:
                        pass
                # Import alert rules if empty
                if not self._fetchone("SELECT id FROM alert_rules_state LIMIT 1"):
                    try:
                        r = src.execute("SELECT payload_json FROM alert_rules_state WHERE id = 'default'").fetchone()
                        if r:
                            self.save_alert_rules(json.loads(r["payload_json"]))
                    except Exception:
                        pass
                # Import MT5 settings & managed trades if empty
                if not self._fetchone("SELECT id FROM mt5_execution_settings LIMIT 1"):
                    try:
                        r = src.execute("SELECT payload_json FROM mt5_execution_settings WHERE id = 'default'").fetchone()
                        if r:
                            self.save_mt5_execution_settings(json.loads(r["payload_json"]))
                    except Exception:
                        pass
                if not self._fetchone("SELECT id FROM mt5_managed_trades LIMIT 1"):
                    try:
                        for r in src.execute("SELECT payload_json FROM mt5_managed_trades").fetchall():
                            self.upsert_mt5_managed_trade(json.loads(r["payload_json"]))
                    except Exception:
                        pass
                src.close()
            except Exception:
                pass

    # ========================================================================
    # Auth: Users, Sessions & Audit Logs
    # ========================================================================

    def get_user_by_email(self, email: str) -> dict[str, Any] | None:
        p = self._p()
        row = self._fetchone(
            f"SELECT id, email, role, password_hash, created_at, last_login_at FROM users WHERE email = {p}",
            (email.strip().lower(),),
        )
        if not row:
            return None
        return {
            "id": str(row[0]),
            "email": str(row[1]),
            "role": str(row[2]),
            "passwordHash": str(row[3]),
            "createdAt": int(row[4]),
            "lastLoginAt": int(row[5]) if row[5] is not None else None,
        }

    def create_user(self, user: dict[str, Any]) -> None:
        self._execute(
            f"""
            INSERT INTO users (id, email, password_hash, role, created_at, last_login_at)
            VALUES ({self._ph(6)})
            ON CONFLICT (email) DO NOTHING
            """,
            (
                user["id"],
                user["email"].strip().lower(),
                user["passwordHash"],
                user["role"],
                int(user["createdAt"]),
                int(user["lastLoginAt"]) if user.get("lastLoginAt") is not None else None,
            ),
        )

    def update_user_last_login(self, user_id: str, timestamp: int) -> None:
        p = self._p()
        self._execute(
            f"UPDATE users SET last_login_at = {p} WHERE id = {p}",
            (int(timestamp), user_id),
        )

    def create_session(self, session: dict[str, Any]) -> None:
        self._execute(
            f"""
            INSERT INTO auth_sessions (token, user_id, email, role, created_at, expires_at)
            VALUES ({self._ph(6)})
            """,
            (
                session["token"],
                session["userId"],
                session["email"],
                session["role"],
                int(session["createdAt"]),
                int(session["expiresAt"]),
            ),
        )

    def get_session_by_token(self, token: str) -> dict[str, Any] | None:
        p = self._p()
        row = self._fetchone(
            f"SELECT token, user_id, email, role, created_at, expires_at FROM auth_sessions WHERE token = {p}",
            (token,),
        )
        if not row:
            return None
        return {
            "token": str(row[0]),
            "userId": str(row[1]),
            "email": str(row[2]),
            "role": str(row[3] or "trader"),
            "createdAt": int(row[4]),
            "expiresAt": int(row[5]),
        }

    def delete_session(self, token: str) -> bool:
        p = self._p()
        return self._execute(f"DELETE FROM auth_sessions WHERE token = {p}", (token,)) > 0

    def delete_expired_sessions(self, now_ms: int | None = None) -> None:
        ts = int(now_ms if now_ms is not None else time.time() * 1000)
        p = self._p()
        self._execute(f"DELETE FROM auth_sessions WHERE expires_at <= {p}", (ts,))

    def log_audit(self, entry: dict[str, Any]) -> None:
        self._execute(
            f"""
            INSERT INTO audit_logs (id, category, action, actor, details, severity, timestamp)
            VALUES ({self._ph(7)})
            """,
            (
                entry["id"],
                entry["category"],
                entry["action"],
                entry["actor"],
                entry["details"],
                entry["severity"],
                int(entry["timestamp"]),
            ),
        )

    def get_recent_audit_logs(self, limit: int = 100) -> list[dict[str, Any]]:
        safe_limit = max(1, min(500, int(limit)))
        p = self._p()
        rows = self._fetchall(
            f"SELECT id, category, action, actor, details, severity, timestamp FROM audit_logs ORDER BY timestamp DESC LIMIT {p}",
            (safe_limit,),
        )
        return [
            {
                "id": str(r[0]),
                "category": str(r[1]),
                "action": str(r[2]),
                "actor": str(r[3]),
                "details": str(r[4]),
                "severity": str(r[5]),
                "timestamp": int(r[6]),
            }
            for r in rows
        ]

    # ========================================================================
    # Paper Orders, Positions & Risk Engine State
    # ========================================================================

    def upsert_paper_order(self, order: dict[str, Any]) -> None:
        self._execute(
            f"""
            INSERT INTO paper_order_records (id, signal_id, idempotency_key, status, created_at, payload_json)
            VALUES ({self._ph(6)})
            ON CONFLICT(id) DO UPDATE SET
              status = EXCLUDED.status,
              payload_json = EXCLUDED.payload_json
            """,
            (
                order["id"],
                order["signalId"],
                order["idempotencyKey"],
                order["status"],
                int(order["createdAt"]),
                _dumps(order),
            ),
        )

    def get_all_paper_orders(self) -> list[dict[str, Any]]:
        rows = self._fetchall(
            "SELECT payload_json FROM paper_order_records ORDER BY created_at DESC"
        )
        out: list[dict[str, Any]] = []
        for r in rows:
            try:
                out.append(_parse_json(r[0]))
            except Exception:
                pass
        return out

    def upsert_paper_position(self, pos: dict[str, Any]) -> None:
        self._execute(
            f"""
            INSERT INTO paper_position_records (id, signal_id, symbol, status, opened_at, closed_at, payload_json)
            VALUES ({self._ph(7)})
            ON CONFLICT(id) DO UPDATE SET
              status = EXCLUDED.status,
              closed_at = EXCLUDED.closed_at,
              payload_json = EXCLUDED.payload_json
            """,
            (
                pos["id"],
                pos["signalId"],
                pos["symbol"],
                pos["status"],
                int(pos["openedAt"]),
                int(pos["closedAt"]) if pos.get("closedAt") is not None else None,
                _dumps(pos),
            ),
        )

    def get_all_paper_positions(self) -> list[dict[str, Any]]:
        rows = self._fetchall(
            "SELECT payload_json FROM paper_position_records ORDER BY opened_at DESC"
        )
        out: list[dict[str, Any]] = []
        for r in rows:
            try:
                out.append(_parse_json(r[0]))
            except Exception:
                pass
        return out

    def clear_paper_orders_and_positions(self) -> None:
        with self._lock:
            self._execute("DELETE FROM paper_order_records")
            self._execute("DELETE FROM paper_position_records")

    def save_risk_engine_state(self, state: dict[str, Any]) -> None:
        now = int(time.time() * 1000)
        self._execute(
            f"""
            INSERT INTO risk_engine_state (id, payload_json, updated_at)
            VALUES ('default', {self._ph(2)})
            ON CONFLICT(id) DO UPDATE SET
              payload_json = EXCLUDED.payload_json,
              updated_at = EXCLUDED.updated_at
            """,
            (_dumps(state), now),
        )

    def load_risk_engine_state(self) -> dict[str, Any] | None:
        row = self._fetchone("SELECT payload_json FROM risk_engine_state WHERE id = 'default'")
        if not row:
            return None
        try:
            return _parse_json(row[0])
        except Exception:
            return None

    # ========================================================================
    # Trade Journal CRUD
    # ========================================================================

    def upsert_journal_entry(self, entry: dict[str, Any]) -> None:
        self._execute(
            f"""
            INSERT INTO trade_journal (
              id, signal_id, symbol, direction, strategy_id, status, outcome,
              realized_r, realized_pnl_usd, executed_at, closed_at, updated_at, payload_json
            ) VALUES ({self._ph(13)})
            ON CONFLICT(id) DO UPDATE SET
              status = EXCLUDED.status,
              outcome = EXCLUDED.outcome,
              realized_r = EXCLUDED.realized_r,
              realized_pnl_usd = EXCLUDED.realized_pnl_usd,
              closed_at = EXCLUDED.closed_at,
              updated_at = EXCLUDED.updated_at,
              payload_json = EXCLUDED.payload_json
            """,
            (
                entry["id"],
                entry["signalId"],
                entry["symbol"],
                entry["direction"],
                entry["strategyId"],
                entry["status"],
                entry["outcome"],
                float(entry.get("realizedR", 0.0)),
                float(entry.get("realizedPnlUsd", 0.0)),
                int(entry["executedAt"]),
                int(entry["closedAt"]) if entry.get("closedAt") is not None else None,
                int(entry["updatedAt"]),
                _dumps(entry),
            ),
        )

    def get_all_journal_entries(self, limit: int = 200) -> list[dict[str, Any]]:
        safe_limit = max(1, min(1000, int(limit)))
        p = self._p()
        rows = self._fetchall(
            f"SELECT payload_json FROM trade_journal ORDER BY executed_at DESC LIMIT {p}",
            (safe_limit,),
        )
        out: list[dict[str, Any]] = []
        for r in rows:
            try:
                out.append(_parse_json(r[0]))
            except Exception:
                pass
        return out

    def get_journal_entry_by_id(self, entry_id: str) -> dict[str, Any] | None:
        p = self._p()
        row = self._fetchone(
            f"SELECT payload_json FROM trade_journal WHERE id = {p}",
            (entry_id,),
        )
        if not row:
            return None
        try:
            return _parse_json(row[0])
        except Exception:
            return None

    def delete_journal_entry(self, entry_id: str) -> bool:
        p = self._p()
        return self._execute(f"DELETE FROM trade_journal WHERE id = {p}", (entry_id,)) > 0

    def delete_all_journal_entries(self) -> int:
        return self._execute("DELETE FROM trade_journal")

    # ========================================================================
    # Alert Rules, Alert History & Platform Settings
    # ========================================================================

    def save_alert_rules(self, rules: list[dict[str, Any]]) -> None:
        now = int(time.time() * 1000)
        self._execute(
            f"""
            INSERT INTO alert_rules_state (id, payload_json, updated_at)
            VALUES ('default', {self._ph(2)})
            ON CONFLICT(id) DO UPDATE SET
              payload_json = EXCLUDED.payload_json,
              updated_at = EXCLUDED.updated_at
            """,
            (_dumps(rules), now),
        )

    def load_alert_rules(self) -> list[dict[str, Any]] | None:
        row = self._fetchone("SELECT payload_json FROM alert_rules_state WHERE id = 'default'")
        if not row:
            return None
        try:
            parsed = _parse_json(row[0])
            return parsed if isinstance(parsed, list) else None
        except Exception:
            return None

    def save_alert_notification(self, alert: dict[str, Any]) -> None:
        self._execute(
            f"""
            INSERT INTO alert_history_records (id, symbol, type, timestamp, payload_json)
            VALUES ({self._ph(5)})
            ON CONFLICT(id) DO UPDATE SET
              timestamp = EXCLUDED.timestamp,
              payload_json = EXCLUDED.payload_json
            """,
            (
                alert["id"],
                alert["symbol"],
                alert["type"],
                int(alert["timestamp"]),
                _dumps(alert),
            ),
        )
        p = self._p()
        self._execute(
            f"""
            DELETE FROM alert_history_records
            WHERE id NOT IN (
              SELECT id FROM alert_history_records ORDER BY timestamp DESC LIMIT {p}
            )
            """,
            (200,),
        )

    def get_alert_history(self, limit: int = 80) -> list[dict[str, Any]]:
        safe_limit = max(1, min(200, int(limit)))
        p = self._p()
        rows = self._fetchall(
            f"SELECT payload_json FROM alert_history_records ORDER BY timestamp DESC LIMIT {p}",
            (safe_limit,),
        )
        out: list[dict[str, Any]] = []
        for r in rows:
            try:
                out.append(_parse_json(r[0]))
            except Exception:
                pass
        return out

    def clear_alert_history(self) -> None:
        self._execute("DELETE FROM alert_history_records")

    def get_alert_system_enabled(self) -> bool:
        row = self._fetchone(
            "SELECT payload_json FROM platform_settings WHERE key = 'alert_system_enabled'"
        )
        if not row:
            return False
        try:
            parsed = _parse_json(row[0])
            return bool(isinstance(parsed, dict) and parsed.get("enabled") is True)
        except Exception:
            return False

    def set_alert_system_enabled(self, enabled: bool) -> None:
        now = int(time.time() * 1000)
        self._execute(
            f"""
            INSERT INTO platform_settings (key, payload_json, updated_at)
            VALUES ('alert_system_enabled', {self._ph(2)})
            ON CONFLICT(key) DO UPDATE SET
              payload_json = EXCLUDED.payload_json,
              updated_at = EXCLUDED.updated_at
            """,
            (_dumps({"enabled": bool(enabled)}), now),
        )

    # ========================================================================
    # MT5 Bridge Snapshot, Broker Connections, Settings, Commands & Trades
    # ========================================================================

    def save_mt5_bridge_snapshot(self, status: dict[str, Any]) -> None:
        now = int(time.time() * 1000)
        self._execute(
            f"""
            INSERT INTO mt5_bridge_state (id, payload_json, updated_at)
            VALUES ('primary', {self._ph(2)})
            ON CONFLICT(id) DO UPDATE SET
              payload_json = EXCLUDED.payload_json,
              updated_at = EXCLUDED.updated_at
            """,
            (_dumps(status), now),
        )
        acct = status.get("accountNumber")
        if acct:
            self._execute(
                f"""
                INSERT INTO broker_connections (
                  id, broker_name, server, login, is_demo, connected, read_only, last_heartbeat_at, created_at
                ) VALUES ({self._ph(9)})
                ON CONFLICT(id) DO UPDATE SET
                  broker_name = EXCLUDED.broker_name,
                  server = EXCLUDED.server,
                  login = EXCLUDED.login,
                  connected = EXCLUDED.connected,
                  last_heartbeat_at = EXCLUDED.last_heartbeat_at
                """,
                (
                    f"mt5:{acct}",
                    status.get("broker") or "MetaTrader 5",
                    status.get("server") or "Unknown",
                    str(acct),
                    1,
                    1 if status.get("connected") else 0,
                    1,
                    int(status.get("lastHeartbeat") or now),
                    now,
                ),
            )

    def load_mt5_bridge_snapshot(self) -> dict[str, Any] | None:
        row = self._fetchone("SELECT payload_json FROM mt5_bridge_state WHERE id = 'primary'")
        if not row:
            return None
        try:
            return _parse_json(row[0])
        except Exception:
            return None

    def save_mt5_execution_settings(self, settings: dict[str, Any]) -> None:
        now = int(time.time() * 1000)
        self._execute(
            f"""
            INSERT INTO mt5_execution_settings (id, payload_json, updated_at)
            VALUES ('default', {self._ph(2)})
            ON CONFLICT(id) DO UPDATE SET
              payload_json = EXCLUDED.payload_json,
              updated_at = EXCLUDED.updated_at
            """,
            (_dumps(settings), now),
        )

    def load_mt5_execution_settings(self) -> dict[str, Any] | None:
        row = self._fetchone(
            "SELECT payload_json FROM mt5_execution_settings WHERE id = 'default'"
        )
        if not row:
            return None
        try:
            return _parse_json(row[0])
        except Exception:
            return None

    def upsert_mt5_trade_command(self, cmd: dict[str, Any]) -> None:
        self._execute(
            f"""
            INSERT INTO mt5_trade_commands (id, status, signal_id, created_at, payload_json)
            VALUES ({self._ph(5)})
            ON CONFLICT(id) DO UPDATE SET
              status = EXCLUDED.status,
              payload_json = EXCLUDED.payload_json
            """,
            (
                cmd["id"],
                cmd["status"],
                cmd.get("signalId"),
                int(cmd["createdAt"]),
                _dumps(cmd),
            ),
        )
        p = self._p()
        self._execute(
            f"""
            DELETE FROM mt5_trade_commands
            WHERE id NOT IN (
              SELECT id FROM mt5_trade_commands ORDER BY created_at DESC LIMIT {p}
            )
            """,
            (250,),
        )

    def get_mt5_trade_commands(self, limit: int = 120) -> list[dict[str, Any]]:
        safe_limit = max(1, min(250, int(limit)))
        p = self._p()
        rows = self._fetchall(
            f"SELECT payload_json FROM mt5_trade_commands ORDER BY created_at DESC LIMIT {p}",
            (safe_limit,),
        )
        out: list[dict[str, Any]] = []
        for r in rows:
            try:
                out.append(_parse_json(r[0]))
            except Exception:
                pass
        return out

    def upsert_mt5_managed_trade(self, trade: dict[str, Any]) -> None:
        self._execute(
            f"""
            INSERT INTO mt5_managed_trades (id, signal_id, symbol, status, opened_at, closed_at, payload_json)
            VALUES ({self._ph(7)})
            ON CONFLICT(id) DO UPDATE SET
              status = EXCLUDED.status,
              closed_at = EXCLUDED.closed_at,
              payload_json = EXCLUDED.payload_json
            """,
            (
                trade["id"],
                trade["signalId"],
                trade["symbol"],
                trade["status"],
                int(trade["openedAt"]),
                int(trade["closedAt"]) if trade.get("closedAt") is not None else None,
                _dumps(trade),
            ),
        )

    def get_all_mt5_managed_trades(self, limit: int = 200) -> list[dict[str, Any]]:
        safe_limit = max(1, min(500, int(limit)))
        p = self._p()
        rows = self._fetchall(
            f"SELECT payload_json FROM mt5_managed_trades ORDER BY opened_at DESC LIMIT {p}",
            (safe_limit,),
        )
        out: list[dict[str, Any]] = []
        for r in rows:
            try:
                out.append(_parse_json(r[0]))
            except Exception:
                pass
        return out

    # ========================================================================
    # Discovery & Backtest Runs
    # ========================================================================

    def save_discovery_run(self, run: dict[str, Any]) -> None:
        combos = run.get("combinations", []) or []
        coverage = run.get("marketCoverage", []) or []
        config = run.get("config", {}) or {}
        summary_stats = run.get("summaryStats", {}) or {}
        top = combos[0] if combos else None
        top_label = (
            f"{top['strategy']['name']} · {top['symbol']} {top['timeframe']} · {top['regime']}"
            if top
            else None
        )
        top_oos_score = float(top["oosScore"]) if top else None
        top_oos_ret = float(top["oosMetrics"]["netReturnPercent"]) if top else None

        run_row = (
            run["id"],
            int(run["createdAt"]),
            int(run["durationMs"]),
            int(run.get("strategiesEvaluatedCount", 0)),
            len(config.get("symbols", [])),
            len(config.get("timeframes", [])),
            int(summary_stats.get("validatedCount", 0)),
            int(summary_stats.get("preliminaryCount", 0)),
            int(summary_stats.get("insufficientCount", 0)),
            int(summary_stats.get("failedCount", 0)),
            len(combos),
            top_label,
            top_oos_score,
            top_oos_ret,
            _dumps(config),
            _dumps(summary_stats),
        )

        coverage_rows = [
            (
                run["id"],
                cov["symbol"],
                cov["timeframe"],
                cov["htfTimeframe"],
                int(cov.get("totalBars", 0)),
                int(cov.get("evaluatedBars", 0)),
                int(cov.get("isBars", 0)),
                int(cov.get("oosBars", 0)),
                int(cov.get("holdoutBars", 0)),
                int(cov.get("startTime", 0)),
                int(cov.get("isEndTime", 0)),
                int(cov.get("oosEndTime", 0)),
                int(cov.get("endTime", 0)),
                str(cov.get("provider", "Unknown")),
                _dumps(cov.get("regimeDistribution", {})),
                cov.get("error"),
            )
            for cov in coverage
        ]

        combo_rows = [
            (
                run["id"],
                c["comboKey"],
                int(c.get("rank", idx + 1)),
                c["strategy"]["id"],
                c["strategy"]["name"],
                c["strategy"]["category"],
                c["symbol"],
                c["timeframe"],
                c["htfTimeframe"],
                c["regime"],
                c["validationStatus"],
                (c.get("productionAudit") or {}).get("readiness"),
                float(c.get("oosScore", 0.0)),
                float(c["oosMetrics"].get("netReturnPercent", 0.0)),
                c["oosMetrics"].get("profitFactor"),
                float(c["oosMetrics"].get("winRate", 0.0)),
                float(c["oosMetrics"].get("expectancyR", 0.0)),
                float(c.get("wfConsistencyPercent", 0.0)),
                _dumps(c),
            )
            for idx, c in enumerate(combos)
        ]

        with self._lock:
            p = self._p()
            insert_run_sql = f"""
                INSERT INTO discovery_runs (
                  id, created_at, duration_ms, strategies_evaluated_count,
                  instruments_count, timeframes_count, validated_count,
                  preliminary_count, insufficient_count, failed_count,
                  total_combinations, top_combo_label, top_combo_oos_score,
                  top_combo_oos_return_percent, config_json, summary_stats_json
                ) VALUES ({self._ph(16)})
                ON CONFLICT (id) DO UPDATE SET
                  duration_ms = EXCLUDED.duration_ms,
                  strategies_evaluated_count = EXCLUDED.strategies_evaluated_count,
                  instruments_count = EXCLUDED.instruments_count,
                  timeframes_count = EXCLUDED.timeframes_count,
                  validated_count = EXCLUDED.validated_count,
                  preliminary_count = EXCLUDED.preliminary_count,
                  insufficient_count = EXCLUDED.insufficient_count,
                  failed_count = EXCLUDED.failed_count,
                  total_combinations = EXCLUDED.total_combinations,
                  top_combo_label = EXCLUDED.top_combo_label,
                  top_combo_oos_score = EXCLUDED.top_combo_oos_score,
                  top_combo_oos_return_percent = EXCLUDED.top_combo_oos_return_percent,
                  config_json = EXCLUDED.config_json,
                  summary_stats_json = EXCLUDED.summary_stats_json
            """
            insert_cov_sql = f"""
                INSERT INTO discovery_market_coverage (
                  run_id, symbol, timeframe, htf_timeframe, total_bars,
                  evaluated_bars, is_bars, oos_bars, holdout_bars,
                  start_time, is_end_time, oos_end_time, end_time,
                  provider, regime_distribution_json, error
                ) VALUES ({self._ph(16)})
            """
            insert_combo_sql = f"""
                INSERT INTO discovery_combinations (
                  run_id, combo_key, rank, strategy_id, strategy_name,
                  strategy_category, symbol, timeframe, htf_timeframe, regime,
                  validation_status, readiness, oos_score, oos_return_percent,
                  oos_profit_factor, oos_win_rate, oos_expectancy_r,
                  wf_consistency_percent, payload_json
                ) VALUES ({self._ph(19)})
            """
            prune_sql = f"""
                DELETE FROM discovery_runs
                WHERE id NOT IN (
                  SELECT id FROM discovery_runs ORDER BY created_at DESC LIMIT {p}
                )
            """

            if self.dialect == "postgresql":
                conn = self._ensure_pg_conn()
                with conn.cursor() as cur:
                    cur.execute(insert_run_sql, run_row)
                    cur.execute("DELETE FROM discovery_market_coverage WHERE run_id = %s", (run["id"],))
                    cur.execute("DELETE FROM discovery_combinations WHERE run_id = %s", (run["id"],))
                    if coverage_rows:
                        cur.executemany(insert_cov_sql, coverage_rows)
                    if combo_rows:
                        cur.executemany(insert_combo_sql, combo_rows)
                    cur.execute(prune_sql, (MAX_DISCOVERY_RUNS,))
                conn.commit()
            else:
                assert self._sqlite_conn is not None
                cur = self._sqlite_conn.cursor()
                try:
                    cur.execute("BEGIN")
                    cur.execute(insert_run_sql, run_row)
                    cur.execute("DELETE FROM discovery_market_coverage WHERE run_id = ?", (run["id"],))
                    cur.execute("DELETE FROM discovery_combinations WHERE run_id = ?", (run["id"],))
                    if coverage_rows:
                        cur.executemany(insert_cov_sql, coverage_rows)
                    if combo_rows:
                        cur.executemany(insert_combo_sql, combo_rows)
                    cur.execute(prune_sql, (MAX_DISCOVERY_RUNS,))
                    self._sqlite_conn.commit()
                except Exception:
                    self._sqlite_conn.rollback()
                    raise
                finally:
                    cur.close()

    def list_discovery_runs(self, limit: int = 25) -> list[dict[str, Any]]:
        safe_limit = max(1, min(100, int(limit)))
        p = self._p()
        rows = self._fetchall(
            f"""
            SELECT
              id, created_at, duration_ms, strategies_evaluated_count,
              instruments_count, timeframes_count, validated_count,
              preliminary_count, total_combinations, top_combo_label,
              top_combo_oos_score, top_combo_oos_return_percent
            FROM discovery_runs
            ORDER BY created_at DESC
            LIMIT {p}
            """,
            (safe_limit,),
        )
        return [
            {
                "id": r[0],
                "createdAt": int(r[1]),
                "durationMs": int(r[2]),
                "strategiesEvaluatedCount": int(r[3]),
                "instrumentsCount": int(r[4]),
                "timeframesCount": int(r[5]),
                "validatedCount": int(r[6]),
                "preliminaryCount": int(r[7]),
                "totalCombinations": int(r[8]),
                "topComboLabel": r[9],
                "topComboOosScore": r[10],
                "topComboOosReturnPercent": r[11],
            }
            for r in rows
        ]

    def get_discovery_run(self, run_id: str) -> dict[str, Any] | None:
        p = self._p()
        with self._lock:
            head = self._fetchone(
                f"""
                SELECT id, created_at, duration_ms, strategies_evaluated_count,
                       config_json, summary_stats_json
                FROM discovery_runs WHERE id = {p}
                """,
                (run_id,),
            )
            if not head:
                return None
            cov_rows = self._fetchall(
                f"""
                SELECT symbol, timeframe, htf_timeframe, total_bars, evaluated_bars,
                       is_bars, oos_bars, holdout_bars, start_time, is_end_time,
                       oos_end_time, end_time, provider, regime_distribution_json, error
                FROM discovery_market_coverage
                WHERE run_id = {p}
                ORDER BY symbol ASC, timeframe ASC
                """,
                (run_id,),
            )
            combo_rows = self._fetchall(
                f"""
                SELECT payload_json
                FROM discovery_combinations
                WHERE run_id = {p}
                ORDER BY rank ASC
                """,
                (run_id,),
            )

        market_coverage = []
        for cov in cov_rows:
            entry: dict[str, Any] = {
                "symbol": cov[0],
                "timeframe": cov[1],
                "htfTimeframe": cov[2],
                "totalBars": int(cov[3]),
                "evaluatedBars": int(cov[4]),
                "isBars": int(cov[5]),
                "oosBars": int(cov[6]),
                "holdoutBars": int(cov[7]),
                "startTime": int(cov[8]),
                "isEndTime": int(cov[9]),
                "oosEndTime": int(cov[10]),
                "endTime": int(cov[11]),
                "provider": cov[12],
                "regimeDistribution": _parse_json(cov[13]),
            }
            if cov[14]:
                entry["error"] = cov[14]
            market_coverage.append(entry)

        combinations = [_parse_json(r[0]) for r in combo_rows]

        return {
            "id": head[0],
            "createdAt": int(head[1]),
            "durationMs": int(head[2]),
            "strategiesEvaluatedCount": int(head[3]),
            "config": _parse_json(head[4]),
            "summaryStats": _parse_json(head[5]),
            "marketCoverage": market_coverage,
            "combinations": combinations,
        }

    def delete_discovery_run(self, run_id: str) -> bool:
        p = self._p()
        return self._execute(f"DELETE FROM discovery_runs WHERE id = {p}", (run_id,)) > 0

    def save_backtest_run(self, run: dict[str, Any]) -> None:
        strategies = run.get("strategies", []) or []
        best_id = run.get("bestStrategyId")
        best = next(
            (s for s in strategies if s.get("strategy", {}).get("id") == best_id),
            strategies[0] if strategies else None,
        )
        config = run.get("config", {}) or {}
        data_range = run.get("dataRange", {}) or {}

        head_row = (
            run["id"],
            int(run["createdAt"]),
            int(run["durationMs"]),
            config.get("symbol", ""),
            config.get("timeframe", ""),
            int(data_range.get("totalBars", 0)),
            best["strategy"]["id"] if best else None,
            best["strategy"]["name"] if best else None,
            best["metrics"].get("netReturnPercent") if best else None,
            best["metrics"].get("profitFactor") if best else None,
            best["metrics"].get("winRate") if best else None,
            len(strategies),
            _dumps(config),
            _dumps(data_range),
            str(run.get("bestStrategyReason", "")),
        )

        capped_strategies = strategies[:500]
        strat_rows = [
            (
                run["id"],
                s["strategy"]["id"],
                int(s.get("rank", idx + 1)),
                s["strategy"]["name"],
                s["strategy"]["category"],
                float(s["metrics"].get("netReturnPercent", 0.0)),
                s["metrics"].get("profitFactor"),
                float(s["metrics"].get("winRate", 0.0)),
                float(s["metrics"].get("compositeScore", 0.0)),
                int(s["metrics"].get("totalTrades", 0)),
                _dumps(s),
            )
            for idx, s in enumerate(capped_strategies)
        ]

        with self._lock:
            p = self._p()
            insert_head_sql = f"""
                INSERT INTO backtest_runs (
                  id, created_at, duration_ms, symbol, timeframe, bars,
                  best_strategy_id, best_strategy_name, best_net_return_percent,
                  best_profit_factor, best_win_rate, strategy_count,
                  config_json, data_range_json, best_strategy_reason
                ) VALUES ({self._ph(15)})
                ON CONFLICT (id) DO UPDATE SET
                  duration_ms = EXCLUDED.duration_ms,
                  best_strategy_id = EXCLUDED.best_strategy_id,
                  best_strategy_name = EXCLUDED.best_strategy_name,
                  best_net_return_percent = EXCLUDED.best_net_return_percent,
                  best_profit_factor = EXCLUDED.best_profit_factor,
                  best_win_rate = EXCLUDED.best_win_rate,
                  strategy_count = EXCLUDED.strategy_count,
                  config_json = EXCLUDED.config_json,
                  data_range_json = EXCLUDED.data_range_json,
                  best_strategy_reason = EXCLUDED.best_strategy_reason
            """
            insert_strat_sql = f"""
                INSERT INTO backtest_strategy_results (
                  run_id, strategy_id, rank, strategy_name, strategy_category,
                  net_return_percent, profit_factor, win_rate, composite_score,
                  total_trades, payload_json
                ) VALUES ({self._ph(11)})
            """
            prune_sql = f"""
                DELETE FROM backtest_runs
                WHERE id NOT IN (
                  SELECT id FROM backtest_runs ORDER BY created_at DESC LIMIT {p}
                )
            """
            if self.dialect == "postgresql":
                conn = self._ensure_pg_conn()
                with conn.cursor() as cur:
                    cur.execute(insert_head_sql, head_row)
                    cur.execute("DELETE FROM backtest_strategy_results WHERE run_id = %s", (run["id"],))
                    if strat_rows:
                        cur.executemany(insert_strat_sql, strat_rows)
                    cur.execute(prune_sql, (MAX_BACKTEST_RUNS,))
                conn.commit()
            else:
                assert self._sqlite_conn is not None
                cur = self._sqlite_conn.cursor()
                try:
                    cur.execute("BEGIN")
                    cur.execute(insert_head_sql, head_row)
                    cur.execute("DELETE FROM backtest_strategy_results WHERE run_id = ?", (run["id"],))
                    if strat_rows:
                        cur.executemany(insert_strat_sql, strat_rows)
                    cur.execute(prune_sql, (MAX_BACKTEST_RUNS,))
                    self._sqlite_conn.commit()
                except Exception:
                    self._sqlite_conn.rollback()
                    raise
                finally:
                    cur.close()

    def list_backtest_runs(self, limit: int = 40) -> list[dict[str, Any]]:
        safe_limit = max(1, min(100, int(limit)))
        p = self._p()
        rows = self._fetchall(
            f"""
            SELECT
              id, created_at, duration_ms, symbol, timeframe, bars,
              best_strategy_id, best_strategy_name, best_net_return_percent,
              best_profit_factor, best_win_rate, strategy_count
            FROM backtest_runs
            ORDER BY created_at DESC
            LIMIT {p}
            """,
            (safe_limit,),
        )
        return [
            {
                "id": r[0],
                "createdAt": int(r[1]),
                "durationMs": int(r[2]),
                "symbol": r[3],
                "timeframe": r[4],
                "bars": int(r[5]),
                "bestStrategyId": r[6],
                "bestStrategyName": r[7],
                "bestNetReturnPercent": r[8],
                "bestProfitFactor": r[9],
                "bestWinRate": r[10],
                "strategyCount": int(r[11]),
            }
            for r in rows
        ]

    def get_backtest_run(self, run_id: str) -> dict[str, Any] | None:
        p = self._p()
        with self._lock:
            head = self._fetchone(
                f"""
                SELECT id, created_at, duration_ms, config_json, data_range_json,
                       best_strategy_id, best_strategy_reason
                FROM backtest_runs WHERE id = {p}
                """,
                (run_id,),
            )
            if not head:
                return None
            strat_rows = self._fetchall(
                f"""
                SELECT payload_json
                FROM backtest_strategy_results
                WHERE run_id = {p}
                ORDER BY rank ASC
                """,
                (run_id,),
            )
        strategies = [_parse_json(r[0]) for r in strat_rows]
        return {
            "id": head[0],
            "createdAt": int(head[1]),
            "durationMs": int(head[2]),
            "config": _parse_json(head[3]),
            "dataRange": _parse_json(head[4]),
            "bestStrategyId": head[5],
            "bestStrategyReason": head[6],
            "strategies": strategies,
        }

    def delete_backtest_run(self, run_id: str) -> bool:
        p = self._p()
        return self._execute(f"DELETE FROM backtest_runs WHERE id = {p}", (run_id,)) > 0
