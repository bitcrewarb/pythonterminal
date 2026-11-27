-- Production PostgreSQL Schema for GOLD BTC TERMINAL (Full Platform + Analytics)
-- Parameterized queries only; supports PostgreSQL 14+ (JSONB + B-Tree indexes)

-- ============================================================================
-- 1. Authentication, Sessions & Audit Trail
-- ============================================================================

CREATE TABLE IF NOT EXISTS users (
  id TEXT PRIMARY KEY,
  email TEXT NOT NULL UNIQUE,
  password_hash TEXT NOT NULL,
  role TEXT NOT NULL,
  created_at BIGINT NOT NULL,
  last_login_at BIGINT
);

CREATE TABLE IF NOT EXISTS auth_sessions (
  token TEXT PRIMARY KEY,
  user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  email TEXT NOT NULL,
  role TEXT NOT NULL,
  created_at BIGINT NOT NULL,
  expires_at BIGINT NOT NULL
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
  timestamp BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_timestamp
  ON audit_logs (timestamp DESC);

-- ============================================================================
-- 2. Platform Preferences, Alerts & Risk/Paper Execution
-- ============================================================================

CREATE TABLE IF NOT EXISTS platform_settings (
  key TEXT PRIMARY KEY,
  payload_json JSONB NOT NULL,
  updated_at BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS alert_rules_state (
  id TEXT PRIMARY KEY,
  payload_json JSONB NOT NULL,
  updated_at BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS alert_history_records (
  id TEXT PRIMARY KEY,
  symbol TEXT NOT NULL,
  type TEXT NOT NULL,
  timestamp BIGINT NOT NULL,
  payload_json JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_alert_history_ts
  ON alert_history_records (timestamp DESC);

CREATE TABLE IF NOT EXISTS paper_order_records (
  id TEXT PRIMARY KEY,
  signal_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL UNIQUE,
  status TEXT NOT NULL,
  created_at BIGINT NOT NULL,
  payload_json JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_paper_orders_created
  ON paper_order_records (created_at DESC);

CREATE TABLE IF NOT EXISTS paper_position_records (
  id TEXT PRIMARY KEY,
  signal_id TEXT NOT NULL,
  symbol TEXT NOT NULL,
  status TEXT NOT NULL,
  opened_at BIGINT NOT NULL,
  closed_at BIGINT,
  payload_json JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_paper_positions_status
  ON paper_position_records (status, opened_at DESC);

CREATE TABLE IF NOT EXISTS risk_engine_state (
  id TEXT PRIMARY KEY,
  payload_json JSONB NOT NULL,
  updated_at BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS trade_journal (
  id TEXT PRIMARY KEY,
  signal_id TEXT NOT NULL,
  symbol TEXT NOT NULL,
  direction TEXT NOT NULL,
  strategy_id TEXT NOT NULL,
  status TEXT NOT NULL,
  outcome TEXT NOT NULL,
  realized_r DOUBLE PRECISION NOT NULL,
  realized_pnl_usd DOUBLE PRECISION NOT NULL,
  executed_at BIGINT NOT NULL,
  closed_at BIGINT,
  updated_at BIGINT NOT NULL,
  payload_json JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_trade_journal_executed
  ON trade_journal (executed_at DESC);

-- ============================================================================
-- 3. MetaTrader 5 Demo Bridge, Execution Commands & Managed Trades
-- ============================================================================

CREATE TABLE IF NOT EXISTS broker_connections (
  id TEXT PRIMARY KEY,
  broker_name TEXT NOT NULL,
  server TEXT NOT NULL,
  login TEXT NOT NULL,
  is_demo SMALLINT NOT NULL DEFAULT 1,
  connected SMALLINT NOT NULL DEFAULT 0,
  read_only SMALLINT NOT NULL DEFAULT 1,
  last_heartbeat_at BIGINT,
  created_at BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS mt5_bridge_state (
  id TEXT PRIMARY KEY,
  payload_json JSONB NOT NULL,
  updated_at BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS mt5_execution_settings (
  id TEXT PRIMARY KEY,
  payload_json JSONB NOT NULL,
  updated_at BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS mt5_trade_commands (
  id TEXT PRIMARY KEY,
  status TEXT NOT NULL,
  signal_id TEXT,
  created_at BIGINT NOT NULL,
  payload_json JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_mt5_commands_created
  ON mt5_trade_commands (created_at DESC);

CREATE TABLE IF NOT EXISTS mt5_managed_trades (
  id TEXT PRIMARY KEY,
  signal_id TEXT NOT NULL,
  symbol TEXT NOT NULL,
  status TEXT NOT NULL,
  opened_at BIGINT NOT NULL,
  closed_at BIGINT,
  payload_json JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_mt5_managed_opened
  ON mt5_managed_trades (opened_at DESC);

-- ============================================================================
-- 4. Quantitative Strategy Discovery, Backtesting, Live Basket & Signals
-- ============================================================================

CREATE TABLE IF NOT EXISTS discovery_runs (
  id TEXT PRIMARY KEY,
  created_at BIGINT NOT NULL,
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
  top_combo_oos_score DOUBLE PRECISION,
  top_combo_oos_return_percent DOUBLE PRECISION,
  config_json JSONB NOT NULL,
  summary_stats_json JSONB NOT NULL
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
  start_time BIGINT NOT NULL,
  is_end_time BIGINT NOT NULL,
  oos_end_time BIGINT NOT NULL,
  end_time BIGINT NOT NULL,
  provider TEXT NOT NULL,
  regime_distribution_json JSONB NOT NULL,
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
  oos_score DOUBLE PRECISION NOT NULL,
  oos_return_percent DOUBLE PRECISION NOT NULL,
  oos_profit_factor DOUBLE PRECISION,
  oos_win_rate DOUBLE PRECISION NOT NULL,
  oos_expectancy_r DOUBLE PRECISION NOT NULL,
  wf_consistency_percent DOUBLE PRECISION NOT NULL,
  payload_json JSONB NOT NULL,
  PRIMARY KEY (run_id, combo_key)
);

CREATE INDEX IF NOT EXISTS idx_discovery_combos_run_rank
  ON discovery_combinations (run_id, rank ASC);

CREATE INDEX IF NOT EXISTS idx_discovery_combos_filter
  ON discovery_combinations (symbol, timeframe, validation_status, oos_score DESC);

CREATE TABLE IF NOT EXISTS backtest_runs (
  id TEXT PRIMARY KEY,
  created_at BIGINT NOT NULL,
  duration_ms INTEGER NOT NULL,
  symbol TEXT NOT NULL,
  timeframe TEXT NOT NULL,
  bars INTEGER NOT NULL,
  best_strategy_id TEXT,
  best_strategy_name TEXT,
  best_net_return_percent DOUBLE PRECISION,
  best_profit_factor DOUBLE PRECISION,
  best_win_rate DOUBLE PRECISION,
  strategy_count INTEGER NOT NULL,
  config_json JSONB NOT NULL,
  data_range_json JSONB NOT NULL,
  best_strategy_reason TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_backtest_runs_created
  ON backtest_runs (created_at DESC);

CREATE INDEX IF NOT EXISTS idx_backtest_runs_symbol
  ON backtest_runs (symbol, created_at DESC);

CREATE TABLE IF NOT EXISTS backtest_strategy_results (
  run_id TEXT NOT NULL REFERENCES backtest_runs(id) ON DELETE CASCADE,
  strategy_id TEXT NOT NULL,
  rank INTEGER NOT NULL,
  strategy_name TEXT NOT NULL,
  strategy_category TEXT NOT NULL,
  net_return_percent DOUBLE PRECISION NOT NULL,
  profit_factor DOUBLE PRECISION,
  win_rate DOUBLE PRECISION NOT NULL,
  composite_score DOUBLE PRECISION NOT NULL,
  total_trades INTEGER NOT NULL,
  payload_json JSONB NOT NULL,
  PRIMARY KEY (run_id, strategy_id)
);

CREATE INDEX IF NOT EXISTS idx_backtest_strategy_results_rank
  ON backtest_strategy_results (run_id, rank ASC);

CREATE TABLE IF NOT EXISTS live_strategy_basket (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  updated_at BIGINT NOT NULL,
  payload_json JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS signals (
  id TEXT PRIMARY KEY,
  symbol TEXT NOT NULL,
  timeframe TEXT NOT NULL,
  direction TEXT NOT NULL,
  state TEXT NOT NULL,
  saved_at BIGINT NOT NULL,
  closed_at BIGINT,
  realized_r DOUBLE PRECISION,
  payload_json JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_signals_saved_at
  ON signals (saved_at DESC);

CREATE INDEX IF NOT EXISTS idx_signals_symbol_state
  ON signals (symbol, state, saved_at DESC);
