import { Router } from 'express';
import type {
  AlertRule,
  BacktestStrategyCategory,
  BacktestStrategyId,
  DiscoveryStrategyScope,
  InstrumentSymbol,
  LiveConditionFilterMode,
  LiveStrategyBasketSlot,
  LiveStrategyFilterCriteria,
  LiveStrategyReadinessFilter,
  Timeframe,
} from '../../shared/types/index.ts';
import { isValidInstrument, isValidTimeframe } from '../../shared/validators/index.ts';
import { evaluateMarketDataIntegrity } from '../../market-data/integrity/index.ts';
import type { TerminalService } from '../server/terminal-service.ts';

/**
 * Internal loopback-only router (/internal/quant/*) consumed exclusively by the
 * Primary Python Backend (python_backend/server.py) via shared X-Internal-Token.
 */
export function createQuantSidecarRouter(
  service: TerminalService,
  broadcastFn: (event: string, payload: unknown) => void
): Router {
  const router = Router();

  router.use((req, res, next) => {
    const tokenHeader =
      typeof req.headers['x-internal-token'] === 'string'
        ? req.headers['x-internal-token']
        : undefined;
    if (!service.getPythonBridge().isValidInternalToken(tokenHeader)) {
      res.status(401).json({ error: 'Unauthorized internal quant request' });
      return;
    }
    next();
  });

  router.get('/health-meta', (_req, res) => {
    res.json({
      providers: service.marketData.getAllProviderStatuses(),
      workerPool: service.getWorkerPoolHealth(),
    });
  });

  router.post('/broadcast', (req, res) => {
    const event = typeof req.body?.event === 'string' ? req.body.event : '';
    if (!event) {
      res.status(400).json({ error: 'event name required' });
      return;
    }
    broadcastFn(event, req.body?.payload);
    res.json({ ok: true });
  });

  router.get('/providers/status', (_req, res) => {
    res.json({
      providers: service.marketData.getAllProviderStatuses(),
      quotes: service.marketData.getAllQuotes(),
    });
  });

  router.get('/overview-market', (_req, res) => {
    res.json(service.getMarketOverviewPart());
  });

  router.get('/quote/:symbol/:timeframe', (req, res) => {
    const symbol = req.params.symbol.toUpperCase();
    const timeframe = req.params.timeframe;
    if (!isValidInstrument(symbol) || !isValidTimeframe(timeframe)) {
      res.status(400).json({ error: 'Invalid instrument or timeframe' });
      return;
    }
    const quote = service.marketData.getQuote(symbol);
    const candles = service.marketData.getCachedCandles(symbol, timeframe);
    const lastClose = candles.length > 0 ? candles[candles.length - 1].close : 0;
    res.json({
      price: quote?.price ?? lastClose,
      bid: quote?.bid ?? null,
      ask: quote?.ask ?? null,
    });
  });

  router.get('/snapshot/:symbol/:timeframe', async (req, res, next) => {
    try {
      const symbol = req.params.symbol.toUpperCase();
      const timeframe = req.params.timeframe;
      if (!isValidInstrument(symbol) || !isValidTimeframe(timeframe)) {
        res.status(400).json({ error: 'Invalid instrument or timeframe' });
        return;
      }
      const force = req.query.force === '1';
      res.json(await service.getSnapshot(symbol, timeframe, force));
    } catch (err) {
      next(err);
    }
  });

  router.post('/dealing-range/:symbol/:timeframe', (req, res) => {
    const symbol = req.params.symbol.toUpperCase();
    const timeframe = req.params.timeframe;
    if (!isValidInstrument(symbol) || !isValidTimeframe(timeframe)) {
      res.status(400).json({ error: 'Invalid instrument or timeframe' });
      return;
    }
    const lookback = typeof req.body?.lookback === 'number' ? req.body.lookback : undefined;
    service.setDealingRangeLookback(symbol, timeframe, lookback);
    res.json({ ok: true });
  });

  router.get('/mtf/:symbol', async (req, res, next) => {
    try {
      const symbol = req.params.symbol.toUpperCase();
      if (!isValidInstrument(symbol)) {
        res.status(400).json({ error: 'Invalid instrument' });
        return;
      }
      res.json(await service.getMultiTimeframeSummary(symbol));
    } catch (err) {
      next(err);
    }
  });

  router.get('/settings', (_req, res) => {
    res.json(service.getSettings());
  });

  router.put('/settings', (req, res) => {
    res.json(service.updateSettings(req.body ?? {}));
  });

  router.put('/alerts/enabled-sync', (req, res) => {
    service.syncAlertEnabledFromPython(Boolean(req.body?.enabled));
    res.json({ ok: true });
  });

  router.put('/alerts/rules-sync', (req, res) => {
    if (Array.isArray(req.body?.rules)) {
      service.syncAlertRulesFromPython(req.body.rules as AlertRule[]);
    }
    res.json({ ok: true });
  });

  router.get('/events', (req, res) => {
    const symbolRaw = typeof req.query.symbol === 'string' ? req.query.symbol.toUpperCase() : undefined;
    const symbol = symbolRaw && isValidInstrument(symbolRaw) ? symbolRaw : undefined;
    res.json({ events: service.getLiveEvents(symbol) });
  });

  router.get('/integrity/:symbol/:timeframe', async (req, res) => {
    const symbol = req.params.symbol.toUpperCase();
    const timeframe = req.params.timeframe;
    if (!isValidInstrument(symbol) || !isValidTimeframe(timeframe)) {
      res.status(400).json({ error: 'Invalid instrument or timeframe' });
      return;
    }
    const candles = await service.marketData.ensureHistory(symbol, timeframe);
    const quote = service.marketData.getQuote(symbol);
    const provider = service.marketData.getProviderStatus(symbol);
    const report = evaluateMarketDataIntegrity(
      symbol,
      timeframe,
      candles,
      quote,
      provider,
      service.getSignalSettings(),
      Date.now()
    );
    res.json(report);
  });

  router.get('/live-market-strategy/:symbol/:timeframe', async (req, res, next) => {
    try {
      const symbol = req.params.symbol.toUpperCase();
      const timeframe = req.params.timeframe;
      if (!isValidInstrument(symbol) || !isValidTimeframe(timeframe)) {
        res.status(400).json({ error: 'Invalid instrument or timeframe' });
        return;
      }
      const conditionFilter: LiveConditionFilterMode =
        req.query.filter === 'matched_conditions' ? 'matched_conditions' : 'all';
      const parsedLimit = Number(req.query.limit);
      const maxRecommendations = Number.isFinite(parsedLimit)
        ? Math.max(1, Math.min(100, Math.round(parsedLimit)))
        : 50;
      const report = await service.getLiveMarketStrategyReport(symbol, timeframe, {
        conditionFilter,
        maxRecommendations,
      });
      res.json(report);
    } catch (err) {
      next(err);
    }
  });

  // --- Signal Engine Endpoints ---
  router.get('/signals', (req, res) => {
    const symbolRaw = typeof req.query.symbol === 'string' ? req.query.symbol.toUpperCase() : undefined;
    const symbol = symbolRaw && isValidInstrument(symbolRaw) ? symbolRaw : undefined;
    res.json({
      signals: service.getSignals(symbol),
      diagnostics: service.getSignalDiagnostics(),
      performance: service.getSignalPerformance(),
      settings: service.getSignalSettings(),
      notifications: service.getSignalNotifications(),
      liveStrategyBasket: service.getLiveStrategyBasket(),
    });
  });

  router.get('/signals/:id/execution-context', (req, res) => {
    const ctx = service.getSignalExecutionContext(req.params.id);
    if (!ctx) {
      res.status(404).json({ error: 'Signal not found' });
      return;
    }
    res.json(ctx);
  });

  router.post('/signals/evaluate', async (req, res, next) => {
    try {
      const symbolRaw = typeof req.body?.symbol === 'string' ? req.body.symbol.toUpperCase() : undefined;
      if (symbolRaw && isValidInstrument(symbolRaw)) {
        const diagnostic = await service.evaluateSignalsForSymbol(symbolRaw);
        res.json({
          signals: service.getSignals(symbolRaw),
          diagnostics: service.getSignalDiagnostics(),
          diagnostic,
          performance: service.getSignalPerformance(),
        });
        return;
      }
      const diagnostics = await service.evaluateAllInstrumentSignals();
      res.json({
        signals: service.getSignals(),
        diagnostics,
        performance: service.getSignalPerformance(),
      });
    } catch (err) {
      next(err);
    }
  });

  router.get('/signals/performance', (_req, res) => {
    res.json(service.getSignalPerformance());
  });

  router.get('/signals/settings', (_req, res) => {
    res.json(service.getSignalSettings());
  });

  router.put('/signals/settings', (req, res) => {
    res.json(service.updateSignalSettings(req.body ?? {}));
  });

  router.get('/signals/notifications', (_req, res) => {
    res.json({ notifications: service.getSignalNotifications() });
  });

  router.get('/signals/basket', (_req, res) => {
    res.json({ basket: service.getLiveStrategyBasket() });
  });

  router.put('/signals/basket', (req, res) => {
    const body = (req.body ?? {}) as Record<string, unknown>;
    const symbolRaw = typeof body.symbol === 'string' ? body.symbol.toUpperCase() : 'BTCUSDT';
    const timeframeRaw = typeof body.timeframe === 'string' ? body.timeframe : '15m';
    const htfRaw = typeof body.htfTimeframe === 'string' ? body.htfTimeframe : undefined;

    if (!isValidInstrument(symbolRaw) || !isValidTimeframe(timeframeRaw)) {
      res.status(400).json({ error: 'Invalid basket symbol or timeframe' });
      return;
    }
    if (htfRaw !== undefined && !isValidTimeframe(htfRaw)) {
      res.status(400).json({ error: 'Invalid basket higher timeframe' });
      return;
    }

    const strategyIds = Array.isArray(body.strategyIds)
      ? body.strategyIds.filter((x): x is BacktestStrategyId => typeof x === 'string')
      : [];
    if (strategyIds.length === 0) {
      res.status(400).json({ error: 'At least one strategyId is required for live basket' });
      return;
    }

    const rawAssignments = Array.isArray(body.assignments)
      ? body.assignments.filter((item): item is LiveStrategyBasketSlot => {
          if (!item || typeof item !== 'object') return false;
          const slot = item as Record<string, unknown>;
          return (
            typeof slot.symbol === 'string' &&
            isValidInstrument(slot.symbol.toUpperCase()) &&
            typeof slot.timeframe === 'string' &&
            isValidTimeframe(slot.timeframe) &&
            Array.isArray(slot.strategies) &&
            slot.strategies.length > 0
          );
        })
      : undefined;

    try {
      const basket = service.setLiveStrategyBasket({
        enabled: typeof body.enabled === 'boolean' ? body.enabled : true,
        symbol: symbolRaw,
        timeframe: timeframeRaw,
        htfTimeframe: htfRaw,
        strategyIds,
        assignments: rawAssignments,
        filters:
          body.filters && typeof body.filters === 'object'
            ? (body.filters as LiveStrategyFilterCriteria)
            : undefined,
        selectionLabel: typeof body.selectionLabel === 'string' ? body.selectionLabel : undefined,
        maxConcurrentPositions:
          typeof body.maxConcurrentPositions === 'number' ? body.maxConcurrentPositions : 4,
        minRiskReward: typeof body.minRiskReward === 'number' ? body.minRiskReward : 1.5,
        sourceRunId: typeof body.sourceRunId === 'string' ? body.sourceRunId : undefined,
        mode: body.mode === 'merge' ? 'merge' : 'replace',
      });
      res.json({ basket });
    } catch (err) {
      res.status(400).json({ error: err instanceof Error ? err.message : 'Invalid basket configuration' });
    }
  });

  router.post('/signals/basket/remove-item', (req, res) => {
    const body = (req.body ?? {}) as Record<string, unknown>;
    const symbolRaw = typeof body.symbol === 'string' ? body.symbol.toUpperCase() : '';
    const timeframeRaw = typeof body.timeframe === 'string' ? body.timeframe : '';
    const strategyId =
      typeof body.strategyId === 'string' ? (body.strategyId as BacktestStrategyId) : undefined;
    if (!isValidInstrument(symbolRaw) || !isValidTimeframe(timeframeRaw)) {
      res.status(400).json({ error: 'Valid symbol and timeframe are required' });
      return;
    }
    const basket = service.removeLiveStrategyBasketItem(symbolRaw, timeframeRaw, strategyId);
    res.json({ ok: true, basket });
  });

  router.post('/signals/basket/arm-best', async (req, res, next) => {
    try {
      const body = (req.body ?? {}) as Record<string, unknown>;
      const readinessMode: LiveStrategyReadinessFilter | undefined =
        body.readinessMode === 'PRODUCTION_READY_ONLY' ||
        body.readinessMode === 'INCLUDE_VERIFY_PAPER' ||
        body.readinessMode === 'VALIDATED_OR_PRELIM'
          ? body.readinessMode
          : undefined;
      const result = await service.armBestFilteredStrategies({
        runId: typeof body.runId === 'string' ? body.runId : undefined,
        symbols: Array.isArray(body.symbols)
          ? body.symbols.filter(
              (s): s is InstrumentSymbol => typeof s === 'string' && isValidInstrument(s.toUpperCase())
            )
          : undefined,
        timeframes: Array.isArray(body.timeframes)
          ? body.timeframes.filter(
              (tf): tf is Timeframe => typeof tf === 'string' && isValidTimeframe(tf)
            )
          : undefined,
        categories: Array.isArray(body.categories)
          ? body.categories.filter((c): c is BacktestStrategyCategory => typeof c === 'string')
          : undefined,
        readinessMode,
        avoidPoorRegimes:
          typeof body.avoidPoorRegimes === 'boolean' ? body.avoidPoorRegimes : undefined,
        requireHtfAlignment:
          typeof body.requireHtfAlignment === 'boolean' ? body.requireHtfAlignment : undefined,
        minRiskReward: typeof body.minRiskReward === 'number' ? body.minRiskReward : undefined,
        maxConcurrentPositions:
          typeof body.maxConcurrentPositions === 'number' ? body.maxConcurrentPositions : undefined,
        autoScanIfEmpty:
          typeof body.autoScanIfEmpty === 'boolean' ? body.autoScanIfEmpty : true,
      });
      res.json(result);
    } catch (err) {
      next(err);
    }
  });

  router.delete('/signals/basket', (_req, res) => {
    service.clearLiveStrategyBasket();
    res.json({ ok: true, basket: null });
  });

  router.post('/signals/delete-batch', (req, res) => {
    const ids = Array.isArray(req.body?.ids)
      ? req.body.ids.filter((id: unknown): id is string => typeof id === 'string')
      : null;
    const scopeRaw = req.body?.scope;
    let deletedIds: string[] = [];
    if (ids && ids.length > 0) {
      deletedIds = service.deleteSignals(ids);
    } else if (scopeRaw === 'all' || scopeRaw === 'closed' || scopeRaw === 'watching') {
      deletedIds = service.clearSignals(scopeRaw);
    } else {
      res.status(400).json({ error: 'Provide non-empty ids array or valid scope (all | closed | watching)' });
      return;
    }
    res.json({
      ok: true,
      deletedCount: deletedIds.length,
      deletedIds,
      signals: service.getSignals(),
      performance: service.getSignalPerformance(),
      diagnostics: service.getSignalDiagnostics(),
      notifications: service.getSignalNotifications(),
    });
  });

  router.post('/signals/:id/cancel', (req, res) => {
    const signal = service.cancelSignal(req.params.id);
    if (!signal) {
      res.status(404).json({ error: 'Active signal not found or already closed' });
      return;
    }
    res.json({ signal, performance: service.getSignalPerformance() });
  });

  router.delete('/signals/:id', (req, res) => {
    const deleted = service.deleteSignal(req.params.id);
    if (!deleted) {
      res.status(404).json({ error: 'Signal entry not found in database' });
      return;
    }
    res.json({
      ok: true,
      deletedId: req.params.id,
      signals: service.getSignals(),
      performance: service.getSignalPerformance(),
      diagnostics: service.getSignalDiagnostics(),
      notifications: service.getSignalNotifications(),
    });
  });

  router.delete('/signals', (req, res) => {
    const scopeRaw = typeof req.query.scope === 'string' ? req.query.scope : 'closed';
    const scope =
      scopeRaw === 'all' || scopeRaw === 'watching' || scopeRaw === 'closed' ? scopeRaw : 'closed';
    const deletedIds = service.clearSignals(scope);
    res.json({
      ok: true,
      deletedCount: deletedIds.length,
      deletedIds,
      signals: service.getSignals(),
      performance: service.getSignalPerformance(),
      diagnostics: service.getSignalDiagnostics(),
      notifications: service.getSignalNotifications(),
    });
  });

  // --- Backtest & Discovery Compute Sidecar ---
  router.get('/backtest/strategies', (_req, res) => {
    res.json({ strategies: service.getBacktestStrategies() });
  });

  router.post('/backtest/run', async (req, res, next) => {
    try {
      const body = (req.body ?? {}) as Record<string, unknown>;
      const symbolRaw = typeof body.symbol === 'string' ? body.symbol.toUpperCase() : 'BTCUSDT';
      const timeframeRaw = typeof body.timeframe === 'string' ? body.timeframe : '15m';
      const htfRaw = typeof body.htfTimeframe === 'string' ? body.htfTimeframe : undefined;
      if (!isValidInstrument(symbolRaw) || !isValidTimeframe(timeframeRaw)) {
        res.status(400).json({ error: 'Invalid backtest symbol or timeframe' });
        return;
      }
      let htfTimeframe: Timeframe | undefined;
      if (htfRaw !== undefined) {
        if (!isValidTimeframe(htfRaw)) {
          res.status(400).json({ error: 'Invalid higher timeframe' });
          return;
        }
        htfTimeframe = htfRaw;
      }
      const clampNum = (val: unknown, fallback: number, min: number, max: number) =>
        typeof val === 'number' && Number.isFinite(val) ? Math.min(max, Math.max(min, val)) : fallback;
      const strategyIds = Array.isArray(body.strategyIds)
        ? body.strategyIds.filter((x): x is BacktestStrategyId => typeof x === 'string')
        : undefined;
      const result = await service.runBacktest(
        {
          symbol: symbolRaw,
          timeframe: timeframeRaw,
          htfTimeframe,
          bars: Math.round(clampNum(body.bars, 500, 120, 20000)),
          initialCapital: clampNum(body.initialCapital, 10000, 100, 100000000),
          riskPerTradePercent: clampNum(body.riskPerTradePercent, 1.0, 0.1, 10),
          commissionBps: clampNum(body.commissionBps, 4, 0, 50),
          slippageBps: clampNum(body.slippageBps, 2, 0, 50),
          minRiskReward: clampNum(body.minRiskReward, 1.5, 1.0, 5.0),
          moveStopToBreakevenAfterTp1:
            typeof body.moveStopToBreakevenAfterTp1 === 'boolean'
              ? body.moveStopToBreakevenAfterTp1
              : true,
          strategyIds,
        },
        { persist: body.saveToArchive !== false }
      );
      res.json(result);
    } catch (err) {
      next(err);
    }
  });

  router.post('/backtest/basket', async (req, res, next) => {
    try {
      const body = (req.body ?? {}) as Record<string, unknown>;
      const symbolRaw = typeof body.symbol === 'string' ? body.symbol.toUpperCase() : 'BTCUSDT';
      const timeframeRaw = typeof body.timeframe === 'string' ? body.timeframe : '15m';
      const htfRaw = typeof body.htfTimeframe === 'string' ? body.htfTimeframe : undefined;
      if (!isValidInstrument(symbolRaw) || !isValidTimeframe(timeframeRaw)) {
        res.status(400).json({ error: 'Invalid basket backtest symbol or timeframe' });
        return;
      }
      let htfTimeframe: Timeframe | undefined;
      if (htfRaw !== undefined) {
        if (!isValidTimeframe(htfRaw)) {
          res.status(400).json({ error: 'Invalid higher timeframe' });
          return;
        }
        htfTimeframe = htfRaw;
      }
      const clampNum = (val: unknown, fallback: number, min: number, max: number) =>
        typeof val === 'number' && Number.isFinite(val) ? Math.min(max, Math.max(min, val)) : fallback;
      const strategyIds = Array.isArray(body.strategyIds)
        ? body.strategyIds.filter((x): x is BacktestStrategyId => typeof x === 'string')
        : [];
      if (strategyIds.length === 0) {
        res.status(400).json({ error: 'Select at least one strategy for shared-capital basket simulation' });
        return;
      }
      const result = await service.runBasketBacktest({
        symbol: symbolRaw,
        timeframe: timeframeRaw,
        htfTimeframe,
        bars: Math.round(clampNum(body.bars, 500, 120, 20000)),
        initialCapital: clampNum(body.initialCapital, 10000, 100, 100000000),
        riskPerTradePercent: clampNum(body.riskPerTradePercent, 1.0, 0.1, 10),
        commissionBps: clampNum(body.commissionBps, 4, 0, 50),
        slippageBps: clampNum(body.slippageBps, 2, 0, 50),
        minRiskReward: clampNum(body.minRiskReward, 1.5, 1.0, 5.0),
        moveStopToBreakevenAfterTp1:
          typeof body.moveStopToBreakevenAfterTp1 === 'boolean'
            ? body.moveStopToBreakevenAfterTp1
            : true,
        strategyIds,
        maxConcurrentPositions: Math.round(clampNum(body.maxConcurrentPositions, 4, 1, 20)),
        maxPortfolioHeatPercent: clampNum(body.maxPortfolioHeatPercent, 4.0, 0.5, 50),
      });
      res.json(result);
    } catch (err) {
      next(err);
    }
  });

  router.delete('/backtest/runs/:id', (req, res) => {
    service.deleteBacktestRun(req.params.id);
    res.json({ ok: true });
  });

  router.get('/backtest/runs/:id', (req, res) => {
    const run = service.getBacktestRunById(req.params.id);
    if (!run) {
      res.status(404).json({ error: 'Backtest run not found' });
      return;
    }
    res.json(run);
  });

  router.get('/discovery/status', (_req, res) => {
    res.json({ progress: service.getDiscoveryProgress() });
  });

  router.post('/discovery/scan', (req, res) => {
    const body = (req.body ?? {}) as Record<string, unknown>;
    const clampNum = (val: unknown, fallback: number, min: number, max: number) =>
      typeof val === 'number' && Number.isFinite(val) ? Math.min(max, Math.max(min, val)) : fallback;
    const symbolsRaw = Array.isArray(body.symbols)
      ? body.symbols
          .filter((s): s is string => typeof s === 'string')
          .map((s) => s.toUpperCase())
          .filter((s): s is InstrumentSymbol => isValidInstrument(s))
      : [];
    const timeframesRaw = Array.isArray(body.timeframes)
      ? body.timeframes.filter((tf): tf is Timeframe => typeof tf === 'string' && isValidTimeframe(tf))
      : [];
    const scopeRaw = body.strategyScope;
    const strategyScope: DiscoveryStrategyScope =
      scopeRaw === 'all' || scopeRaw === 'category' || scopeRaw === 'core' ? scopeRaw : 'core';
    const validCategories = new Set<BacktestStrategyCategory>([
      'SMC',
      'Price Action',
      'Chart Patterns',
      'Support & Resistance',
      'Hybrid SMC/PA',
    ]);
    const categories = Array.isArray(body.categories)
      ? body.categories.filter(
          (c): c is BacktestStrategyCategory =>
            typeof c === 'string' && validCategories.has(c as BacktestStrategyCategory)
        )
      : undefined;

    const progress = service.startDiscoveryScan({
      symbols: symbolsRaw.length > 0 ? symbolsRaw : undefined,
      timeframes: timeframesRaw.length > 0 ? timeframesRaw : undefined,
      barsPerTimeframe: Math.round(clampNum(body.barsPerTimeframe, 900, 240, 20000)),
      initialCapital: clampNum(body.initialCapital, 10000, 100, 100000000),
      riskPerTradePercent: clampNum(body.riskPerTradePercent, 1.0, 0.1, 10),
      commissionBps: clampNum(body.commissionBps, 4, 0, 50),
      slippageBps: clampNum(body.slippageBps, 2, 0, 50),
      minRiskReward: clampNum(body.minRiskReward, 1.5, 1.0, 5.0),
      moveStopToBreakevenAfterTp1:
        typeof body.moveStopToBreakevenAfterTp1 === 'boolean'
          ? body.moveStopToBreakevenAfterTp1
          : true,
      strategyScope,
      categories: categories && categories.length > 0 ? categories : undefined,
      minOosTradesForValidation: Math.round(clampNum(body.minOosTradesForValidation, 4, 2, 30)),
      minTotalSampleForValidation: Math.round(clampNum(body.minTotalSampleForValidation, 10, 6, 80)),
    });
    res.status(202).json({ progress });
  });

  router.delete('/discovery/runs/:id', async (req, res) => {
    await service.deleteDiscoveryRunAsync(req.params.id);
    res.json({ ok: true });
  });

  router.get('/discovery/runs/:id/combinations/:comboKey', async (req, res) => {
    try {
      const detail = await service.inspectDiscoveryCombination(
        req.params.id,
        decodeURIComponent(req.params.comboKey)
      );
      res.json(detail);
    } catch (err) {
      res.status(404).json({
        error: err instanceof Error ? err.message : 'Unable to load combination detail',
      });
    }
  });

  return router;
}
