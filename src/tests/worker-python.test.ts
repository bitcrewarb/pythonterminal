import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { afterAll, describe, expect, it } from 'vitest';
import { PythonBackendBridge } from '../backend/python-bridge.ts';
import {
  buildDefaultDiscoveryConfig,
  buildDiscoveryCombinationsFromSeries,
  selectDiscoveryStrategies,
  simulateSeriesForDiscovery,
} from '../backtest/discovery/engine.ts';
import { buildDefaultBacktestConfig } from '../backtest/engine.ts';
import { SimulationWorkerPool } from '../backtest/worker/pool.ts';
import type { Candle } from '../shared/types/index.ts';
import fixtureCandles from './btcusdt_15m_fixture.json' with { type: 'json' };

const realBtc15m = fixtureCandles as Candle[];

function buildExtendedSeries(): { exec15m: Candle[]; htf1H: Candle[] } {
  const span = realBtc15m[realBtc15m.length - 1].time - realBtc15m[0].time + 900;
  const exec15m: Candle[] = [
    ...realBtc15m,
    ...realBtc15m.map((c) => ({ ...c, time: c.time + span })),
  ];
  const htf1H: Candle[] = [];
  for (let i = 0; i + 4 <= exec15m.length; i += 4) {
    const slice = exec15m.slice(i, i + 4);
    htf1H.push({
      time: slice[0].time,
      open: slice[0].open,
      high: Math.max(...slice.map((c) => c.high)),
      low: Math.min(...slice.map((c) => c.low)),
      close: slice[slice.length - 1].close,
      volume: slice.reduce((s, c) => s + c.volume, 0),
      isClosed: true,
    });
  }
  return { exec15m, htf1H };
}

describe('Worker Thread Simulation Pool & Python Analytics Backend', () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'py-analytics-test-'));
  const pool = new SimulationWorkerPool(2);

  afterAll(async () => {
    await pool.shutdown();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('executes single backtest and compact discovery series off the main thread via worker_threads', async () => {
    const { exec15m, htf1H } = buildExtendedSeries();
    const coreStrategies = selectDiscoveryStrategies('core');

    const btConfig = buildDefaultBacktestConfig({
      symbol: 'BTCUSDT',
      timeframe: '15m',
      htfTimeframe: '1H',
      bars: exec15m.length,
      strategyIds: coreStrategies.slice(0, 12).map((s) => s.id),
    });

    const btResp = await pool.runSingleBacktest({
      config: btConfig,
      execCandles: exec15m,
      htfCandles: htf1H,
      dailyCandles: [],
      providerName: 'Fixture Worker Feed',
    });

    expect(btResp.ok).toBe(true);
    expect(btResp.result.strategies).toHaveLength(12);
    expect(btResp.result.dataRange.totalBars).toBe(exec15m.length);

    const discConfig = buildDefaultDiscoveryConfig({
      symbols: ['BTCUSDT'],
      timeframes: ['15m'],
      barsPerTimeframe: exec15m.length,
      strategyScope: 'core',
      minOosTradesForValidation: 3,
      minTotalSampleForValidation: 6,
    });

    const workerSeries = await pool.runDiscoverySeries({
      symbol: 'BTCUSDT',
      timeframe: '15m',
      htfTimeframe: '1H',
      execCandles: exec15m,
      htfCandles: htf1H,
      dailyCandles: [],
      providerName: 'Fixture Worker Feed',
      config: discConfig,
    });

    expect(workerSeries.ok).toBe(true);
    expect(workerSeries.coverage.totalBars).toBe(exec15m.length);
    expect(Object.keys(workerSeries.tradesByStrategy).length).toBeGreaterThan(5);

    // Verify 1:1 parity against in-process full-trade simulation
    const fullSim = await simulateSeriesForDiscovery({
      symbol: 'BTCUSDT',
      timeframe: '15m',
      htfTimeframe: '1H',
      execCandlesRaw: exec15m,
      htfCandlesRaw: htf1H,
      dailyCandlesRaw: [],
      providerName: 'Fixture Worker Feed',
      strategies: coreStrategies,
      config: discConfig,
      includeFullResults: true,
    });

    for (const [sid, fullTrades] of fullSim.tradesByStrategy.entries()) {
      const compact = workerSeries.tradesByStrategy[sid] ?? [];
      expect(compact.length).toBe(fullTrades.length);
      for (let i = 0; i < compact.length; i++) {
        expect(compact[i][0]).toBe(fullTrades[i].signalTime);
        expect(compact[i][1]).toBe(fullTrades[i].entryTime);
        expect(compact[i][2]).toBe(fullTrades[i].exitTime);
        expect(compact[i][3]).toBe(fullTrades[i].barsHeld);
        expect(compact[i][4]).toBeCloseTo(fullTrades[i].realizedR, 6);
      }
    }
  }, 30000);

  it('streams worker discovery output to Python multi-process backend with token auth & 1:1 TS parity', async () => {
    const prevDbPath = process.env.PY_ANALYTICS_DB_PATH;
    const prevToken = process.env.PY_INTERNAL_TOKEN;
    const testDbPath = path.join(tmpDir, 'test_py_analytics.sqlite');
    const testPort = 18000 + Math.floor(Math.random() * 1000);

    process.env.PY_ANALYTICS_DB_PATH = testDbPath;
    process.env.PY_INTERNAL_TOKEN = 'test-internal-token-12345';

    const bridge = new PythonBackendBridge(testPort);
    try {
      const started = await bridge.start(10000);
      expect(started).toBe(true);
      expect(bridge.isReady()).toBe(true);
      expect(bridge.getHealthSummary().status).toBe('ok');
      expect(bridge.getHealthSummary().pgSchemaReady).toBe(true);

      // Verify internal token enforcement (unauthorized requests rejected with 401)
      const unauthRes = await fetch(`http://127.0.0.1:${testPort}/discovery/runs`);
      expect(unauthRes.status).toBe(401);

      const { exec15m, htf1H } = buildExtendedSeries();
      const coreStrategies = selectDiscoveryStrategies('core');
      const discConfig = buildDefaultDiscoveryConfig({
        symbols: ['BTCUSDT'],
        timeframes: ['15m'],
        barsPerTimeframe: exec15m.length,
        strategyScope: 'core',
        minOosTradesForValidation: 3,
        minTotalSampleForValidation: 6,
      });

      const workerSeries = await pool.runDiscoverySeries({
        symbol: 'BTCUSDT',
        timeframe: '15m',
        htfTimeframe: '1H',
        execCandles: exec15m,
        htfCandles: htf1H,
        dailyCandles: [],
        providerName: 'Fixture Python Feed',
        config: discConfig,
      });

      const jobId = `TEST-JOB-${Date.now()}`;
      await bridge.createDiscoveryJob({
        jobId,
        config: discConfig,
        strategies: coreStrategies,
        startedAt: Date.now() - 500,
      });

      const ingestRes = await bridge.submitDiscoverySeries(jobId, workerSeries);
      expect(ingestRes.combosScored).toBeGreaterThan(10);

      const pyRun = await bridge.finalizeDiscoveryJob(jobId, true);
      expect(pyRun.combinations.length).toBeGreaterThan(10);

      // Verify TS scoring parity on top ranked combination
      const fullSim = await simulateSeriesForDiscovery({
        symbol: 'BTCUSDT',
        timeframe: '15m',
        htfTimeframe: '1H',
        execCandlesRaw: exec15m,
        htfCandlesRaw: htf1H,
        dailyCandlesRaw: [],
        providerName: 'Fixture Python Feed',
        strategies: coreStrategies,
        config: discConfig,
        includeFullResults: false,
      });
      const tsCombos = buildDiscoveryCombinationsFromSeries([fullSim], coreStrategies, discConfig);

      expect(pyRun.combinations.length).toBe(tsCombos.length);
      expect(pyRun.combinations[0].comboKey).toBe(tsCombos[0].comboKey);
      expect(pyRun.combinations[0].oosScore).toBeCloseTo(tsCombos[0].oosScore, 1);
      expect(pyRun.combinations[0].validationStatus).toBe(tsCombos[0].validationStatus);

      // Verify normalized SQLite WAL persistence CRUD through Python backend
      const listed = await bridge.listDiscoveryRuns();
      expect(listed.some((r) => r.id === pyRun.id)).toBe(true);

      const loaded = await bridge.getDiscoveryRun(pyRun.id);
      expect(loaded?.id).toBe(pyRun.id);
      expect(loaded?.combinations[0].comboKey).toBe(pyRun.combinations[0].comboKey);

      const deleted = await bridge.deleteDiscoveryRun(pyRun.id);
      expect(deleted).toBe(true);
      const afterDelete = await bridge.getDiscoveryRun(pyRun.id);
      expect(afterDelete).toBeNull();
    } finally {
      bridge.stop();
      if (prevDbPath === undefined) delete process.env.PY_ANALYTICS_DB_PATH;
      else process.env.PY_ANALYTICS_DB_PATH = prevDbPath;
      if (prevToken === undefined) delete process.env.PY_INTERNAL_TOKEN;
      else process.env.PY_INTERNAL_TOKEN = prevToken;
    }
  }, 45000);
});
