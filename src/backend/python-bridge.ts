import { type ChildProcess, spawn } from 'node:child_process';
import crypto from 'node:crypto';
import path from 'node:path';
import type {
  BacktestRunResult,
  BacktestRunSummary,
  BacktestStrategyDefinition,
  DiscoveryRunSummary,
  DiscoveryScanConfig,
  DiscoveryScanRun,
} from '../shared/types/index.ts';
import type { WorkerDiscoverySeriesResponse } from '../backtest/worker/sim-worker.ts';

export interface PythonHealthStatus {
  status: 'ok' | 'unavailable';
  backend: 'python';
  pythonVersion?: string;
  workers?: number;
  dbDialect?: 'postgresql' | 'sqlite';
  pgSchemaReady?: boolean;
}

/**
 * Supervises the local Python 3.11 multi-process Discovery & PostgreSQL/SQLite analytics service
 * bound strictly to loopback 127.0.0.1 and authenticated via an ephemeral internal token.
 */
export class PythonBackendBridge {
  public readonly host = '127.0.0.1';
  public readonly port: number;
  private readonly internalToken: string;
  private child: ChildProcess | null = null;
  private ready = false;
  private stopping = false;
  private lastHealth: PythonHealthStatus = { status: 'unavailable', backend: 'python' };

  constructor(port?: number) {
    const envPort = Number(process.env.PY_BACKEND_PORT ?? 8001);
    this.port = Number.isFinite(port ?? envPort) && (port ?? envPort) > 0 ? (port ?? envPort) : 8001;
    this.internalToken =
      process.env.PY_INTERNAL_TOKEN?.trim() || crypto.randomBytes(32).toString('hex');
  }

  public get baseUrl(): string {
    return `http://${this.host}:${this.port}`;
  }

  public isReady(): boolean {
    return this.ready && this.child !== null && !this.stopping;
  }

  public isValidInternalToken(supplied: string | undefined): boolean {
    if (!supplied || typeof supplied !== 'string') return false;
    const a = Buffer.from(supplied.trim(), 'utf8');
    const b = Buffer.from(this.internalToken, 'utf8');
    if (a.length !== b.length || a.length === 0) return false;
    return crypto.timingSafeEqual(a, b);
  }

  public getHealthSummary(): PythonHealthStatus {
    return this.lastHealth;
  }

  public async start(quantSidecarPort?: number, timeoutMs = 10000): Promise<boolean> {
    if (this.child && this.ready) return true;
    this.stopping = false;

    const scriptPath = path.resolve(process.cwd(), 'python_backend', 'server.py');
    const pythonBin = process.env.PYTHON_BIN || 'python3';
    const sidecarUrl =
      quantSidecarPort && quantSidecarPort > 0
        ? `http://127.0.0.1:${quantSidecarPort}/internal/quant`
        : process.env.QUANT_SIDECAR_URL || '';

    const child = spawn(pythonBin, [scriptPath], {
      cwd: process.cwd(),
      env: {
        ...process.env,
        PY_BACKEND_HOST: this.host,
        PY_BACKEND_PORT: String(this.port),
        PY_INTERNAL_TOKEN: this.internalToken,
        ...(sidecarUrl ? { QUANT_SIDECAR_URL: sidecarUrl } : {}),
      },
      stdio: ['ignore', 'pipe', 'pipe'],
      shell: false,
    });

    this.child = child;
    child.stdout?.on('data', (chunk) => {
      const line = String(chunk).trim();
      if (line) console.log(line);
    });
    child.stderr?.on('data', (chunk) => {
      const line = String(chunk).trim();
      if (line) console.error(line);
    });
    child.on('exit', (code) => {
      this.ready = false;
      this.child = null;
      this.lastHealth = { status: 'unavailable', backend: 'python' };
      if (!this.stopping) {
        console.warn(`[PythonBridge] Python backend exited unexpectedly (code ${code})`);
      }
    });

    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      if (this.stopping || !this.child) break;
      try {
        const res = await fetch(`${this.baseUrl}/health`, {
          signal: AbortSignal.timeout(1000),
        });
        if (res.ok) {
          const data = (await res.json()) as PythonHealthStatus;
          this.lastHealth = data;
          this.ready = true;
          return true;
        }
      } catch {
        // Retry until ready
      }
      await new Promise((r) => setTimeout(r, 120));
    }

    return false;
  }

  public stop(): void {
    this.stopping = true;
    this.ready = false;
    if (this.child) {
      try {
        this.child.kill('SIGTERM');
      } catch {
        // ignore
      }
      this.child = null;
    }
    this.lastHealth = { status: 'unavailable', backend: 'python' };
  }

  private async requestJson<T>(
    method: 'GET' | 'POST' | 'DELETE',
    route: string,
    body?: unknown,
    timeoutMs = 120000
  ): Promise<T> {
    const res = await fetch(`${this.baseUrl}${route}`, {
      method,
      headers: {
        'Content-Type': 'application/json',
        'X-Internal-Token': this.internalToken,
      },
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(timeoutMs),
    });
    if (!res.ok) {
      const txt = await res.text().catch(() => '');
      throw new Error(`Python backend HTTP ${res.status}: ${txt.slice(0, 240)}`);
    }
    return (await res.json()) as T;
  }

  public async verifySession(token: string | null | undefined) {
    if (!token || !this.isReady()) return null;
    try {
      const res = await this.requestJson<{
        authenticated: boolean;
        user: import('../shared/types/index.ts').AuthUser | null;
      }>('POST', '/auth/verify', { token }, 3000);
      return res.authenticated ? res.user : null;
    } catch {
      return null;
    }
  }

  public notifyMarketTick(
    symbol: string,
    priceInfo: { price: number; bid?: number; ask?: number; high?: number; low?: number },
    atr = 0
  ): void {
    if (!this.isReady()) return;
    void this.requestJson('POST', '/internal/market-tick', { symbol, priceInfo, atr }, 3000).catch(
      () => {}
    );
  }

  public notifySignalAutoExecute(
    signal: import('../shared/types/index.ts').TradingSignal,
    currentPrice: number,
    blockedReason?: string
  ): void {
    if (!this.isReady()) return;
    void this.requestJson(
      'POST',
      '/internal/signal-auto-execute',
      { signal, currentPrice, blockedReason },
      5000
    ).catch(() => {});
  }

  public notifyAlertSaved(alert: import('../shared/types/index.ts').AlertNotification): void {
    if (!this.isReady()) return;
    void this.requestJson('POST', '/internal/alert-save', { alert }, 3000).catch(() => {});
  }

  public async getInternalOverviewState(): Promise<Record<string, unknown> | null> {
    if (!this.isReady()) return null;
    try {
      return await this.requestJson<Record<string, unknown>>(
        'GET',
        '/internal/overview',
        undefined,
        3000
      );
    } catch {
      return null;
    }
  }

  public async createDiscoveryJob(params: {
    jobId: string;
    config: DiscoveryScanConfig;
    strategies: BacktestStrategyDefinition[];
    startedAt: number;
  }): Promise<{ jobId: string; strategiesCount: number }> {
    return this.requestJson('POST', '/discovery/jobs', params, 15000);
  }

  public async submitDiscoverySeries(
    jobId: string,
    series: WorkerDiscoverySeriesResponse | { symbol: string; timeframe: string; htfTimeframe: string; error: string; coverage: unknown }
  ): Promise<{ combosScored: number }> {
    return this.requestJson(
      'POST',
      `/discovery/jobs/${encodeURIComponent(jobId)}/series`,
      series,
      120000
    );
  }

  public async finalizeDiscoveryJob(jobId: string, persist = true): Promise<DiscoveryScanRun> {
    return this.requestJson(
      'POST',
      `/discovery/jobs/${encodeURIComponent(jobId)}/finalize`,
      { persist },
      60000
    );
  }

  public async abortDiscoveryJob(jobId: string): Promise<void> {
    await this.requestJson('DELETE', `/discovery/jobs/${encodeURIComponent(jobId)}`, undefined, 5000).catch(
      () => {}
    );
  }

  public async listDiscoveryRuns(): Promise<DiscoveryRunSummary[]> {
    const res = await this.requestJson<{ runs: DiscoveryRunSummary[] }>('GET', '/discovery/runs', undefined, 10000);
    return res.runs;
  }

  public async getDiscoveryRun(runId: string): Promise<DiscoveryScanRun | null> {
    try {
      return await this.requestJson<DiscoveryScanRun>(
        'GET',
        `/discovery/runs/${encodeURIComponent(runId)}`,
        undefined,
        20000
      );
    } catch (err) {
      if (err instanceof Error && err.message.includes('HTTP 404')) return null;
      throw err;
    }
  }

  public async deleteDiscoveryRun(runId: string): Promise<boolean> {
    try {
      const res = await this.requestJson<{ ok: boolean }>(
        'DELETE',
        `/discovery/runs/${encodeURIComponent(runId)}`,
        undefined,
        10000
      );
      return Boolean(res.ok);
    } catch {
      return false;
    }
  }

  public async saveBacktestRun(run: BacktestRunResult): Promise<void> {
    await this.requestJson('POST', '/backtest/runs', run, 30000);
  }

  public async listBacktestRuns(): Promise<BacktestRunSummary[]> {
    const res = await this.requestJson<{ runs: BacktestRunSummary[] }>('GET', '/backtest/runs', undefined, 10000);
    return res.runs;
  }
}
