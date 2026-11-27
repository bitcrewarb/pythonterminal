import express from 'express';
import http from 'node:http';
import path from 'node:path';
import { createServer as createViteServer } from 'vite';
import { errorMiddleware } from '../middleware/index.ts';
import { createApiRouter } from '../routes/api.ts';
import { createQuantSidecarRouter } from '../routes/quant-sidecar.ts';
import { attachSocketServer } from '../websocket/index.ts';
import { TerminalService } from './terminal-service.ts';

export async function startTerminalServer(): Promise<void> {
  const port = Number(process.env.PORT ?? 3000);
  const app = express();
  const httpServer = http.createServer(app);
  httpServer.requestTimeout = 300000;
  const service = new TerminalService();

  // Start the Primary Python Backend (REST API, Auth, Risk, Paper, Journal, Alerts, MT5, PostgreSQL/SQLite)
  await service.startPythonPrimary(port);

  const io = attachSocketServer(httpServer, service);

  // Internal loopback-only quant / market-feed / signal / socket-broadcast sidecar for Python
  app.use(
    '/internal/quant',
    express.json({ limit: '16mb' }),
    createQuantSidecarRouter(service, (event, payload) => {
      io.emit(event, payload);
    })
  );

  // Fallback Node API router only used if Python primary process unexpectedly exits
  const fallbackApiRouter = createApiRouter(service);
  const jsonParser = express.json({ limit: '4mb' });

  // Transparent reverse proxy for all /api/* requests -> Python primary HTTP server
  app.use('/api', (req, res, next) => {
    if (!service.isPythonPrimaryReady()) {
      jsonParser(req, res, (err) => {
        if (err) {
          next(err);
          return;
        }
        fallbackApiRouter(req, res, next);
      });
      return;
    }

    const pyBridge = service.getPythonBridge();
    const forwardHeaders: http.OutgoingHttpHeaders = { ...req.headers };
    delete forwardHeaders.connection;
    delete forwardHeaders['keep-alive'];
    delete forwardHeaders['transfer-encoding'];
    forwardHeaders.host = req.headers.host || `127.0.0.1:${port}`;
    if (!forwardHeaders['x-forwarded-proto']) {
      forwardHeaders['x-forwarded-proto'] = req.protocol;
    }
    if (!forwardHeaders['x-forwarded-host'] && req.headers.host) {
      forwardHeaders['x-forwarded-host'] = req.headers.host;
    }

    const proxyReq = http.request(
      {
        hostname: pyBridge.host,
        port: pyBridge.port,
        path: req.originalUrl,
        method: req.method,
        headers: forwardHeaders,
        timeout: 180000,
      },
      (proxyRes) => {
        res.status(proxyRes.statusCode || 502);
        for (const [k, v] of Object.entries(proxyRes.headers)) {
          if (v !== undefined && k.toLowerCase() !== 'transfer-encoding') {
            res.setHeader(k, v);
          }
        }
        proxyRes.pipe(res);
      }
    );

    proxyReq.on('timeout', () => {
      proxyReq.destroy(new Error('Python backend upstream timeout'));
    });

    proxyReq.on('error', (err) => {
      if (!res.headersSent) {
        res.status(502).json({
          error: err instanceof Error ? err.message : 'Python backend unavailable',
        });
      }
    });

    req.pipe(proxyReq);
  });

  app.use(errorMiddleware);

  const isProd = process.env.NODE_ENV === 'production';
  if (!isProd) {
    const vite = await createViteServer({
      server: { middlewareMode: true, hmr: false },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distDir = path.resolve(process.cwd(), 'dist');
    app.use(express.static(distDir));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distDir, 'index.html'));
    });
  }

  await new Promise<void>((resolve) => {
    httpServer.listen(port, '0.0.0.0', () => {
      console.log(
        `GOLD BTC TERMINAL edge server listening on http://0.0.0.0:${port} (Python Primary API on http://127.0.0.1:${service.getPythonBridge().port})`
      );
      resolve();
    });
  });

  // Start genuine market data feeds after server is listening
  void service.start(port);
}
