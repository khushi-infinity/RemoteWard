import express from 'express';
import helmet from 'helmet';
import cors from 'cors';
import { requestContext } from './middleware/request-context.js';
import { toHttpError } from './errors.js';
import { createFilesRouter } from './routes/files.js';
import { createJobsRouter } from './routes/jobs.js';

/**
 * Pure app factory: every collaborator (upload middleware, queue, cache, rate
 * limiter, readiness checks) is injected, so tests can run the real router
 * without AWS or Redis.
 */
export function createApp({ config, logger, upload, queue, jobStore, rateLimiter, readiness = {} }) {
  const app = express();
  app.disable('x-powered-by');
  if (config.trustProxy) app.set('trust proxy', true);

  app.use(helmet());
  app.use(cors({ origin: config.corsOrigin, maxAge: 600 }));
  app.use(express.json({ limit: '256kb' }));
  app.use(requestContext(logger));

  app.get('/healthz', (_req, res) => {
    res.json({ status: 'ok', service: 'ingest-api', uptimeSeconds: Math.round(process.uptime()) });
  });

  app.get('/readyz', async (req, res) => {
    const checks = {};
    let ready = true;
    for (const [name, check] of Object.entries(readiness)) {
      try {
        await check();
        checks[name] = 'ok';
      } catch (error) {
        ready = false;
        checks[name] = 'unavailable';
        logger.warn('readiness_check_failed', { requestId: req.id, check: name, error });
      }
    }
    res.status(ready ? 200 : 503).json({ status: ready ? 'ready' : 'degraded', checks });
  });

  app.use('/api', rateLimiter);
  app.use('/api/v1/files', createFilesRouter({ upload, config, queue, jobStore, logger }));
  app.use('/api/v1/jobs', createJobsRouter({ jobStore }));

  app.use((req, res) => {
    res.status(404).json({
      error: { code: 'NOT_FOUND', message: `No route for ${req.method} ${req.path}`, requestId: req.id },
    });
  });

  // eslint-disable-next-line no-unused-vars -- Express identifies error handlers by arity.
  app.use((error, req, res, _next) => {
    const httpError = toHttpError(error);
    const status = httpError.status ?? 500;

    if (status >= 500) {
      logger.error('request_failed', { requestId: req.id, status, error });
    }

    res.status(status).json({
      error: {
        code: httpError.code ?? 'INTERNAL_ERROR',
        message: status >= 500 ? 'Internal server error' : httpError.message,
        ...(httpError.details ? { details: httpError.details } : {}),
        requestId: req.id,
      },
    });
  });

  return app;
}
