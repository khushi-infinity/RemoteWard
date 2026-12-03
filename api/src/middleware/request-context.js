import { randomUUID } from 'node:crypto';

/**
 * Attaches a request id (propagated or generated) and emits one access log line
 * per request. Doubles as the correlation id returned to clients.
 */
export function requestContext(logger) {
  return (req, res, next) => {
    const incoming = req.get('x-request-id');
    const requestId = incoming && incoming.length <= 128 ? incoming : randomUUID();
    req.id = requestId;
    res.setHeader('x-request-id', requestId);

    const startedAt = process.hrtime.bigint();
    res.on('finish', () => {
      const durationMs = Number(process.hrtime.bigint() - startedAt) / 1e6;
      logger.info('http_request', {
        requestId,
        method: req.method,
        path: req.originalUrl,
        status: res.statusCode,
        durationMs: Math.round(durationMs * 100) / 100,
        ip: req.ip,
        userAgent: req.get('user-agent'),
      });
    });

    next();
  };
}
