import http from 'node:http';

/**
 * Tiny health endpoint so Kubernetes can probe the worker (a pod that lost SQS
 * connectivity is still "alive" but must not report ready).
 */
export function createHealthServer({ host, port, logger, isReady, stats }) {
  const server = http.createServer((req, res) => {
    const send = (status, payload) => {
      res.writeHead(status, { 'content-type': 'application/json' });
      res.end(JSON.stringify(payload));
    };

    if (req.url === '/healthz') {
      return send(200, { status: 'ok', service: 'worker', uptimeSeconds: Math.round(process.uptime()) });
    }
    if (req.url === '/readyz') {
      const ready = isReady();
      return send(ready ? 200 : 503, { status: ready ? 'ready' : 'starting', ...stats() });
    }
    if (req.url === '/stats') {
      return send(200, stats());
    }
    return send(404, { error: 'not_found' });
  });

  server.on('error', (error) => logger.error('health_server_error', { error }));

  return {
    listen() {
      return new Promise((resolve, reject) => {
        server.once('error', reject);
        server.listen(port, host, () => {
          logger.info('health_server_listening', { host, port });
          resolve();
        });
      });
    },
    close() {
      return new Promise((resolve) => server.close(resolve));
    },
  };
}
