import { createLogger } from '@remoteward/shared';
import { createApp } from './app.js';
import { loadConfig } from './config.js';
import { createAwsClients, createRedisClient, createStorageCheck } from './clients.js';
import { createUploader } from './services/uploader.js';
import { createQueuePublisher } from './services/queue.js';
import { createJobStore } from './services/job-store.js';
import { createRateLimiter, createRedisCounter } from './middleware/rate-limit.js';

const logger = createLogger({ service: 'ingest-api' });
const config = loadConfig();
const { s3, sqs } = createAwsClients(config);
const redis = createRedisClient(config.redisUrl, logger);

const upload = createUploader({ s3, config });
const queue = createQueuePublisher({ sqs, queueUrl: config.queueUrl });
const jobStore = createJobStore({ redis, ttlSeconds: config.resultTtlSeconds });
const rateLimiter = createRateLimiter({
  counter: createRedisCounter(redis),
  max: config.rateLimitMax,
  windowSeconds: config.rateLimitWindowSeconds,
  logger,
});

const app = createApp({
  config,
  logger,
  upload,
  queue,
  jobStore,
  rateLimiter,
  readiness: {
    redis: async () => {
      await redis.ping();
    },
    storage: createStorageCheck({ s3, bucket: config.bucket }),
  },
});

const server = app.listen(config.port, config.host, () => {
  logger.info('listening', {
    host: config.host,
    port: config.port,
    bucket: config.bucket,
    queueUrl: config.queueUrl,
    rateLimit: `${config.rateLimitMax}/${config.rateLimitWindowSeconds}s`,
  });
});

server.keepAliveTimeout = 65_000;
server.headersTimeout = 70_000;

let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  logger.info('shutting_down', { signal });

  const forceExit = setTimeout(() => {
    logger.error('shutdown_timeout');
    process.exit(1);
  }, 15_000);
  forceExit.unref();

  const closed = new Promise((resolve) => server.close(resolve));
  const deadline = new Promise((resolve) => setTimeout(resolve, 10_000));
  await Promise.race([closed, deadline]);
  server.closeAllConnections?.();

  await Promise.allSettled([redis.quit(), s3.destroy?.(), sqs.destroy?.()]);
  clearTimeout(forceExit);
  logger.info('shutdown_complete');
  process.exit(0);
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));

process.on('unhandledRejection', (reason) => {
  logger.error('unhandled_rejection', { error: reason });
});
