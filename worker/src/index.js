import { createLogger } from '@remoteward/shared';
import { S3Client } from '@aws-sdk/client-s3';
import { SQSClient } from '@aws-sdk/client-sqs';
import { loadConfig } from './config.js';
import { createRedisClient } from './redis.js';
import { createProcessor } from './processor.js';
import { createResultStore } from './result-store.js';
import { createWorker } from './worker.js';
import { createHealthServer } from './health.js';

const logger = createLogger({ service: 'worker' });
const config = loadConfig();

const clientOptions = { region: config.awsRegion, maxAttempts: 3 };
if (config.awsEndpointUrl) clientOptions.endpoint = config.awsEndpointUrl;
const s3 = new S3Client({ ...clientOptions, ...(config.awsEndpointUrl ? { forcePathStyle: true } : {}) });
const sqs = new SQSClient(clientOptions);

const redis = createRedisClient(config.redisUrl, logger);
const processor = createProcessor({ s3, logger, topWords: config.topWords });
const store = createResultStore({ redis, ttlSeconds: config.resultTtlSeconds });
const worker = createWorker({ config, logger, sqs, processor, store });

const health = createHealthServer({
  host: config.healthHost,
  port: config.healthPort,
  logger,
  isReady: () => {
    const { running, lastPollAt } = worker.stats();
    if (!running) return false;
    if (!lastPollAt) return true; // first poll still in flight
    // Ready while polls are recent: SQS long polling can legitimately block for
    // waitTimeSeconds, so allow a generous margin.
    return Date.now() - lastPollAt < (config.waitTimeSeconds + 30) * 1000;
  },
  stats: () => worker.stats(),
});

await health.listen();
worker.start();

let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  logger.info('shutting_down', { signal });

  const forceExit = setTimeout(() => {
    logger.error('shutdown_timeout');
    process.exit(1);
  }, config.shutdownTimeoutMs + 10_000);
  forceExit.unref();

  await worker.stop();
  await health.close();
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
