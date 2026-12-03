import Redis from 'ioredis';

export function createRedisClient(url, logger) {
  const client = new Redis(url, {
    maxRetriesPerRequest: 2,
    enableReadyCheck: true,
    connectTimeout: 5000,
    retryStrategy: (attempt) => Math.min(attempt * 200, 2000),
  });
  client.on('ready', () => logger.info('redis_connected'));
  client.on('error', (error) => logger.warn('redis_error', { error }));
  return client;
}
