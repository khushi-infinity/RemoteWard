import { HeadBucketCommand, S3Client } from '@aws-sdk/client-s3';
import { SQSClient } from '@aws-sdk/client-sqs';
import Redis from 'ioredis';

function sharedOptions(config) {
  const options = { region: config.awsRegion, maxAttempts: 3 };
  if (config.awsEndpointUrl) options.endpoint = config.awsEndpointUrl;
  return options;
}

export function createAwsClients(config) {
  const s3Options = sharedOptions(config);
  // LocalStack/MinIO need path-style addressing (`/bucket/key`, not `bucket.host`).
  if (config.awsEndpointUrl) s3Options.forcePathStyle = true;

  return {
    s3: new S3Client(s3Options),
    sqs: new SQSClient(sharedOptions(config)),
  };
}

/**
 * Cheap readiness probe: can we actually reach the bucket?
 * Uses a single HeadBucket call, so it also validates credentials + region.
 */
export function createStorageCheck({ s3, bucket }) {
  return async () => {
    await s3.send(new HeadBucketCommand({ Bucket: bucket }));
  };
}

export function createRedisClient(url, logger) {
  const client = new Redis(url, {
    maxRetriesPerRequest: 2,
    enableReadyCheck: true,
    connectTimeout: 5000,
    retryStrategy: (attempt) => Math.min(attempt * 200, 2000),
  });
  client.on('ready', () => logger.info('redis connected'));
  client.on('error', (error) => logger.warn('redis error', { error }));
  return client;
}
