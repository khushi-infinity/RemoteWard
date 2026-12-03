import { readInt, readString, requireString } from '@remoteward/shared';
import os from 'node:os';

export function loadConfig(env = process.env) {
  return {
    awsRegion: readString(env, 'AWS_REGION', 'us-east-1'),
    awsEndpointUrl: readString(env, 'AWS_ENDPOINT_URL', ''),
    bucket: requireString(env, 'S3_BUCKET'),
    queueUrl: requireString(env, 'SQS_QUEUE_URL'),
    redisUrl: readString(env, 'REDIS_URL', 'redis://127.0.0.1:6379'),

    concurrency: Math.max(1, readInt(env, 'WORKER_CONCURRENCY', 4)),
    maxMessages: Math.min(10, Math.max(1, readInt(env, 'SQS_MAX_MESSAGES', 10))),
    waitTimeSeconds: Math.min(20, Math.max(0, readInt(env, 'SQS_WAIT_SECONDS', 20))),
    // Must mirror the queue's RedrivePolicy maxReceiveCount.
    maxReceiveCount: Math.max(1, readInt(env, 'WORKER_MAX_RECEIVE_COUNT', 3)),
    visibilityTimeoutSeconds: readInt(env, 'WORKER_VISIBILITY_TIMEOUT_SECONDS', 60),

    resultTtlSeconds: readInt(env, 'RESULT_TTL_SECONDS', 86400),
    topWords: readInt(env, 'WORKER_TOP_WORDS', 10),

    healthHost: readString(env, 'HEALTH_HOST', '0.0.0.0'),
    healthPort: readInt(env, 'WORKER_HEALTH_PORT', 3001),
    shutdownTimeoutMs: readInt(env, 'WORKER_SHUTDOWN_TIMEOUT_MS', 25_000),

    workerId: readString(env, 'WORKER_ID', `${os.hostname()}-${process.pid}`),
  };
}
