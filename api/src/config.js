import { readBool, readInt, readString, requireString } from '@remoteward/shared';

export function loadConfig(env = process.env) {
  return {
    host: readString(env, 'HOST', '127.0.0.1'),
    port: readInt(env, 'PORT', 3000),
    trustProxy: readBool(env, 'TRUST_PROXY', false),
    corsOrigin: readString(env, 'CORS_ORIGIN', '*'),

    awsRegion: readString(env, 'AWS_REGION', 'us-east-1'),
    // Set to http://localhost:4566 (LocalStack) in development; empty in production.
    awsEndpointUrl: readString(env, 'AWS_ENDPOINT_URL', ''),
    bucket: requireString(env, 'S3_BUCKET'),
    queueUrl: requireString(env, 'SQS_QUEUE_URL'),
    redisUrl: readString(env, 'REDIS_URL', 'redis://127.0.0.1:6379'),

    uploadPrefix: readString(env, 'S3_UPLOAD_PREFIX', 'uploads'),
    maxUploadBytes: readInt(env, 'MAX_UPLOAD_BYTES', 50 * 1024 * 1024),

    rateLimitMax: readInt(env, 'RATE_LIMIT_MAX', 60),
    rateLimitWindowSeconds: readInt(env, 'RATE_LIMIT_WINDOW_SECONDS', 60),
    resultTtlSeconds: readInt(env, 'RESULT_TTL_SECONDS', 86400),
  };
}
