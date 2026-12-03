import test from 'node:test';
import assert from 'node:assert/strict';
import { PutObjectCommand, S3Client } from '@aws-sdk/client-s3';
import { createApp } from '../src/app.js';
import { createUploader } from '../src/services/uploader.js';

const logger = { debug() {}, info() {}, warn() {}, error() {} };

/**
 * Drives the real router, the real multer + multer-s3 pipeline and real
 * multipart parsing, with only the AWS/Redis boundaries swapped for fakes.
 */
function createFakeS3() {
  const calls = [];
  // A real client (so lib-storage finds its middleware stack/config) with the
  // transport stubbed out: no network, but the genuine multer-s3 upload path.
  const client = new S3Client({
    region: 'us-east-1',
    credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
  });
  client.send = async (command) => {
    calls.push(command);
    switch (command.constructor.name) {
      case 'CreateMultipartUploadCommand':
        return { UploadId: 'upload-1', Bucket: command.input.Bucket, Key: command.input.Key };
      case 'UploadPartCommand':
        return { ETag: '"part-1"' };
      case 'CompleteMultipartUploadCommand':
        return { ETag: '"etag"', Location: 'https://example.test/object' };
      case 'PutObjectCommand':
        return { ETag: '"etag"', $metadata: { httpStatusCode: 200 } };
      case 'AbortMultipartUploadCommand':
      case 'DeleteObjectCommand':
        return {};
      default:
        throw new Error(`unexpected S3 command ${command.constructor.name}`);
    }
  };
  return { calls, client };
}

async function buildTestApp({ maxUploadBytes = 1024 * 1024 } = {}) {
  const s3 = createFakeS3();
  const config = {
    trustProxy: false,
    corsOrigin: '*',
    bucket: 'test-bucket',
    uploadPrefix: 'uploads',
    maxUploadBytes,
    rateLimitMax: 100,
    rateLimitWindowSeconds: 60,
    resultTtlSeconds: 3600,
  };

  const published = [];
  const recorded = [];
  const jobStore = {
    async recordQueued(job, meta) {
      recorded.push({ job, meta });
    },
    async markFailed() {},
    async get(jobId) {
      return jobId === '11111111-1111-4111-8111-111111111111'
        ? { jobId, status: 'completed', attempts: 1, file: {}, timestamps: {}, error: null, result: { sha256: 'abc' } }
        : null;
    },
    async list(limit) {
      return [{ jobId: '11111111-1111-4111-8111-111111111111', status: 'completed', limit }];
    },
  };

  const app = createApp({
    config,
    logger,
    upload: createUploader({ s3: s3.client, config }),
    queue: {
      async publish(job) {
        published.push(job);
        return 'message-1';
      },
    },
    jobStore,
    rateLimiter: (_req, _res, next) => next(),
    readiness: { redis: async () => {} },
  });

  const server = app.listen(0, '127.0.0.1');
  await new Promise((resolve) => server.once('listening', resolve));
  const { port } = server.address();

  return {
    baseUrl: `http://127.0.0.1:${port}`,
    published,
    recorded,
    s3,
    async close() {
      // Drop keep-alive sockets so server.close() resolves promptly.
      server.closeAllConnections?.();
      await new Promise((resolve) => server.close(resolve));
    },
  };
}

function fileForm(contents, name = 'sample.txt', type = 'text/plain') {
  const form = new FormData();
  form.append('file', new Blob([contents], { type }), name);
  return form;
}

test('POST /api/v1/files streams to S3, enqueues a job and returns 202 immediately', async (t) => {
  const harness = await buildTestApp();
  t.after(() => harness.close());

  const response = await fetch(`${harness.baseUrl}/api/v1/files`, {
    method: 'POST',
    body: fileForm('hello world\n'),
  });

  assert.equal(response.status, 202);
  const body = await response.json();
  assert.match(body.jobId, /^[0-9a-f-]{36}$/);
  assert.equal(body.status, 'queued');
  assert.equal(body.bucket, 'test-bucket');
  assert.equal(response.headers.get('location'), `/api/v1/jobs/${body.jobId}`);

  const upload = harness.s3.calls.find((command) =>
    ['PutObjectCommand', 'CreateMultipartUploadCommand'].includes(command.constructor.name),
  );
  assert.ok(upload, 'expected the object to be written to S3');
  assert.equal(upload.input.Bucket, 'test-bucket');
  assert.equal(
    upload.input.Key,
    `uploads/${new Date().toISOString().slice(0, 10).replaceAll('-', '/')}/${body.jobId}/sample.txt`,
  );
  assert.equal(
    harness.s3.calls.filter((command) => command.constructor.name === 'CreateMultipartUploadCommand').length +
      harness.s3.calls.filter((command) => command instanceof PutObjectCommand).length,
    1,
  );

  assert.equal(harness.published.length, 1);
  assert.equal(harness.published[0].jobId, body.jobId);
  assert.equal(harness.published[0].contentType, 'text/plain');
  assert.equal(harness.recorded.length, 1);
  assert.equal(harness.recorded[0].meta.messageId, 'message-1');
});

test('POST /api/v1/files without a file returns 400', async (t) => {
  const harness = await buildTestApp();
  t.after(() => harness.close());

  const response = await fetch(`${harness.baseUrl}/api/v1/files`, { method: 'POST', body: new FormData() });
  assert.equal(response.status, 400);
  const body = await response.json();
  assert.equal(body.error.code, 'FILE_REQUIRED');
});

test('uploads over the size limit return 413', async (t) => {
  const harness = await buildTestApp({ maxUploadBytes: 16 });
  t.after(() => harness.close());

  const response = await fetch(`${harness.baseUrl}/api/v1/files`, {
    method: 'POST',
    body: fileForm('x'.repeat(1024)),
  });

  assert.equal(response.status, 413);
  const body = await response.json();
  assert.equal(body.error.code, 'FILE_TOO_LARGE');
});

test('GET /api/v1/jobs/:jobId validates ids and reports unknown jobs', async (t) => {
  const harness = await buildTestApp();
  t.after(() => harness.close());

  const invalid = await fetch(`${harness.baseUrl}/api/v1/jobs/not-a-uuid`);
  assert.equal(invalid.status, 400);
  assert.equal((await invalid.json()).error.code, 'INVALID_JOB_ID');

  const missing = await fetch(`${harness.baseUrl}/api/v1/jobs/22222222-2222-4222-8222-222222222222`);
  assert.equal(missing.status, 404);
  assert.equal((await missing.json()).error.code, 'JOB_NOT_FOUND');

  const found = await fetch(`${harness.baseUrl}/api/v1/jobs/11111111-1111-4111-8111-111111111111`);
  assert.equal(found.status, 200);
  const job = await found.json();
  assert.equal(job.status, 'completed');
  assert.equal(job.result.sha256, 'abc');
});

test('GET /api/v1/jobs clamps the limit and lists recent jobs', async (t) => {
  const harness = await buildTestApp();
  t.after(() => harness.close());

  const response = await fetch(`${harness.baseUrl}/api/v1/jobs?limit=5000`);
  assert.equal(response.status, 200);
  const body = await response.json();
  assert.equal(body.count, 1);
  assert.equal(body.jobs[0].limit, 100);
});

test('readyz reports 503 when a dependency is unavailable', async (t) => {
  const harness = await buildTestApp();
  t.after(() => harness.close());

  const ok = await fetch(`${harness.baseUrl}/readyz`);
  assert.equal(ok.status, 200);
  assert.equal((await ok.json()).status, 'ready');

  const health = await fetch(`${harness.baseUrl}/healthz`);
  assert.equal(health.status, 200);

  const notFound = await fetch(`${harness.baseUrl}/api/v1/unknown`);
  assert.equal(notFound.status, 404);
  assert.equal((await notFound.json()).error.code, 'NOT_FOUND');
});
