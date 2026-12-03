import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { Readable } from 'node:stream';
import { DeleteMessageCommand, ReceiveMessageCommand } from '@aws-sdk/client-sqs';
import { GetObjectCommand } from '@aws-sdk/client-s3';
import { buildJobMessage } from '@remoteward/shared';
import { createWorker } from '../src/worker.js';

const logger = { debug() {}, info() {}, warn() {}, error() {} };

const job = buildJobMessage({
  jobId: '33333333-3333-4333-8333-333333333333',
  bucket: 'test-bucket',
  key: 'uploads/2026/12/03/job/sample.txt',
  originalName: 'sample.txt',
  contentType: 'text/plain',
  sizeBytes: 11,
  uploadedAt: '2026-12-03T10:00:00.000Z',
});

const config = {
  queueUrl: 'https://sqs.test/queue',
  concurrency: 2,
  maxMessages: 10,
  waitTimeSeconds: 0,
  visibilityTimeoutSeconds: 60,
  maxReceiveCount: 3,
  shutdownTimeoutMs: 500,
  workerId: 'test-worker',
};

function createHarness({ body = 'hello world', receiveCount = '1', getObjectError = null } = {}) {
  const deleted = [];
  const results = [];
  const failures = [];
  const retries = [];
  const processing = [];

  const sqs = {
    async send(command) {
      if (command instanceof DeleteMessageCommand) {
        deleted.push(command.input);
        return {};
      }
      if (command instanceof ReceiveMessageCommand) return { Messages: [] };
      throw new Error(`unexpected SQS command ${command.constructor.name}`);
    },
  };

  const s3 = {
    async send(command) {
      assert.ok(command instanceof GetObjectCommand);
      if (getObjectError) throw getObjectError;
      return { Body: Readable.from([Buffer.from(body)]), ContentType: 'text/plain', ETag: '"etag"' };
    },
  };

  const store = {
    markProcessing: async (jobId, meta) => processing.push({ jobId, ...meta }),
    markRetrying: async (jobId, meta) => retries.push({ jobId, ...meta }),
    markFailed: async (jobId, meta) => failures.push({ jobId, ...meta }),
    saveResult: async (jobId, result) => results.push(result),
  };

  const processor = {
    async process(input) {
      const response = await s3.send(new GetObjectCommand({ Bucket: input.bucket, Key: input.key }));
      const payload = await new Promise((resolve, reject) => {
        const chunks = [];
        response.Body.on('data', (chunk) => chunks.push(chunk));
        response.Body.on('end', () => resolve(Buffer.concat(chunks)));
        response.Body.on('error', reject);
      });
      return {
        jobId: input.jobId,
        bytes: payload.length,
        sha256: createHash('sha256').update(payload).digest('hex'),
        contentKind: 'text',
        text: { words: payload.toString().split(/\s+/).length },
        processedAt: new Date().toISOString(),
        processingMs: 1,
      };
    },
  };

  const worker = createWorker({ config, logger, sqs, processor, store });

  return {
    worker,
    deleted,
    results,
    failures,
    retries,
    processing,
    message: {
      MessageId: 'message-1',
      ReceiptHandle: 'receipt-1',
      Body: JSON.stringify(job),
      Attributes: { ApproximateReceiveCount: receiveCount },
    },
  };
}

test('caches the result and deletes the message on success', async () => {
  const harness = createHarness();
  await harness.worker.handleMessage(harness.message);

  assert.equal(harness.processing.length, 1);
  assert.equal(harness.results.length, 1);
  assert.equal(harness.results[0].jobId, job.jobId);
  assert.equal(harness.results[0].bytes, 11);
  assert.equal(harness.deleted.length, 1);
  assert.equal(harness.deleted[0].ReceiptHandle, 'receipt-1');
  assert.equal(harness.retries.length, 0);
  assert.equal(harness.failures.length, 0);
});

test('leaves a transiently failing message on the queue for redelivery', async () => {
  const harness = createHarness();
  harness.worker = createWorker({
    config,
    logger,
    sqs: { async send() { return {}; } },
    processor: {
      async process() {
        throw new Error('temporary S3 outage');
      },
    },
    store: {
      markProcessing: async () => {},
      markRetrying: async (jobId, meta) => harness.retries.push({ jobId, ...meta }),
      markFailed: async (jobId, meta) => harness.failures.push({ jobId, ...meta }),
      saveResult: async () => {},
    },
  });

  await harness.worker.handleMessage(harness.message);

  assert.equal(harness.retries.length, 1);
  assert.equal(harness.failures.length, 0);
  assert.equal(harness.deleted.length, 0, 'message must stay on the queue');
});

test('marks permanent failures and removes the message', async () => {
  const store = {
    markProcessing: async () => {},
    markRetrying: async () => {},
    markFailed: async (jobId, meta) => {
      store.failure = { jobId, ...meta };
    },
    saveResult: async () => {},
  };
  const deleted = [];
  const missing = Object.assign(new Error('The specified key does not exist.'), { name: 'NoSuchKey' });

  const worker = createWorker({
    config,
    logger,
    sqs: {
      async send(command) {
        if (command instanceof DeleteMessageCommand) deleted.push(command.input);
        return {};
      },
    },
    processor: {
      async process() {
        throw missing;
      },
    },
    store,
  });

  await worker.handleMessage({
    MessageId: 'message-2',
    ReceiptHandle: 'receipt-2',
    Body: JSON.stringify(job),
    Attributes: { ApproximateReceiveCount: '1' },
  });

  assert.equal(deleted.length, 1);
  assert.equal(store.failure.code, 'NoSuchKey');
});

test('marks the job failed once the retry budget is exhausted and keeps the message for the DLQ', async () => {
  const failures = [];
  const deleted = [];

  const worker = createWorker({
    config,
    logger,
    sqs: {
      async send(command) {
        if (command instanceof DeleteMessageCommand) deleted.push(command.input);
        return {};
      },
    },
    processor: {
      async process() {
        throw new Error('still failing');
      },
    },
    store: {
      markProcessing: async () => {},
      markRetrying: async () => {},
      markFailed: async (jobId, meta) => failures.push({ jobId, ...meta }),
      saveResult: async () => {},
    },
  });

  await worker.handleMessage({
    MessageId: 'message-3',
    ReceiptHandle: 'receipt-3',
    Body: JSON.stringify(job),
    Attributes: { ApproximateReceiveCount: '3' },
  });

  assert.equal(failures.length, 1);
  assert.equal(failures[0].attempts, 3);
  assert.equal(deleted.length, 0, 'SQS redrive policy moves the message to the DLQ');
});

test('drops malformed messages instead of retrying them forever', async () => {
  const deleted = [];
  const harness = createHarness();
  harness.worker = createWorker({
    config,
    logger,
    sqs: {
      async send(command) {
        if (command instanceof DeleteMessageCommand) deleted.push(command.input);
        return {};
      },
    },
    processor: {
      async process() {
        throw new Error('should not be called');
      },
    },
    store: {
      markProcessing: async () => {},
      markRetrying: async () => {},
      markFailed: async () => {},
      saveResult: async () => {},
    },
  });

  await harness.worker.handleMessage({ MessageId: 'bad', ReceiptHandle: 'rh', Body: '{not json' });
  assert.equal(deleted.length, 1);
});

test('starts and stops the polling loop', async () => {
  const harness = createHarness();
  harness.worker.start();
  await new Promise((resolve) => setTimeout(resolve, 80));
  await harness.worker.stop();
  assert.equal(harness.worker.stats().running, false);
});
