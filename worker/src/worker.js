import { DeleteMessageCommand, ReceiveMessageCommand } from '@aws-sdk/client-sqs';
import { parseJobMessage } from '@remoteward/shared';
import { isPermanentError } from './processor.js';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * SQS consumer loop.
 *
 * Delivery semantics are at-least-once:
 *  - a message is deleted only after the result is durably cached
 *  - transient failures leave the message on the queue; SQS redelivers it after
 *    the visibility timeout
 *  - after `maxReceiveCount` attempts the queue's redrive policy moves it to the
 *    dead-letter queue, and the job is marked failed so the API can report it
 *  - permanent failures (object gone / access denied) are marked failed and
 *    deleted, instead of burning retries forever
 *
 * Concurrency is bounded locally (WORKER_CONCURRENCY) so a single pod cannot
 * exhaust memory while KEDA/HPA adds pods for throughput.
 */
export function createWorker({ config, logger, sqs, processor, store }) {
  const inflight = new Set();
  let running = false;
  let loopPromise = null;
  let backoffMs = 250;
  let lastPollAt = null;
  let lastError = null;
  let processedCount = 0;
  let failedCount = 0;

  async function ack(message) {
    await sqs.send(new DeleteMessageCommand({ QueueUrl: config.queueUrl, ReceiptHandle: message.ReceiptHandle }));
  }

  async function receive(maxMessages) {
    const response = await sqs.send(
      new ReceiveMessageCommand({
        QueueUrl: config.queueUrl,
        MaxNumberOfMessages: Math.max(1, Math.min(10, maxMessages)),
        WaitTimeSeconds: config.waitTimeSeconds,
        VisibilityTimeout: config.visibilityTimeoutSeconds,
        AttributeNames: ['ApproximateReceiveCount', 'SentTimestamp'],
      }),
    );
    lastPollAt = Date.now();
    return response.Messages ?? [];
  }

  /** Exposed for tests and for one-off replays. */
  async function handleMessage(message) {
    const receiveCount = Number(message.Attributes?.ApproximateReceiveCount ?? 1);

    let job;
    try {
      job = parseJobMessage(message.Body);
    } catch (error) {
      logger.error('discarding_malformed_message', { messageId: message.MessageId, error });
      await ack(message).catch((ackError) => logger.error('ack_failed', { messageId: message.MessageId, error: ackError }));
      return;
    }

    try {
      await store.markProcessing(job.jobId, { attempts: receiveCount });
      const result = await processor.process(job);
      await store.saveResult(job.jobId, result);
      await ack(message);

      processedCount += 1;
      logger.info('job_processed', {
        jobId: job.jobId,
        key: job.key,
        bytes: result.bytes,
        contentKind: result.contentKind,
        processingMs: result.processingMs,
        receiveCount,
      });
    } catch (error) {
      failedCount += 1;
      const permanent = isPermanentError(error);
      const exhausted = receiveCount >= config.maxReceiveCount;

      logger.error('job_failed', {
        jobId: job.jobId,
        key: job.key,
        receiveCount,
        permanent,
        exhausted,
        error,
      });

      if (permanent) {
        // Nothing to retry; drop the message and surface the failure.
        await store.markFailed(job.jobId, {
          code: error.name ?? 'PROCESSING_ERROR',
          message: error.message,
          attempts: receiveCount,
        }).catch((storeError) => logger.error('failed_to_record_failure', { jobId: job.jobId, error: storeError }));
        await ack(message).catch((ackError) => logger.error('ack_failed', { messageId: message.MessageId, error: ackError }));
        return;
      }

      if (exhausted) {
        // Leave the message on the queue: the redrive policy will park it in the DLQ.
        await store.markFailed(job.jobId, {
          code: error.name ?? 'PROCESSING_ERROR',
          message: `Gave up after ${receiveCount} attempts: ${error.message}`,
          attempts: receiveCount,
        }).catch((storeError) => logger.error('failed_to_record_failure', { jobId: job.jobId, error: storeError }));
        return;
      }

      await store.markRetrying(job.jobId, { attempts: receiveCount, error: error.message })
        .catch((storeError) => logger.error('failed_to_record_retry', { jobId: job.jobId, error: storeError }));
    }
  }

  async function loop() {
    running = true;
    logger.info('worker_started', {
      workerId: config.workerId,
      queueUrl: config.queueUrl,
      concurrency: config.concurrency,
      waitTimeSeconds: config.waitTimeSeconds,
    });

    while (running) {
      try {
        if (inflight.size >= config.concurrency) {
          await Promise.race(inflight);
          continue;
        }

        const capacity = config.concurrency - inflight.size;
        const messages = await receive(Math.min(config.maxMessages, capacity));

        for (const message of messages) {
          const task = handleMessage(message)
            .catch((error) => logger.error('message_handler_crashed', { messageId: message.MessageId, error }))
            .finally(() => inflight.delete(task));
          inflight.add(task);
        }

        backoffMs = 250;
        if (!running) break;
        // Long polling already blocks when the queue is empty; this yield only
        // matters when waitTimeSeconds is 0 (tests, local demo).
        if (messages.length === 0 && config.waitTimeSeconds === 0) await sleep(50);
      } catch (error) {
        lastError = error;
        logger.error('receive_failed', { workerId: config.workerId, retryInMs: backoffMs, error });
        await sleep(backoffMs);
        backoffMs = Math.min(backoffMs * 2, 5000);
      }
    }

    logger.info('worker_loop_stopped', { workerId: config.workerId });
  }

  return {
    handleMessage,

    start() {
      if (running) return loopPromise;
      loopPromise = loop();
      return loopPromise;
    },

    async stop() {
      if (!running) return;
      running = false;
      logger.info('worker_stopping', { inflight: inflight.size });

      let timer;
      const drained = Promise.allSettled([...inflight]).then(() => 'drained');
      const timeout = new Promise((resolve) => {
        timer = setTimeout(() => resolve('timeout'), config.shutdownTimeoutMs);
      });

      const result = await Promise.race([drained, timeout]);
      clearTimeout(timer);
      if (result === 'timeout') logger.warn('shutdown_timeout', { inflight: inflight.size });
    },

    stats() {
      return {
        running,
        inflight: inflight.size,
        processedCount,
        failedCount,
        lastPollAt,
        lastError: lastError ? lastError.message : null,
      };
    },
  };
}
