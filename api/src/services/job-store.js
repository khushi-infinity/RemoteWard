import { JOB_STATUS, REDIS_KEYS } from '@remoteward/shared';

const RECENT_LIMIT = 200;

function toHash(fields) {
  const out = {};
  for (const [key, value] of Object.entries(fields)) {
    if (value === undefined || value === null || value === '') continue;
    out[key] = String(value);
  }
  return out;
}

function numberOrNull(value) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : null;
}

function safeJson(raw) {
  try {
    return JSON.parse(raw);
  } catch {
    return null;
  }
}

/**
 * Read model for job status/results. Redis is a cache, not the system of
 * record: S3 holds the data and SQS holds the work, so a cold/evicted Redis
 * entry degrades the API to "not found", never to data loss.
 */
export function createJobStore({ redis, ttlSeconds }) {
  async function recordQueued(job, { messageId } = {}) {
    const key = REDIS_KEYS.job(job.jobId);
    const queuedAt = new Date().toISOString();
    await redis
      .multi()
      .hset(
        key,
        toHash({
          jobId: job.jobId,
          status: JOB_STATUS.QUEUED,
          bucket: job.bucket,
          key: job.key,
          originalName: job.originalName,
          contentType: job.contentType,
          sizeBytes: job.sizeBytes,
          uploadedAt: job.uploadedAt,
          queuedAt,
          messageId,
          attempts: 1,
        }),
      )
      .expire(key, ttlSeconds)
      .zadd(REDIS_KEYS.recentJobs, Date.parse(job.uploadedAt) || Date.now(), job.jobId)
      .zremrangebyrank(REDIS_KEYS.recentJobs, 0, -(RECENT_LIMIT + 1))
      .exec();
  }

  async function markFailed(jobId, { code, message } = {}) {
    const key = REDIS_KEYS.job(jobId);
    await redis
      .multi()
      .hset(
        key,
        toHash({
          jobId,
          status: JOB_STATUS.FAILED,
          errorCode: code ?? 'INGEST_ERROR',
          error: message ?? 'Job could not be queued',
          failedAt: new Date().toISOString(),
        }),
      )
      .expire(key, ttlSeconds)
      .zadd(REDIS_KEYS.recentJobs, Date.now(), jobId)
      .exec();
  }

  async function get(jobId) {
    const [state, rawResult] = await Promise.all([
      redis.hgetall(REDIS_KEYS.job(jobId)),
      redis.get(REDIS_KEYS.result(jobId)),
    ]);

    if (!state || Object.keys(state).length === 0) return null;

    return {
      jobId,
      status: state.status ?? JOB_STATUS.QUEUED,
      attempts: numberOrNull(state.attempts),
      file: {
        bucket: state.bucket ?? null,
        key: state.key ?? null,
        originalName: state.originalName ?? null,
        contentType: state.contentType ?? null,
        sizeBytes: numberOrNull(state.sizeBytes),
      },
      timestamps: {
        uploadedAt: state.uploadedAt ?? null,
        queuedAt: state.queuedAt ?? null,
        startedAt: state.startedAt ?? null,
        processedAt: state.processedAt ?? null,
        failedAt: state.failedAt ?? null,
      },
      error: state.error ? { code: state.errorCode ?? 'PROCESSING_ERROR', message: state.error } : null,
      result: rawResult ? safeJson(rawResult) : null,
    };
  }

  async function list(limit = 20) {
    const ids = await redis.zrevrange(REDIS_KEYS.recentJobs, 0, Math.max(0, limit - 1));
    if (ids.length === 0) return [];

    const pipeline = redis.pipeline();
    for (const id of ids) pipeline.hgetall(REDIS_KEYS.job(id));
    const replies = await pipeline.exec();

    const jobs = [];
    for (let index = 0; index < ids.length; index += 1) {
      const [error, state] = replies[index] ?? [];
      if (error || !state || Object.keys(state).length === 0) continue;
      jobs.push({
        jobId: ids[index],
        status: state.status ?? JOB_STATUS.QUEUED,
        originalName: state.originalName ?? null,
        sizeBytes: numberOrNull(state.sizeBytes),
        uploadedAt: state.uploadedAt ?? null,
        processedAt: state.processedAt ?? null,
        failedAt: state.failedAt ?? null,
        error: state.error ? { code: state.errorCode ?? 'PROCESSING_ERROR', message: state.error } : null,
      });
    }
    return jobs;
  }

  return { recordQueued, markFailed, get, list };
}
