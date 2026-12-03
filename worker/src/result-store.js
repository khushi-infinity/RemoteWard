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

/**
 * Writes job status transitions and the processed payload to Redis.
 *
 * Results are cached with a TTL (default 24h) because S3 remains the durable
 * copy of the input; Redis is the "instant read" layer, not the archive.
 */
export function createResultStore({ redis, ttlSeconds }) {
  async function update(jobId, fields) {
    const key = REDIS_KEYS.job(jobId);
    await redis
      .multi()
      .hset(key, toHash({ jobId, ...fields }))
      .expire(key, ttlSeconds)
      .zadd(REDIS_KEYS.recentJobs, Date.now(), jobId)
      .zremrangebyrank(REDIS_KEYS.recentJobs, 0, -(RECENT_LIMIT + 1))
      .exec();
  }

  return {
    update,

    markProcessing(jobId, { attempts } = {}) {
      return update(jobId, {
        status: JOB_STATUS.PROCESSING,
        attempts,
        startedAt: new Date().toISOString(),
      });
    },

    markRetrying(jobId, { attempts, error }) {
      return update(jobId, {
        status: JOB_STATUS.RETRYING,
        attempts,
        errorCode: 'PROCESSING_ERROR',
        error,
      });
    },

    markFailed(jobId, { code, message, attempts }) {
      return update(jobId, {
        status: JOB_STATUS.FAILED,
        attempts,
        errorCode: code ?? 'PROCESSING_ERROR',
        error: message ?? 'Processing failed',
        failedAt: new Date().toISOString(),
      });
    },

    async saveResult(jobId, result) {
      const payload = JSON.stringify(result);
      const key = REDIS_KEYS.job(jobId);
      const replies = await redis
        .multi()
        .set(REDIS_KEYS.result(jobId), payload, 'EX', ttlSeconds)
        // A previous attempt may have recorded an error; clear it on success.
        .hdel(key, 'error', 'errorCode')
        .hset(
          key,
          toHash({
            jobId,
            status: JOB_STATUS.COMPLETED,
            processedAt: result.processedAt,
            processingMs: result.processingMs,
            bytes: result.bytes,
            sha256: result.sha256,
            contentKind: result.contentKind,
            errorCode: null,
            error: null,
          }),
        )
        .expire(key, ttlSeconds)
        .zadd(REDIS_KEYS.recentJobs, Date.now(), jobId)
        .exec();

      const failure = replies?.find(([error]) => error);
      if (failure) throw failure[0];
    },
  };
}
