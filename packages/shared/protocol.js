/**
 * Contract shared by the ingestion API and the worker.
 *
 * Keeping the queue message + Redis key layout in one place means the producer
 * and the consumer can be deployed independently without drifting apart.
 */

export const MESSAGE_SCHEMA_VERSION = 1;

export const JOB_STATUS = Object.freeze({
  QUEUED: 'queued',
  PROCESSING: 'processing',
  RETRYING: 'retrying',
  COMPLETED: 'completed',
  FAILED: 'failed',
});

/** Redis key layout. Everything is namespaced and keyed by jobId. */
export const REDIS_KEYS = Object.freeze({
  job: (jobId) => `job:${jobId}`,
  result: (jobId) => `result:${jobId}`,
  recentJobs: 'jobs:recent',
});

export class InvalidJobMessageError extends Error {
  constructor(message) {
    super(message);
    this.name = 'InvalidJobMessageError';
    this.code = 'INVALID_JOB_MESSAGE';
  }
}

/**
 * Build the SQS message body for a freshly uploaded object.
 * Kept small: S3/SQS both have size limits and the payload is only a pointer.
 */
export function buildJobMessage({
  jobId,
  bucket,
  key,
  originalName = null,
  contentType = null,
  sizeBytes = null,
  uploadedAt = new Date().toISOString(),
  requestedBy = null,
}) {
  if (!jobId) throw new InvalidJobMessageError('jobId is required');
  if (!bucket) throw new InvalidJobMessageError('bucket is required');
  if (!key) throw new InvalidJobMessageError('key is required');

  return {
    schemaVersion: MESSAGE_SCHEMA_VERSION,
    jobId,
    bucket,
    key,
    originalName,
    contentType,
    sizeBytes,
    uploadedAt,
    requestedBy,
  };
}

/** Parse + validate a raw SQS message body. Throws InvalidJobMessageError. */
export function parseJobMessage(rawBody) {
  let parsed;
  try {
    parsed = typeof rawBody === 'string' ? JSON.parse(rawBody) : rawBody;
  } catch {
    throw new InvalidJobMessageError('message body is not valid JSON');
  }

  if (!parsed || typeof parsed !== 'object') {
    throw new InvalidJobMessageError('message body must be an object');
  }
  if (parsed.schemaVersion !== MESSAGE_SCHEMA_VERSION) {
    throw new InvalidJobMessageError(
      `unsupported schemaVersion ${parsed.schemaVersion} (expected ${MESSAGE_SCHEMA_VERSION})`,
    );
  }
  for (const field of ['jobId', 'bucket', 'key']) {
    if (typeof parsed[field] !== 'string' || parsed[field].length === 0) {
      throw new InvalidJobMessageError(`field "${field}" must be a non-empty string`);
    }
  }

  return parsed;
}
