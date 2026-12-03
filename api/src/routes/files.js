import { randomUUID } from 'node:crypto';
import { Router } from 'express';
import { JOB_STATUS, buildJobMessage } from '@remoteward/shared';
import { HttpError } from '../errors.js';

/**
 * POST /api/v1/files
 *
 * 1. multer-s3 streams the body into S3 (no local buffering)
 * 2. the object pointer is published to SQS
 * 3. the response returns 202 immediately; the worker does the heavy lifting
 */
export function createFilesRouter({ upload, config, queue, jobStore, logger }) {
  const router = Router();

  const assignJobId = (req, _res, next) => {
    req.jobId = randomUUID();
    next();
  };

  const parseUpload = (req, res, next) => {
    upload(req, res, (error) => (error ? next(error) : next()));
  };

  router.post('/', assignJobId, parseUpload, async (req, res) => {
    const file = req.file;
    if (!file) {
      throw new HttpError(400, 'FILE_REQUIRED', "Send the payload as multipart/form-data with the field name 'file'.");
    }

    const contentLength = Number(req.get('content-length'));
    const job = buildJobMessage({
      jobId: req.jobId,
      bucket: file.bucket ?? config.bucket,
      key: file.key,
      originalName: file.originalname ?? null,
      contentType: file.contentType ?? file.mimetype ?? 'application/octet-stream',
      sizeBytes: Number.isFinite(file.size) ? file.size : Number.isFinite(contentLength) ? contentLength : null,
      uploadedAt: new Date().toISOString(),
      requestedBy: req.ip ?? null,
    });

    let messageId;
    try {
      messageId = await queue.publish(job);
    } catch (error) {
      logger.error('enqueue_failed', { requestId: req.id, jobId: job.jobId, key: job.key, error });
      // Best effort: leave an audit trail that the object exists but is unqueued.
      await jobStore
        .markFailed(job.jobId, { code: 'QUEUE_UNAVAILABLE', message: 'Upload stored but could not be queued' })
        .catch(() => {});
      throw new HttpError(
        503,
        'QUEUE_UNAVAILABLE',
        'The file was stored but could not be queued. Retry the upload.',
      );
    }

    // The queue is the source of truth: a failed cache write must not fail the
    // request, because the worker rebuilds the job entry when it starts.
    try {
      await jobStore.recordQueued(job, { messageId });
    } catch (error) {
      logger.warn('job_state_write_failed', { requestId: req.id, jobId: job.jobId, error });
    }

    logger.info('file_accepted', {
      requestId: req.id,
      jobId: job.jobId,
      key: job.key,
      sizeBytes: job.sizeBytes,
      contentType: job.contentType,
    });

    res
      .status(202)
      .location(`/api/v1/jobs/${job.jobId}`)
      .json({
        jobId: job.jobId,
        status: JOB_STATUS.QUEUED,
        bucket: job.bucket,
        key: job.key,
        sizeBytes: job.sizeBytes,
        messageId,
        statusUrl: `/api/v1/jobs/${job.jobId}`,
      });
  });

  return router;
}
