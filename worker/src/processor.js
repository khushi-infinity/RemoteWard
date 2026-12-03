import { GetObjectCommand } from '@aws-sdk/client-s3';
import { analyzeStream } from './analyzer.js';

/** Permanent failures should not be retried: the object is never coming back. */
export function isPermanentError(error) {
  if (!error) return false;
  if (['NoSuchKey', 'NotFound', 'AccessDenied', 'InvalidObjectState'].includes(error.name)) return true;
  const status = error.$metadata?.httpStatusCode;
  return status === 403 || status === 404;
}

export function createProcessor({ s3, logger, topWords = 10 }) {
  return {
    async process(job) {
      const startedAt = Date.now();
      const response = await s3.send(new GetObjectCommand({ Bucket: job.bucket, Key: job.key }));

      if (!response.Body) {
        throw new Error(`S3 returned an empty body for s3://${job.bucket}/${job.key}`);
      }

      const analysis = await analyzeStream(response.Body, { topWords });
      const processingMs = Date.now() - startedAt;

      logger.debug('object_analyzed', {
        jobId: job.jobId,
        bytes: analysis.bytes,
        contentKind: analysis.contentKind,
        processingMs,
      });

      return {
        schemaVersion: 1,
        jobId: job.jobId,
        bucket: job.bucket,
        key: job.key,
        originalName: job.originalName ?? null,
        contentType: response.ContentType ?? job.contentType ?? null,
        etag: response.ETag ?? null,
        bytes: analysis.bytes,
        sha256: analysis.sha256,
        contentKind: analysis.contentKind,
        text: analysis.text,
        processedAt: new Date().toISOString(),
        processingMs,
      };
    },
  };
}
