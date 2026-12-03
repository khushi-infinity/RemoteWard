import multer from 'multer';
import multerS3 from 'multer-s3';
import { DeleteObjectCommand } from '@aws-sdk/client-s3';

/**
 * Uploads are streamed straight from the request into S3 by multer-s3: the API
 * never buffers the payload and never touches disk, so a large upload costs
 * memory only for the multipart parsed headers.
 */

export function sanitizeFileName(name) {
  const base = String(name ?? 'file').split(/[\\/]/).pop() || 'file';
  const safe = base
    .normalize('NFKD')
    .replace(/[^\w.\-]+/g, '_')
    .replace(/_+/g, '_')
    .replace(/^[._]+/, '')
    .slice(-120);
  return safe || 'file';
}

/**
 * Date-partitioned keys keep listings cheap and make lifecycle rules trivial:
 * uploads/2026/12/03/<jobId>/report.csv
 */
export function buildObjectKey({ prefix, jobId, originalName, now = new Date() }) {
  const yyyy = now.getUTCFullYear();
  const mm = String(now.getUTCMonth() + 1).padStart(2, '0');
  const dd = String(now.getUTCDate()).padStart(2, '0');
  return `${prefix}/${yyyy}/${mm}/${dd}/${jobId}/${sanitizeFileName(originalName)}`;
}

export function createUploader({ s3, config }) {
  const storage = multerS3({
    s3,
    bucket: config.bucket,
    // Keep the client-declared type: magic-byte sniffing labels csv/json/txt as
    // application/octet-stream, which loses useful metadata for data uploads.
    contentType: (req, file, cb) => cb(null, file.mimetype || 'application/octet-stream'),
    key: (req, file, cb) => {
      try {
        cb(null, buildObjectKey({
          prefix: config.uploadPrefix,
          jobId: req.jobId,
          originalName: file.originalname,
        }));
      } catch (error) {
        cb(error);
      }
    },
    metadata: (req, file, cb) => cb(null, { jobid: String(req.jobId) }),
  });

  // multer-s3@3 calls `s3.send(command, callback)`, a callback style the AWS SDK
  // v3 does not support. Its callback never fires, so an aborted upload (size
  // limit, client disconnect) would leave the request hanging forever. Replace
  // the cleanup hook with a promise-based version that always completes.
  storage._removeFile = (req, file, cb) => {
    if (!file || !file.bucket || !file.key) return cb(null);
    s3.send(new DeleteObjectCommand({ Bucket: file.bucket, Key: file.key }))
      .then(() => cb(null))
      .catch((error) => cb(error));
  };

  const upload = multer({
    storage,
    limits: { fileSize: config.maxUploadBytes, files: 1 },
  });

  return upload.single('file');
}
