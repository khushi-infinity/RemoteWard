export class HttpError extends Error {
  constructor(status, code, message, details) {
    super(message);
    this.name = 'HttpError';
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

/** Translate multer's error surface into the API's error envelope. */
export function toHttpError(error) {
  if (error instanceof HttpError) return error;
  if (error && error.name === 'MulterError') {
    if (error.code === 'LIMIT_FILE_SIZE') {
      return new HttpError(413, 'FILE_TOO_LARGE', 'Uploaded file exceeds the configured size limit.');
    }
    if (error.code === 'LIMIT_UNEXPECTED_FILE') {
      return new HttpError(400, 'UNEXPECTED_FILE', "Use the multipart field name 'file' and send exactly one file.");
    }
    return new HttpError(400, 'UPLOAD_REJECTED', error.message);
  }
  if (error && error.name === 'InvalidJobMessageError') {
    return new HttpError(400, 'INVALID_JOB_MESSAGE', error.message);
  }
  return error;
}
