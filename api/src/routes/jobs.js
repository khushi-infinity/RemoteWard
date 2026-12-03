import { Router } from 'express';
import { HttpError } from '../errors.js';

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const MAX_LIST_LIMIT = 100;

/** GET /api/v1/jobs — most recent jobs (newest first). */
export function createJobsRouter({ jobStore }) {
  const router = Router();

  router.get('/', async (req, res) => {
    const requested = Number.parseInt(String(req.query.limit ?? '20'), 10);
    const limit = Number.isFinite(requested) ? Math.min(Math.max(requested, 1), MAX_LIST_LIMIT) : 20;
    const jobs = await jobStore.list(limit);
    res.set('Cache-Control', 'no-store').json({ jobs, count: jobs.length });
  });

  /** GET /api/v1/jobs/:jobId — status + processed output. */
  router.get('/:jobId', async (req, res) => {
    const { jobId } = req.params;
    if (!UUID_RE.test(jobId)) {
      throw new HttpError(400, 'INVALID_JOB_ID', 'jobId must be a UUID.');
    }

    const job = await jobStore.get(jobId);
    if (!job) {
      throw new HttpError(404, 'JOB_NOT_FOUND', 'No job found for that id. It may not exist yet or may have expired.');
    }

    res.set('Cache-Control', 'no-store').json(job);
  });

  return router;
}
