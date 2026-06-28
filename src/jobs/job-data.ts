import { Job } from 'bullmq';
import { Redis } from 'ioredis';
import { PROCESSED_SET, WORK_COUNTER } from '../queue/redis';

export interface JobData {
  /** Business key — also used as BullMQ jobId for enqueue-time dedup. */
  id: string;
  payload?: unknown;
  /**
   * Test hook for failure behavior:
   *   undefined | 0 → succeed on first attempt
   *   n > 0          → throw on the first n attempts, then succeed (retry demo)
   *   -1             → always throw (dead-letter demo)
   */
  failTimes?: number;
}

const WORK_MS = Number(process.env.WORK_MS ?? 2);
const sleep = (ms: number): Promise<void> =>
  new Promise((r) => setTimeout(r, ms));

/**
 * The unit of work. Pure and connection-injected so it can run inside a
 * standalone worker process or be exercised directly from a test.
 *
 * Idempotency: before doing anything expensive we check a Redis set keyed by the
 * business id. A job that has already succeeded is skipped — so an at-least-once
 * queue (which BullMQ is, like every real queue) becomes effectively
 * exactly-once for side effects. The `WORK_COUNTER` only increments on real
 * work, never on a skip, which is how the demo proves dedup.
 */
export async function processJob(
  job: Job<JobData>,
  redis: Redis,
): Promise<{ skipped: boolean }> {
  const { id, failTimes } = job.data;

  if (await redis.sismember(PROCESSED_SET, id)) {
    return { skipped: true };
  }

  await sleep(WORK_MS); // stand-in for real I/O (API call, DB write, email…)

  const attempt = job.attemptsMade + 1; // 1-based attempt currently running
  if (failTimes === -1) {
    throw new Error('permanent failure');
  }
  if (failTimes && attempt <= failTimes) {
    throw new Error(`transient failure on attempt ${attempt}`);
  }

  // Mark done + count the work atomically enough for the demo's purposes.
  await redis.incr(WORK_COUNTER);
  await redis.sadd(PROCESSED_SET, id);
  return { skipped: false };
}
