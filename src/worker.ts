/**
 * Standalone worker process — the consumer side, deliberately separate from the
 * API. In production these are different deployments: API pods enqueue, worker
 * pods process, and you scale them independently. Run as many of these as you
 * like against the same Redis; BullMQ hands each job to exactly one worker.
 *
 *   npm run worker
 *   WORKER_CONCURRENCY=32 npm run worker   # more parallelism per process
 */
import 'reflect-metadata';
import { Queue, Worker } from 'bullmq';
import { processJob } from './jobs/job-data';
import { DLQ_QUEUE, JOBS_QUEUE, bullConnection, makeRedis } from './queue/redis';

const concurrency = Number(process.env.WORKER_CONCURRENCY ?? 16);

// BullMQ gets connection options (it builds its own clients); our own Redis ops
// get a dedicated ioredis instance.
const opsConn = makeRedis();
const dlq = new Queue(DLQ_QUEUE, { connection: bullConnection() });

const worker = new Worker<unknown>(
  JOBS_QUEUE,
  (job) => processJob(job as never, opsConn),
  { connection: bullConnection(), concurrency },
);

/**
 * Dead-letter handling: when a job has exhausted all its attempts, route it to a
 * separate DLQ for inspection/replay instead of losing it. `attemptsMade` equals
 * the configured `attempts` only on the final failure.
 */
worker.on('failed', async (job, err) => {
  if (job && job.attemptsMade >= (job.opts.attempts ?? 1)) {
    await dlq.add('dead-letter', {
      original: job.data,
      reason: err.message,
      attempts: job.attemptsMade,
      failedAt: new Date().toISOString(),
    });
  }
});

worker.on('ready', () => {
  // eslint-disable-next-line no-console
  console.log(`▶ worker ready · concurrency=${concurrency} · pid=${process.pid}`);
});

async function shutdown(): Promise<void> {
  await worker.close();
  await dlq.close();
  await opsConn.quit();
  process.exit(0);
}
process.on('SIGTERM', () => void shutdown());
process.on('SIGINT', () => void shutdown());
