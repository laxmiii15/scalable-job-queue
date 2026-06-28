/**
 * Proves the three reliability guarantees, end to end, against a real worker:
 *
 *   1. RETRIES — a job that fails twice then succeeds is retried with backoff
 *      and eventually completes.
 *   2. DEAD-LETTER — a job that always fails lands in the DLQ after exhausting
 *      its attempts, instead of vanishing.
 *   3. IDEMPOTENCY — re-delivering an already-processed job does no work twice.
 *
 * Spawns its own worker, so just: npm run demo  (Redis must be up).
 */
import { ChildProcess, spawn } from 'node:child_process';
import { Queue } from 'bullmq';
import {
  DLQ_QUEUE,
  JOBS_QUEUE,
  PROCESSED_SET,
  WORK_COUNTER,
  bullConnection,
  makeRedis,
} from '../src/queue/redis';

const sleep = (ms: number): Promise<void> =>
  new Promise((r) => setTimeout(r, ms));

function line(label: string, pass: boolean, detail: string): void {
  console.log(`  ${pass ? '✅ PASS' : '❌ FAIL'}  ${label} — ${detail}`);
}

async function waitFor(
  check: () => Promise<boolean>,
  timeoutMs = 15_000,
): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return true;
    await sleep(100);
  }
  return false;
}

async function main(): Promise<void> {
  const queue = new Queue(JOBS_QUEUE, {
    connection: bullConnection(),
    defaultJobOptions: {
      attempts: 3,
      backoff: { type: 'exponential', delay: 200 },
      removeOnComplete: true,
      removeOnFail: 1000,
    },
  });
  const dlq = new Queue(DLQ_QUEUE, { connection: bullConnection() });
  const redis = makeRedis();

  await queue.obliterate({ force: true });
  await dlq.obliterate({ force: true });
  await redis.del(PROCESSED_SET, WORK_COUNTER);

  const worker: ChildProcess = spawn('npx', ['tsx', 'src/worker.ts'], {
    env: { ...process.env },
    stdio: 'ignore',
  });
  await waitFor(async () => (await queue.getWorkers()).length >= 1);

  console.log('\nQueue reliability demo\n');

  // 1) Retries — fails on attempts 1 & 2, succeeds on 3.
  console.log('1) Retries with exponential backoff (fail twice, then succeed)');
  await queue.add('process', { id: 'retry-1', failTimes: 2 }, { jobId: 'retry-1' });
  const retried = await waitFor(
    async () => (await redis.sismember(PROCESSED_SET, 'retry-1')) === 1,
  );
  line('retry-1', retried, retried ? 'completed after 3 attempts' : 'never completed');

  // 2) Dead-letter — always fails, must land in DLQ.
  console.log('\n2) Dead-letter queue (job that always fails)');
  await queue.add('process', { id: 'dead-1', failTimes: -1 }, { jobId: 'dead-1' });
  const deadLettered = await waitFor(
    async () => (await dlq.getJobCounts('waiting')).waiting >= 1,
  );
  let reason = '';
  if (deadLettered) {
    const [job] = await dlq.getJobs(['waiting'], 0, 0);
    reason = (job?.data as { reason?: string })?.reason ?? '';
  }
  line(
    'dead-1',
    deadLettered,
    deadLettered ? `routed to DLQ after exhausting attempts (reason: "${reason}")` : 'not in DLQ',
  );

  // 3) Idempotency — re-processing the same id does no extra work.
  console.log('\n3) Idempotent processing (same job delivered twice)');
  await queue.add('process', { id: 'dup-1' }, { jobId: 'dup-1' });
  await waitFor(async () => (await redis.sismember(PROCESSED_SET, 'dup-1')) === 1);
  const work1 = Number((await redis.get(WORK_COUNTER)) ?? 0);
  await queue.add('process', { id: 'dup-1' }, { jobId: 'dup-1' }); // deliver again
  await sleep(1500);
  const work2 = Number((await redis.get(WORK_COUNTER)) ?? 0);
  line(
    'dup-1',
    work2 === work1,
    `work counter ${work1} → ${work2} on redelivery (expected no change)`,
  );

  console.log('');
  await new Promise<void>((res) => {
    worker.on('exit', () => res());
    worker.kill('SIGTERM');
  });
  await queue.close();
  await dlq.close();
  await redis.quit();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
