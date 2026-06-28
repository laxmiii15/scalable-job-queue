/**
 * Throughput vs worker count. For each N in WORKERS, spin up N independent
 * worker processes against the same Redis, drain M jobs, and measure wall-clock
 * time. The point: jobs/sec scales with workers — that's horizontal scaling.
 *
 *   npm run benchmark
 *   JOBS=20000 WORKERS=1,2,4,8 WORKER_CONCURRENCY=32 npm run benchmark
 */
import { ChildProcess, spawn } from 'node:child_process';
import { Queue } from 'bullmq';
import {
  JOBS_QUEUE,
  PROCESSED_SET,
  WORK_COUNTER,
  bullConnection,
  makeRedis,
} from '../src/queue/redis';

const M = Number(process.env.JOBS ?? 5000);
const CONCURRENCY = Number(process.env.WORKER_CONCURRENCY ?? 16);
const WORKER_COUNTS = (process.env.WORKERS ?? '1,2,4')
  .split(',')
  .map((n) => Number(n.trim()));

const sleep = (ms: number): Promise<void> =>
  new Promise((r) => setTimeout(r, ms));

function spawnWorker(): ChildProcess {
  return spawn('npx', ['tsx', 'src/worker.ts'], {
    env: { ...process.env, WORKER_CONCURRENCY: String(CONCURRENCY) },
    stdio: 'ignore',
  });
}

async function waitForWorkers(queue: Queue, n: number): Promise<void> {
  for (let i = 0; i < 100; i++) {
    if ((await queue.getWorkers()).length >= n) return;
    await sleep(200);
  }
  throw new Error(`workers never came up (wanted ${n})`);
}

async function main(): Promise<void> {
  const queue = new Queue(JOBS_QUEUE, { connection: bullConnection() });
  const redis = makeRedis();

  console.log(
    `\nDraining ${M.toLocaleString()} jobs · ${CONCURRENCY} concurrency per worker · ${process.env.WORK_MS ?? 2}ms work each\n`,
  );
  console.log('| Workers | Total parallelism |   Jobs | Time (s) |  Jobs/sec | Speedup |');
  console.log('|--------:|------------------:|-------:|---------:|----------:|--------:|');

  let baseline = 0;
  for (const k of WORKER_COUNTS) {
    await queue.obliterate({ force: true });
    await redis.del(WORK_COUNTER, PROCESSED_SET);

    const workers = Array.from({ length: k }, () => spawnWorker());
    await waitForWorkers(queue, k);

    const items = Array.from({ length: M }, (_, i) => ({
      name: 'process',
      data: { id: `k${k}-${i}` },
      opts: { jobId: `k${k}-${i}` },
    }));

    const started = process.hrtime.bigint();
    await queue.addBulk(items);
    // Wait until the work counter (incremented only on real processing) hits M.
    for (;;) {
      const done = Number((await redis.get(WORK_COUNTER)) ?? 0);
      if (done >= M) break;
      await sleep(25);
    }
    const secs = Number(process.hrtime.bigint() - started) / 1e9;
    const tput = Math.round(M / secs);
    if (!baseline) baseline = tput;

    console.log(
      `| ${String(k).padStart(7)} ` +
        `| ${String(k * CONCURRENCY).padStart(17)} ` +
        `| ${M.toLocaleString().padStart(6)} ` +
        `| ${secs.toFixed(2).padStart(8)} ` +
        `| ${tput.toLocaleString().padStart(9)} ` +
        `| ${(tput / baseline).toFixed(1).padStart(6)}× |`,
    );

    await Promise.all(
      workers.map(
        (w) =>
          new Promise<void>((res) => {
            w.on('exit', () => res());
            w.kill('SIGTERM');
          }),
      ),
    );
    await sleep(300);
  }

  await queue.close();
  await redis.quit();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
