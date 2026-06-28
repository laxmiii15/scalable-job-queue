import {
  Global,
  Inject,
  Module,
  OnApplicationShutdown,
  Provider,
} from '@nestjs/common';
import { Queue } from 'bullmq';
import { Redis } from 'ioredis';
import { DLQ_QUEUE, JOBS_QUEUE, bullConnection, makeRedis } from './redis';

export const JOBS_QUEUE_TOKEN = Symbol('JOBS_QUEUE');
export const DLQ_QUEUE_TOKEN = Symbol('DLQ_QUEUE');
export const REDIS_TOKEN = Symbol('REDIS');

const jobsQueue: Provider = {
  provide: JOBS_QUEUE_TOKEN,
  useFactory: (): Queue =>
    new Queue(JOBS_QUEUE, {
      connection: bullConnection(),
      defaultJobOptions: {
        // 3 attempts with exponential backoff: 200ms, 400ms, 800ms.
        attempts: 3,
        backoff: { type: 'exponential', delay: 200 },
        removeOnComplete: true,
        // Keep the last N failures around for inspection; the rest go to DLQ.
        removeOnFail: 1000,
      },
    }),
};

const dlqQueue: Provider = {
  provide: DLQ_QUEUE_TOKEN,
  useFactory: (): Queue => new Queue(DLQ_QUEUE, { connection: bullConnection() }),
};

const redis: Provider = {
  provide: REDIS_TOKEN,
  useFactory: (): Redis => makeRedis(),
};

@Global()
@Module({
  providers: [jobsQueue, dlqQueue, redis],
  exports: [jobsQueue, dlqQueue, redis],
})
export class QueueModule implements OnApplicationShutdown {
  constructor(
    @Inject(JOBS_QUEUE_TOKEN) private readonly jobs: Queue,
    @Inject(DLQ_QUEUE_TOKEN) private readonly dlq: Queue,
    @Inject(REDIS_TOKEN) private readonly conn: Redis,
  ) {}

  async onApplicationShutdown(): Promise<void> {
    await this.jobs.close();
    await this.dlq.close();
    await this.conn.quit();
  }
}
