import { Controller, Get, Inject } from '@nestjs/common';
import { Redis } from 'ioredis';
import { REDIS_TOKEN } from './queue/queue.module';

@Controller('health')
export class HealthController {
  constructor(@Inject(REDIS_TOKEN) private readonly redis: Redis) {}

  @Get()
  async check(): Promise<{ status: string; redis: boolean }> {
    const pong = await this.redis.ping();
    return { status: 'ok', redis: pong === 'PONG' };
  }
}
