.PHONY: up down reset api worker benchmark demo

## Start Redis and wait until it answers PING
up:
	docker compose up -d
	@echo "waiting for redis…"
	@until docker compose exec -T redis redis-cli ping >/dev/null 2>&1; do sleep 1; done
	@echo "redis ready on localhost:6381"

down:
	docker compose down

reset:
	docker compose down -v

## Producer API (enqueue + stats) on :3000
api:
	npm run start:prod

## A worker process (run several in parallel to scale out)
worker:
	npm run worker

## Throughput vs worker count (spawns its own workers)
benchmark:
	npm run benchmark

## Retries + dead-letter + idempotency checks (spawns its own worker)
demo:
	npm run demo
