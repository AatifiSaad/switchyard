.PHONY: install up down logs smoke test it evals sweep chaos load lint dashboard native-up native-down

install:            ## install the package with dev tools
	pip install -e ".[dev]"

up:                 ## start the full stack (Kafka/Redpanda, Postgres, Redis, observability)
	docker compose up -d --build

down:               ## stop the stack and delete its data
	docker compose down -v

logs:
	docker compose logs -f gateway api worker relay dispatcher

smoke:              ## one-command end-to-end check of the running stack (runs in a container)
	docker compose run --rm smoke

lint:
	ruff check .

test:               ## unit tests (Redis tests need SY_TEST_REDIS_URL or localhost:6379)
	pytest -q tests/unit

it:                 ## integration tests against the running stack
	SY_IT_RECEIVER_INTERNAL=http://receiver:9100 pytest -m integration tests/integration -v

evals:              ## RAG quality gate
	python evals/run_evals.py

sweep:              ## semantic cache threshold sweep
	python evals/cache_sweep.py

chaos:              ## kill workers/relay/dispatcher + provider outage, then check invariants (~5 min)
	# Kafka rebalances after each kill (10 s session timeout), so kills are spaced further apart than
	# with the Redis bus.
	python chaos/run_chaos.py --mode compose --receiver-internal http://receiver:9100 \
		--jobs 20 --items 30 --kill-interval 10 --timeout 900

load:               ## 30s load test against the gateway
	python loadtest/loadgen.py --concurrency 50 --duration 30

dashboard:          ## regenerate the Grafana dashboard JSON
	python scripts/gen_dashboard.py

native-up:          ## run everything as local processes (needs local Postgres+pgvector and Redis)
	scripts/native/up.sh

native-down:
	scripts/native/down.sh
