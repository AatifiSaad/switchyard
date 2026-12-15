"""Command line entry point: `switchyard <command>` or `python -m switchyard <command>`."""

from __future__ import annotations

import argparse
import asyncio

import uvicorn

from .config import get_settings
from .log import get_logger, setup_logging

log = get_logger(__name__)


def _serve(app, host: str, port: int) -> None:
    uvicorn.run(app, host=host, port=port, log_config=None, access_log=False, timeout_graceful_shutdown=20)


async def _init(seed: bool) -> None:
    from .bus import ensure_bus_ready
    from .db import migrate, seed_demo_tenants

    settings = get_settings()
    applied = await migrate(settings.database_url, settings.embed_dim)
    log.info("database migrated", extra={"fields": {"applied": applied}})
    if seed:
        await seed_demo_tenants(settings.database_url)
        log.info("demo tenants seeded")
    for attempt in range(30):
        try:
            await ensure_bus_ready(settings)
            break
        except Exception as exc:  # the broker may still be starting
            log.warning("event bus not ready yet", extra={"fields": {"attempt": attempt, "error": str(exc)}})
            await asyncio.sleep(2)
    else:
        raise SystemExit("event bus never became ready")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="switchyard")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("init", help="migrate the database, seed demo tenants, create Kafka topics")
    p.add_argument("--no-seed", action="store_true")
    sub.add_parser("migrate", help="apply database migrations")
    p = sub.add_parser("create-tenant", help="create a tenant with a fresh API key")
    p.add_argument("--id", required=True)
    p.add_argument("--name", required=True)
    p.add_argument("--tokens-per-minute", type=int, default=60_000)
    p.add_argument("--budget-usd", type=float, default=50.0)

    for name, default_port in (("gateway", 8000), ("api", 8080)):
        p = sub.add_parser(name, help=f"run the {name} HTTP service")
        p.add_argument("--host", default="0.0.0.0")
        p.add_argument("--port", type=int, default=default_port)
    sub.add_parser("relay", help="run the outbox relay")
    sub.add_parser("worker", help="run a job worker")
    sub.add_parser("dispatcher", help="run the webhook dispatcher")

    p = sub.add_parser("fake-provider", help="run the fault-injecting fake LLM provider")
    p.add_argument("--name", default="fake")
    p.add_argument("--host", default="0.0.0.0")
    p.add_argument("--port", type=int, default=9001)
    p = sub.add_parser("receiver", help="run the flaky webhook receiver")
    p.add_argument("--host", default="0.0.0.0")
    p.add_argument("--port", type=int, default=9100)

    args = parser.parse_args(argv)
    settings = get_settings()
    setup_logging(settings.log_level)

    if args.cmd == "init":
        asyncio.run(_init(seed=not args.no_seed))
    elif args.cmd == "migrate":
        from .db import migrate

        print(asyncio.run(migrate(settings.database_url, settings.embed_dim)))
    elif args.cmd == "create-tenant":
        from .db import create_tenant

        key = asyncio.run(create_tenant(settings.database_url, args.id, args.name, args.tokens_per_minute,
                                        args.budget_usd))
        print(f"tenant {args.id} created. API key (shown once): {key}")
    elif args.cmd == "gateway":
        from .gateway import create_app

        _serve(create_app(settings), args.host, args.port)
    elif args.cmd == "api":
        from .api import create_app

        _serve(create_app(settings), args.host, args.port)
    elif args.cmd == "relay":
        from .relay import main as relay_main

        relay_main()
    elif args.cmd == "worker":
        from .worker.main import main as worker_main

        worker_main()
    elif args.cmd == "dispatcher":
        from .dispatcher import main as dispatcher_main

        dispatcher_main()
    elif args.cmd == "fake-provider":
        from .testing.fake_provider import create_app

        _serve(create_app(args.name, settings.embed_dim), args.host, args.port)
    elif args.cmd == "receiver":
        from .testing.receiver import create_app

        _serve(create_app(), args.host, args.port)


if __name__ == "__main__":
    main()
