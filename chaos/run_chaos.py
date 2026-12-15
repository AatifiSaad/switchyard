#!/usr/bin/env python3
"""Chaos test: prove that no job item or webhook is lost while things keep breaking.

While hundreds of job items are processed, this script:
  * SIGKILLs a random worker every few seconds (no graceful shutdown) and restarts it,
  * SIGKILLs the outbox relay and the webhook dispatcher once each,
  * makes the providers fail (500s, 429s), and takes the primary down completely for a while,
  * makes the webhook receiver fail 30% of the time.

Then it checks invariants directly in Postgres:
  1. every job reached a final state and its counters add up to its item count;
  2. counters match the actual item rows (nothing processed twice, nothing counted twice);
  3. no item is stuck in pending/running;
  4. every failed item has a dead letter (failures are parked, never dropped);
  5. every job's job.completed webhook reached the receiver (at least once).

    python chaos/run_chaos.py --mode native     # processes started by scripts/native/up.sh
    python chaos/run_chaos.py --mode compose    # docker compose stack
"""

from __future__ import annotations

import argparse
import asyncio
import os
import random
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

import asyncpg
import httpx

ROOT = Path(__file__).resolve().parents[1]
KEY = {"authorization": "Bearer sk-chaos-demo"}


class NativeProcesses:
    """Kill/restart services started by scripts/native/up.sh (pids in .run/pids)."""

    def __init__(self) -> None:
        self.pids = ROOT / ".run" / "pids"
        self.logs = ROOT / ".run" / "logs"
        self.env = {**os.environ, "SY_BUS": os.environ.get("SY_BUS", "redis"),
                    "SY_WEBHOOK_BLOCK_PRIVATE_TARGETS": "false",
                    "SY_WEBHOOK_BACKOFF_BASE_S": os.environ.get("SY_WEBHOOK_BACKOFF_BASE_S", "0.5"),
                    "SY_WEBHOOK_BACKOFF_MAX_S": os.environ.get("SY_WEBHOOK_BACKOFF_MAX_S", "5")}
        self.ports = {"relay": 9101, "dispatcher": 9103}

    def names(self, prefix: str) -> list[str]:
        return sorted(p.stem for p in self.pids.glob(f"{prefix}*.pid"))

    def kill(self, name: str) -> None:
        pid = int((self.pids / f"{name}.pid").read_text())
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass

    def start(self, name: str) -> None:
        cmd = name.split("-")[0]  # worker-2 -> worker
        port = self.ports.get(name) or (9101 + int(name.split("-")[1]) * 10 if "-" in name else 0)
        env = {**self.env, "SY_METRICS_PORT": str(port)}
        with open(self.logs / f"{name}.log", "a") as log:
            proc = subprocess.Popen([sys.executable, "-m", "switchyard", cmd], env=env, stdout=log,
                                    stderr=subprocess.STDOUT, start_new_session=True)
        (self.pids / f"{name}.pid").write_text(str(proc.pid))


class ComposeProcesses:
    """Kill/restart containers of the docker compose stack."""

    def _ids(self, service: str) -> list[str]:
        out = subprocess.run(["docker", "compose", "ps", "-q", service], capture_output=True, text=True, cwd=ROOT)
        return [line for line in out.stdout.split() if line]

    def names(self, prefix: str) -> list[str]:
        return self._ids(prefix)

    def kill(self, name: str) -> None:
        container = self._ids(name)[0] if name in ("relay", "dispatcher", "worker") else name
        subprocess.run(["docker", "kill", "-s", "KILL", container], capture_output=True, cwd=ROOT)
        self._last = container

    def start(self, name: str) -> None:
        container = getattr(self, "_last", name)
        subprocess.run(["docker", "start", container], capture_output=True, cwd=ROOT)


async def chaos_loop(procs, stop: asyncio.Event, args, http: httpx.AsyncClient, log: list[str]) -> None:
    started = time.monotonic()
    relay_done = dispatcher_done = outage_done = False
    while not stop.is_set():
        await asyncio.sleep(args.kill_interval)
        elapsed = time.monotonic() - started
        workers = procs.names("worker")
        if workers:
            victim = random.choice(workers)
            procs.kill(victim)
            log.append(f"{elapsed:5.1f}s SIGKILL {victim}")
            await asyncio.sleep(1.0)
            procs.start(victim)
        if not relay_done and elapsed > args.kill_interval * 2:
            procs.kill("relay")
            log.append(f"{elapsed:5.1f}s SIGKILL relay")
            await asyncio.sleep(1.5)
            procs.start("relay")
            relay_done = True
        if not dispatcher_done and elapsed > args.kill_interval * 3:
            procs.kill("dispatcher")
            log.append(f"{elapsed:5.1f}s SIGKILL dispatcher")
            await asyncio.sleep(1.5)
            procs.start("dispatcher")
            dispatcher_done = True
        if not outage_done and elapsed > args.kill_interval * 4:
            await http.post(f"{args.fake_a}/admin/faults", json={"outage": True})
            log.append(f"{elapsed:5.1f}s primary provider OUTAGE (8s)")
            await asyncio.sleep(8)
            await http.post(f"{args.fake_a}/admin/faults", json={"outage": False})
            log.append(f"{time.monotonic() - started:5.1f}s primary provider restored")
            outage_done = True


async def main_async(args: argparse.Namespace) -> int:
    procs = NativeProcesses() if args.mode == "native" else ComposeProcesses() if args.mode == "compose" else None
    hook = f"chaos-{uuid.uuid4().hex[:8]}"
    chaos_log: list[str] = []
    async with httpx.AsyncClient(timeout=30) as http:
        # --- set the stage ----------------------------------------------------------------------
        for url, faults in ((args.fake_a, {"error_rate": 0.15, "rate_limit_rate": 0.10, "latency_ms": 150}),
                            (args.fake_b, {"error_rate": 0.10, "latency_ms": 200})):
            await http.post(f"{url}/admin/reset")
            await http.post(f"{url}/admin/faults", json=faults)
        endpoint = (await http.post(f"{args.api}/v1/webhook-endpoints", headers=KEY,
                                    json={"url": f"{args.receiver_internal}/hooks/{hook}"})).json()
        await http.post(f"{args.receiver}/admin/config", json={"failure_rate": 0.3, "secrets": {hook: endpoint["secret"]}})
        receiver_before = (await http.get(f"{args.receiver}/admin/received", params={"limit": 0})).json()

        # --- submit work ------------------------------------------------------------------------
        t0 = time.monotonic()
        jobs: dict[str, str] = {}
        for j in range(args.jobs):
            key = f"{hook}-job-{j}"
            # unique per run: identical texts would be served from the gateway's exact cache
            items = [{"text": f"Chaos document {hook}-{j}-{i}. It exists to be summarized. Nothing else matters."}
                     for i in range(args.items)]
            resp = await http.post(f"{args.api}/v1/jobs", headers={**KEY, "idempotency-key": key},
                                   json={"type": "summarize", "items": items, "params": {"max_sentences": 1}})
            resp.raise_for_status()
            jobs[key] = resp.json()["id"]
        # resubmitting with the same keys must not create new jobs
        for key in list(jobs)[:3]:
            j = key.rsplit("-", 1)[1]
            items = [{"text": f"Chaos document {hook}-{j}-{i}. It exists to be summarized. Nothing else matters."}
                     for i in range(args.items)]
            again = await http.post(f"{args.api}/v1/jobs", headers={**KEY, "idempotency-key": key},
                                    json={"type": "summarize", "items": items, "params": {"max_sentences": 1}})
            assert again.json()["id"] == jobs[key], "idempotent resubmit created a new job"
        job_ids = set(jobs.values())
        print(f"submitted {len(job_ids)} jobs x {args.items} items = {len(job_ids) * args.items} items")

        # --- break things while it runs -----------------------------------------------------------
        stop = asyncio.Event()
        chaos = asyncio.create_task(chaos_loop(procs, stop, args, http, chaos_log)) if procs else None
        pool = await asyncpg.create_pool(args.database_url, min_size=1, max_size=2)
        deadline = time.monotonic() + args.timeout
        while time.monotonic() < deadline:
            done = await pool.fetchval(
                "SELECT count(*) FROM jobs WHERE id = ANY($1::uuid[]) AND status IN ('succeeded','partial','failed')",
                list(job_ids))
            if done == len(job_ids):
                break
            await asyncio.sleep(1)
            if int(time.monotonic() - t0) % 10 == 0:
                print(f"{time.monotonic() - t0:6.1f}s  jobs finished: {done}/{len(job_ids)}", flush=True)
        stop.set()
        if chaos:
            await chaos
        processing_s = time.monotonic() - t0

        # webhooks may still be retrying against the flaky receiver
        await http.post(f"{args.receiver}/admin/config", json={"failure_rate": 0.0})
        webhook_deadline = time.monotonic() + 60
        while time.monotonic() < webhook_deadline:
            pending = await pool.fetchval(
                "SELECT count(*) FROM webhook_deliveries WHERE endpoint_id = $1 AND status = 'pending'",
                uuid.UUID(endpoint["id"]))
            if pending == 0:
                break
            await asyncio.sleep(1)

        # --- check invariants ---------------------------------------------------------------------
        failures: list[str] = []
        rows = await pool.fetch(
            """
            SELECT j.id, j.status, j.total_items, j.succeeded_items, j.failed_items,
                   count(*) FILTER (WHERE i.status = 'succeeded') AS ok_rows,
                   count(*) FILTER (WHERE i.status = 'failed') AS failed_rows,
                   count(*) FILTER (WHERE i.status IN ('pending', 'running')) AS stuck_rows
            FROM jobs j JOIN job_items i ON i.job_id = j.id
            WHERE j.id = ANY($1::uuid[]) GROUP BY j.id
            """, list(job_ids))
        for r in rows:
            if r["status"] not in ("succeeded", "partial", "failed"):
                failures.append(f"job {r['id']} not finished ({r['status']})")
            if r["succeeded_items"] + r["failed_items"] != r["total_items"]:
                failures.append(f"job {r['id']} counters don't add up")
            if (r["ok_rows"], r["failed_rows"]) != (r["succeeded_items"], r["failed_items"]):
                failures.append(f"job {r['id']} counters {r['succeeded_items']}/{r['failed_items']} "
                                f"!= rows {r['ok_rows']}/{r['failed_rows']} (double counting)")
            if r["stuck_rows"]:
                failures.append(f"job {r['id']} has {r['stuck_rows']} stuck items")
        failed_items = await pool.fetch(
            "SELECT i.id FROM job_items i WHERE i.job_id = ANY($1::uuid[]) AND i.status = 'failed'", list(job_ids))
        letters = {r["ref_id"] for r in await pool.fetch(
            "SELECT ref_id FROM dead_letters WHERE kind = 'job_item' AND tenant_id = 'chaos'")}
        missing_letters = [str(r["id"]) for r in failed_items if str(r["id"]) not in letters]
        if missing_letters:
            failures.append(f"{len(missing_letters)} failed items have no dead letter")

        received = (await http.get(f"{args.receiver}/admin/received", params={"limit": 100000})).json()
        for counter in ("failures_injected", "duplicates"):  # the receiver's counters span runs
            received[counter] -= receiver_before[counter]
        delivered_jobs = {e["event"]["data"]["job_id"] for e in received["events"] if e["hook"] == hook}
        missing_hooks = job_ids - delivered_jobs
        if missing_hooks:
            failures.append(f"{len(missing_hooks)} jobs never got their job.completed webhook")
        deliveries = await pool.fetchrow(
            "SELECT count(*) FILTER (WHERE status = 'succeeded') ok, count(*) FILTER (WHERE status = 'dead') dead,"
            " coalesce(sum(attempts), 0) attempts FROM webhook_deliveries WHERE endpoint_id = $1",
            uuid.UUID(endpoint["id"]))
        stats_a = (await http.get(f"{args.fake_a}/admin/stats")).json()
        stats_b = (await http.get(f"{args.fake_b}/admin/stats")).json()
        await pool.close()
        for url in (args.fake_a, args.fake_b):
            await http.post(f"{url}/admin/reset")
        await http.delete(f"{args.api}/v1/webhook-endpoints/{endpoint['id']}", headers=KEY)

    total_items = len(job_ids) * args.items
    print("\nchaos timeline:")
    for line in chaos_log:
        print("  " + line)
    print("\nresults:")
    print(f"  items processed          {total_items} in {processing_s:.1f}s "
          f"({total_items / processing_s:.1f} items/s)")
    print(f"  items succeeded/failed   {sum(r['succeeded_items'] for r in rows)}/{len(failed_items)} "
          f"(failed items are parked in dead_letters, replayable)")
    print(f"  provider faults injected 500s={stats_a['errors_500'] + stats_b['errors_500']} "
          f"429s={stats_a['rate_limited_429'] + stats_b['rate_limited_429']} outage_503s={stats_a['outage_503']}")
    print(f"  webhooks                 {len(delivered_jobs)}/{len(job_ids)} jobs notified; "
          f"{deliveries['attempts']} attempts for {deliveries['ok']} deliveries; "
          f"receiver dropped {received['failures_injected']} on purpose, "
          f"saw {received['duplicates']} duplicates (de-duplicated)")
    if failures:
        print("\nINVARIANTS VIOLATED:\n  " + "\n  ".join(failures[:20]))
        return 1
    print("\nall invariants hold: nothing lost, nothing double-counted")
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--mode", choices=["native", "compose", "none"], default="native",
                        help="how to kill processes; 'none' only injects provider/receiver faults")
    parser.add_argument("--api", default="http://localhost:8080")
    parser.add_argument("--fake-a", default="http://localhost:9001")
    parser.add_argument("--fake-b", default="http://localhost:9002")
    parser.add_argument("--receiver", default="http://localhost:9100")
    parser.add_argument("--receiver-internal", default=None,
                        help="receiver URL as seen by the dispatcher (compose: http://receiver:9100)")
    parser.add_argument("--database-url", default=os.environ.get(
        "SY_DATABASE_URL", "postgresql://switchyard:switchyard@localhost:5432/switchyard"))
    parser.add_argument("--jobs", type=int, default=30)
    parser.add_argument("--items", type=int, default=40)
    parser.add_argument("--kill-interval", type=float, default=4.0)
    parser.add_argument("--timeout", type=float, default=300)
    args = parser.parse_args()
    args.receiver_internal = args.receiver_internal or args.receiver
    sys.exit(asyncio.run(main_async(args)))


if __name__ == "__main__":
    main()
