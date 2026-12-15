#!/usr/bin/env python3
"""Generate config/grafana/dashboards/switchyard.json (dashboards as code: edit here, not in the UI)."""

from __future__ import annotations

import json
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "config" / "grafana" / "dashboards" / "switchyard.json"
DS = {"type": "prometheus", "uid": "prometheus"}


def panel(title, exprs, unit="short", kind="timeseries", w=12, h=8, description=""):
    return {
        "type": kind,
        "title": title,
        "description": description,
        "datasource": DS,
        "gridPos": {"w": w, "h": h},
        "fieldConfig": {"defaults": {"unit": unit}, "overrides": []},
        "options": {"legend": {"displayMode": "list", "placement": "bottom"}} if kind == "timeseries" else {},
        "targets": [{"datasource": DS, "expr": e, "legendFormat": legend, "refId": chr(65 + i)}
                    for i, (e, legend) in enumerate(exprs)],
    }


def row(title):
    return {"type": "row", "title": title, "collapsed": False, "gridPos": {"w": 24, "h": 1}, "panels": []}


def q(p, metric, by="le", rng="1m", flt=""):
    return f"histogram_quantile({p}, sum by ({by}) (rate({metric}_bucket{flt}[{rng}])))"


panels = [
    row("Gateway"),
    panel("Availability (non-5xx, 5m)", [(
        '1 - (sum(rate(sy_gateway_requests_total{status=~"5.."}[5m])) or vector(0)) '
        "/ sum(rate(sy_gateway_requests_total[5m]))", "availability")],
        unit="percentunit", kind="stat", w=6, description="SLO target 99.5%"),
    panel("Requests/s by status", [("sum by (status) (rate(sy_gateway_requests_total[1m]))", "{{status}}")],
          unit="reqps", w=9),
    panel("Latency (uncached)", [
        (q(0.5, "sy_gateway_request_seconds", flt='{cache="miss"}'), "p50"),
        (q(0.95, "sy_gateway_request_seconds", flt='{cache="miss"}'), "p95"),
        (q(0.99, "sy_gateway_request_seconds", flt='{cache="miss"}'), "p99"),
        (q(0.95, "sy_gateway_ttft_seconds"), "time to first token p95"),
    ], unit="s", w=9),
    panel("Cache lookups", [("sum by (layer, result) (rate(sy_gateway_cache_lookups_total[1m]))",
                             "{{layer}} {{result}}")], unit="ops", w=8),
    panel("Provider calls by outcome", [("sum by (target, outcome) (rate(sy_gateway_provider_calls_total[1m]))",
                                         "{{target}} {{outcome}}")], unit="ops", w=8),
    panel("Circuit breakers (0 closed, 1 half-open, 2 open)",
          [("max by (target) (sy_gateway_circuit_state)", "{{target}}")], w=8),
    panel("Failovers/min", [("sum by (route) (rate(sy_gateway_failovers_total[1m])) * 60", "{{route}}")], w=6),
    panel("Tokens/min by tenant", [("sum by (tenant) (rate(sy_gateway_tokens_total[1m])) * 60", "{{tenant}}")], w=6),
    panel("Spend USD/hour by tenant", [("sum by (tenant) (rate(sy_gateway_cost_usd_total[5m])) * 3600",
                                        "{{tenant}}")], unit="currencyUSD", w=6),
    panel("Rate-limited requests/min", [("sum by (tenant) (rate(sy_gateway_rate_limited_total[1m])) * 60",
                                         "{{tenant}}")], w=6),
    row("Jobs pipeline"),
    panel("Worker concurrency (AIMD) vs in flight", [
        ('sum(sy_consumer_concurrency_limit{consumer="worker"})', "limit"),
        ('sum(sy_consumer_inflight{consumer="worker"})', "in flight"),
    ], w=8, description="Sawtooth = backing off on 429/503, then probing back up"),
    panel("Items/min by outcome", [("sum by (outcome) (rate(sy_worker_items_total[1m])) * 60", "{{outcome}}")],
          w=8),
    panel("Item latency", [(q(0.5, "sy_worker_item_seconds"), "p50"), (q(0.95, "sy_worker_item_seconds"), "p95")],
          unit="s", w=8),
    panel("Outbox backlog", [("max(sy_outbox_backlog)", "rows"), ("max(sy_outbox_oldest_age_seconds)", "oldest (s)")],
          w=8),
    panel("Redeliveries & overload", [
        ("sum(rate(sy_worker_duplicate_deliveries_total[1m])) * 60", "duplicates skipped/min"),
        ("sum(rate(sy_worker_overload_signals_total[1m])) * 60", "overload signals/min"),
        ("sum by (reason) (rate(sy_worker_retries_total[1m])) * 60", "retries/min {{reason}}"),
    ], w=8),
    panel("Relay leader", [("sy_outbox_relay_leader", "{{instance}}")], w=8),
    row("Webhooks"),
    panel("Delivery attempts/s", [("sum by (outcome) (rate(sy_webhook_attempts_total[1m]))", "{{outcome}}")],
          unit="ops", w=8),
    panel("Due backlog & dead", [("max(sy_webhook_due_backlog)", "due"),
                                 ("sum(increase(sy_webhook_dead_total[15m]))", "dead (15m)")], w=8),
    panel("Delivery latency", [(q(0.95, "sy_webhook_delivery_seconds"), "p95")], unit="s", w=8),
]

# lay panels out left-to-right, top-to-bottom on Grafana's 24-column grid
x = y = row_h = 0
for i, p in enumerate(panels, start=1):
    p["id"] = i
    w, h = p["gridPos"]["w"], p["gridPos"]["h"]
    if p["type"] == "row" or x + w > 24:
        x, y = 0, y + row_h
        row_h = 0
    p["gridPos"].update({"x": x, "y": y})
    x += w
    row_h = max(row_h, h)
    if p["type"] == "row":
        x, y, row_h = 0, y + 1, 0

dashboard = {
    "uid": "switchyard",
    "title": "Switchyard",
    "tags": ["switchyard"],
    "timezone": "browser",
    "schemaVersion": 39,
    "refresh": "5s",
    "time": {"from": "now-15m", "to": "now"},
    "panels": panels,
}
OUT.parent.mkdir(parents=True, exist_ok=True)
OUT.write_text(json.dumps(dashboard, indent=2) + "\n")
print(f"wrote {OUT} ({len(panels)} panels)")
