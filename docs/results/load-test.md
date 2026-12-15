# Gateway load test (python loadtest/loadgen.py, 50 clients, 20 s each)

Environment: 2 vCPU shared by the load generator, one gateway process, two fake providers (20 ms latency), Postgres and Redis. Measures gateway overhead, not model latency. Repeat runs varied by about 20%.

## x-switchyard-cache: off
```json
{
  "concurrency": 50,
  "duration_s": 20.2,
  "requests": 3857,
  "throughput_rps": 191.2,
  "success_rate": 1.0,
  "latency_ms": {
    "p50": 188.9,
    "p95": 676.0,
    "p99": 1044.9,
    "mean": 260.2
  },
  "status_codes": {
    "200": 3857
  },
  "cache": {
    "miss": 3857
  }
}
```

## x-switchyard-cache: exact
```json
{
  "concurrency": 50,
  "duration_s": 20.2,
  "requests": 5880,
  "throughput_rps": 291.6,
  "success_rate": 1.0,
  "latency_ms": {
    "p50": 107.9,
    "p95": 537.7,
    "p99": 851.8,
    "mean": 170.6
  },
  "status_codes": {
    "200": 5880
  },
  "cache": {
    "exact": 1786,
    "miss": 4094
  }
}
```

## exact + semantic (default)
```json
{
  "concurrency": 50,
  "duration_s": 20.2,
  "requests": 2957,
  "throughput_rps": 146.1,
  "success_rate": 1.0,
  "latency_ms": {
    "p50": 314.6,
    "p95": 857.9,
    "p99": 1243.7,
    "mean": 340.0
  },
  "status_codes": {
    "200": 2957
  },
  "cache": {
    "exact": 885,
    "miss": 2072
  }
}
```
