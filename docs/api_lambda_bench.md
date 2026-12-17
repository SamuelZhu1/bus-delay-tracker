# Accuracy API: Python Lambda vs Go Lambda

`GET /routes/{route_id}/accuracy` was a Python Lambda (`busdelay/lambdas/api.py`) that
imported boto3 just to run one DynamoDB query. It is the only public endpoint, it gets
little traffic, so most requests land on a cold execution environment. It's now a Go
Lambda (`lambdas/accuracy`), and the Python one stays as the reference it is checked against.

## How it was measured

`scripts/bench_api_lambda.py`, on my machine (Intel Xeon 2.3 GHz, Lambda process pinned
to one core), Dec 17 2026:

- Both handlers run under the AWS Lambda Runtime Interface Emulator (`aws-lambda-rie`,
  the emulator SAM runs inside its containers), Python 3.12 with `awslambdaric`, Go 1.26
  built for linux/amd64 with `-tags lambda.norpc`.
- One moto DynamoDB server, `route_stats` seeded with 200 routes x 20 hours (4,000 rows,
  half rebuilt by dbt, half running sums).
- Parity first: both handlers answer all 200 routes plus a missing one, and the run stops
  if any JSON body differs.
- Cold start: 30 fresh emulator + runtime processes per handler, alternating, timing the
  first request until its response (runtime init + first invoke).
- Warm: 50 warm-up requests, then 1,000 requests on random routes, timed at the client.

## Results (two runs, seeds 1 and 2)

| | Python | Go |
|---|---|---|
| JSON mismatches (201 routes) | - | 0 / 0 |
| cold start, first request p50 | 240 / 247 ms | 34 / 34 ms |
| cold start, first request p95 | 367 / 347 ms | 48 / 50 ms |
| init phase p50 (emulator INIT REPORT) | 156 / 158 ms | 8 / 9 ms |
| warm p50 | 25.0 / 25.4 ms | 22.4 / 22.1 ms |
| warm p95 | 31.2 / 33.3 ms | 27.8 / 27.4 ms |
| warm p99 | 80.7 / 81.2 ms | 34.2 / 36.4 ms |
| peak memory of the handler process | 50.8 / 50.7 MB | 14.8 / 14.8 MB |

Raw output: `docs/bench/api_lambda_seed1.json`, `docs/bench/api_lambda_seed2.json`.

## What it means

- The win is the cold start: about 7x faster at p50, because Python spends ~150 ms
  importing boto3 before the first request. On real Lambda at 128 MB the CPU is a slice
  of a core, so both cold starts will be slower than here; the gap should hold.
- Warm p95 only drops ~4-6 ms. Each request is one DynamoDB query, and moto takes about
  20 ms to answer it, so the database dominates. The Python p99 (~80 ms) is the slow
  part that Go cuts.
- Memory: 15 MB vs 51 MB, so the Go function runs at Lambda's 128 MB minimum.
- Not measured: real AWS. This is the local emulator against moto, not DynamoDB.
