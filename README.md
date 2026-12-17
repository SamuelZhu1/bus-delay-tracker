# bus-delay-tracker

My bus app kept telling me the bus was a few minutes away when it had already gone, so I
built a pipeline on TransLink's raw real-time feed to see when buses actually reach each
stop and how far off the predictions run.

## How it works

```
TransLink GTFS-realtime (positions + trip updates, ~30 s refresh)
   -> poller (Python, every 15 s, drops repeated reports)
   -> Kafka  vehicle.positions (key = vehicle_id)   trip.predictions (key = trip_id)
        -> arrival detector (consumer group, per-bus state in Redis) -> Kafka stop.arrivals
        -> prediction recorder (TransLink predictions per trip/stop in Redis)
   -> AWS Lambda writer (self-managed Kafka trigger) -> DynamoDB arrivals, route_stats
   -> AWS Lambda API (API Gateway): next bus at a stop, route accuracy by hour
```

- **Arrival detection.** Buses report about every 30 s, so one is rarely caught at a stop.
  For each new fix the detector checks the straight segment from the previous fix and finds
  the upcoming stops it passed within 30 m of, timing each by where along the segment it
  passed. Stops skipped without a close pass get an interpolated time.
- **Delivery.** At-least-once: the detector commits offsets only after its arrivals are
  acknowledged by Kafka. Every arrival has a deterministic id (`trip:stop_seq:service_date`)
  and the writer stores it with a DynamoDB conditional put, so a re-sent arrival is rejected.
- **Prediction error.** For each arrival the writer looks up what TransLink predicted 5 and
  10 minutes earlier and stores the difference.

## Run it

```
cp .env.example .env          # add a free key from developer.translink.ca
docker compose up -d          # Kafka, Redis, DynamoDB Local
pip install -e ".[dev]"
python -m busdelay.poller --record data/day.jsonl.gz
python -m busdelay.detector_service
python -m busdelay.predictions
python -m busdelay.local_lambda    # or deploy template.yaml with AWS SAM
```

No key? `python -m busdelay.sim data/sim` writes a simulated day in the same format.

## Tests

- `pytest` runs the unit tests (detector cases, feed parsing, message validation, the writer
  and API against moto and fakeredis).
- `scripts/crash_test.py` replays a recording through real Kafka, Redis and DynamoDB,
  kills the detector with `kill -9` N times, and compares DynamoDB with an offline ground
  truth computed from the same recording (missing, extra, duplicates). CI runs a short version.

See `docs/bugs.md` for bugs found while building.

## Analytics layer (raw lake + dbt)

The arrival writer keeps a running average in DynamoDB `route_stats`. It can't be rebuilt
after a logic fix and nothing checks it: the fake mid-trip arrival (bug 1) went straight
into it. So every Kafka record is also kept raw, and the accuracy numbers are rebuilt from it
as tested SQL (ELT: load first, transform in the warehouse).

```
Kafka (vehicle.positions, trip.predictions, stop.arrivals)
   -> lake_loader (consumer group "lake")  busdelay/lake.py
        Parquet per partition every 10 min / 50k rows, named by first offset,
        offsets committed after each upload -> S3 raw/<topic>/dt=/hour=/
   -> dbt (analytics/)
        staging   stg_arrivals, stg_positions, stg_predictions, stg_gtfs_*   (views)
        marts     fct_arrivals            one row per arrival_id (incremental)
                  fct_prediction_error    TransLink's 5 / 10 min prediction error (incremental)
                  mart_route_hour_accuracy, mart_route_accuracy, mart_stop_delay
        40 data tests; the build fails on any of them
   -> export_route_stats: mart -> DynamoDB route_stats (only after a passing build)
   -> GET /routes/{route_id}/accuracy now serves median / p90 error and share within 60 s
```

Two targets run the same models: DuckDB reads the Parquet files directly (CI, local), and
Databricks Free Edition loads them into Delta tables with `COPY INTO` from a Unity Catalog
volume (`.github/workflows/databricks.yml`).

```
pip install -e ".[dev,analytics]"
python -m busdelay.sim data/sim
python scripts/make_lake_fixture.py data/sim --out analytics/fixtures/lake
cd analytics && dbt build --profiles-dir .
```

Tests beyond not-null / unique / relationships, written for this data (`analytics/tests/`):
a re-sent arrival must match the first copy; arrival times follow stop order; no arrival
behind the bus's first fix (bug 1); arrivals fall between the trip's first and last fix;
no TransLink prediction for a stop after we saw the bus there; no route-hour with buses
reporting but zero arrivals. `pytest -m analytics` also checks that the SQL gives the same
prediction error as the arrival writer's Redis lookup for every arrival.

`scripts/inject_defects.py` corrupts copies of the lake with 10 kinds of defects and runs
`dbt build` on each. On the simulated day, 9 of 10 fail the build. The miss is whole trips
stamped 45 s late: every arrival keeps its stop order and stays inside the one minute of
slack the trip-window test allows, which is there because an arrival is interpolated
between fixes about 30 s apart.

## Accuracy API in Go

`GET /routes/{route_id}/accuracy` runs as a Go Lambda (`lambdas/accuracy`, AWS SDK for
Go v2, provided.al2023 on arm64). It reads one route's rows from DynamoDB `route_stats`
and returns the same JSON the Python handler did; `scripts/bench_api_lambda.py` runs both
under the Lambda Runtime Interface Emulator against moto, checks every route's JSON
matches, then times cold starts and warm requests (results in `docs/api_lambda_bench.md`).

```
make -C lambdas/accuracy test        # go vet + unit tests (fake DynamoDB client)
make -C lambdas/accuracy build       # dist/bootstrap for Lambda (arm64)
make -C lambdas/accuracy build GOARCH=amd64 && \
  python scripts/bench_api_lambda.py --rie ./aws-lambda-rie --cold 30 --warm 1000
```

The handler logs one JSON line per request (`route_id`, `status`, `hours`, `ms`).
Terraform (`infra/modules/api/alarms.tf`) turns those lines into CloudWatch metrics with
log metric filters and alarms to an SNS topic on 3+ 5xx responses in 5 minutes, any
Lambda error (crash or timeout), and p95 duration above 250 ms for 15 minutes.

## Running it on AWS (Terraform + EKS)

To score TransLink's predictions the pipeline has to run all day on the real feed, so it
runs on EKS, built entirely from code: `terraform apply` creates the AWS side, and Argo CD
installs everything in the cluster from this repo.

```
GitHub ──push──> Actions: pytest, crash replay, terraform fmt/validate/tflint/checkov,
   │                     helm lint + kubeconform, kind test with Strimzi
   │                     └─ main: build image ──OIDC──> ECR, bump tag in values-live.yaml
   └──────────── Argo CD (in cluster) syncs deploy/argocd/apps and charts/bus-tracker

AWS (infra/, Terraform)
  VPC: 2 AZs, private node subnets, 1 NAT gateway, S3 + DynamoDB gateway endpoints
  EKS: managed node group, t3.medium spot; add-ons vpc-cni (network policy on), EBS CSI,
       Pod Identity agent; access entries for admin / read-only viewer roles
    ns kafka       Strimzi: Kafka 4 (KRaft, 1 node, 20 GiB gp3), topics as KafkaTopic, Kafka Exporter
    ns pipeline    poller -> vehicle.positions / trip.predictions
                   arrival-detector (KEDA 1..6 on consumer lag) -> stop.arrivals
                   prediction-recorder, arrival-writer (Pod Identity -> DynamoDB), Redis (AOF on gp3)
                   load-schedule Job + nightly CronJob (static GTFS -> Redis)
    ns monitoring  kube-prometheus-stack (Prometheus, Alertmanager, Grafana), OpenCost
    ns keda, vpa (recommend only), argocd
  DynamoDB: arrivals, route-stats      Lambda + HTTP API: GET /routes/{route_id}/accuracy
  ECR, GitHub OIDC roles (image push, read-only plan), AWS Budgets alert
  State: S3 bucket + DynamoDB lock table (infra/bootstrap)
```

The arrival writer runs in the cluster instead of as a Lambda on a Kafka trigger: the
trigger would need Kafka exposed through a load balancer, and as a consumer its lag shows
up on the same dashboard. The accuracy API is still a Lambda, since it only reads DynamoDB.

### Bring it up

Costs about $130 to $150 a month while it runs (EKS control plane ~$73, NAT gateway ~$33,
spot nodes). Run `terraform destroy` when done.

```
cd infra/bootstrap && terraform init && terraform apply          # once: state bucket + lock table
cd ../envs/live
cp backend.hcl.example backend.hcl                                 # bucket name from the bootstrap output
cp terraform.tfvars.example terraform.tfvars                       # budget email, state bucket
export TF_VAR_translink_api_key=...                                # never committed
terraform init -backend-config=backend.hcl
terraform apply
$(terraform output -raw kubeconfig_command)
```

Then set the repo variables `AWS_PUSH_ROLE_ARN` and `ECR_REPOSITORY` from `terraform output`
and run the CI workflow on main once; it pushes the image and Argo CD rolls it out.
`scripts/measure_rebuild.sh` times the whole thing.

### Reliability

- **Crash ordering.** The detector keeps a batch's per-bus state in memory, flushes the
  producer, writes the state to Redis in one MULTI/EXEC, then commits offsets, so any crash
  replays the batch instead of skipping arrivals (bug 4 in `docs/bugs.md`).
- **Chaos test.** `scripts/chaos.sh` pauses the poller, replays a simulated weekday as fast
  as Kafka takes it, SIGKILLs a random detector pod 20 times and drains one node while the
  detector catches up, then compares DynamoDB with the offline ground truth.
- **Alerts.** Feed stalled for 2 min, detector lag over 2,000 for 10 min, dead letters over
  1%, pods restarting, volumes over 80% (`charts/bus-tracker/templates/monitoring.yaml`).
- **Right-sizing.** VPA (recommend only) and Prometheus p95 usage per container;
  `scripts/rightsize.sh` prints requests next to what they should be.
