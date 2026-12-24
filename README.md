# 🚌 Boston Bus Reliability & Ghost Bus Detector

Real-time streaming pipeline that detects **ghost buses**, **bus bunching** and **delays** from live MBTA data,
and analyzes whether service reliability differs by neighborhood income.

**[Live dashboard](https://boston-ghost-buses.streamlit.app)** · [Design decisions](docs/decisions.md) · [Data dictionary](docs/data_dictionary.md)

![Dashboard overview](docs/images/overview.png)

---

## Key findings (Dec 22–23, 2026, 15.7 hours of live data)

- **54.2%** of 301,768 observed stop arrivals were on time (−1 to +6 min); median delay 2.3 min.
- **54 silent ghost trips** (0.53% of 10,209 evaluated trips): scheduled, never seen in the live feed,
  never announced as cancelled. Another 23 trips were announced cancellations.
- **Least on-time routes:** 436 (25.6%), 435 (28.0%) and 57 (29.2%).
- **Equity:** routes serving the lowest-income quartile of census tracts were on time **51.3%** of the time
  vs **56.9%** for the highest-income quartile, and bunched more (**7.0%** vs **4.5%**).
  Ghost rates did **not** follow this pattern: the lowest-income quartile had the lowest ghost rate (0.28% vs 0.61–0.75%).
  These are associations, not causation; lower-income areas include Boston's busiest trunk routes,
  which bunch more regardless of income. See [limitations](#limitations).

## Dashboard

| Ghost trips by hour | Bunching hotspots |
|---|---|
| ![Ghost trips](docs/images/ghosts.png) | ![Bunching hotspots](docs/images/bunching.png) |

![Equity analysis](docs/images/equity.png)

## Architecture

```mermaid
flowchart LR
  A[MBTA V3 API<br/>server-sent events] --> B[Python producer<br/>idempotent · zstd · backoff]
  B --> C[(Redpanda<br/>vehicles.raw · predictions.raw<br/>3 partitions · key = vehicle_id)]
  C --> D[Spark Structured Streaming<br/>bronze]
  D --> E[(Apache Iceberg on S3<br/>AWS Glue catalog)]
  E --> F[Spark Structured Streaming<br/>silver: parse · dedupe in watermark · quarantine]
  F --> E
  G[GTFS static schedule] --> H[Spark batch load]
  H --> E
  E --> I[Spark batch gold<br/>arrivals · bunching · ghost trips]
  I --> E
  J[Census ACS income<br/>+ TIGER tracts] --> K[GeoPandas spatial join]
  K --> E
  E --> L[dbt-athena marts<br/>+ 15 data tests]
  L --> M[Parquet extracts]
  M --> N[Streamlit dashboard]
  E -. bronze replay .-> O[Replay tool] -.-> C
  P[Terraform] -. S3 · Glue · Athena · IAM · budget .-> E
```

## What it detects

| Detection | Definition |
|---|---|
| **Arrival & delay** | First `STOPPED_AT` report for a trip at a stop, matched to the GTFS schedule (handles GTFS times past 24:00). |
| **Bunching** | Consecutive arrivals of different trips at the same stop less than 25% of the scheduled headway apart (scheduled ≥ 5 min). |
| **Silent ghost trip** | A scheduled trip never observed in the live feed between its scheduled start and end + 10 min, and not announced as cancelled. Only evaluated for trips fully inside a period when the collector was running. |
| **Announced cancellation** | Trip marked `CANCELLED` in MBTA predictions. |

## Tech stack

| Layer | Tools |
|---|---|
| Ingestion | Python, MBTA V3 streaming API (SSE), `confluent-kafka` |
| Broker | Redpanda (Kafka API) + Redpanda Console, Docker Compose |
| Stream processing | Spark Structured Streaming 4.0 (watermarks, `dropDuplicatesWithinWatermark`, RocksDB state store) |
| Lakehouse | Apache Iceberg 1.11 on S3, AWS Glue Data Catalog, Athena |
| Transformation | dbt-core + dbt-athena (Iceberg marts, data tests) |
| Geospatial | GeoPandas, DuckDB, Census ACS 5-year + TIGER/Line |
| Infrastructure as code | Terraform (S3, Glue, Athena workgroup, least-privilege IAM, budget alert) |
| Dashboard | Streamlit (Community Cloud) |

## Scale & data (measured)

- ~110 vehicle events/s and ~200 prediction events/s at peak; ~55 MB/hour per topic after zstd (≈4× compression)
- 31.5 million raw events in bronze · 301,768 matched arrivals · 39,528 scheduled trip instances
- 6,792 bus stops joined to 1,620 census tracts (100% matched, 98.8% with income data)

## Design highlights

Full reasoning and evidence for each choice: [docs/decisions.md](docs/decisions.md).

- **Watermark chosen from data:** profiled event lag (p99 = 12 s) → 2-minute watermark.
- **Dedup key validated against reality:** `(vehicle_id, updated_at)` looked unique, but 342 collisions were all real
  stop arrivals (status changes without a new GPS timestamp), so dedup uses a full-payload hash instead.
- **Partition key = `vehicle_id`:** remove events carry only the vehicle ID; preserves per-vehicle order; avoids route skew.
- **Coverage-aware ghost detection:** collection gaps never create fake ghosts.
- **Replayable:** bronze events re-published from Iceberg to Redpanda at any speed; verified lossless
  (43,739 vehicle and 283,447 prediction events matched exactly across Iceberg, the replay tool and Redpanda offsets).
- **Cost guardrails:** Athena 1 GiB per-query scan cutoff, S3 lifecycle rules, $5 budget alert that ignores credits.

## How to run

Prerequisites: macOS/Linux, Docker, Python 3.12 via [uv](https://docs.astral.sh/uv/), Java 17, Terraform, AWS CLI,
free MBTA and Census API keys, an AWS account.

```bash
# 1. Configure
cp .env.example .env                     # add API keys; LAKE_BUCKET after step 2
uv sync

# 2. Infrastructure (admin credentials via `aws login --profile transit-admin`)
cd infra && cp terraform.tfvars.example terraform.tfvars   # set alert_email
terraform init && terraform plan -out=tfplan && terraform apply tfplan && cd ..
#    then create the pipeline user's access key into the `transit-pipeline` CLI profile

# 3. Broker
docker compose up -d && ./producer/create_topics.sh

# 4. Stream (separate terminals)
uv run python producer/mbta_producer.py vehicles
uv run python producer/mbta_producer.py predictions
uv run python exploration/fetch_gtfs.py && uv run python batch/load_gtfs.py   # once
uv run python streaming/run_pipeline.py          # bronze + silver

# 5. Detections, equity, marts, dashboard
uv run python batch/gold_detections.py
uv run python batch/equity_tracts.py
cd dbt && uv run --env-file ../.env dbt build --profiles-dir . && cd ..
uv run python dashboard/export_marts.py
uv run streamlit run dashboard/app.py

# Replay saved data (no live feed needed)
uv run python replay/replay_bronze.py --start 2026-12-23T14:30:00+00:00 --minutes 10 --speed 20
```

## Data quality

- Producer reconciliation: received = delivered, 0 undelivered on shutdown; graceful flush on SIGINT/SIGTERM
- Malformed or incomplete events quarantined with a reason (`silver_quarantine`), not dropped silently
- dbt tests: grain uniqueness, not-null keys, rate bounds, accepted status values, delay sanity (26 models + tests passing)
- Join-key coverage checked before building: 100% of live trip IDs found in GTFS

## What breaks at scale, and how I'd fix it

| At larger scale… | Fix |
|---|---|
| Single local Spark driver and laptop broker | Run Spark on EMR / Kubernetes and a managed Kafka (MSK, Redpanda Cloud) with replication factor 3 |
| Many small Iceberg files from 1-minute micro-batches | Scheduled compaction (`rewrite_data_files`) and snapshot expiry |
| Gold recomputed fully each run | Incremental gold by service date (Iceberg `MERGE`), or stateful streaming with `transformWithState` |
| JSON payloads without a contract | Avro/Protobuf + Schema Registry with compatibility checks |
| Manual runs | Orchestrate with Airflow/Dagster; CI running dbt tests on every change |
| Local Terraform state | Remote S3 backend with locking |

## Limitations

- **Short window:** 15.7 hours over Dec 22–23, 2026, during a holiday week. Per-route ghost counts are small.
- **Tracker failures look like ghosts:** a bus that ran with a broken GPS unit is indistinguishable from a ghost.
- **Arrival coverage:** buses don't always report `STOPPED_AT` at every stop.
- **Equity analysis:** association, not causation; tract income describes residents near stops, not riders;
  ACS estimates have margins of error; route frequency and corridor congestion confound the comparison.
- **Shuttles excluded:** replacement shuttles have no published scheduled trips.

## Cost

Built on the AWS Free plan. Idle infrastructure costs ~$0; storage and Athena scans for this dataset cost cents.
The dashboard uses exported extracts, so it makes no AWS calls.

## Repository structure

```
producer/    SSE → Redpanda producer, topic setup, raw collector
streaming/   Spark session config, bronze + silver streaming, pipeline runner
batch/       GTFS load, gold detections, equity (census) join
replay/      Bronze → Redpanda replay tool
dbt/         dbt-athena project (staging views, marts, tests)
dashboard/   Streamlit app, mart export script, Parquet extracts
infra/       Terraform
exploration/ Phase 1 data profiling scripts
docs/        Data dictionary, design decisions, screenshots
```

## Teardown

```bash
aws iam list-access-keys --user-name transit-reliability-pipeline --profile transit-admin
aws iam delete-access-key --user-name transit-reliability-pipeline --access-key-id <ID> --profile transit-admin
cd infra && terraform destroy
```