# Ride Stream — Real-Time Analytics Lakehouse on AWS

An educational AWS data engineering project for ride analytics: ingest synthetic taxi-trip events through Kafka, land them in Amazon S3, validate and transform them with Spark, build dimensional facts and dimensions, and serve business metrics through Athena and dbt.

**Status:** Source-based implementation and architecture study. The supplied walkthrough describes Spark Structured Streaming; the supplied Spark code uses bounded CSV reads and batch aggregations. This repository's adapted path uses streaming ingestion and buffered, snapshot-based batch analytics. A continuously running Spark Structured Streaming job and transactional lakehouse tables are future enhancements. No cloud deployment, throughput benchmark or production SLA is claimed here.

## Contents

- [Architecture](#architecture)
- [Data flow](#data-flow)
- [Technology stack](#technology-stack)
- [Dimensional model](#dimensional-model)
- [Business analytics](#business-analytics)
- [Local quickstart](#local-quickstart)
- [AWS deployment guide](#aws-deployment-guide)
- [Orchestration and CI/CD](#orchestration-and-cicd)
- [Reliability and security](#reliability-and-security)
- [Repository layout](#repository-layout)
- [Source attribution and implementation notes](#source-attribution-and-implementation-notes)

## Business problem

A ride platform receives completed trip records continuously. Analysts need to understand vendor revenue, daily fare trends, payment preferences and profitable pickup/dropoff routes without querying the transactional platform. The pipeline separates event ingestion from analytical computation, stores replayable raw data and builds a business-facing analytical layer.

## Architecture

![Ride Stream reference architecture](assets/architecture.png)

The supplied diagram shows the intended AWS services, three S3 data layers, catalog and deployment components. The executable path in this repository is clarified below; it does not assume the illustrated website or continuous Spark job has been implemented.

```mermaid
flowchart LR
    P[Python synthetic trips] --> K[Amazon MSK]
    K --> F[Amazon Data Firehose]
    F --> R[(S3 Raw JSON Lines)]
    R --> G[Glue Spark batch]
    G --> V[(S3 Refined Parquet)]
    G --> Q[(Quarantine / conflicts)]
    V --> E[EMR Serverless Spark batch]
    E --> B[(S3 Business snapshot)]
    B --> C[Glue Data Catalog]
    C --> A[Athena]
    B --> A
    A --> D[dbt analytical views]
    D --> U[Analysts and BI]
    S[Step Functions] -. submits and waits .-> E
    T[EventBridge ready marker] -. optional trigger .-> S
    H[GitHub] -. source .-> CP[CodePipeline and CodeBuild]
    CP -. validated artifacts .-> E
    CP -. validated artifacts .-> G
```

Solid arrows represent data or query dependencies; dotted arrows represent orchestration and deployment. The catalog holds metadata, not trip data. Athena scans the underlying S3 files.

## Data flow

1. Generate synthetic completed rides as JSON Lines. The public taxi API sample and static dimension extractors are separate reference inputs, not a live ride feed. Normalize their source fields before mixing them into this schema.
2. Publish each record to the `ride-stream` Kafka topic in Amazon MSK using IAM SASL authentication over TLS. A stable trip UUID is used as the message key. Publishing retries can still produce duplicates.
3. Firehose reads the topic and buffers events before writing S3 objects under `Raw/`. The supplied architecture uses five-minute/5 MB buffering hints, not a guaranteed five-minute SLA. The producer appends a newline so records can be parsed as JSON Lines.
4. The Raw-to-Refined Spark job applies an explicit schema, parses timestamps in UTC, validates required fields and numerical ranges, isolates invalid/conflicting records, removes identical duplicates and writes partitioned Parquet under a unique snapshot prefix. Read the whole intended historical input for a full snapshot; do not overwrite the raw input.
5. EMR Serverless reads the refined trip snapshot and produces a star-style aggregate model. Dimensions use deterministic SHA-256 keys from their natural attributes. Facts are aggregated by vendor, route, payment type and trip date.
6. Glue Catalog exposes the completed business snapshot as tables. Athena queries those S3 files; dbt builds reusable analytical views and checks data quality. Catalog only a single published snapshot at a time to avoid counting overlapping full snapshots twice.

### Example event

```json
{
  "trip_id": "illustrative-trip-001",
  "vendor_id": 1,
  "pickup_datetime": "2025-09-14T10:00:00Z",
  "dropoff_datetime": "2025-09-14T10:25:00Z",
  "passenger_count": 2,
  "trip_distance": 8.5,
  "pickup_borough": "Manhattan",
  "pickup_location": "Midtown",
  "dropoff_borough": "Queens",
  "dropoff_location": "Astoria",
  "fare_amount": 25.00,
  "tip_amount": 5.00,
  "tolls_amount": 3.50,
  "total_amount": 33.50,
  "payment_type": "Credit card",
  "event_time": "2025-09-14T10:25:02Z"
}
```

This is fictional data; monetary amounts are illustrative USD. The generated total includes fare, tip and toll only, not a complete NYC fare/tax accounting model.

## Technology stack

| Component | Purpose |
|---|---|
| Python | Synthetic trip generation and public API extraction |
| Amazon MSK Serverless | Durable Kafka event ingestion |
| Amazon Data Firehose | Buffered delivery from Kafka to S3 |
| Amazon S3 | Raw, refined and business data storage |
| AWS Glue | Spark ETL and catalog crawler |
| EMR Serverless / PySpark | Distributed batch transformation and aggregation |
| Glue Data Catalog | External table metadata |
| Amazon Athena | SQL analytics over S3 |
| dbt Athena adapter | SQL models, tests and documentation |
| Step Functions | Submit EMR job and wait for completion |
| EventBridge | Optional event-driven orchestration |
| Airflow | Optional alternative EMR scheduler |
| CloudFormation | Parameterized infrastructure templates |
| CodePipeline / CodeBuild | Source/build validation and artifact delivery |

### Storage design

```text
s3://<lake-bucket>/
  Raw/yyyy/MM/dd/HH/            # immutable ingested events
  Refined/run-001/trips/        # validated Parquet, trip_date partitions
  Refined/run-001/quarantine/   # invalid records
  Refined/run-001/conflicts/    # duplicate IDs with different payloads
  Business/run-001/fact_trips/
  Business/run-001/dim_vendor/
  Business/run-001/dim_location/
  Business/run-001/dim_payment/
  Business/run-001/dim_date/
  control/refined-ready/        # optional completion marker
  scripts/                     # uploaded Spark artifacts
  athena-results/               # query results
  dbt/                          # separate dbt output
```

Raw storage supports replay; refined storage supports typed, clean input; business storage supports analytics. This is a layered S3/Parquet analytical lakehouse-style design. It does not implement an ACID table format such as Iceberg, Delta Lake or Hudi. Use a transactional table format if incremental merges, time travel and atomic concurrent writes become requirements.

## Dimensional model

![Reference data model](assets/data-model.png)

The supplied model shows payment, vendor, location and date connected to an aggregated trip fact. The adapted code materializes the date dimension and uses stable hashed dimension keys; the vendor label extraction is separate and vendor names are not joined by the adapted job.

| Table | Grain / key | Attributes |
|---|---|---|
| dim_vendor | one vendor / vendor_key | vendor_id |
| dim_payment | one payment type / payment_key | payment_type |
| dim_location | one pickup–dropoff route / location_key | pickup and dropoff borough/location |
| dim_date | one date / trip_date | trip_date |
| fact_trips | one vendor × payment × route × trip date | total_trips, total_revenue, total_fare, avg_fare, avg_distance, total_tips |

This is an **aggregate** fact, not a row per ride. The detailed validated trips remain in the refined layer. An individual trip dimension is not needed for this grain. Do not join facts to non-unique dimensions; validate the join cardinality and preserve natural-key uniqueness.

## Business analytics

| Model | Question | Calculation |
|---|---|---|
| revenue | Which vendor generates the most revenue? | SUM(total_revenue) by vendor |
| daily_average_fare | How does average fare change daily? | SUM(total_fare) / SUM(total_trips) |
| revenue_by_payment | Which payment methods generate revenue? | SUM(total_revenue) by payment type |
| top_routes | Which routes generate the most revenue? | Revenue and trip counts by pickup/dropoff route |

A simple `AVG(avg_fare)` across aggregated groups gives equal weight to groups of different sizes. The adapted queries use the weighted calculation. Revenue and trip counts are additive; averages are not. For more detailed metrics, query the refined trip data.

`dbt/models/` contains the SQL models, source YAML and generic tests. `dbt/tests/` includes negative-revenue and duplicate fact-grain tests. The nonnegative rule is a demo assumption for completed paid rides; legitimate refunds/negative adjustments in a real dataset need separate modeling.

## Local quickstart

From the repository root, using Python 3 and a Java version compatible with your chosen PySpark release:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
python -m unittest discover -s tests -v
python src/producer/generate_events.py --count 1000 --output data/rides.jsonl
spark-submit src/etl/raw_to_refined.py --input_path data/rides.jsonl --output_path data/refined/run-001
spark-submit src/etl/spark_job.py --input_path data/refined/run-001/trips --output_path data/business/run-001
```

Use new run prefixes for subsequent runs. `errorifexists` intentionally prevents accidental overwrite; if a run fails after writing part of its output, discard the unpublished run prefix and retry with a new one. Spark execution requires its runtime dependencies and has not been executed as part of packaging. The generator and basic tests can run with the Python standard library.

### Publish to MSK

Create the Kafka topic first. Run from an environment that can reach the private MSK endpoints, with AWS credentials obtained through a role or approved credential provider chain.

```bash
export AWS_REGION=us-east-1
export MSK_BOOTSTRAP_SERVERS='<IAM bootstrap brokers>'
export MSK_TOPIC=ride-stream
python src/producer/publish_msk.py --input data/rides.jsonl
```

The example publisher sends a finite file of synthetic events and waits for broker acknowledgment for each message. It is not a throughput benchmark. For load testing, use controlled batching, rate limits and delivery metrics rather than claiming production scale from a small sample.

## AWS deployment guide

The CloudFormation templates are independent component examples, not a one-click deployed stack. Supply existing network settings and execution roles, validate against your AWS region and service quotas, and review IAM before deployment. The reference folder contains sanitized supplied templates, some intentionally retained as non-executable notes.

1. Create a VPC with suitable private subnets in distinct AZs and security groups for IAM-authenticated MSK access. Deploy `infrastructure/s3.json`, `msk.json` and `emr.json`; choose a supported EMR release. Keep the S3 bucket private and record stack outputs.
2. Create the Kafka topic and scoped client, Firehose, Glue, EMR and Step Functions roles. Allow Firehose private access through the required MSK cluster resource policy. See the [Firehose MSK source documentation](https://docs.aws.amazon.com/firehose/latest/dev/writing-with-msk.html).
3. Deploy `infrastructure/firehose-msk.json` with the cluster ARN, topic, destination bucket ARN and Firehose role. Verify delivery with a small synthetic file and inspect Firehose error output.
4. Upload the adapted Spark files to the bucket `scripts/` prefix. Deploy `infrastructure/glue-job.json`, supplying the raw path, script URI and unique refined output path. The adapted job is a full-snapshot job; bookmarks are disabled intentionally. A future incremental implementation can use Glue DynamicFrames and job bookmarks, but must also handle sink idempotency.
5. Start the Glue job and verify its outputs. Create `infrastructure/step-functions.json` with the EMR application ID, execution roles and Spark script URI. Start it using `orchestration/execution-input.example.json` with your own paths. The `.sync` integration waits for the EMR job to finish.
6. Deploy/configure the crawler with the successfully published business snapshot and run it. Verify or adjust generated table names to `fact_trips`, `dim_vendor`, `dim_payment`, `dim_location`, `dim_date`; Athena and dbt use these names consistently. Use explicit external tables if crawler naming differs. Never point the same fact table at a parent containing multiple full snapshots.
7. Configure an Athena workgroup with encrypted query results and run `sql/athena_queries.sql`. Set up dbt after cataloging the source tables.

### dbt setup

```bash
export RIDESTREAM_BUCKET='<lake-bucket>'
export RIDESTREAM_DATABASE=ridestream
export RIDESTREAM_DBT_DATABASE=ridestream_marts
export AWS_REGION=us-east-1
mkdir -p ~/.dbt
cp dbt/profiles.example.yml ~/.dbt/profiles.yml # do not overwrite an existing profile without merging
cd dbt
dbt debug
dbt run
dbt test
dbt docs generate
dbt docs serve --host 127.0.0.1 --port 8080
```

Grant the dbt role access to the catalog, source S3 prefixes, query-results prefix and its own output schema. Use compatible pinned dependency versions after validating your deployment; no credentials are committed.

## Orchestration and CI/CD

![Supplied Step Functions workflow](assets/step-functions.png)

Step Functions submits the batch job with explicit input/output paths. EventBridge can trigger the workflow from a dedicated completion-marker event, not from files written into the business output. The provided event pattern is illustrative: configure a target role and input transformer (or dispatcher) that maps the completed run ID to the two expected S3 paths. Emit the marker only after the refined job succeeds; deduplicate run IDs using a durable run ledger if using automated triggers. Do not trigger once per Parquet part. The manual path is usable without EventBridge. Airflow is an optional alternative, not a second simultaneous scheduler.

![CI/CD reference flow](assets/cicd-flow.png)

![Supplied CodePipeline example](assets/codepipeline.png)

The supplied screenshot shows a successful source and build stage in the reference material, not a verified deployment of this adapted repository. Configure a GitHub connection in CodePipeline and a CodeBuild project using the included `buildspec.yml`. It runs unit tests, Python syntax compilation and basic JSON template checks, then packages artifacts. Add a separately approved deploy stage to upload versioned scripts to S3 and update stacks. Infrastructure updates must use explicit change sets and environment-specific roles. The included buildspec does not deploy resources by itself.

## Reliability and security

| Risk | Design response |
|---|---|
| Duplicate Kafka events | Stable trip IDs, deduplication of exact rows, quarantine conflicting IDs |
| Late-arriving rides | Rebuild a bounded historical snapshot or implement date-partition correction; keep event and ingestion time distinct |
| Partial writes | Publish only completed snapshots; never read unfinished run prefixes |
| Schema changes | Explicit schema; review compatibility and version fields before introducing new required fields |
| Trigger duplication | Dedicated ready markers, run ledger and one active run per dataset |
| High S3 scan cost | Parquet, date partitions, projection/filtering, compaction when needed |
| Credential exposure | IAM roles, TLS, private networking, no hardcoded access keys or cloud resource IDs |
| Excessive permissions | Scope topic/group/cluster and S3 ARN permissions; avoid blanket full-access managed policies in production |

Monitor producer delivery failures, Kafka backlog, Firehose delivery freshness, Glue and EMR job outcomes, invalid row counts, duplicate IDs, Athena bytes scanned and dbt test results. Costs depend on region, ingest volume, run frequency and query patterns. Delete unused paid MSK, EMR, Firehose and other resources after experiments; the S3 template retains data by design.

### Moving to true Spark Structured Streaming

For continuous computation, implement a separate `readStream` Kafka source with the appropriate IAM authentication and compatible connector, explicit schema and checkpoint storage. Use event-time watermarks where appropriate, bounded deduplication state and idempotent transactional sinks. Measure end-to-end freshness separately from ingestion throughput. The supplied and adapted Spark jobs do not contain a running streaming query, so this remains a roadmap item.

## Repository layout

```text
assets/                  # five supplied architecture and workflow images
src/producer/            # synthetic generator and MSK publisher
src/extract/             # public taxi sample and reference dimension extractors
src/etl/                 # adapted Raw→Refined and Refined→Business Spark jobs
infrastructure/         # parameterized CloudFormation component examples
orchestration/           # Step Functions inputs, EventBridge pattern, Airflow example
dbt/                     # project, profile example, models and tests
sql/                     # Athena queries
tests/                   # local Python unit tests
scripts/                 # basic template validation
reference/               # sanitized supplied code and configuration notes
buildspec.yml            # CI validation and artifact packaging
.env.example             # environment variable names, no credentials
```

## Source attribution and implementation notes

Based on the DataVidhya learning project [Ride Stream — Real-Time Analytics Lakehouse on AWS](https://datavidhya.com/projects/ridestream-real-time-ride-analytics-lakehouse-platform/) and the architecture, scripts, configurations and walkthrough supplied for this repository. The project is an educational adaptation, not an official ride-sharing company system. Credit the original authors and confirm permission before redistributing source files or illustrations publicly. No license is asserted for the supplied training material.

Changes made for the adapted repository:

- Removed hardcoded AWS account IDs, broker endpoints, role suffixes, application IDs and bucket names from included references; executable configuration is parameterized.
- Used one Kafka topic and one normalized JSON event shape; corrected the duplicate fare field in one supplied producer, inconsistent location generation and repeated trip identifiers across generator runs.
- Added a Raw-to-Refined job because the Glue template references a script that was not included. Replaced the original CSV-only batch path with an explicit JSON Lines to Parquet path.
- Used deterministic dimension keys, weighted fare calculations, consistent dbt sources, a date dimension and a separate dbt profile example.
- Replaced the malformed state-machine template with a parameterized definition and avoided triggering EMR from its own output. Kept the Kinesis-source Firehose variant only as a reference because the main architecture uses MSK.
- Four supplied standalone IAM templates were empty; the Windows shortcut was excluded. Role setup and the EventBridge target wiring remain deployment prerequisites. The supplied wildcard policies are references, not production recommendations.
- The supplied CI/CD and orchestration pictures are preserved as reference material; the added buildspec and templates are not evidence of a live cloud deployment.

See [review notes](docs/review.md) for the validation scope and open tasks.

### Further reading

- [AWS Firehose MSK source](https://docs.aws.amazon.com/firehose/latest/dev/writing-with-msk.html)
- [EMR Serverless integration with Step Functions](https://docs.aws.amazon.com/step-functions/latest/dg/connect-emr-serverless.html)
- [AWS Glue job bookmarks](https://docs.aws.amazon.com/glue/latest/dg/programming-etl-connect-bookmarks.html)
- Joe Reis and Matt Housley, *Fundamentals of Data Engineering*, chapters 2, 3, 6–9.
- Martin Kleppmann, *Designing Data-Intensive Applications*, first edition, chapters 10–11.
