# Credit Risk Data Warehouse & Feature Pipeline


A batch pipeline that turns five Home Credit source groups into **one versioned feature row per loan application**. Python ingests the same cohort across the source files, PostgreSQL stores the snapshots, and dbt builds and tests the feature mart. Airflow runs historical replays with a frozen scoring model.

[Hướng dẫn demo bằng tiếng Việt](docs/demo_walkthrough.md) · [Architecture](docs/architecture.md) · [Feature dictionary](config/features.yml) · [Measured results](docs/RESULTS.md)

![Dashboard showing cohort size, weekly defaults and default rates by holdout score decile](docs/assets/dashboard.png)

## What the pipeline checks

- **Join grain:** A person, a previous application and a credit record can all repeat for one case. dbt aggregates each history separately before joining it to the application. The Gold key is `(dataset, case_id, feature_version)`.
- **Time boundaries:** Silver checks event and snapshot dates against the decision date. It also checks source availability when present. Each rejected observation has a reason. Labels stay outside the scoring inputs.
- **Repeatable runs:** Source hashes and a batch manifest identify the input. PostgreSQL loads each batch in one transaction. Changed cases are rebuilt from their complete snapshots, so a removed child row can change an aggregate. Scanning and hashing CSV files still costs I/O.
- **Traceable scores:** Predictions record the model version and feature lineage. The [SQL walkthrough](docs/demo_queries.sql) selects an application dynamically and reconciles its history with the mart.

```mermaid
flowchart LR
    A[Home Credit CSVs] --> B[Python ingestion]
    B --> C[Bronze snapshots]
    C -->|COPY| D[PostgreSQL]
    D --> E[dbt Silver]
    E -->|Aggregate by case| F[Gold features]
    F --> G[Batch scoring]
    E -->|Labels| H[Temporal training]
    F --> H
    H -->|Saved model| G
    G --> I[Reports and dashboard]
```

### A data quality issue found in the bureau records

A source row can describe both an active and a closed contract. Pairing one candidate start date with the repayment date produced **30,213 reversed dates in 35,644 pairs**. The alternative pairing produced **113 in 132,535 pairs**. The mapping introduced in v2 uses the second pairing and excludes the remaining reversed records from features. The two denominators differ because the fields have different coverage.

This mapping is inferred from field co-occurrence and chronology. See the [mapping analysis](docs/architecture.md) and queries 10a–10c in the [reconciliation SQL](docs/demo_queries.sql).

### How to change the configuration

[Source mappings](config/sources.yml) translate CSV headers into stable warehouse columns. [Project settings](config/project.yml) control the primary applicant, lookback window, temporal split, risk bands and dashboard limits. The [runbook](docs/runbook.md) covers Airflow retries, concurrency and upgrading existing installations.

Feature version `v3` flags an application when its own availability timestamp or a timestamp on any contributing record is missing. A known late base record fails the dbt build. A missing child record alone does not set the flag.

## Results on the development cohort

A deterministic sample of **30,000 labeled applications** produced **30 numeric features**. All **17 dbt data tests** passed in the recorded build. A logistic regression baseline used preprocessing fitted on the training period only.

| Split | Week numbers | Applications | Defaults | ROC AUC | KS |
|---|---:|---:|---:|---:|---:|
| Train | 0–52 | 21,396 | 691 | 0.7621 | 0.3909 |
| Validation | 55–70 | 3,474 | 155 | 0.6992 | 0.3134 |
| Holdout | 73–91 | 3,996 | 83 | 0.7816 | 0.4683 |

Two-week gaps exclude 1,134 applications from fitting and evaluation. The [execution record](docs/verification.json) includes feature and model checksum checks and both DAG runs. [Aggregate evidence](docs/evidence.json) includes the source counts and time-filter diagnostics.

**Limits.** The public data lacks actual availability timestamps and label maturity dates. Chronological filtering cannot establish full point-in-time correctness. These are research results on a sample. The scores are uncalibrated and unsuitable for lending decisions.

## Run the tests without Kaggle

With Docker and Compose v2 installed, run from the repository root.

```sh
git clone https://github.com/nhungnt795/credit-risk-data-warehouse.git
cd credit-risk-data-warehouse
docker compose -f compose.test.yaml up --build --abort-on-container-exit --exit-code-from test
docker compose -f compose.test.yaml down
```

The test stack creates a disposable PostgreSQL instance and generates 240 synthetic applications across 24 weeks. It exercises ingestion, dbt, export, training, scoring, retries and corrections. No local credentials, source files or running warehouse are required. The metrics above come from a separate run on the Home Credit CSVs.

## Reproduce the dashboard with real data

1. Install Docker Compose v2 and Python 3.11. The local Python step uses only the standard library.
2. Download the [Home Credit dataset](https://www.kaggle.com/competitions/home-credit-credit-risk-model-stability/data) and follow the [CSV layout](data/README.md). Only the training split is required for the dashboard. For an existing installation, follow the [v3 upgrade instructions](docs/runbook.md) before running the commands.
3. From the repository root, run the following commands.

```sh
python scripts/init_env.py
docker compose build pipeline
docker compose up -d postgres
docker compose run --rm pipeline run --batch-id development-train --dataset train --model-version baseline-v3 --docs
docker compose up -d dashboard
```

Open the [dashboard](http://localhost:8501). The initializer creates random credentials once and leaves an existing `.env` untouched. Defaults in [the environment template](.env.example) select the measured cohort size and seed. Use a new batch ID if the source or sample changes.

### Optional Airflow orchestration

```sh
docker compose --profile airflow build airflow-init
docker compose --profile airflow up -d airflow-webserver airflow-scheduler
```

Sign in to [Airflow](http://localhost:8080) using `AIRFLOW_ADMIN_USER` and `AIRFLOW_ADMIN_PASSWORD` from the local `.env`. Both DAGs start paused.

| DAG | Input | Tasks |
|---|---|---|
| `credit_train_baseline` | Previously loaded labeled cohort | Build and test → export → train → score → report |
| `credit_batch_replay` | Historical date and trained model | Ingest → load → build and test → export → score → report |

See the [runbook](docs/runbook.md) for backfills, replay dates and recovery. Stop services with `docker compose --profile airflow down` to retain the warehouse volume.

## Repository guide

| Path | Responsibility |
|---|---|
| [config/](config/) | Source mappings, feature definitions, model parameters and quality limits |
| [src/credit_warehouse/](src/credit_warehouse/) | CLI, ingestion, loading, exports, model and reporting |
| [dbt/](dbt/) | Staging views, application-level aggregates, marts and SQL tests |
| [airflow/dags/](airflow/dags/) | Training and replay orchestration |
| [infra/postgres/](infra/postgres/) | PostgreSQL initialization |
| [dashboard/](dashboard/) | Offline dashboard template |
| [scripts/](scripts/) | Environment setup, workspace preparation and verification |
| [tests/](tests/) | Contract tests and the synthetic end-to-end scenario |
| [docs/](docs/) | Design, demo queries, operations and aggregate evidence |

Raw files, per-application exports, fitted models, logs and local credentials are excluded from Git.
