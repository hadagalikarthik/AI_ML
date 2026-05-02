# RecoMart ML Pipeline — Video Walkthrough Script

**Duration:** 7–8 minutes
**Format:** Screen recording with narration
**Submission requirement:** End-to-end demonstration of all 10 pipeline stages

---

## Pipeline Stage Checklist

| Stage | Name | Status |
|-------|------|--------|
| 1 | Problem Formulation | Done — `docs/DM4ML_Step1_Problem_Formulation.pdf` |
| 2 | Data Collection & Ingestion | Done — 4 ingestors, retry, audit logs |
| 3 | Raw Data Storage & Data Lake | Done — Hive partitioning, storage manager |
| 4 | Data Profiling & Validation | Done — expectation suites, HTML reports |
| 5 | Data Preparation & EDA | Done — cleaned Parquet + 9 visualisations |
| 6 | Feature Engineering | Done — user/item/interaction Parquet stores |
| 7 | Feature Store | Done — Feast offline store, point-in-time retrieval |
| 8 | Data Versioning & Lineage | Done — DVC pipeline, params, lineage graph |
| 9 | Model Training & Evaluation | Done — SVD + content-based + hybrid, MLflow |
| 10 | Pipeline Orchestration | Done — E2E Airflow DAG, sensors, quality gate |

---

## Recording Strategy

Run the entire pipeline through the Airflow E2E DAG **once before recording** to pre-build all outputs. During recording, trigger a fresh run and narrate each stage's code while the corresponding Airflow task executes automatically. This makes the automation the centrepiece of the demo.

### Before recording — one-time setup
```bash
export AIRFLOW_HOME=$(pwd)/orchestration
source venv/bin/activate
airflow db migrate          # first time only
# start_airflow.sh prints the admin password on first run:
#   Simple auth manager | Password for user 'admin': <generated-password>
```

### Reset before every demo run
```bash
./reset_pipeline.sh         # wipes all generated files AND clears Airflow run history
```

### Start Airflow and trigger the DAG
```bash
# Terminal 1 — starts Airflow (webserver + scheduler)
./start_airflow.sh

# Terminal 2 — waits for scheduler, then triggers the DAG
./trigger_dag.sh
```

Open `http://localhost:8080` → login `admin` / *(password from terminal)* → **DAGs → recomart_e2e_pipeline → Graph view**.

---

## [0:00 – 0:30] Opening — Problem Statement & Architecture

**Show:** `docs/ARCHITECTURE.md` — scroll the top-level Mermaid flow diagram.

**Say:**
> "This project builds a complete end-to-end data management pipeline for RecoMart, an e-commerce startup that needs a recommendation engine to improve user engagement and cross-sell conversions. The pipeline runs across 10 stages: from raw data ingestion through to a hybrid recommender model, fully orchestrated by Apache Airflow and versioned with DVC. Four data sources feed the system: web clickstream events, purchase transactions, the product catalog, and external API signals. Everything in this pipeline — every task, every dependency, every retry — is defined as code."

---

## Stage 1 — Problem Formulation [0:00 – 0:30]

*Covered in the opening segment above.*

**Key output:** `docs/DM4ML_Step1_Problem_Formulation.pdf`

**Show:** Briefly reference the PDF — problem definition, four data sources, three model types, business KPIs.

---

## [0:30 – 1:15] Airflow Orchestration Launch

**Show:** Terminal running `./reset_pipeline.sh`, then `./start_airflow.sh` in one terminal, then `./trigger_dag.sh` in a second. Open `http://localhost:8080` → Graph view with tasks beginning to turn green.

**Say:**
> "Rather than running each stage manually, I trigger the end-to-end Airflow DAG and walk through what each stage does as Airflow executes it automatically. The DAG fires every Monday at 3 AM on a weekly schedule, but I can trigger it manually from the CLI or UI. You can see the dependency chain: ingestion runs first, a FileSensor confirms raw data exists, then profiling, then the quality gate, and so on."

**Key output:** Airflow Graph view showing DAG structure with all task dependencies visible.

---

## Stage 2 — Data Collection & Ingestion [1:15 – 1:50]

**Airflow task:** `ingest_all`

**Show:**
- Airflow Graph view: `ingest_all` task running (dark green border = in progress)
- `ingestion/` folder structure — 4 ingestors, `utils/retry.py`, `generators/`
- `dataStore/manifests/manifest_*.json` — point out `source`, `row_count`, `file_path` fields

**Say:**
> "The `ingest_all` task runs all four ingestors: clickstream from a simulated Kafka topic, purchases from a transactional database, products from a REST API, and market signals from an external feed. The `@with_retry` decorator on each ingestor handles transient failures with exponential backoff. An `ErrorSimulator` deliberately fails the first N requests per source to prove retry works. Every batch writes a manifest JSON for full auditability."
> "Raw data lands in Hive-style partitioned folders — `dataStore/raw/clickstream/date=2026-04-26/` — enabling predicate pushdown when querying with Spark or DuckDB."

**Key output:** `dataStore/raw/clickstream/date=<today>/` folder with Parquet file; `dataStore/manifests/manifest_clickstream_*.json`

---

## Stage 3 — Raw Data Storage & Data Lake [1:50 – 2:20]

**Airflow task:** `wait_for_raw_data` (FileSensor)

**Show:**
- Airflow Graph view: `wait_for_raw_data` sensor turning green
- `dataStore/raw/` folder tree — all 4 source directories with date-partitioned subfolders
- `storage/scripts/storage_manager.py`

**Say:**
> "The `wait_for_raw_data` FileSensor polls the raw directory every 30 seconds. Airflow marks a task successful as soon as the Python callable returns, but the FileSensor adds an explicit file-existence check so the next stage only starts when output is actually on disk. Stage 3 manages the data lake: each source follows `source/date=YYYY-MM-DD/filename` partitioning. The storage manager handles cleanup of old partitions and mock S3 upload for cloud replication."

**Key output:** `dataStore/raw/` with all 4 source directories populated; `storage/config/storage_config.yaml`

---

## Stage 4 — Data Profiling & Validation [2:20 – 2:55]

**Airflow tasks:** `profile_data` → `quality_gate`

**Show:**
- Airflow Graph view: `profile_data` then `quality_gate` turning green
- Open `dataStore/reports/profiling/validation_*.html` in browser — one of the 4 source reports
- `orchestration/dags/recomart_e2e_pipeline.py` — highlight `BranchPythonOperator` and `quality_gate_check` function

**Say:**
> "Stage 4 runs automated quality checks. Each source has its own expectation suite: null checks on required columns, enum membership for event types, numeric range bounds on prices and ratings, and a timestamp freshness SLA — any API signal older than 6 hours is flagged as stale. The `quality_gate` is a BranchPythonOperator. It reads the profiling pass rate from XCom — Airflow's cross-task message passing — and either continues the pipeline or immediately raises a ValueError. Fail fast: no point running feature engineering if source data is corrupt."

**Key output:** `dataStore/reports/profiling/validation_clickstream.html` open in browser showing pass/fail per expectation

---

## Stage 5 — Data Preparation & EDA [2:55 – 3:25]

**Airflow tasks:** `preprocess` → `eda`

**Show:**
- Airflow Graph view: `preprocess` then `eda` turning green
- Open `dataStore/reports/eda/08_interaction_sparsity.png` — the sparsity chart
- Open `dataStore/reports/eda/05_price_by_category.png` — price distribution by category

**Say:**
> "Preprocessing cleans all four sources into unified Parquet files. Key decisions: clickstream timestamps convert from epoch milliseconds to UTC. Duplicate clicks within a 5-second window per user-session-product pair are collapsed to remove bot-like behaviour. Sentiment scores and discount percentages are clipped to valid ranges. The EDA runs 9 visualisations. The sparsity chart is critical: over 99% of the user-item matrix is empty. This is exactly why pure memory-based collaborative filtering fails — we need SVD latent factor decomposition to generalise across sparse interactions."

**Key output:** `dataStore/processed/cleaned/` with 4 Parquet files; `dataStore/reports/eda/` with 9 PNG plots

---

## Stage 6 — Feature Engineering [3:25 – 4:00]

**Airflow tasks:** `feature_engineering.user_features`, `feature_engineering.item_features`, `feature_engineering.interaction_matrix` (parallel TaskGroup)

**Show:**
- Airflow Graph view: all three feature tasks running in parallel inside the `feature_engineering` TaskGroup
- Python REPL (pre-run):
  ```python
  import pandas as pd
  pd.read_parquet("features/user/user_features.parquet").head()
  pd.read_parquet("features/item/item_features.parquet").head()
  ```

**Say:**
> "Feature engineering runs as a TaskGroup — user features, item features, and the interaction matrix compute simultaneously. This cuts wall-clock time by approximately 3× compared to sequential execution. User features capture behaviour: interaction count, purchase count, recency in days, preferred category, and average dwell time. Item features combine a TF-IDF sparse matrix over descriptions — 5,000 terms with bigrams — with structured signals: price bucket, rating, sentiment score, stock status, and trending rank. The interaction matrix is in CSR sparse format with implicit feedback weights: view=0.5, click=1.0, add-to-cart=3.0, purchase=5.0."

**Key output:** `features/user/user_features.parquet` (5 features), `features/item/item_features.parquet` (11 features + TF-IDF), `features/interaction/interaction_matrix.npz`

---

## Stage 7 — Feature Store [4:00 – 4:30]

**Airflow task:** `feature_store`

**Show:**
- Airflow Graph view: `feature_store` task running
- `feature_store/feast_repo/features.py` — highlight `Entity`, `FeatureView`, `FileSource` definitions

**Say:**
> "Stage 7 materialises features through a Feast offline store for point-in-time correct training data. For each interaction at timestamp T, the training dataset receives only feature values that existed at or before T. If a product's average rating improved after the interaction due to later reviews, the old rating is used. Feast handles this temporal join automatically via `get_historical_features()`. The output is `features/training/training_dataset.parquet` — a fully denormalised dataset with user features, item features, and the interaction weight as the training signal."

**Key output:** `features/training/training_dataset.parquet`; `feature_store/feast_repo/features.py`

---

## Stage 8 — Data Versioning & Lineage [4:30 – 5:00]

**Airflow task:** `wait_for_training_dataset` (FileSensor)

**Show:**
- Airflow Graph view: `wait_for_training_dataset` sensor turning green
- Separate terminal:
  ```bash
  dvc dag
  cat params.yaml
  ```

**Say:**
> "Stage 8 tracks data and pipeline lineage with DVC. Every stage in `dvc.yaml` declares its inputs as dependencies and outputs as versioned artifacts. DVC content-hashes every file using MD5 — if a dependency hasn't changed since the last run, that stage is skipped entirely. Model hyperparameters are in `params.yaml`. Running `dvc params diff` between any two git commits shows exactly which hyperparameters changed — n_factors, alpha, test fraction — without reading any code."

**Key output:** `dvc.yaml` showing stage graph; `params.yaml` with hyperparameters; `dvc dag` output showing lineage

---

## Stage 9 — Model Training & Evaluation [5:00 – 5:45]

**Airflow task:** `train_models`

**Show:**
- Airflow Graph view: `train_models` running (this is the longest task, 30–90 seconds)
- After it turns green, open MLflow UI:
  ```bash
  mlflow ui --backend-store-uri sqlite:///mlflow.db
  ```
  Open `http://127.0.0.1:5000` — show three runs side by side (SVD, content-based, hybrid) with all 5 ranking metrics

**Say:**
> "The training stage fits three models on a temporal holdout split. The split is non-negotiable for recommendation systems — the last 20% of interactions by timestamp form the test set, preventing future leakage. The hybrid model routes across three tiers: zero interactions uses popularity fallback, under 5 uses content-based, 5 or more uses a 70% SVD / 30% content-based blend. Three runs are logged in MLflow side by side — each with model type, hyperparameters, and all five ranking metrics: Precision@10, Recall@10, NDCG@10, MRR, and Catalog Coverage. We use ranking metrics exclusively because RMSE is meaningless for implicit feedback — we care whether the correct item appears in the top 10."

**Key output:** MLflow UI at `http://127.0.0.1:5000` with 3 experiment runs; `dataStore/reports/metrics.json`

---

## Stage 10 — Pipeline Orchestration (Complete Run) [5:45 – 6:15]

**Airflow task:** `notify_complete`

**Show:**
- Airflow Grid view: all tasks green — full DAG run complete
- Task logs for `ingest_all`: click the task → View Log → show retry attempts and exponential backoff messages
- Terminal:
  ```bash
  dvc metrics show
  ```

**Say:**
> "The pipeline has completed fully automatically. No manual intervention was required after the initial `dags trigger` command. The same DAG fires every Monday at 3 AM on the configured cron — `max_active_runs=1` prevents concurrent runs from writing to the same output paths. Every task has a 6-hour SLA; if exceeded, the `sla_miss_callback` fires. The task logs show the retry mechanism: WARNING on first attempt, SUCCESS after retry with exponential backoff. `dvc metrics show` reads `metrics.json` and displays all five ranking metrics in a table — and `dvc metrics diff` compares them across git commits."

**Key output:** Airflow Grid view with all tasks green; task log showing retry sequence; `dvc metrics show` table output

---

## [6:15 – 6:45] Closing Summary

**Say:**
> "To summarise: raw data from four sources enters through fault-tolerant ingestors into a Hive-partitioned data lake. It is validated against expectation suites with HTML reports. Cleaned, featurised into three Parquet stores, and materialised through Feast for point-in-time correct training data. The entire pipeline is versioned with DVC — every input hash, every output hash, every hyperparameter. Three recommendation models are trained and compared in MLflow using proper ranking metrics on a temporal holdout. And the whole thing runs on a weekly Airflow schedule with sensors, a quality gate that halts on bad data, parallel feature engineering, and SLA callbacks."

---

## Airflow Quick Reference

### Start Airflow
```bash
./start_airflow.sh
# Activates venv, sets AIRFLOW_HOME, starts webserver + scheduler
# Webserver: http://localhost:8080
```

### Trigger DAG
```bash
./trigger_dag.sh
# Waits for scheduler to register the DAG, then unpauses and triggers it
```

### Run without scheduler (terminal-only demo)
```bash
source venv/bin/activate
export AIRFLOW_HOME=$(pwd)/orchestration
airflow dags test recomart_e2e_pipeline $(date +%Y-%m-%d)
# Runs all tasks sequentially with full log output, no webserver needed
```

### Monitor from CLI
```bash
source venv/bin/activate
export AIRFLOW_HOME=$(pwd)/orchestration
airflow dags list-runs -d recomart_e2e_pipeline
airflow tasks list recomart_e2e_pipeline
```

---

## E2E DAG — Execution Graph

```
ingest_all  (PythonOperator — runs all 4 ingestors sequentially)
    │
wait_for_raw_data  (FileSensor — polls dataStore/raw/ every 30s)
    │
profile_data  (PythonOperator — runs expectation suites, pushes pass/fail via XCom)
    │
quality_gate  (BranchPythonOperator — routes to preprocess or fail_profiling)
    │
 ┌──┴──────────────────────────┐
preprocess                fail_profiling
(PythonOperator)          (PythonOperator — raises ValueError, halts pipeline)
    │
  eda  (PythonOperator)
    │
wait_for_cleaned_data  (FileSensor — polls dataStore/processed/cleaned/)
    │
 ┌──────────────────────────────────────────────┐
 │         TaskGroup: feature_engineering        │
 │  user_features  item_features  interaction_matrix  │  (parallel)
 └──────────────────────────────────────────────┘
    │
feature_store  (PythonOperator — Feast point-in-time retrieval)
    │
wait_for_training_dataset  (FileSensor — polls features/training/training_dataset.parquet)
    │
train_models  (PythonOperator — SVD + CB + Hybrid, logs to MLflow)
    │
notify_complete  (PythonOperator — prints run summary)
```

## DAG Configuration

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| `schedule_interval` | `"0 3 * * 1"` | Weekly on Monday 03:00 — product catalog changes slowly; avoids peak traffic |
| `max_active_runs` | `1` | Prevents concurrent runs writing to the same output paths |
| `catchup` | `False` | Skips historical backfill on first deploy |
| `retries` | `2` | Two retries per task for transient failure recovery |
| `retry_delay` | `5 min` | Initial delay before first retry |
| `retry_exponential_backoff` | `True` | Delays grow: 5 min → 10 min → 20 min |
| `max_retry_delay` | `30 min` | Caps backoff |
| `sla` | `6 hours` | Per-task alert threshold (2 hours for `train_models`) |
