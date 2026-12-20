# Banking Credit Risk Data Platform

An end-to-end **data engineering portfolio project** for synthetic banking transactions, credit applications, loan repayment monitoring and collection analytics. It combines a relational ingestion layer, Python ETL, workflow orchestration, a Spark/Delta Lake medallion architecture, and visual data quality and risk reporting in Dataiku.

**Author:** Zainab El Karnani | Master IoT & Big Data, INPT

## Results at a glance

| Metric | Observed result |
|---|---:|
| Raw source tables | 12 |
| Raw records (including auxiliary AML tables) | 145,742 |
| ETL input / staging output records | 145,532 / 145,532 |
| Rejected records | 0 |
| Customers / accounts | 1,446 / 1,446 |
| Bank transfers | 121,457 |
| Synthetic SAR-labelled transfers | 65 |
| Credit applications | 500 |
| Approved applications / loans | 397 |
| Scheduled repayment installments | 18,840 |
| Original loan principal | 61,426,000 MAD |
| Overdue installment amount | 1,439,412.21 MAD |
| USD transaction volume | 65,700,680.37 USD |
| Collection watchlist (DPD ≥ 30) | 211 loans |
| Dataiku quality checks | 8 / 8 passed |
| Airflow successful execution | 4 / 4 tasks, 32.4 seconds |

All data is synthetic, with a historical credit snapshot as of **2018-12-21**. MAD credit amounts and USD banking transactions are analyzed separately. Original loan principal is not outstanding principal; SAR labels do not establish fraud, and collection priority is not a regulatory default classification.

## Architecture

![Architecture of the banking data platform](docs/architecture.svg)

Solid arrows indicate implemented data flows within a tool or local pipeline; dashed arrows show manual CSV handoffs. Airflow orchestrates the PostgreSQL-to-staging ETL, not the full cloud and Dataiku workflow.

## Implementation

| Layer | Technology | Purpose |
|---|---|---|
| Source simulation | AMLSim (Python/Java), Python | Generate synthetic customers, bank accounts and transfers; simulate credit applications, loans and repayment histories |
| Storage & ingestion | Docker, PostgreSQL 16, SQL | Load 12 CSV sources using COPY into raw schemas |
| Quality & transformation | SQL, Python | Check keys, relationships, data formats and business rules; convert types and consolidate individual/organization customers |
| Orchestration | Apache Airflow 3.4.1 | Execute, monitor, reconcile and export the local ETL with task dependencies, retries and audit records |
| Lakehouse | Databricks Free Edition, PySpark, Delta Lake | Bronze ingestion, typed Silver tables and Gold analytical marts |
| Credit analytics | Dataiku DSS 15.2.1 | Enrich the portfolio, produce a watchlist and grouped risk summary, run eight quality rules and execute a four-step scenario |

### 1. PostgreSQL and Python ETL

Raw tables preserve source CSV data as text. The SQL profile checked identifier completeness and uniqueness, referential integrity, numeric/date formats and business consistency without changing raw data. All reported violation counts were zero.

The ETL explicitly projects fields, excludes direct personal identifiers (names, addresses, phone numbers and similar fields) from staging, validates records and loads seven typed tables. Source/target counts are reconciled and captured in audit tables.

| Staging dataset | Rows |
|---|---:|
| Customers | 1,446 |
| Accounts | 1,446 |
| Account mapping | 1,446 |
| Transactions | 121,457 |
| Credit applications | 500 |
| Loans | 397 |
| Repayments | 18,840 |
| **Total** | **145,532** |

### 2. Airflow orchestration

DAG: `banking_credit_etl`

1. `profile_raw` — check source keys and source snapshot size.
2. `extract_transform_load` — read consistent raw data, transform it and atomically refresh staging with an audit run.
3. `reconcile_staging` — validate counts and known business totals.
4. `export_staging` — write seven CSV files plus a run-specific JSON manifest.

The initial run exposed an incorrect PostgreSQL connection port. After correcting the Docker-internal port to 5432, the next manual run completed successfully on 2026-12-20 in **32.4 s**. This illustrates failure diagnosis, dependency blocking and successful recovery. The current DAG is manually triggered and checks a fixed demonstration snapshot.

![Successful Airflow run: four completed tasks](docs/screenshots/airflow_success.webp)

[Export manifest](docs/airflow_manifest.json) — 145,532 exported records.

### 3. Databricks lakehouse

| Layer | What it contains |
|---|---|
| Bronze | Seven Delta tables loaded from staging CSVs |
| Silver | Explicit data types, integrity checks, enriched transactions and repayment features |
| Gold | Business-oriented aggregated tables for portfolio and transaction monitoring |

Executed notebooks:

- [01 — Bronze ingestion](databricks/01_Bronze_Ingestion.ipynb)
- [02 — Silver transformation](databricks/02_Silver_Transformation.ipynb)
- [03 — Gold banking analytics](databricks/03_Gold_Banking_Analytics.ipynb)

Gold tables (catalog `workspace.gold`):

| Table | Rows |
|---|---:|
| loan_portfolio | 397 |
| credit_portfolio_summary | 3 |
| credit_application_monthly | 69 |
| repayment_monthly | 396 |
| transaction_monthly | 24 |

### 4. Dataiku credit risk analytics

The Gold loan portfolio is imported into Dataiku. A Prepare recipe adds analytical fields; a Filter recipe selects loans with at least 30 days past due (DPD); a Group recipe aggregates by product, snapshot, currency and collection priority. Eight quality rules check the enriched dataset. A manual Dataiku scenario rebuilds the portfolio, verifies the rules and produces both analytical outputs.

| Collection priority | Max DPD | Loans |
|---|---|---:|
| NORMAL | 0 | 170 |
| MEDIUM | 1–29 | 16 |
| HIGH | 30–89 | 23 |
| CRITICAL | ≥ 90 | 188 |
| **Total** | | **397** |

The watchlist contains 211 loans (HIGH + CRITICAL), or 53.15% of the synthetic portfolio. This describes simulated collection workload, not a real bank's default rate.

![Successful Dataiku scenario run](docs/screenshots/dataiku_scenario_success.webp)

**Browse the actual results:**

- [Enriched loan portfolio (397 rows)](dataiku/Results/loan_portfolio_prepared.csv)
- [Priority collection watchlist (211 rows)](dataiku/Results/risk_watchlist.csv)
- [Risk summary by product and priority (12 rows)](dataiku/Results/risk_summary.csv)

## Repository structure

```text
simulation/       Synthetic data generator and AMLSim setup
database/         PostgreSQL Docker Compose and raw CSV ingestion
data_quality/     SQL source profiling
etl/              Python ETL and typed staging DDL
airflow/dags/      Airflow DAG
databricks/       Bronze, Silver and Gold notebooks
dataiku/Results/  Inspectable analytics outputs
docs/             Architecture, run manifest and execution evidence
```

## Reproduce the demonstration

Prerequisites: Docker Desktop (Linux containers), Python 3.10+, Git, a Databricks workspace, and Dataiku DSS. The original AMLSim setup used separate Python 3.7 and Java 17/Maven containers.

### A. Prepare the source snapshot

AMLSim is an upstream simulator, not code authored for this project. Obtain it from [IBM/AMLSim](https://github.com/IBM/AMLSim) and follow its license and setup instructions. Use the same simulator configuration and seed as the demonstration where available (other generated snapshots may differ).

The raw loader expects AMLSim CSVs in `simulation/AMLSim/outputs/sample/` and credit system CSVs in `simulation/credit_system/outputs/`. The credit generator supports the following command from the project root when saved as `simulation/generate_credit_data.py`:

```cmd
python simulation\generate_credit_data.py --source simulation\AMLSim\outputs\sample --output simulation\credit_system\outputs --seed 42 --applications 500
```

### B. Run local ingestion and ETL

Windows CMD, from the root directory:

```cmd
docker compose -f database\compose.postgres.yml up -d
python database\load_raw_sources.py
docker compose -f database\compose.postgres.yml exec -T postgres psql -U banking -d banking -v ON_ERROR_STOP=1 < data_quality\profile_sources.sql
python etl\run_etl.py
```

The local Python ETL exports staging CSVs to `data/processed/staging/`. Configure a local database password through the Compose environment before using the setup outside a single-user demonstration.

### C. Run Airflow

Start the Airflow container on the same network as PostgreSQL. This is a development-only standalone deployment, not a production installation.

```cmd
docker run -d --name banking-airflow --network banking-credit-platform_default -p 127.0.0.1:8085:8080 -e AIRFLOW__CORE__LOAD_EXAMPLES=False -v banking_airflow_home:/opt/airflow -v "%cd%\airflow\dags:/opt/airflow/dags" apache/airflow:3.4.1 standalone
```

Open the local Airflow UI at `http://localhost:8085`. Create a PostgreSQL connection named `banking_postgres` with host `postgres`, port `5432`, database/user `banking`, and your local database password. Do not commit credentials. Airflow uses port 5432 within Docker; host-side PostgreSQL clients use port 5433.

```cmd
docker exec banking-airflow airflow dags list-import-errors
docker exec banking-airflow airflow dags unpause banking_credit_etl
docker exec banking-airflow airflow dags trigger banking_credit_etl
docker exec banking-airflow ls -R /opt/airflow/exports
```

If the source snapshot differs, review the fixed reconciliation expectations in the DAG before running it. The SQL raw load is separate from the DAG. The staging refresh overwrites staging tables; keep any necessary previous snapshots.

### D. Run Databricks and Dataiku

1. Upload the seven staging CSVs manually into a managed Unity Catalog volume at `/Volumes/workspace/default/banking_landing`.
2. Execute the three Databricks notebooks in numerical order.
3. Export the Gold loan portfolio to CSV and import it into Dataiku DSS.
4. Restore/recreate the Dataiku project configuration and build the Prepare, Filter and Group recipes; run the quality rules and scenario.

The published CSV outputs and executed notebooks allow readers to inspect the demonstration without access to those environments.

## Design decisions and limitations

- SQL constraints and explicit schema contracts protect the staging layer; exact numeric types are used for monetary transformations where supported. Dataiku CSV outputs can display floating-point artifacts.
- Raw data and bulk exports are excluded from Git; only selected synthetic analytical results and evidence are published.
- The project uses batch processing and a single historical data snapshot, not real-time streaming.
- Airflow runs the local ETL; cloud transfers and Dataiku scenario triggering remain manual.
- Fixed snapshot reconciliation totals aid verification for this demonstration but should be replaced with dynamic quality baselines for operational use.
- No predictive credit scoring model or regulatory capital/default calculation is claimed. No dashboard tool is required to inspect the documented results.
- The original AMLSim version/configuration and environment-specific settings must be retained separately for exact source regeneration; the full cross-platform workflow has not been packaged as a one-command deployment.

## Attribution

AMLSim: upstream IBM open-source simulator. This project adds an independent synthetic credit dataset generator, integration/ETL, data quality controls, lakehouse modeling, orchestration and collection analytics. Respect the upstream project's license when distributing its assets.
