# Financial Transaction Lakehouse ETL Pipeline

An independent data-engineering portfolio project demonstrating ETL design across two complementary implementations: a completed SQL Server pipeline for staged relational processing and an in-progress financial transaction lakehouse pipeline using Python and PySpark. The project is for learning and technical demonstration; it is not a production financial platform and does not represent professional Databricks experience.

## Project overview

The repository began as a SQL Server ETL lab and now extends those data-engineering concepts into a medallion-style financial transaction pipeline.

The SQL Server implementation loads source data through `src`, `stg`, and `rpt` schemas, including validation, change detection, SCD Type 2 dimensions, fact loading, ETL run tracking, and transactional orchestration.

The PySpark implementation follows a medallion-style architecture. Bronze ingestion loads transaction CSV files using an explicit schema, preserves source values as nullable strings, adds audit metadata, and persists batch-partitioned Parquet with rerun-safe overwrite behavior.

Silver validates transactions, normalizes currency codes, and supports only JMD. It detects duplicate transaction IDs, records rejection reasons, and provides functions to split and reconcile records and write accepted and rejected Parquet outputs by batch.

Gold groups the supplied accepted DataFrame by `CreatedDate`, `Currency`, and `TransactionType`, returning `TransactionCount` and a decimal `TotalAmount` for each group. Gold persistence and end-to-end PySpark execution remain planned.

## Current status

| Area | Status | Repository evidence |
| --- | --- | --- |
| SQL Server repository foundation | Implemented | `sql/schema/`, `sql/staging/`, `sql/reporting/`, and `sql/etl/` |
| SQL Server staged ETL | Implemented | Staging load procedures, validation messages, reporting loads, and `sql/etl/010_run_pipeline_proc.sql` |
| SQL Server dimensional history | Implemented | Customer and product SCD Type 2 migration/load scripts and historical fact-key resolution |
| Financial explicit PySpark schema | Implemented | `financial-pipeline/src/bronze_transactions.py` defines all six source fields as nullable `StringType` columns |
| Bronze CSV ingestion | Validated under WSL/Linux | Configurable file/directory ingestion with explicit header validation |
| Bronze audit metadata | Validated under WSL/Linux | `SourceFile`, `IngestedAtUtc`, and `BatchDate` |
| Bronze persistence and rerun safety | Validated under WSL/Linux | Batch-specific Parquet output written with overwrite only at `BatchDate=YYYY-MM-DD`; same-batch reruns preserve sibling batch partitions |
| Bronze automated validation | Validated under WSL/Linux | `financial-pipeline/tests/test_bronze_transactions.py` passes all 5 tests covering schema, metadata, persistence, reruns, partition preservation, and failure cases |
| Silver transformations | Implemented | `financial-pipeline/src/silver_transactions.py` parses, normalizes, and validates transaction records |
| Silver data-quality validation | Validated under WSL/Linux | Date, amount, currency (JMD only), transaction type, transaction ID, and duplicate-ID checks |
| Silver rejection handling | Implemented | Accepted/rejected record separation with structured rejection reasons |
| Silver reconciliation | Implemented | Input count must equal accepted plus rejected counts |
| Silver automated tests | Validated under WSL/Linux | `financial-pipeline/tests/test_silver_transactions.py` covers validation, splitting, and persistence in 11 tests |
| Silver Parquet persistence | Implemented | Separate accepted and rejected writes with tested same-batch overwrites and batch isolation |
| Gold daily summaries | Implemented | `financial-pipeline/src/gold_transactions.py` returns counts and decimal totals |
| Gold automated tests | Passed locally | `financial-pipeline/tests/test_gold_transactions.py` covers daily aggregation, currency isolation, and empty input in 3 tests |
| Gold Parquet persistence | Planned | Gold returns a DataFrame only |
| Delta Lake persistence | Planned | Bronze and Silver use local Parquet |
| Databricks execution | Planned | Databricks-compatible direction only; not validated on a Databricks workspace |
| Pipeline orchestration | Planned for PySpark | SQL Server orchestration exists; PySpark orchestration does not |
| Apache Airflow | Planned | Follows Gold persistence and end-to-end PySpark execution |
| CI/CD | Planned | No CI workflow is currently included |

## Architecture

```mermaid
flowchart TD
    A["Transaction CSV files"] --> B["Bronze: explicit schema + audit metadata"]
    B --> C["Bronze Parquet by BatchDate"]
    C --> D["Silver: parse, normalize, validate"]
    D --> E["Accepted records"]
    D --> F["Rejected records + reasons"]
    E --> G["Silver accepted Parquet by BatchDate"]
    F --> H["Silver rejected Parquet by BatchDate"]
    E --> I["Gold: daily counts and totals by currency and transaction type"]
    I -. planned .-> J["Gold Parquet"]
```

The diagram shows data flow across separately invoked steps. Under the supplied output root, `write_silver_batch` independently overwrites `BatchDate=YYYY-MM-DD/accepted/` and `BatchDate=YYYY-MM-DD/rejected/`. Rerunning one batch preserves other batch directories.

`build_daily_transaction_summary(accepted_df)` counts rows and sums `Amount` by transaction date, currency, and type. It processes only the supplied rows. It does not load other batches or maintain global historical totals.

## Data model and Bronze behavior

The transaction source contract is:

| Source column | Bronze type | Notes |
| --- | --- | --- |
| `TransactionId` | string, nullable | Preserved as received |
| `AccountId` | string, nullable | Preserved as received |
| `CreatedDate` | string, nullable | Invalid dates remain observable for later validation |
| `Amount` | string, nullable | Blank, malformed, and signed values are not corrected in Bronze |
| `Currency` | string, nullable | Silver normalizes and validates the code |
| `TransactionType` | string, nullable | Empty or unsupported values are not normalized in Bronze |

All six fields remain nullable strings so ingestion does not silently convert or reject malformed business data. The current sample intentionally contains examples such as whitespace amounts, a malformed date, a duplicate transaction identifier, missing transaction type, an unknown account, and values requiring later business validation.

Bronze adds three audit columns:

- `SourceFile` records the physical source file reported by Spark's `input_file_name()`.
- `IngestedAtUtc` records ingestion time. The Spark session timezone is explicitly set to UTC.
- `BatchDate` is a validated `DateType` value supplied by the execution command.

Spark can apply an explicit CSV schema positionally, so the script validates the source header **before** loading. The header must contain exactly the six expected columns **in the documented order**. This prevents a reordered file from being silently mapped to the wrong fields.

For rerun safety, each execution writes only to:

```text
financial-pipeline/data/bronze/transactions/BatchDate=YYYY-MM-DD/
```

That batch directory is overwritten on a rerun while sibling batch directories remain untouched. Generated Parquet data is excluded from Git.

## Repository layout

```text
sql-data-engineering-lab/
├── financial-pipeline/
│   ├── data/
│   │   └── raw/
│   │       └── transactions/
│   │           └── transactions_2026-09-01.csv
│   ├── src/
│   │   ├── bronze_transactions.py
│   │   ├── silver_transactions.py
│   │   └── gold_transactions.py
│   ├── tests/
│   │   ├── inspect_silver.py
│   │   ├── test_bronze_transactions.py
│   │   ├── test_silver_transactions.py
│   │   └── test_gold_transactions.py
│   └── requirements.txt
├── sample-data/
│   └── 001_seed_source_data.sql
├── spark/
│   ├── 01_dataframe_basics.py
│   └── 01_dataframe_basics.ipynb
├── sql/
│   ├── schema/
│   ├── staging/
│   ├── reporting/
│   ├── etl/
│   └── transformations/
├── .gitignore
└── README.md
```

`financial-pipeline/` contains the financial transaction pipeline, including Bronze ingestion, Silver validation, Bronze and Silver Parquet writes, Gold daily summaries, and automated tests. `spark/` contains earlier PySpark learning exercises. The `sql/` and `sample-data/` directories preserve the original SQL Server ETL implementation.

## Running Bronze locally

The financial PySpark pipeline is developed and tested under Ubuntu on WSL2 using Python 3.14.4, Java 17, and PySpark 4.2.0. Dependencies are defined in `financial-pipeline/requirements.txt`. Java must be available to Spark through the local environment (`JAVA_HOME` where required).

From the repository root in an Ubuntu/WSL terminal, activate the Python virtual environment and install dependencies if needed:

```bash
source .venv/bin/activate
python -m pip install -r financial-pipeline/requirements.txt
```

Run Bronze ingestion from the repository root:

```bash
python financial-pipeline/src/bronze_transactions.py \
  --input financial-pipeline/data/raw/transactions/transactions_2026-09-01.csv \
  --bronze-output-root financial-pipeline/data/bronze/transactions \
  --batch-date 2026-09-01
```

Relative arguments are resolved from the repository root determined from the script location, not from the caller's current working directory. Absolute paths are also accepted. This makes the same command arguments usable when the script is launched from another directory.

A successful run logs the resolved input path, batch date, source row count, written row count, and resolved output location. For the included sample file, the expected source and written counts are both 10. Output is Parquet under:

```text
financial-pipeline/data/bronze/transactions/
└── BatchDate=2026-09-01/
    ├── part-....snappy.parquet
    └── _SUCCESS
```

## Running the automated tests

From the repository root with the virtual environment active, run all three layers with Python's standard-library test runner.

```bash
python -m unittest discover -s financial-pipeline/tests -p "test_*.py" -v
```

The automated tests use in-memory DataFrames and temporary input/output directories as appropriate. They do not depend on previously generated Bronze or Silver Parquet output in the repository.

The December 30, 2026 local regression run passed all **19 tests** (5 Bronze, 11 Silver, 3 Gold) with zero failures or errors. Silver tests cover currency validation, Parquet read-back, reruns, and batch isolation. Gold tests verify daily counts and decimal totals, separate currency groups, and zero output rows for empty input. The currency isolation test supplies synthetic JMD and USD rows directly to Gold. Silver accepts only JMD.

## Engineering decisions

- **Explicit schemas instead of inference.** The source contract is visible in code and is not dependent on Spark sampling.
- **Header validation before Spark ingestion.** Because the supplied schema can be applied positionally, exact names and order are checked before loading.
- **Source-faithful Bronze values.** Business fields stay nullable strings so malformed values remain available for later classification rather than being silently corrected.
- **Audit lineage.** Source file, UTC ingestion timestamp, and caller-supplied batch date make each Bronze record traceable to an ingestion event.
- **Working-directory-independent paths.** Relative CLI paths resolve against the repository location derived from `__file__`.
- **Batch-scoped overwrite.** Rerunning one batch replaces only that batch directory, preventing duplicate accumulation while preserving other batches.
- **Persist once during count/write validation.** The Bronze DataFrame is persisted while it is counted and written, then explicitly released.
- **Layer separation.** Bronze ingestion does not trim, cast business fields, deduplicate, perform reference checks, or decide whether a financial record is valid.
- **Explicit Silver validation.** Transaction dates, amounts, types, and identifiers are validated using defined business rules rather than relying solely on successful type conversion.
- **Preservation of invalid source evidence.** Silver retains the raw amount value alongside its parsed decimal representation, allowing malformed values and precision violations to be identified.
- **Structured rejection handling.** Records failing one or more validation rules are separated from accepted records and assigned rejection reason codes for investigation.
- **Reconciliation as a correctness control.** The separate `reconcile_transaction_counts` function verifies that the total input record count equals the sum of accepted and rejected records, raising an error when the counts do not reconcile.
- **Decimal monetary values.** Silver parses `Amount` as `DECIMAL(18,2)`. Gold sums those decimal values separately for each currency and transaction type.

## Data quality and validation

### Implemented in Bronze v1

Bronze performs ingestion-contract and operational validation only:

- input path must exist and contain at least one CSV file;
- each CSV header must match the six expected source columns in exact order;
- batch date must be valid `YYYY-MM-DD`;
- source and persisted row counts must match;
- automated tests verify source types, audit columns, requested batch date, Parquet read-back, same-batch rerun safety, and preservation of another batch partition.

### Implemented in Silver

Silver transformations currently implement:

- Transaction date parsing and validation against the batch date.
- Decimal amount parsing, positive-amount validation, and rejection of malformed values or excessive decimal precision.
- Transaction type validation for supported values (`Deposit` and `Withdrawal`).
- Required transaction ID validation and duplicate transaction ID detection within the processed dataset.
- Silver trims and uppercases `Currency`. Only `JMD` passes validation. Null, blank, and unsupported codes receive `INVALID_CURRENCY`.
- Accepted and rejected record separation.
- Structured rejection reason codes, including support for multiple validation failures on one record.
- Row-count reconciliation to verify that input records equal accepted plus rejected records.

### Planned data-quality enhancements

- Required account ID validation and account/customer reference integrity.
- Transaction-type/sign consistency rules.
- Cross-batch duplicate detection and historical transaction uniqueness.
- Financial control-total reconciliation, including transaction amount totals.
- Additional validation and recovery controls for persisted Silver batches.

## Roadmap

1. **Bronze v1 — complete.** Explicit schema, header validation, audit metadata, configurable local execution, Parquet persistence, batch rerun safety, and automated tests.
2. **Silver transformations — complete.** Transaction parsing, normalization, date/amount/currency/type/ID validation, duplicate-ID detection, accepted/rejected separation, structured rejection reasons, and row-count reconciliation.
3. **Silver persistence — complete.** Write accepted and rejected Parquet outputs by batch with rerun safety and batch isolation.
4. **Gold daily summaries — complete.** Aggregate accepted transactions and test daily totals, currency isolation, and empty input.
5. **Gold persistence — planned.** Write daily summaries to Parquet.
6. **End-to-end PySpark execution — planned.** Connect Bronze, Silver, and Gold with structured run logging, failure handling, and recovery.
7. **Apache Airflow — planned.** Schedule and orchestrate the pipeline after Gold persistence and end-to-end execution are in place.
8. **Advanced financial data quality — planned.** Add account reference checks, cross-batch duplicate detection, transaction-type/sign consistency, and financial control totals.
9. **Additional Gold analytics — planned.** Explore account balances, exception reporting, and month-over-month analysis.
10. **Delta Lake — planned.** Evaluate Delta persistence and MERGE-based incremental processing where they improve reliability and maintainability.
11. **Databricks execution — planned.** Introduce configurable execution environments and validate the pipeline on an actual Databricks workspace before claiming Databricks experience.
12. **CI/CD — planned.** Automated test execution and expanded architecture/operational documentation.
13. **Performance evaluation — planned.** Analyze Spark query plans and test performance using appropriately larger datasets.

## Limitations

- The financial data is synthetic practice data, not production financial data.
- Bronze v1 is batch-file ingestion; there is no streaming implementation.
- Bronze and Silver use local Parquet. Delta Lake remains planned.
- Silver supports only JMD.
- Gold summarizes only the supplied accepted dataset. It does not maintain historical totals across batches or write Parquet.
- Silver duplicate-ID detection currently operates within the processed dataset; historical cross-batch uniqueness is not enforced.
- Silver row-count reconciliation does not provide financial control-total reconciliation or guarantee transaction-level financial correctness.
- Silver accepted and rejected Parquet outputs are written independently; atomic publication and recovery from partial-write failures have not yet been implemented.
- The PySpark pipeline has not been deployed to cloud infrastructure or validated on Databricks.
- End-to-end PySpark execution and Apache Airflow orchestration are not implemented.
- CI/CD is not implemented.
- Performance has not been tested at production-scale data volumes.
- Security, access control, encryption, and secrets management are outside the current local milestone.
- Native Windows Parquet persistence is not supported in the tested local configuration: PySpark 4.2.0 with bundled Hadoop 3.5.0 failed during local Parquet writes because the Windows Hadoop filesystem path required `winutils.exe`/`HADOOP_HOME`. No unofficial Hadoop binaries or Windows-specific workarounds were added; Bronze v1 persistence was instead validated under WSL2/Linux.

## Portfolio scope

This repository is an independent technical learning project. It demonstrates data-engineering reasoning and implementation practice with SQL Server, Python, and PySpark; it should not be interpreted as a production financial system, client engagement, or claim of professional Databricks/Spark experience.
