# Manufacturing Production & Quality Analytics — Lakeflow Medallion Pipeline

![Databricks](https://img.shields.io/badge/Platform-Databricks-FF3621?logo=databricks&logoColor=white)
![Lakeflow SDP](https://img.shields.io/badge/Pipeline-Lakeflow%20SDP-1E73BE)
![Language](https://img.shields.io/badge/Language-Python%20%2F%20PySpark-3776AB?logo=python&logoColor=white)
![Architecture](https://img.shields.io/badge/Architecture-Medallion%20%28Bronze%20%2F%20Silver%20%2F%20Gold%29-6558D3)
![Catalog](https://img.shields.io/badge/Unity%20Catalog-manufacturing-29B5E8)

A production-grade **Lakeflow Spark Declarative Pipeline (SDP)** that ingests raw manufacturing data from a Unity Catalog volume, cleanses and validates it in silver with a declarative rule framework, and serves curated analytics tables in gold — orchestrated end-to-end with a Databricks Job and an AI/BI dashboard.

## Table of Contents

1. [Business Problem](#1-business-problem)
2. [Dataset](#2-dataset)
3. [Architecture](#3-architecture)
4. [Tech Stack](#4-tech-stack)
5. [Repository Structure](#5-repository-structure)
6. [Pipeline Layers](#6-pipeline-layers)
7. [Gold Tables](#7-gold-tables)
8. [Data Quality & Business Rules](#8-data-quality--business-rules)
9. [Reconciliation & Data Integrity](#9-reconciliation--data-integrity)
10. [How to Run](#10-how-to-run)
11. [Dashboard](#11-dashboard)
12. [Validation Queries](#12-validation-queries)
13. [Implementation Notes](#13-implementation-notes)
14. [What I Learned](#14-what-i-learned)
15. [Author](#15-author)
16. [License](#16-license)

## 1. Business Problem

A manufacturing group operates factories across multiple locations and needs a single, trustworthy view of plant performance. The raw operational data — machine master records, production runs, quality inspections, and downtime events — lands as flat files with inconsistent formatting and occasional bad records.

The business needs answers to questions like:

* How much are we producing per day, per factory, and per product, compared to the ideal plan?
* Which machines are the best and worst performers, and where is capacity being lost?
* What is our defect rate by product and defect type, and which products fail inspections most?
* How much downtime are we incurring, for what reasons, and which machines need maintenance?

This project builds the complete medallion pipeline that answers those questions with validated, reconciled data — every record either flows through or is quarantined with a reason.

## 2. Dataset

Four CSV sources, landed in the Unity Catalog volume `/Volumes/manufacturing/manufacturing_schema/landing/`:

| File | Grain | Rows | Description |
| --- | --- | --- | --- |
| `machines.csv` | 1 row per machine | 12 | Machine master data: factory, production line, machine type, status, ideal capacity (units/hour) |
| `production.csv` | 1 row per production run | 1,000 | Production runs: product, shift, operator, planned/run/downtime minutes, ideal vs actual units, start/end timestamps |
| `quality_inspections.csv` | 1 row per inspection | 1,000 | Inspection results: defect type, inspected/defective/good units, inspector, Pass/Fail result |
| `machine_downtime.csv` | 1 row per downtime event | 1,266 | Downtime events: reason, start/end timestamps, duration in minutes, maintenance flag |

Coverage: **3 factories** (Nashik 221,661 units · Pune 204,786 units · Aurangabad 203,478 units), **12 machines**, **1,000 production runs**, and **629,925 total units produced**.

## 3. Architecture

```mermaid
flowchart LR
    subgraph SOURCES["Unity Catalog Volume (CSV)"]
        A[machines.csv]
        B[production.csv]
        C[quality_inspections.csv]
        D[machine_downtime.csv]
    end

    subgraph BRONZE["BRONZE — Streaming Tables (Auto Loader)"]
        E[bronze_machines]
        F[bronze_production]
        G[bronze_quality_inspections]
        H[bronze_machine_downtime]
    end

    subgraph SILVER["SILVER — Materialized Views (cleansing + validation)"]
        I[silver_*_validated]
        J[silver_* — valid records]
        K[silver_*_rejected — quarantine]
    end

    subgraph GOLD["GOLD — Materialized Views (analytics)"]
        L[gold_daily_production]
        M[gold_machine_performance]
        N[gold_quality_analysis]
        O[gold_downtime_analysis]
    end

    A --> E
    B --> F
    C --> G
    D --> H
    E --> I
    F --> I
    G --> I
    H --> I
    I --> J
    I --> K
    J --> L
    J --> M
    J --> N
    J --> O

    subgraph ORCHESTRATION["Lakeflow Job"]
        P[Manufacturing_Pipeline —\npipeline refresh + dashboard delivery,\ndaily 14:00 IST]
    end

    L --> P
    M --> P
    N --> P
    O --> P
```

## 4. Tech Stack

* **Databricks Lakeflow Spark Declarative Pipelines (SDP)** — streaming tables, materialized views, and orchestration of the whole medallion flow
* **Auto Loader (cloudFiles)** — incremental, file-level ingestion from the landing volume with `pathGlobFilter` per source
* **Unity Catalog** — governed storage (`manufacturing.default`) and source volumes
* **Python / PySpark** — all transformation logic, declaratively annotated with `@dp.table` / `@dp.materialized_view`
* **Databricks Jobs** — end-to-end orchestration (pipeline refresh + dashboard delivery) on a daily schedule
* **AI/BI Dashboards** — executive reporting on the gold layer
* **Git & GitHub** — version-controlled pipeline source and documentation

## 5. Repository Structure


```text
Manufaturing_Analytics_ETL_SDP/
├── pipelines/
│   ├── 01_bronze/
│   │   └── bronze_manufacturing.py      # Auto Loader streaming tables (4 sources)
│   ├── 02_silver/
│   │   └── silver_manufacturing.py      # Standardization + rule-based validation
│   └── 03_gold/
│       └── gold_manufacturing.py        # Business analytics materialized views
├── sql/
│   └── validation_queries.sql           # Post-refresh row-count & reconciliation checks
├── docs/
│   ├── data-dictionary.md               # Column-level definitions for every layer
│   └── data-quality.md                  # Validation rules & reconciliation results
├── README.md
└── LICENSE
```

The Python files in this repository are the source of the `Manufacturing Production & Quality Analytics` pipeline in Databricks. Layer files are named after the live workspace source; each layer is a single self-contained module.

## 6. Pipeline Layers

### Bronze (raw, immutable)

Four streaming tables, one per source file, built with a shared Auto Loader reader. All source columns are ingested as strings (`cloudFiles.inferColumnTypes = false`) so bronze always mirrors the source file exactly. Each record is stamped with `ingestion_timestamp` and `source_file_name` (from `_metadata.file_path`).

### Silver (standardized, validated)

Each source passes through three materialized views:

* `silver_<source>_validated` — trims strings, applies casing standards, casts types, and evaluates every business rule
* `silver_<source>` — valid records only, with validation metadata columns dropped
* `silver_<source>_rejected` — quarantined records with `validation_reason`, `duplicate_count`, and `rejected_timestamp`

The framework is fully declarative: rules are `(condition, reason_code)` pairs, all failed reasons are concatenated into `validation_reason`, and `record_status` flips to `REJECTED` on any failure. Duplicate detection uses a window count over each source's business key.

### Gold (curated analytics)

Four materialized views over the valid silver records, joined to machine master data and aggregated for reporting — see the next section.

## 7. Gold Tables

| Table | Rows | Grain | Purpose |
| --- | --- | --- | --- |
| `gold_daily_production` | 731 | date × factory × product | Daily production totals and **output vs ideal %** |
| `gold_machine_performance` | 12 | machine | Machine-level production, minutes, and **performance %** |
| `gold_quality_analysis` | 65 | product × defect type × result | Quality totals and **defect rate %** |
| `gold_downtime_analysis` | 144 | machine × reason | Downtime minutes and event counts, with maintenance flag |

Headline verified figures:

* **629,925 units produced** across 1,000 runs and 3 factories
* **Output vs ideal: 87.98%**
* **Defect rate: 2.95%** (18,574 defective / 611,351 good of 629,925 inspected units)

Full column definitions are in [`docs/data-dictionary.md`](docs/data-dictionary.md).

## 8. Data Quality & Business Rules

Every record entering silver is evaluated against source-specific rules — key presence, parseable dates/timestamps, non-negative measures, chronological ordering (`end > start`), cross-column arithmetic (`inspected = defective + good`), and business-key uniqueness. The two records that failed are quarantined in `silver_machine_downtime_rejected` with reason `INVALID_DOWNTIME_DURATION`.

The complete rule catalog per source, with rejection codes and framework mechanics, is documented in [`docs/data-quality.md`](docs/data-quality.md).

## 9. Reconciliation & Data Integrity

**Bronze = Valid + Rejected** holds for every source:

| Source | Bronze | Valid | Rejected | Status |
| --- | --- | --- | --- | --- |
| machines | 12 | 12 | 0 | PASS |
| production | 1,000 | 1,000 | 0 | PASS |
| quality_inspections | 1,000 | 1,000 | 0 | PASS |
| machine_downtime | 1,266 | 1,264 | 2 | PASS |

**Gold aggregates match silver exactly** — no unit is lost or double-counted between layers:

| Measure | Silver | Gold | Status |
| --- | --- | --- | --- |
| Units produced | 629,925 | 629,925 | PASS |
| Defective units | 18,574 | 18,574 | PASS |
| Good units | 611,351 | 611,351 | PASS |

## 10. How to Run

1. **Prerequisite** — the four source CSVs in a Unity Catalog volume (here `/Volumes/manufacturing/manufacturing_schema/landing/`) and a catalog to publish to (here `manufacturing.default`).
2. **Load the pipeline source** — the three layer files under `pipelines/` are added to a Lakeflow SDP pipeline (in the live workspace they are referenced by a glob over the pipeline's transformations folder).
3. **Run a full refresh** — Start → Full refresh. Bronze streaming tables ingest the volume, silver views validate and split, gold views build the analytics tables.
4. **Orchestrate** — a Lakeflow Job (`Manufacturing_Pipeline`) chains the pipeline refresh with the dashboard delivery and runs daily at 14:00 IST.
5. **Validate** — run [`sql/validation_queries.sql`](sql/validation_queries.sql) to re-check row counts and reconciliations after any refresh.

## 11. Dashboard

The **Manufacturing Analytics** AI/BI dashboard is served directly from the gold tables, with global filters for date range, factory, and product category. It has three pages:

* **Production Overview** — daily and per-factory output, output vs ideal, run counts
* **Machine Performance** — per-machine output, performance %, downtime minutes
* **Quality & Downtime** — defect rates by product and defect type, downtime by machine and reason, maintenance flags

The dashboard is refreshed and emailed to subscribers automatically as the second task of the orchestrating job.

## 12. Validation Queries

[`sql/validation_queries.sql`](sql/validation_queries.sql) contains the post-refresh checks, mirroring the pipeline's validation notebook:

* Row counts for all 16 published tables
* Bronze = Valid + Rejected reconciliation per source, with PASS/FAIL status
* Rejection-reason breakdown per source
* Gold vs Silver reconciliation for units produced, defective units, and good units
* Business summary checks (overall output vs ideal %, overall defect rate %)

## 13. Implementation Notes

* Bronze ingests every column as string and defers typing to silver — bronze stays a faithful, immutable mirror of the landing files.
* Validation is data-driven, not expectation-driven: rules are a list of `(condition, reason)` pairs per source, so adding a rule is a one-line change with no structural edits.
* Rejected records are preserved, not deleted — each carries its full reason trail (`validation_reason`) and a quarantine timestamp, making the rejects tables directly queryable for data-quality monitoring.
* Duplicate control is a window `count(*)` over the business key, so a duplicate key quarantines *every* copy of the record rather than silently keeping one.
* Gold reads only valid silver views, so the analytics layer is guaranteed quarantine-free by construction.
* `maintenance_required` is normalized from free text (yes/true/1 → true, no/false/0 → false) in silver, with anything else rejected — so downstream boolean logic is safe.
* All ratio columns guard against division by zero and return 0 when the denominator is 0.
* Gold joins to machine master data use left joins, so an unknown machine surfaces with null attributes instead of losing production data.

These notes are observations about the implementation, not claims about the pipeline run; the verified run results are in section 9.

## 14. What I Learned

* Building the validation as a reusable framework (one helper set, per-source rule lists) keeps three silver views per source consistent and makes the whole layer declarative.
* Quarantining with reasons instead of dropping bad rows makes reconciliation a checkable identity — Bronze = Valid + Rejected — instead of an assumption.
* A cross-column rule like `inspected = defective + good` catches subtle source corruption that per-column null checks would miss.
* Materialized views fit a reporting layer well: the gold tables refresh incrementally as silver changes, and every dashboard query hits curated aggregates instead of re-deriving them.

## 15. Author

**Bodigadla Sarvendhra Vamsi** — Data Engineer

Databricks · PySpark · Lakeflow SDP · Unity Catalog · AI/BI Dashboards

GitHub: [sarvendhra-vamsi](https://github.com/sarvendhra-vamsi)

## 16. License

This project is licensed under the MIT License — see the [LICENSE](LICENSE) file for details.
