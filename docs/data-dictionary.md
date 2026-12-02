# Data Dictionary — Manufacturing Production & Quality Analytics

All tables live in catalog `manufacturing`, schema `default`. Source CSVs are landed in the Unity Catalog volume `/Volumes/manufacturing/manufacturing_schema/landing/`.

## Source Files

| File | Grain | Rows | Description |
| --- | --- | --- | --- |
| `machines.csv` | one row per machine | 12 | Machine master data (factory, line, type, capacity) |
| `production.csv` | one row per production run | 1,000 | Production runs with units, times, and minutes |
| `quality_inspections.csv` | one row per inspection | 1,000 | Inspection results per production run |
| `machine_downtime.csv` | one row per downtime event | 1,266 | Downtime events with reason and maintenance flag |

## Bronze Layer

Bronze tables are streaming tables ingested with Auto Loader. All source columns are kept as raw strings; two metadata columns are appended.

| Table | Grain | Source |
| --- | --- | --- |
| `bronze_machines` | 1 row per machine row | `machines.csv` |
| `bronze_production` | 1 row per production record | `production.csv` |
| `bronze_quality_inspections` | 1 row per inspection record | `quality_inspections.csv` |
| `bronze_machine_downtime` | 1 row per downtime record | `machine_downtime.csv` |

| Column | Type | Description |
| --- | --- | --- |
| `ingestion_timestamp` | timestamp | Set by the pipeline at ingestion time |
| `source_file_name` | string | Path of the CSV file the row was read from (`_metadata.file_path`) |

## Silver Layer

Each source has three silver materialized views: `<source>_validated` (standardized + `record_status`), `<source>` (valid records only), and `<source>_rejected` (rejected records only).

### silver_machines

| Column | Type | Description |
| --- | --- | --- |
| `machine_id` | string | Machine business key (trimmed) |
| `machine_name` | string | Machine name, title-cased (`initcap`) |
| `factory_id` | string | Factory business key |
| `factory_name` | string | Factory name, title-cased |
| `production_line` | string | Production line within the factory |
| `machine_type` | string | Machine type |
| `machine_status` | string | Machine status flag |
| `installation_date` | date | Parsed from `yyyy-MM-dd` |
| `ideal_units_per_hour` | double | Ideal production capacity |

### silver_production

| Column | Type | Description |
| --- | --- | --- |
| `production_id` | string | Production run business key |
| `machine_id` | string | Machine that produced the run |
| `product_id` | string | Product business key |
| `product_name` | string | Product name, title-cased |
| `product_category` | string | Product category, title-cased |
| `shift_name` | string | Shift name, upper-cased (DAY / NIGHT) |
| `operator_id` | string | Operator business key |
| `production_date` | date | Parsed from `yyyy-MM-dd` |
| `planned_minutes` | double | Planned run minutes |
| `downtime_minutes` | double | Downtime minutes recorded on the run |
| `run_minutes` | double | Actual run minutes |
| `ideal_units` | long | Ideal units for the run |
| `units_produced` | long | Units actually produced |
| `production_start` | timestamp | Run start, `yyyy-MM-dd HH:mm:ss` |
| `production_end` | timestamp | Run end, `yyyy-MM-dd HH:mm:ss` |

### silver_quality_inspections

| Column | Type | Description |
| --- | --- | --- |
| `inspection_id` | string | Inspection business key |
| `production_id` | string | Production run inspected |
| `inspection_date` | date | Parsed from `yyyy-MM-dd` |
| `defect_type` | string | Defect classification, title-cased |
| `inspected_units` | long | Units inspected |
| `defective_units` | long | Units found defective |
| `good_units` | long | Units found good |
| `inspector_id` | string | Inspector business key |
| `inspection_result` | string | Inspection outcome (Pass / Fail) |

### silver_machine_downtime

| Column | Type | Description |
| --- | --- | --- |
| `downtime_id` | string | Downtime event business key |
| `production_id` | string | Production run affected (nullable) |
| `machine_id` | string | Machine affected |
| `downtime_reason` | string | Reason category, title-cased |
| `downtime_start` | timestamp | Event start, `yyyy-MM-dd HH:mm:ss` |
| `downtime_end` | timestamp | Event end, `yyyy-MM-dd HH:mm:ss` |
| `downtime_minutes` | double | Event duration in minutes |
| `maintenance_required` | boolean | Normalized from yes/true/1 or no/false/0 |

### Rejection metadata columns (all `*_rejected` views)

| Column | Type | Description |
| --- | --- | --- |
| `record_status` | string | `REJECTED` on these views |
| `validation_reason` | string | All failed rules, separated by `; ` |
| `duplicate_count` | long | Number of records sharing the same business key |
| `rejected_timestamp` | timestamp | Set when the record was quarantined |

## Gold Layer

### gold_daily_production (731 rows)

Daily production by factory, product, and category.

| Column | Type | Description |
| --- | --- | --- |
| `production_date` | date | Production date |
| `factory_id` / `factory_name` | string | Factory attributes from `silver_machines` (left join) |
| `product_id` / `product_name` / `product_category` | string | Product attributes |
| `total_units_produced` | long | Sum of `units_produced` |
| `total_ideal_units` | long | Sum of `ideal_units` |
| `total_run_minutes` / `total_downtime_minutes` / `total_planned_minutes` | double | Sum of run minutes per group |
| `total_production_runs` | long | Count of production runs |
| `output_vs_ideal_percentage` | double | `total_units_produced / total_ideal_units * 100`, rounded to 2 decimals; 0 when ideal units are 0 |

### gold_machine_performance (12 rows)

Production and performance per machine.

| Column | Type | Description |
| --- | --- | --- |
| `machine_id` / `machine_name` | string | Machine attributes |
| `factory_name` / `production_line` / `machine_type` | string | Machine attributes from `silver_machines` (left join) |
| `total_units_produced` / `total_ideal_units` | long | Aggregated units |
| `total_run_minutes` / `total_downtime_minutes` | double | Aggregated minutes |
| `total_production_runs` | long | Count of runs per machine |
| `machine_performance_percentage` | double | `total_units_produced / total_ideal_units * 100`, rounded to 2 decimals; 0 when ideal units are 0 |

### gold_quality_analysis (65 rows)

Quality and defects by product and defect type.

| Column | Type | Description |
| --- | --- | --- |
| `product_id` / `product_name` / `product_category` | string | Product attributes from `silver_production` (left join) |
| `defect_type` | string | Defect classification |
| `inspection_result` | string | Pass / Fail |
| `total_inspected_units` / `total_defective_units` / `total_good_units` | long | Aggregated units |
| `total_inspections` | long | Count of inspections |
| `defect_rate_percentage` | double | `total_defective_units / total_inspected_units * 100`, rounded to 2 decimals; 0 when inspected units are 0 |

### gold_downtime_analysis (144 rows)

Downtime by machine and reason.

| Column | Type | Description |
| --- | --- | --- |
| `machine_id` / `machine_name` / `factory_name` / `production_line` | string | Machine attributes from `silver_machines` (left join) |
| `downtime_reason` | string | Reason category |
| `maintenance_required` | boolean | Maintenance flag |
| `total_downtime_minutes` | double | Sum of event minutes |
| `total_downtime_events` | long | Count of downtime events |
