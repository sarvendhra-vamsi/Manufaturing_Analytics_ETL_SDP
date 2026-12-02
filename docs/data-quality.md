# Data Quality — Manufacturing Production & Quality Analytics

## Validation Framework

Every source is standardized and validated in silver using a shared, declarative rule framework:

* All string columns are trimmed of leading/trailing whitespace.
* Each source has a set of validation rules evaluated per record.
* Every failed rule appends a reason code to `validation_reason` (multiple reasons separated by `; `).
* Records with at least one failed rule get `record_status = REJECTED`; all others get `VALID`.
* Each source produces three silver views: `<source>_validated`, `<source>` (valid), and `<source>_rejected` (quarantined with reasons and `rejected_timestamp`).
* Duplicate detection uses a window count over the business key (`duplicate_count`); any record whose key appears more than once is rejected.
* Gold aggregates read only the valid silver views, so quarantined records never reach the analytics layer.

## Validation Rules by Source

### machines

| Rule | Rejection code |
| --- | --- |
| `machine_id` not null and not empty | `MISSING_MACHINE_ID` |
| `machine_name` not null and not empty | `MISSING_MACHINE_NAME` |
| `factory_id` not null and not empty | `MISSING_FACTORY_ID` |
| `installation_date` parses to a valid date | `INVALID_INSTALLATION_DATE` |
| `ideal_units_per_hour` not null and `>= 0` | `INVALID_IDEAL_CAPACITY` |
| `machine_id` unique | `DUPLICATE_MACHINE_ID` |

### production

| Rule | Rejection code |
| --- | --- |
| `production_id` not null and not empty | `MISSING_PRODUCTION_ID` |
| `machine_id` not null and not empty | `MISSING_MACHINE_ID` |
| `production_date` parses to a valid date | `INVALID_PRODUCTION_DATE` |
| `units_produced` not null and `>= 0` | `INVALID_UNITS_PRODUCED` |
| `ideal_units` not null and `>= 0` | `INVALID_IDEAL_UNITS` |
| `planned_minutes`, `run_minutes`, `downtime_minutes` not null and `>= 0` | `INVALID_PRODUCTION_MINUTES` |
| `production_start` and `production_end` both parse | `INVALID_PRODUCTION_TIMESTAMP` |
| `production_end` > `production_start` | `INVALID_PRODUCTION_DURATION` |
| `production_id` unique | `DUPLICATE_PRODUCTION_ID` |

### quality_inspections

| Rule | Rejection code |
| --- | --- |
| `inspection_id` not null and not empty | `MISSING_INSPECTION_ID` |
| `production_id` not null and not empty | `MISSING_PRODUCTION_ID` |
| `inspection_date` parses to a valid date | `INVALID_INSPECTION_DATE` |
| `inspected_units` not null and `> 0` | `INVALID_INSPECTED_UNITS` |
| `defective_units` and `good_units` not null and `>= 0` | `INVALID_QUALITY_UNITS` |
| `defective_units` `<=` `inspected_units` | `DEFECTIVE_UNITS_EXCEED_INSPECTED` |
| `inspected_units` = `defective_units` + `good_units` | `QUALITY_UNITS_MISMATCH` |
| `inspection_id` unique | `DUPLICATE_INSPECTION_ID` |

### machine_downtime

| Rule | Rejection code |
| --- | --- |
| `downtime_id` not null and not empty | `MISSING_DOWNTIME_ID` |
| `machine_id` not null and not empty | `MISSING_MACHINE_ID` |
| `downtime_start` and `downtime_end` both parse | `INVALID_DOWNTIME_TIMESTAMP` |
| `downtime_end` > `downtime_start` | `INVALID_DOWNTIME_DURATION` |
| `downtime_minutes` not null and `>= 0` | `INVALID_DOWNTIME_MINUTES` |
| `maintenance_required` normalizes to a boolean | `INVALID_MAINTENANCE_FLAG` |
| `downtime_id` unique | `DUPLICATE_DOWNTIME_ID` |

## Reconciliation Results

Bronze = Valid + Rejected holds for every source:

| Source | Bronze | Valid | Rejected | Status |
| --- | --- | --- | --- | --- |
| machines | 12 | 12 | 0 | PASS |
| production | 1,000 | 1,000 | 0 | PASS |
| quality_inspections | 1,000 | 1,000 | 0 | PASS |
| machine_downtime | 1,266 | 1,264 | 2 | PASS |

The two rejected downtime records fail `INVALID_DOWNTIME_DURATION` (`downtime_end` is not after `downtime_start`).

Gold aggregates reconcile exactly against silver:

| Measure | Silver | Gold | Status |
| --- | --- | --- | --- |
| Units produced | 629,925 | 629,925 | PASS |
| Defective units | 18,574 | 18,574 | PASS |
| Good units | 611,351 | 611,351 | PASS |

## Review Points

* Gold joins to `silver_machines` are left joins, so a production or downtime record for an unknown machine still flows to gold (with null machine attributes) instead of being dropped.
* Ratio columns (`output_vs_ideal_percentage`, `machine_performance_percentage`, `defect_rate_percentage`) guard against division by zero and return 0 when the denominator is 0.
* Bronze columns are ingested as strings (`cloudFiles.inferColumnTypes = false`); type casting happens only in silver, so bronze always reflects the source file exactly.
