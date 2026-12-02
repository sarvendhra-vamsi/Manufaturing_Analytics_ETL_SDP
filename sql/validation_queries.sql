-- ============================================================
-- MANUFACTURING PRODUCTION & QUALITY ANALYTICS
-- VALIDATION QUERIES
-- ============================================================
-- Run against catalog `manufacturing` after a pipeline refresh.
-- Mirrors the manufacturing_validation notebook: row counts,
-- Bronze = Valid + Rejected reconciliation, and Gold vs Silver
-- reconciliation.

-- ============================================================
-- 1. TABLE ROW COUNTS
-- ============================================================

SELECT 'bronze_machines' AS table_name, COUNT(*) AS row_count FROM manufacturing.default.bronze_machines
UNION ALL SELECT 'bronze_production', COUNT(*) FROM manufacturing.default.bronze_production
UNION ALL SELECT 'bronze_quality_inspections', COUNT(*) FROM manufacturing.default.bronze_quality_inspections
UNION ALL SELECT 'bronze_machine_downtime', COUNT(*) FROM manufacturing.default.bronze_machine_downtime
UNION ALL SELECT 'silver_machines', COUNT(*) FROM manufacturing.default.silver_machines
UNION ALL SELECT 'silver_machines_rejected', COUNT(*) FROM manufacturing.default.silver_machines_rejected
UNION ALL SELECT 'silver_production', COUNT(*) FROM manufacturing.default.silver_production
UNION ALL SELECT 'silver_production_rejected', COUNT(*) FROM manufacturing.default.silver_production_rejected
UNION ALL SELECT 'silver_quality_inspections', COUNT(*) FROM manufacturing.default.silver_quality_inspections
UNION ALL SELECT 'silver_quality_inspections_rejected', COUNT(*) FROM manufacturing.default.silver_quality_inspections_rejected
UNION ALL SELECT 'silver_machine_downtime', COUNT(*) FROM manufacturing.default.silver_machine_downtime
UNION ALL SELECT 'silver_machine_downtime_rejected', COUNT(*) FROM manufacturing.default.silver_machine_downtime_rejected
UNION ALL SELECT 'gold_daily_production', COUNT(*) FROM manufacturing.default.gold_daily_production
UNION ALL SELECT 'gold_machine_performance', COUNT(*) FROM manufacturing.default.gold_machine_performance
UNION ALL SELECT 'gold_quality_analysis', COUNT(*) FROM manufacturing.default.gold_quality_analysis
UNION ALL SELECT 'gold_downtime_analysis', COUNT(*) FROM manufacturing.default.gold_downtime_analysis;

-- ============================================================
-- 2. RECONCILIATION: BRONZE = VALID + REJECTED
-- ============================================================

SELECT
  source,
  bronze_rows,
  valid_rows,
  rejected_rows,
  CASE WHEN bronze_rows = valid_rows + rejected_rows
       THEN 'PASS' ELSE 'FAIL' END AS reconciliation_status
FROM (
  SELECT 'machines' AS source,
         (SELECT COUNT(*) FROM manufacturing.default.bronze_machines) AS bronze_rows,
         (SELECT COUNT(*) FROM manufacturing.default.silver_machines) AS valid_rows,
         (SELECT COUNT(*) FROM manufacturing.default.silver_machines_rejected) AS rejected_rows
  UNION ALL
  SELECT 'production',
         (SELECT COUNT(*) FROM manufacturing.default.bronze_production),
         (SELECT COUNT(*) FROM manufacturing.default.silver_production),
         (SELECT COUNT(*) FROM manufacturing.default.silver_production_rejected)
  UNION ALL
  SELECT 'quality_inspections',
         (SELECT COUNT(*) FROM manufacturing.default.bronze_quality_inspections),
         (SELECT COUNT(*) FROM manufacturing.default.silver_quality_inspections),
         (SELECT COUNT(*) FROM manufacturing.default.silver_quality_inspections_rejected)
  UNION ALL
  SELECT 'machine_downtime',
         (SELECT COUNT(*) FROM manufacturing.default.bronze_machine_downtime),
         (SELECT COUNT(*) FROM manufacturing.default.silver_machine_downtime),
         (SELECT COUNT(*) FROM manufacturing.default.silver_machine_downtime_rejected)
);

-- ============================================================
-- 3. REJECTION REASONS
-- ============================================================

SELECT 'machine_downtime' AS source, validation_reason, COUNT(*) AS rejected_records
FROM manufacturing.default.silver_machine_downtime_rejected
GROUP BY validation_reason
UNION ALL
SELECT 'production', validation_reason, COUNT(*)
FROM manufacturing.default.silver_production_rejected
GROUP BY validation_reason
UNION ALL
SELECT 'quality_inspections', validation_reason, COUNT(*)
FROM manufacturing.default.silver_quality_inspections_rejected
GROUP BY validation_reason
UNION ALL
SELECT 'machines', validation_reason, COUNT(*)
FROM manufacturing.default.silver_machines_rejected
GROUP BY validation_reason;

-- ============================================================
-- 4. RECONCILIATION: GOLD TOTALS MATCH SILVER
-- ============================================================

SELECT
  (SELECT SUM(units_produced) FROM manufacturing.default.silver_production)
    AS silver_units_produced,
  (SELECT SUM(total_units_produced) FROM manufacturing.default.gold_daily_production)
    AS gold_units_produced,
  CASE WHEN (SELECT SUM(units_produced) FROM manufacturing.default.silver_production)
            = (SELECT SUM(total_units_produced) FROM manufacturing.default.gold_daily_production)
       THEN 'PASS' ELSE 'FAIL' END AS production_reconciliation,
  (SELECT SUM(defective_units) FROM manufacturing.default.silver_quality_inspections)
    AS silver_defective_units,
  (SELECT SUM(total_defective_units) FROM manufacturing.default.gold_quality_analysis)
    AS gold_defective_units,
  CASE WHEN (SELECT SUM(defective_units) FROM manufacturing.default.silver_quality_inspections)
            = (SELECT SUM(total_defective_units) FROM manufacturing.default.gold_quality_analysis)
       THEN 'PASS' ELSE 'FAIL' END AS defective_reconciliation,
  (SELECT SUM(good_units) FROM manufacturing.default.silver_quality_inspections)
    AS silver_good_units,
  (SELECT SUM(total_good_units) FROM manufacturing.default.gold_quality_analysis)
    AS gold_good_units,
  CASE WHEN (SELECT SUM(good_units) FROM manufacturing.default.silver_quality_inspections)
            = (SELECT SUM(total_good_units) FROM manufacturing.default.gold_quality_analysis)
       THEN 'PASS' ELSE 'FAIL' END AS good_units_reconciliation;

-- ============================================================
-- 5. BUSINESS SUMMARY CHECKS
-- ============================================================

-- Output vs ideal across all factories
SELECT
  ROUND(SUM(total_units_produced) / SUM(total_ideal_units) * 100, 2) AS overall_output_vs_ideal_pct
FROM manufacturing.default.gold_daily_production;

-- Defect rate across all inspections
SELECT
  ROUND(SUM(total_defective_units) / SUM(total_inspected_units) * 100, 2) AS overall_defect_rate_pct
FROM manufacturing.default.gold_quality_analysis;
