# ============================================================
# MANUFACTURING PRODUCTION & QUALITY ANALYTICS
# GOLD LAYER - MANUFACTURING ANALYTICS
# ============================================================


# 1. IMPORT REQUIRED LIBRARIES

from pyspark import pipelines as dp

from pyspark.sql import functions as F


# ============================================================
# 2. GOLD DAILY PRODUCTION
# ============================================================

@dp.materialized_view(
    name="gold_daily_production",
    comment="Daily production analysis by factory, product and category"
)
def gold_daily_production():

    production = spark.read.table("silver_production")

    machines = spark.read.table("silver_machines")

    df = production.join(
        machines.select(
            "machine_id",
            "factory_id",
            "factory_name"
        ),
        on="machine_id",
        how="left"
    )

    return (
        df
        .groupBy(
            "production_date",
            "factory_id",
            "factory_name",
            "product_id",
            "product_name",
            "product_category"
        )
        .agg(
            F.sum("units_produced").alias("total_units_produced"),
            F.sum("ideal_units").alias("total_ideal_units"),
            F.sum("run_minutes").alias("total_run_minutes"),
            F.sum("downtime_minutes").alias("total_downtime_minutes"),
            F.sum("planned_minutes").alias("total_planned_minutes"),
            F.count("production_id").alias("total_production_runs")
        )
        .withColumn(
            "output_vs_ideal_percentage",
            F.when(
                F.col("total_ideal_units") > 0,
                F.round(
                    F.col("total_units_produced") /
                    F.col("total_ideal_units") * 100,
                    2
                )
            ).otherwise(0)
        )
    )


# ============================================================
# 3. GOLD MACHINE PERFORMANCE
# ============================================================

@dp.materialized_view(
    name="gold_machine_performance",
    comment="Machine-level production and performance analysis"
)
def gold_machine_performance():

    production = spark.read.table("silver_production")

    machines = spark.read.table("silver_machines")

    df = production.join(
        machines,
        on="machine_id",
        how="left"
    )

    return (
        df
        .groupBy(
            "machine_id",
            "machine_name",
            "factory_name",
            "production_line",
            "machine_type"
        )
        .agg(
            F.sum("units_produced").alias("total_units_produced"),
            F.sum("ideal_units").alias("total_ideal_units"),
            F.sum("run_minutes").alias("total_run_minutes"),
            F.sum("downtime_minutes").alias("total_downtime_minutes"),
            F.count("production_id").alias("total_production_runs")
        )
        .withColumn(
            "machine_performance_percentage",
            F.when(
                F.col("total_ideal_units") > 0,
                F.round(
                    F.col("total_units_produced") /
                    F.col("total_ideal_units") * 100,
                    2
                )
            ).otherwise(0)
        )
    )


# ============================================================
# 4. GOLD QUALITY ANALYSIS
# ============================================================

@dp.materialized_view(
    name="gold_quality_analysis",
    comment="Product quality and defect analysis"
)
def gold_quality_analysis():

    quality = spark.read.table("silver_quality_inspections")

    production = spark.read.table("silver_production")

    df = quality.join(
        production.select(
            "production_id",
            "product_id",
            "product_name",
            "product_category"
        ),
        on="production_id",
        how="left"
    )

    return (
        df
        .groupBy(
            "product_id",
            "product_name",
            "product_category",
            "defect_type",
            "inspection_result"
        )
        .agg(
            F.sum("inspected_units").alias("total_inspected_units"),
            F.sum("defective_units").alias("total_defective_units"),
            F.sum("good_units").alias("total_good_units"),
            F.count("inspection_id").alias("total_inspections")
        )
        .withColumn(
            "defect_rate_percentage",
            F.when(
                F.col("total_inspected_units") > 0,
                F.round(
                    F.col("total_defective_units") /
                    F.col("total_inspected_units") * 100,
                    2
                )
            ).otherwise(0)
        )
    )


# ============================================================
# 5. GOLD DOWNTIME ANALYSIS
# ============================================================

@dp.materialized_view(
    name="gold_downtime_analysis",
    comment="Downtime analysis by machine and reason"
)
def gold_downtime_analysis():

    downtime = spark.read.table("silver_machine_downtime")

    machines = spark.read.table("silver_machines")

    df = downtime.join(
        machines.select(
            "machine_id",
            "machine_name",
            "factory_name",
            "production_line"
        ),
        on="machine_id",
        how="left"
    )

    return (
        df
        .groupBy(
            "machine_id",
            "machine_name",
            "factory_name",
            "production_line",
            "downtime_reason",
            "maintenance_required"
        )
        .agg(
            F.sum("downtime_minutes").alias("total_downtime_minutes"),
            F.count("downtime_id").alias("total_downtime_events")
        )
    )
