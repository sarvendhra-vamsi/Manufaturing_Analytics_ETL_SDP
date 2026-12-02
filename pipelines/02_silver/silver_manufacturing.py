# ============================================================
# MANUFACTURING PRODUCTION & QUALITY ANALYTICS
# SILVER LAYER - CLEANSING AND VALIDATION
# ============================================================


# 1. IMPORT REQUIRED LIBRARIES

from pyspark import pipelines as dp

from pyspark.sql import functions as F

from pyspark.sql.window import Window


# 2. SHARED HELPER FUNCTIONS

# Trim leading and trailing spaces from the listed columns

def clean_text(df, columns):

    return df.withColumns({
        column_name: F.trim(F.col(column_name))
        for column_name in columns
    })


# Check each record against a list of rules.
# Adds validation_reason (all failed rules) and
# record_status (VALID or REJECTED).

def add_validation(df, rules):

    rejection_reasons = [
        F.when(
            ~condition,
            F.lit(reason)
        )
        for condition, reason in rules
    ]

    return (
        df
        .withColumn(
            "validation_reason",
            F.concat_ws("; ", *rejection_reasons)
        )
        .withColumn(
            "record_status",
            F.when(
                F.col("validation_reason") == "",
                F.lit("VALID")
            ).otherwise(F.lit("REJECTED"))
        )
    )


# Add duplicate_count: the number of records
# sharing the same business key

def add_duplicate_rule(df, key_column):

    duplicate_window = (
        Window
        .partitionBy(key_column)
    )

    return df.withColumn(
        "duplicate_count",
        F.count("*").over(duplicate_window)
    )


# Add rejected_timestamp to rejected records

def add_rejection_metadata(df):

    return (
        df
        .withColumn(
            "rejected_timestamp",
            F.current_timestamp()
        )
    )


# ============================================================
# 3. SILVER MACHINES
# ============================================================

@dp.materialized_view(
    name="silver_machines_validated",
    comment="Machine records with standardization and validation status"
)
def silver_machines_validated():

    df = spark.read.table("bronze_machines")

    df = clean_text(
        df,
        [
            "machine_id",
            "machine_name",
            "factory_id",
            "factory_name",
            "production_line",
            "machine_type",
            "machine_status"
        ]
    )

    df = (
        df
        .withColumns({
            "machine_name": F.initcap("machine_name"),
            "factory_name": F.initcap("factory_name"),
            "installation_date": F.to_date(
                "installation_date", "yyyy-MM-dd"
            ),
            "ideal_units_per_hour": F.col(
                "ideal_units_per_hour"
            ).cast("double")
        })
    )

    df = add_duplicate_rule(df, "machine_id")

    rules = [
        (
            F.col("machine_id").isNotNull() &
            (F.col("machine_id") != ""),
            "MISSING_MACHINE_ID"
        ),
        (
            F.col("machine_name").isNotNull() &
            (F.col("machine_name") != ""),
            "MISSING_MACHINE_NAME"
        ),
        (
            F.col("factory_id").isNotNull() &
            (F.col("factory_id") != ""),
            "MISSING_FACTORY_ID"
        ),
        (
            F.col("installation_date").isNotNull(),
            "INVALID_INSTALLATION_DATE"
        ),
        (
            F.col("ideal_units_per_hour").isNotNull() &
            (F.col("ideal_units_per_hour") >= 0),
            "INVALID_IDEAL_CAPACITY"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_MACHINE_ID"
        )
    ]

    return add_validation(df, rules)


@dp.materialized_view(
    name="silver_machines",
    comment="Valid machine master records"
)
def silver_machines():

    return (
        spark.read.table("silver_machines_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )


@dp.materialized_view(
    name="silver_machines_rejected",
    comment="Rejected machine records with validation reasons"
)
def silver_machines_rejected():

    df = (
        spark.read.table("silver_machines_validated")
        .filter(F.col("record_status") == "REJECTED")
    )

    return add_rejection_metadata(df)


# ============================================================
# 4. SILVER PRODUCTION
# ============================================================

@dp.materialized_view(
    name="silver_production_validated",
    comment="Production records with standardization and validation status"
)
def silver_production_validated():

    df = spark.read.table("bronze_production")

    df = clean_text(
        df,
        [
            "production_id",
            "machine_id",
            "product_id",
            "product_name",
            "product_category",
            "shift_name",
            "operator_id"
        ]
    )

    df = (
        df
        .withColumns({
            "product_name": F.initcap("product_name"),
            "product_category": F.initcap("product_category"),
            "shift_name": F.upper("shift_name"),
            "production_date": F.to_date(
                "production_date", "yyyy-MM-dd"
            ),
            "planned_minutes": F.col(
                "planned_minutes"
            ).cast("double"),
            "downtime_minutes": F.col(
                "downtime_minutes"
            ).cast("double"),
            "run_minutes": F.col(
                "run_minutes"
            ).cast("double"),
            "ideal_units": F.col(
                "ideal_units"
            ).cast("long"),
            "units_produced": F.col(
                "units_produced"
            ).cast("long"),
            "production_start": F.to_timestamp(
                "production_start",
                "yyyy-MM-dd HH:mm:ss"
            ),
            "production_end": F.to_timestamp(
                "production_end",
                "yyyy-MM-dd HH:mm:ss"
            )
        })
    )

    df = add_duplicate_rule(df, "production_id")

    rules = [
        (
            F.col("production_id").isNotNull() &
            (F.col("production_id") != ""),
            "MISSING_PRODUCTION_ID"
        ),
        (
            F.col("machine_id").isNotNull() &
            (F.col("machine_id") != ""),
            "MISSING_MACHINE_ID"
        ),
        (
            F.col("production_date").isNotNull(),
            "INVALID_PRODUCTION_DATE"
        ),
        (
            F.col("units_produced").isNotNull() &
            (F.col("units_produced") >= 0),
            "INVALID_UNITS_PRODUCED"
        ),
        (
            F.col("ideal_units").isNotNull() &
            (F.col("ideal_units") >= 0),
            "INVALID_IDEAL_UNITS"
        ),
        (
            F.col("planned_minutes").isNotNull() &
            (F.col("planned_minutes") >= 0) &
            F.col("run_minutes").isNotNull() &
            (F.col("run_minutes") >= 0) &
            F.col("downtime_minutes").isNotNull() &
            (F.col("downtime_minutes") >= 0),
            "INVALID_PRODUCTION_MINUTES"
        ),
        (
            F.col("production_start").isNotNull() &
            F.col("production_end").isNotNull(),
            "INVALID_PRODUCTION_TIMESTAMP"
        ),
        (
            F.col("production_end") > F.col("production_start"),
            "INVALID_PRODUCTION_DURATION"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_PRODUCTION_ID"
        )
    ]

    return add_validation(df, rules)


@dp.materialized_view(
    name="silver_production",
    comment="Valid production records"
)
def silver_production():

    return (
        spark.read.table("silver_production_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )


@dp.materialized_view(
    name="silver_production_rejected",
    comment="Rejected production records with validation reasons"
)
def silver_production_rejected():

    df = (
        spark.read.table("silver_production_validated")
        .filter(F.col("record_status") == "REJECTED")
    )

    return add_rejection_metadata(df)


# ============================================================
# 5. SILVER QUALITY INSPECTIONS
# ============================================================

@dp.materialized_view(
    name="silver_quality_inspections_validated",
    comment="Inspection records with standardization and validation status"
)
def silver_quality_inspections_validated():

    df = spark.read.table("bronze_quality_inspections")

    df = clean_text(
        df,
        [
            "inspection_id",
            "production_id",
            "defect_type",
            "inspector_id",
            "inspection_result"
        ]
    )

    df = (
        df
        .withColumns({
            "defect_type": F.initcap("defect_type"),
            "inspection_date": F.to_date(
                "inspection_date", "yyyy-MM-dd"
            ),
            "inspected_units": F.col(
                "inspected_units"
            ).cast("long"),
            "defective_units": F.col(
                "defective_units"
            ).cast("long"),
            "good_units": F.col(
                "good_units"
            ).cast("long")
        })
    )

    df = add_duplicate_rule(df, "inspection_id")

    rules = [
        (
            F.col("inspection_id").isNotNull() &
            (F.col("inspection_id") != ""),
            "MISSING_INSPECTION_ID"
        ),
        (
            F.col("production_id").isNotNull() &
            (F.col("production_id") != ""),
            "MISSING_PRODUCTION_ID"
        ),
        (
            F.col("inspection_date").isNotNull(),
            "INVALID_INSPECTION_DATE"
        ),
        (
            F.col("inspected_units").isNotNull() &
            (F.col("inspected_units") > 0),
            "INVALID_INSPECTED_UNITS"
        ),
        (
            F.col("defective_units").isNotNull() &
            (F.col("defective_units") >= 0) &
            F.col("good_units").isNotNull() &
            (F.col("good_units") >= 0),
            "INVALID_QUALITY_UNITS"
        ),
        (
            F.col("defective_units") <= F.col("inspected_units"),
            "DEFECTIVE_UNITS_EXCEED_INSPECTED"
        ),
        (
            F.col("inspected_units") ==
            (F.col("defective_units") + F.col("good_units")),
            "QUALITY_UNITS_MISMATCH"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_INSPECTION_ID"
        )
    ]

    return add_validation(df, rules)


@dp.materialized_view(
    name="silver_quality_inspections",
    comment="Valid quality inspection records"
)
def silver_quality_inspections():

    return (
        spark.read.table("silver_quality_inspections_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )


@dp.materialized_view(
    name="silver_quality_inspections_rejected",
    comment="Rejected inspection records with validation reasons"
)
def silver_quality_inspections_rejected():

    df = (
        spark.read.table("silver_quality_inspections_validated")
        .filter(F.col("record_status") == "REJECTED")
    )

    return add_rejection_metadata(df)


# ============================================================
# 6. SILVER MACHINE DOWNTIME
# ============================================================

@dp.materialized_view(
    name="silver_machine_downtime_validated",
    comment="Downtime records with standardization and validation status"
)
def silver_machine_downtime_validated():

    df = spark.read.table("bronze_machine_downtime")

    df = clean_text(
        df,
        [
            "downtime_id",
            "production_id",
            "machine_id",
            "downtime_reason",
            "maintenance_required"
        ]
    )

    df = (
        df
        .withColumns({
            "downtime_reason": F.initcap("downtime_reason"),
            "downtime_start": F.to_timestamp(
                "downtime_start",
                "yyyy-MM-dd HH:mm:ss"
            ),
            "downtime_end": F.to_timestamp(
                "downtime_end",
                "yyyy-MM-dd HH:mm:ss"
            ),
            "downtime_minutes": F.col(
                "downtime_minutes"
            ).cast("double"),
            "maintenance_required_normalized": F.lower(
                "maintenance_required"
            )
        })
        .withColumns({
            "maintenance_required": F.when(
                F.col("maintenance_required_normalized")
                .isin("yes", "true", "1"),
                F.lit(True)
            )
            .when(
                F.col("maintenance_required_normalized")
                .isin("no", "false", "0"),
                F.lit(False)
            )
            .otherwise(F.lit(None).cast("boolean"))
        })
    )

    df = add_duplicate_rule(df, "downtime_id")

    rules = [
        (
            F.col("downtime_id").isNotNull() &
            (F.col("downtime_id") != ""),
            "MISSING_DOWNTIME_ID"
        ),
        (
            F.col("machine_id").isNotNull() &
            (F.col("machine_id") != ""),
            "MISSING_MACHINE_ID"
        ),
        (
            F.col("downtime_start").isNotNull() &
            F.col("downtime_end").isNotNull(),
            "INVALID_DOWNTIME_TIMESTAMP"
        ),
        (
            F.col("downtime_end") > F.col("downtime_start"),
            "INVALID_DOWNTIME_DURATION"
        ),
        (
            F.col("downtime_minutes").isNotNull() &
            (F.col("downtime_minutes") >= 0),
            "INVALID_DOWNTIME_MINUTES"
        ),
        (
            F.col("maintenance_required").isNotNull(),
            "INVALID_MAINTENANCE_FLAG"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_DOWNTIME_ID"
        )
    ]

    return add_validation(df, rules)


@dp.materialized_view(
    name="silver_machine_downtime",
    comment="Valid machine downtime records"
)
def silver_machine_downtime():

    return (
        spark.read.table("silver_machine_downtime_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count",
            "maintenance_required_normalized"
        )
    )


@dp.materialized_view(
    name="silver_machine_downtime_rejected",
    comment="Rejected downtime records with validation reasons"
)
def silver_machine_downtime_rejected():

    df = (
        spark.read.table("silver_machine_downtime_validated")
        .filter(F.col("record_status") == "REJECTED")
    )

    return add_rejection_metadata(df)
