# ============================================================
# MANUFACTURING PRODUCTION & QUALITY ANALYTICS
# BRONZE LAYER - AUTO LOADER + LAKEFLOW SDP
# ============================================================


# 1. IMPORT REQUIRED LIBRARIES

from pyspark import pipelines as dp

from pyspark.sql.functions import (
    col,
    current_timestamp
)


# 2. SOURCE CONFIGURATION

SOURCE_PATH = "/Volumes/manufacturing/manufacturing_schema/landing/"


# 3. GENERIC CSV READING FUNCTION USING AUTO LOADER

def read_csv(file_name):

    df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("pathGlobFilter", file_name)
        .load(SOURCE_PATH)
    )

    return df


# 4. ADD BRONZE METADATA COLUMNS

def add_bronze_metadata(df):

    # Apply all bronze metadata columns in a single pass
    return (
        df.withColumns({
            # Record ingestion timestamp
            "ingestion_timestamp": current_timestamp(),
            # Capture original source file path
            "source_file_name": col("_metadata.file_path")
        })
    )


# ============================================================
# 5. BRONZE TABLE 1 - MACHINES
# ============================================================

@dp.table(
    name="bronze_machines",
    comment="Raw machine master data ingested from machines.csv"
)
def bronze_machines():

    df = read_csv("machines.csv")

    return add_bronze_metadata(df)


# ============================================================
# 6. BRONZE TABLE 2 - PRODUCTION
# ============================================================

@dp.table(
    name="bronze_production",
    comment="Raw production records ingested from production.csv"
)
def bronze_production():

    df = read_csv("production.csv")

    return add_bronze_metadata(df)


# ============================================================
# 7. BRONZE TABLE 3 - QUALITY INSPECTIONS
# ============================================================

@dp.table(
    name="bronze_quality_inspections",
    comment="Raw quality inspection records ingested from quality_inspections.csv"
)
def bronze_quality_inspections():

    df = read_csv("quality_inspections.csv")

    return add_bronze_metadata(df)


# ============================================================
# 8. BRONZE TABLE 4 - MACHINE DOWNTIME
# ============================================================

@dp.table(
    name="bronze_machine_downtime",
    comment="Raw machine downtime records ingested from machine_downtime.csv"
)
def bronze_machine_downtime():

    df = read_csv("machine_downtime.csv")

    return add_bronze_metadata(df)
