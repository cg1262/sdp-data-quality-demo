# Data quality pipeline for monthly facility reports (fake DHIS2 data).
# Python translation of 01_pipeline_dhis2_quality.sql, written for the video.
# Pipeline settings: serverless on, configuration key source_path set to
# /Volumes/bronze_dev/dq_demo/raw/dhis2_monthly
# The environment variable below picks the catalogs: bronze_dev, silver_dev, gold_dev.
# It must match the environment widget in 00_make_fake_dhis2_data.py.

from pyspark import pipelines as dp
from pyspark.sql import functions as F
 
environment = "dev"
source_path = spark.conf.get("source_path")

@dp.table(
    name= f"bronze_{environment}.dq_demo.dhis2_monthly_bronze",
    comment="Raw facility monthly reports exactly as they arrived",
)
def dhis2_monthly_bronze():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaHints",
                "period STRING, hiv_tests_done INT, hiv_tests_positive INT")
        .load(source_path)
        .select(
            "*",
            F.col("_metadata.file_path").alias("source_file"),
            F.current_timestamp().alias("ingested_at"),
        )
    )


HARD_RULES = {
    "has_org_unit": "org_unit_uid IS NOT NULL",
    "tests_not_negative": "coalesce(hiv_tests_done, 0) >= 0",
    "positives_not_negative": "coalesce(hiv_tests_positive, 0) >= 0",
    "positives_within_tests":
        "coalesce(hiv_tests_positive, 0) <= coalesce(hiv_tests_done, 0)",
}

@dp.table(
    name= f"silver_{environment}.dq_demo.dhis2_monthly_silver",
    comment="Facility monthly reports that passed the hard rules",
)
@dp.expect_all_or_drop(HARD_RULES)
@dp.expect("period_not_in_future",
           "try_to_date(period, 'yyyyMM') <= current_date()")
def dhis2_monthly_silver():
    return (
        spark.readStream.table(f"bronze_{environment}.dq_demo.dhis2_monthly_bronze")
        .select("org_unit_uid", "org_unit_name", "district", "period",
                "hiv_tests_done", "hiv_tests_positive",
                "source_file", "ingested_at")
    )


QUARANTINE_FILTER = "NOT ({})".format(
    " AND ".join(f"({rule})" for rule in HARD_RULES.values())
)

@dp.table(
    name= f"silver_{environment}.dq_demo.dhis2_monthly_quarantine",
    comment="Reports that broke a hard rule, with the reason",
)
def dhis2_monthly_quarantine():
    reasons = [
        F.when(~F.expr(rule), F.lit(name))
        for name, rule in HARD_RULES.items()
    ]
    return (
        spark.readStream.table(f"bronze_{environment}.dq_demo.dhis2_monthly_bronze")
        .where(QUARANTINE_FILTER)
        .withColumn("failed_rules", F.concat_ws(", ", *reasons))
    )


@dp.materialized_view(
    name= f"gold_{environment}.dq_demo.district_monthly_testing",
    comment="HIV testing totals and positivity by district and month",
)
def district_monthly_testing():
    return (
        spark.read.table(f"silver_{environment}.dq_demo.dhis2_monthly_silver")
        .groupBy("district", "period")
        .agg(
            F.sum("hiv_tests_done").alias("tests_done"),
            F.sum("hiv_tests_positive").alias("tests_positive"),
        )
        .withColumn(
            "positivity_pct",
            F.expr("round(100 * tests_positive / nullif(tests_done, 0), 1)"),
        )
    )


@dp.materialized_view(
    name= f"gold_{environment}.dq_demo.check_one_report_per_facility_month",
    private=True,
)
@dp.expect("one_report_per_facility_month", "duplicate_keys = 0")
def check_one_report_per_facility_month():
    return (
        spark.read.table(f"silver_{environment}.dq_demo.dhis2_monthly_silver")
        .groupBy("org_unit_uid", "period")
        .agg(F.count("*").alias("reports"))
        .where("reports > 1")
        .agg(F.count("*").alias("duplicate_keys"))
    )


@dp.materialized_view(
    name=f"gold_{environment}.dq_demo.check_nothing_lost",
    private=True,
)
@dp.expect_or_fail("bronze_equals_silver_plus_quarantine",
                   "bronze_rows = silver_rows + quarantine_rows")
def check_nothing_lost():
    def row_count(table, alias):
        return spark.read.table(table).agg(F.count("*").alias(alias))

    return (
        row_count(f"bronze_{environment}.dq_demo.dhis2_monthly_bronze", "bronze_rows")
        .crossJoin(row_count(f"silver_{environment}.dq_demo.dhis2_monthly_silver", "silver_rows"))
        .crossJoin(row_count(f"silver_{environment}.dq_demo.dhis2_monthly_quarantine",
                             "quarantine_rows"))
    )
