# sdp-data-quality-demo

Companion code for the Gambill Data YouTube video **Spark Declarative Pipelines, line by line**.

The video walks through a data quality pipeline for monthly health facility reports, in
Python with the SQL version beside it: bronze, silver with expectations, a quarantine
table, a gold materialized view and two aggregate checks. The code started as a demo for
a Databricks user group session (Nov 2026).

All data here is made up. The reports are fake DHIS2-style records with no real
facilities, districts or numbers. Run it on your own workspace, not on production systems.

## Files

1. `00_make_fake_dhis2_data.py`: notebook. Creates the schemas and a volume, then lands
   fake monthly reports as JSON. Run with `batch = 1` for the first load, then with
   `batch = 2` to show the pipeline reading only the new file.
2. `01_pipeline_dhis2_quality.py`: the pipeline in Python (`pyspark.pipelines`). This is
   the file the video goes through line by line.
3. `01_pipeline_dhis2_quality.sql`: the same pipeline in SQL. Use this or the Python
   file, not both.
4. `02_dqx_checks.py`: notebook. The same rules with DQX, the Databricks Labs library,
   which writes the reason a row failed onto the row and keeps the rules in YAML.
5. `scd2/`: a second example that keeps the history of org units with AUTO CDC and
   SCD Type 2. It has its own [README](scd2/README.md).

## Running it

You need a Databricks workspace with Unity Catalog and serverless pipelines.

1. Run `00_make_fake_dhis2_data.py` with `batch = 1`. The widgets default to catalogs
   named `bronze`, `silver` and `gold` and a schema named `dq_demo`. The pipeline files
   use those same names, so change them in both places if yours differ.
2. Create a pipeline with serverless on and one of the `01_pipeline_dhis2_quality` files
   as its source. Set the configuration key `source_path` to
   `/Volumes/bronze/dq_demo/raw/dhis2_monthly`.
3. Run the pipeline.
4. Run step 0 again with `batch = 2`, then run the pipeline again.
5. Optional: run `02_dqx_checks.py` to compare DQX with expectations.

## What the pipeline builds

| Table | What it holds |
|---|---|
| `bronze.dq_demo.dhis2_monthly_bronze` | The raw reports exactly as they arrived, loaded with Auto Loader |
| `silver.dq_demo.dhis2_monthly_silver` | Reports that passed the hard rules |
| `silver.dq_demo.dhis2_monthly_quarantine` | Reports that broke a hard rule |
| `gold.dq_demo.district_monthly_testing` | Testing totals and positivity by district and month |
| `gold.dq_demo.check_one_report_per_facility_month` | Warns when a facility reports the same month twice |
| `gold.dq_demo.check_nothing_lost` | Fails the update unless bronze equals silver plus quarantine |

The two `check_` tables are private materialized views. They exist inside the pipeline to
carry an expectation and are not published to the catalog.

## The planted problems

Step 0 plants five bad records in batch 1 so the rules have something to catch:

1. a report with no org unit
2. a negative number of tests
3. more positives than tests
4. a period in the future
5. the same facility and month reported twice

The first batch lands 125 rows in bronze: 120 clean reports plus these five. The first
three break a hard rule, so they are dropped from silver and show up in quarantine. The
future period stays in silver and is counted as a warning. The duplicate passes every
row-level rule, which is why the pipeline has an aggregate check for it.

## License

Apache License 2.0. See [LICENSE](LICENSE).
