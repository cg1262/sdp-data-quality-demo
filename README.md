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
   which writes the reason a row failed onto the row and keeps the rules in YAML. It reads
   the bronze table and writes its two result tables to the silver catalog.
5. `scd2/`: a second example that keeps the history of org units with AUTO CDC and
   SCD Type 2. It has its own [README](scd2/README.md).

## Running it

You need a Databricks workspace with Unity Catalog and serverless pipelines.

Every catalog name ends with an environment, so one workspace can hold `bronze_dev`,
`silver_dev` and `gold_dev` next to test or prod copies. The environment is `dev` unless
you change it, and it has to match in three places:

| Where | How it is set |
|---|---|
| The notebooks (`00_`, `02_` and `scd2/00_`) | The `environment` widget |
| `01_pipeline_dhis2_quality.py` | The line `environment = "dev"` near the top of the file |
| The SQL pipeline files | The pipeline configuration key `environment` |

The three catalogs must already exist. Step 0 creates the schema and the volume inside
them, not the catalogs.

1. Run `00_make_fake_dhis2_data.py` with `batch = 1`. With the default widgets it lands
   files in `/Volumes/bronze_dev/dq_demo/raw/dhis2_monthly`. The pipeline files use the
   same `bronze`, `silver`, `gold` and `dq_demo` names, so change them in both places
   if yours differ.
2. Create a pipeline with serverless on and one of the `01_pipeline_dhis2_quality` files
   as its source. Set the configuration key `source_path` to
   `/Volumes/bronze_dev/dq_demo/raw/dhis2_monthly`. For the SQL file, also set the
   configuration key `environment` to `dev`.
3. Run the pipeline.
4. Run step 0 again with `batch = 2`, then run the pipeline again.
5. Optional: run `02_dqx_checks.py` to compare DQX with expectations.

## What the pipeline builds

Table names below use the default `dev` environment.

| Table | What it holds |
|---|---|
| `bronze_dev.dq_demo.dhis2_monthly_bronze` | The raw reports exactly as they arrived, loaded with Auto Loader |
| `silver_dev.dq_demo.dhis2_monthly_silver` | Reports that passed the hard rules |
| `silver_dev.dq_demo.dhis2_monthly_quarantine` | Reports that broke a hard rule |
| `gold_dev.dq_demo.district_monthly_testing` | Testing totals and positivity by district and month |
| `gold_dev.dq_demo.check_one_report_per_facility_month` | Warns when a facility reports the same month twice |
| `gold_dev.dq_demo.check_nothing_lost` | Fails the update unless bronze equals silver plus quarantine |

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
