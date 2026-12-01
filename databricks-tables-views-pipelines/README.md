# Databricks tables, views and pipelines on one page

A small bookings platform for a holiday rental company, built on
`samples.wanderbricks`. A simulator sends booking changes into bronze. A live
pipeline keeps silver seconds behind for the dashboard's live operations page,
and a daily job builds the reports. Together they use each kind of Databricks table and view.

The [blog post](https://mloh.hashnode.dev/databricks-tables-views-pipelines-explained)
compares each type with plain SQL and says which ones I'd keep.

![One feed through bronze, silver and gold, with live and daily objects and who uses them](images/01-whole-picture.svg)

## What you get

- Bronze, silver and gold schemas.
- Managed tables, streaming tables, AUTO CDC (SCD type 1 and 2), materialized
  views, views, a metric view and a dynamic view.
- Two pipelines: `live`, kept running by the `live_feed` job, and `batch`, run
  by the `daily_refresh` job.
- A `Rental bookings` dashboard with a live operations page and a daily page.
- Data tests that fail the daily job if the data is late, duplicated, or live
  and batch disagree.

## Prerequisites

- A workspace with Unity Catalog, serverless compute, a SQL warehouse and
  `samples.wanderbricks`.
  [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition)
  has all of these.
- The [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install),
  logged in with `databricks auth login`.

## Deploy

```bash
export DATABRICKS_CONFIG_PROFILE=<your-profile>
export BUNDLE_VAR_warehouse_id=<warehouse-id>   # only if you have no "Serverless Starter Warehouse"

databricks bundle deploy
databricks bundle run setup
```

This deploys to `workspace.rental_bronze`, `rental_silver` and `rental_gold`.
Add `-t dev` to this and every later `bundle` command to get your own copy,
named `dev_<your-username>_rental_*`.
`setup` moves the sample's dates forward so the history ends today. Your
numbers depend on the day you run it.

## Run the live demo

Start the live pipeline, then the simulator:

```bash
databricks bundle deploy --var live_status=UNPAUSED
databricks bundle run simulate_feed
```

Open the `Rental bookings` dashboard and click refresh to see new numbers.
After five minutes the simulator sends a burst of cancellations for one
destination, which shows up as a spike. The simulator runs for 30 minutes.

The live pipeline costs compute until you stop it. Deploy again without
`--var live_status=UNPAUSED` to pause the job, then cancel the run that's
still going (this needs `jq`):

```bash
databricks bundle deploy
```

```bash
databricks jobs cancel-all-runs --job-id $(databricks bundle summary -o json | jq -r '.resources.jobs.live_feed.id')
```

Without `jq`, run `databricks bundle summary` and take the number after
`/jobs/` in the `live_feed` job URL.

## Run the daily job

```bash
databricks bundle run daily_refresh
```

It checks that silver is up to date, refreshes the batch pipeline, then runs
[tests/data_tests.sql](tests/data_tests.sql). Its 06:00 UTC schedule is paused.
To switch it on, deploy with `--var schedule_status=UNPAUSED`.

The simulator's unit tests run without a workspace:

```bash
uv run --no-project --with pytest python -m pytest tests/test_batches.py
```

## Look at the data

```sql
-- One booking's history
SELECT booking_id, status, total_amount, __START_AT, __END_AT
FROM workspace.rental_silver.booking_history
WHERE booking_id = 163
ORDER BY __START_AT;

-- The metric view
SELECT destination, MEASURE(bookings), MEASURE(revenue), MEASURE(cancellation_rate)
FROM workspace.rental_gold.booking_metrics
GROUP BY destination
ORDER BY 2 DESC;

-- Whether a refresh was incremental
SELECT timestamp, origin.flow_name, details:planning_information:technique_information
FROM event_log(TABLE(workspace.rental_gold.daily_booking_activity))
WHERE event_type = 'planning_information'
ORDER BY timestamp DESC;
```

## Troubleshooting

- `setup` fails while the live pipeline runs. Stop it first (see above),
  because a pipeline runs one update at a time.
- The spike doesn't stand out. Earlier bursts may still be in the last hour.
  Wait an hour, or run `databricks bundle destroy` and deploy again.
- The pipelines fail after you replace the bronze table. Run a full refresh:

  ```bash
  databricks bundle run live --full-refresh-all
  databricks bundle run batch --full-refresh-all
  ```

## Project layout

```text
databricks.yml     bundle, variables and targets
resources/         schemas, pipelines, jobs, dashboard
src/bronze/        first load of the history
src/feed/          the simulator
src/silver/        live pipeline, batch pipeline, views
src/gold/          batch pipeline, live views, views
src/dashboard/     dashboard definition
tests/             freshness check, data tests, simulator unit tests
images/            diagrams
```

## Clean up

```bash
databricks bundle destroy
```

This drops the schemas, pipelines, jobs and dashboard. If you deployed with
`-t dev`, also run `databricks bundle destroy -t dev`.
