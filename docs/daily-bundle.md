# Daily Lakeflow bundle

Run `python automation/build_daily.py` at the repository root to compile four notebook tasks and a generated databricks.yml in `.backfill-run/daily/`. Add `--validate` to check the daily target using the Databricks CLI and current credentials. Neither command deploys, schedules or starts a run. The repository-root bundle remains the historical backfill.

Local validation discovers `adb-australian-energy-grid` in the selected Azure CLI subscription. It uses Azure CLI sign-in and an empty profile file for the child processes, checks identity, then runs strict bundle validation. Existing shell settings stay unchanged.

The daily job starts after external landing succeeds. The caller must supply `through_date` in YYYY-MM-DD format using the latest requested SWIS trading day. Select it once for the run. Before noon Perth time the latest permitted day is two days ago, otherwise yesterday. An empty or future date fails before ingestion. This date specifies required coverage, not a filter on the data read.

1. Bronze reuses the five Auto Loader checkpoints and checks expected source paths from 1 January 2024 through the requested day.
2. Silver resolves overlapping publications and merges measurements.
3. Reconciliation checks NEM regional coverage and the SWIS five-minute timeline. Missing demand, absent SCADA intervals, invalid demand or a final day with no prices block Gold. Individual price gaps remain reportable. A partially published price day can pass this check.
4. Gold merges the dimensions and facts, queries the existing Duck Curve view and returns validation metrics. The caller should advance its watermark only after the entire job succeeds.

Provision the tables and view with the original notebooks before the first daily run. Apply view definition changes separately as the view owner. The daily identity needs no ownership or schema creation privileges for this refresh.

This job shares production tables and checkpoints with the historical backfill. Do not overlap those jobs. The one-run limit applies only within the daily job. Validation failures do not roll back earlier Delta commits. Full-history checks may be expensive. Verify the workspace, identity grants, live rerun behaviour and cost before scheduling.
