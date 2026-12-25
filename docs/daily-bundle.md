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

## Manual GitHub refresh

Use Actions > Manual lakehouse refresh > Run workflow on main. No schedule is enabled.
The workflow tests the checked-out code, signs in through Azure OIDC, checks the workspace identity and validates the daily bundle. Preview reads the last successful date and prints the proposed publication checks. It skips AEMO requests, uploads, deployment and compute.

Apply writes landing files and starts billable serverless compute. Check that the historical job is idle first. The CLI can detect only visible jobs and cannot lock out independent launches. The workflow tests for active jobs before landing and again before deployment. Do not run the historical launcher or original notebooks concurrently.

The initial coverage baseline is 17 December 2026. Only a missing watermark blob triggers this fallback. Later runs read landing/_control/daily/last-success.json outside both ingestion prefixes. Each run revisits at least seven days for revisions. Review gaps over 31 trading days separately. One timestamp determines the plan and requested coverage. A missing source stops deployment, while already uploaded files remain available for a retry. Source availability alone cannot establish interval coverage.

After a successful deployment the runner passes through_date to the daily job. It prints the Databricks run link and checks the four task results, the reported date, Silver to Gold counts and Duck Curve output before saving the reports and watermark in one conditional blob write. A conflicting write fails. On cancellation, timeout or a failed write, inspect the remote job and the last successful date before starting a new dispatch. GitHub cancellation does not guarantee that remote compute stopped. Apply rejects re-runs of the same GitHub dispatch.
