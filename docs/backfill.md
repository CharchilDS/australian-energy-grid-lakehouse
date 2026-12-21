# Historical load through Silver

Use Windows PowerShell from the repository root with the existing .venv, Azure CLI and Databricks CLI. The active Azure subscription must contain adb-australian-energy-grid. Sign in with the same identity used in the project. This is a one-off run. Stop manual ingestion and overlapping jobs first.

Run `.\.venv\Scripts\python.exe automation\run.py --apply`. Without --apply the launcher only builds the three job notebooks in .backfill-run/bundle. The root databricks.yml is copied there. Run bundle commands in that generated directory. No API tokens are stored by the launcher.

1. Resolve the Azure workspace and use Azure CLI authentication. Validate the bundle and check access to the four existing Silver tables.
2. Fill missing files for January 2025, including both annual WA feeds. After successful inventory checks, fill the remaining slots from 1 January 2024 through 17 December 2026 inclusive. The end matches the original December snapshot. Existing nonempty blobs are skipped, including either ZIP or JSON for each SCADA day. Existing partial monthly and annual files are not refreshed. Inventory confirms presence only.
3. Deploy a single unscheduled serverless job. Bronze uses the five existing checkpoints and full directory discovery. Silver reuses the transformations and merge policies in the checked-in notebook exports. No table recreation or checkpoint reset. One Bronze retry, one concurrent run and a two-hour job timeout. The timeout is not a spending cap.
4. Check business keys, NEM coverage, every expected UTC demand and SCADA interval, and Bronze price retention. Price gaps are reported. This does not certify every facility operated every day or simulate corrections. Data beyond the snapshot can be ingested from the same landing folders.
5. The local report is .backfill-run/report-RUNID.json. Rerun the same command after interruption. Keep active.json in place to resume monitoring or recover a submission using its idempotency token. After terminal failure check the task URL and rerun after correcting the cause. Completed writes are not rolled back. After success another invocation starts a new paid job.

The original notebooks retain sample assertions. Do not run them manually during the job. The generated job depends on the named cell sections in the export. Rebuild and test after notebook changes. Conflicting revisions, null mandatory fields and unresolved demand discrepancies stop the run for review. Review source precision before introducing new feed formats.
