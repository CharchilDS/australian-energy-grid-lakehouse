# WEM facility SCADA revisions

The generated Silver job resolves one signed MWh value per facility and UTC interval. Bronze retains the original publications, including overlapping JSON and ZIP files. The sample Phase 4 notebook still uses its historical insert-only merge.

| Input across publications | Silver action |
|---|---|
| Previously unseen facility and interval | Insert the most recently landed reading |
| Identical quantity in a different file | Keep the current Silver row and its original lineage |
| Newer file changes quantity | Update quantity and publication lineage together |
| Newest files tie and disagree | Stop before the SCADA merge |
| Repeated key within a source file | Stop before the SCADA merge |
| Bronze lacks a Silver key or would replace a different value with an older or equally dated one | Stop for review |

`source_modified_at` is the landing file modification time. A newly copied older publication could appear newer. Preserve immutable landing history. Omission from a later file does not delete earlier observations. This resolver expects the full Bronze history.

Reconciliation independently compares the latest Bronze quantity to Silver for every business key. It relies on Silver rejecting conflicting ties. The historical date window remains fixed.

Offline tests exercise selection and merge decisions using SQLite and compile the generated notebooks. Verify Spark metadata, decimal precision, Delta merge metrics and execution cost on isolated Databricks data before scheduling daily runs.
