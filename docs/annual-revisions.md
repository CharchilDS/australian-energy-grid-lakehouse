# WEM annual revisions

The generated Silver job reads all Bronze price and demand snapshots. The historical sample notebooks remain unchanged.

- Each file must supply one distinct parseable extraction timestamp. Blank cells inherit the file timestamp. Malformed nonblank timestamps stop that feed.
- Each UTC dispatch interval uses the highest extraction timestamp that contains it. Missing intervals in a later file do not request deletion.
- Duplicate intervals inside one file fail validation. Copies across files at the latest timestamp must agree on all typed business values, including nullable failure reasons. The source path breaks equivalent ties.
- Updates require a newer timestamp and a change in business values. Unchanged rows keep the provenance of their last write. This timestamp is not a feed watermark. A missing target history, stale candidate or same-time correction stops the merge for review.
- The winning demand record must reconcile exactly or within the existing 0.01 MW tolerance. Price gaps remain unfilled.

Tests cover the SQL decisions offline using SQLite, translating Spark null-safe equality to SQLite IS. Test real timestamps, decimal casts and Delta writes in isolation before scheduling. Each Delta table commits separately. The backfill dates and existing checkpoints are unchanged.
