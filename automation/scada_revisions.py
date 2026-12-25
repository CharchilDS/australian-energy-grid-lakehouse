"""Select one measurement per facility and UTC interval across ZIP and JSON."""

SCADA_SELECTION = """
WITH ranked AS (
    SELECT s.*,
           DENSE_RANK() OVER (
               PARTITION BY facility_code, dispatch_interval_utc
               ORDER BY source_modified_at DESC
           ) AS recency,
           COUNT(*) OVER (
               PARTITION BY facility_code, dispatch_interval_utc, source_file
           ) AS in_file
    FROM scada_candidates s
), checked AS (
    SELECT *,
           MAX(in_file) OVER (
               PARTITION BY facility_code, dispatch_interval_utc
           ) AS max_in_file,
           MIN(CASE WHEN recency = 1 THEN quantity_mwh END) OVER (
               PARTITION BY facility_code, dispatch_interval_utc
           ) AS low_qty,
           MAX(CASE WHEN recency = 1 THEN quantity_mwh END) OVER (
               PARTITION BY facility_code, dispatch_interval_utc
           ) AS high_qty,
           ROW_NUMBER() OVER (
               PARTITION BY facility_code, dispatch_interval_utc
               ORDER BY source_modified_at DESC, source_file, content_sha256, reading_index
           ) AS choice
    FROM ranked
)
SELECT *, CASE WHEN max_in_file > 1 OR low_qty <> high_qty
               THEN 1 ELSE 0 END AS conflict
FROM checked WHERE choice = 1
"""

SCADA_KEY = """
target.facility_code = source.facility_code
AND target.dispatch_interval_utc = source.dispatch_interval_utc
"""
SCADA_CHANGE = """
source.source_modified_at > target.source_modified_at
AND source.quantity_mwh <> target.quantity_mwh
"""
SCADA_INVALID = """
source.conflict = 1 OR source.source_file IS NULL
OR (target.quantity_mwh <> source.quantity_mwh
    AND target.source_modified_at >= source.source_modified_at)
"""


def merge_scada(spark, candidates, target_name):
    from delta.tables import DeltaTable

    # The generated notebook checks mandatory columns before reaching this function.
    if candidates.where("facility_code = '' OR publication_format NOT IN ('ZIP','JSON')").take(1):
        raise ValueError("Unexpected SCADA facility or publication format")
    candidates.createOrReplaceTempView("scada_candidates")
    checked = spark.sql(SCADA_SELECTION)
    target = DeltaTable.forName(spark, target_name)
    invalid = (checked.alias("source")
               .join(target.toDF().alias("target"),
                     ["facility_code", "dispatch_interval_utc"], "full_outer")
               .where(SCADA_INVALID))
    if invalid.take(1):
        raise ValueError("SCADA duplicate, ambiguous revision or missing/newer Silver history. "
                         "Inspect facility, interval and source file before retrying.")
    winners = checked.select(*candidates.columns)
    (target.alias("target")
     .merge(winners.alias("source"), SCADA_KEY)
     .whenMatchedUpdateAll(condition=SCADA_CHANGE)
     .whenNotMatchedInsertAll()
     .execute())
