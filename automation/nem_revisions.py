"""NEM snapshot selection for the generated Silver notebook."""

NEM_SELECTION = """
WITH ranked AS (
    SELECT n.*, m.landed_at,
           DENSE_RANK() OVER (
               PARTITION BY region, settlement_time_utc, period_type
               ORDER BY m.landed_at DESC
           ) AS recency
    FROM nem_candidates n
    JOIN nem_landing_times m ON n.source_file = m.source_file
), latest AS (
    SELECT *,
           MIN(total_demand_mw) OVER (PARTITION BY region, settlement_time_utc, period_type) AS min_mw,
           MIN(rrp_aud_per_mwh) OVER (PARTITION BY region, settlement_time_utc, period_type) AS min_price,
           MAX(total_demand_mw) OVER (PARTITION BY region, settlement_time_utc, period_type) AS max_mw,
           MAX(rrp_aud_per_mwh) OVER (PARTITION BY region, settlement_time_utc, period_type) AS max_price,
           ROW_NUMBER() OVER (
               PARTITION BY region, settlement_time_utc, period_type
               ORDER BY source_file, ingested_at DESC
           ) AS choice
    FROM ranked WHERE recency = 1
)
SELECT *, CASE WHEN min_mw <> max_mw OR min_price <> max_price THEN 1 ELSE 0 END AS conflict
FROM latest WHERE choice = 1
"""


# binaryFile can prepend dbfs: to the Unity Catalog path recorded by Auto Loader.
NEM_DBFS_PREFIX = r"^dbfs:(?=/Volumes/energy_prod/bronze/nem_landing/)"


def resolve_nem(spark, candidates, target):
    from pyspark.sql import functions as F

    keys = ["region", "settlement_time_utc", "period_type"]
    # Read only path and modification time. No changes to Bronze or checkpoints.
    times = (spark.read.format("binaryFile")
             .option("recursiveFileLookup", "true")
             .option("pathGlobFilter", "*.[cC][sS][vV]")
             .load("/Volumes/energy_prod/bronze/nem_landing")
             .select(F.regexp_replace(F.col("_metadata.file_path"), NEM_DBFS_PREFIX, "").alias("source_file"),
                     F.col("modificationTime").alias("landed_at")))
    required = candidates.select("source_file").distinct()
    missing = required.join(times.where("landed_at IS NOT NULL"), "source_file", "left_anti")
    sample = missing.take(3)
    if sample:
        raise ValueError(f"NEM landing metadata missing for Bronze paths: {[r.source_file for r in sample]}")
    if times.groupBy("source_file").count().where("count > 1").take(1):
        raise ValueError("Multiple NEM landing records map to the same Bronze path.")
    if candidates.groupBy(*keys, "source_file").count().where("count > 1").take(1):
        raise ValueError("Duplicate NEM interval within one file. Check Bronze before merging.")
    if candidates.where("period_type <> 'TRADE' OR region NOT IN ('NSW1','VIC1','SA1','QLD1')").take(1):
        raise ValueError("Unexpected NEM region or period type. Review Gold grain.")
    # A changed value can replace Silver only while its previous source is still
    # represented in the immutable Bronze history used for this selection.
    lineage = keys + ["source_file", "total_demand_mw", "rrp_aud_per_mwh"]
    if spark.table(target).join(candidates, lineage, "left_anti").take(1):
        raise ValueError("NEM Silver contains measurements absent from Bronze. Refusing rollback.")
    candidates.createOrReplaceTempView("nem_candidates")
    times.createOrReplaceTempView("nem_landing_times")
    chosen = spark.sql(NEM_SELECTION)
    if chosen.where("conflict = 1").take(1):
        raise ValueError("Latest NEM files disagree at the same landing time. Resolve before MERGE.")
    return chosen.select(*candidates.columns)
