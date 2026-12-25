"""Annual WEM snapshots. Embedded in the generated Silver notebook."""

ANNUAL_FIELDS = {
    "energy_prod.silver.wem_market_clearing_prices": (
        "energy_clearing_price", "contingency_raise_clearing_price",
        "contingency_lower_clearing_price", "regulation_raise_clearing_price",
        "regulation_lower_clearing_price", "rocof_clearing_price",
        "failure_reason", "has_market_failure",
    ),
    "energy_prod.silver.wem_operational_demand": (
        "operational_demand_mw", "unscheduled_operational_demand_mw",
        "operational_withdrawal_mw", "reconciliation_difference_mw",
        "reconciliation_status",
    ),
}

ANNUAL_METADATA = """
SELECT source_file FROM annual_profile
GROUP BY source_file
HAVING COUNT(DISTINCT parsed_extracted_at) <> 1
    OR SUM(CASE WHEN TRIM(extracted_at) <> '' AND parsed_extracted_at IS NULL
                THEN 1 ELSE 0 END) > 0
"""


def annual_selection(table):
    fields = ", ".join(ANNUAL_FIELDS[table])
    # Compare whole typed payloads, including nullable failure reasons. Paths
    # only break ties when every newest observation agrees.
    return f"""
    WITH ranked AS (
        SELECT c.*,
            COUNT(*) OVER (PARTITION BY dispatch_interval_utc, source_file) AS file_rows,
            DENSE_RANK() OVER (PARTITION BY dispatch_interval_utc
                ORDER BY publication_extracted_at DESC, {fields}) AS value_rank,
            MAX(publication_extracted_at) OVER (PARTITION BY dispatch_interval_utc) AS newest
        FROM annual_candidates c
    ), checked AS (
        SELECT *,
            MAX(file_rows) OVER (PARTITION BY dispatch_interval_utc) AS max_file_rows,
            MAX(CASE WHEN publication_extracted_at = newest THEN value_rank END)
                OVER (PARTITION BY dispatch_interval_utc) AS latest_variants,
            ROW_NUMBER() OVER (PARTITION BY dispatch_interval_utc
                ORDER BY publication_extracted_at DESC, source_file) AS choice
        FROM ranked
    )
    SELECT * FROM checked WHERE choice = 1
    """


def annual_changed(table):
    return " OR ".join(f"NOT (source.{c} <=> target.{c})" for c in ANNUAL_FIELDS[table])


def annual_conditions(table):
    changed = annual_changed(table)
    invalid = f"""
        source.source_file IS NULL OR source.max_file_rows > 1 OR source.latest_variants > 1
        OR target.publication_extracted_at > source.publication_extracted_at
        OR (target.publication_extracted_at = source.publication_extracted_at AND ({changed}))
    """
    if "reconciliation_status" in ANNUAL_FIELDS[table]:
        invalid += " OR source.reconciliation_status NOT IN ('EXACT','WITHIN_TOLERANCE')"
    return invalid, f"source.publication_extracted_at > target.publication_extracted_at AND ({changed})"


def merge_annual(spark, profile, candidates, table):
    from delta.tables import DeltaTable

    profile.createOrReplaceTempView("annual_profile")
    if spark.sql(ANNUAL_METADATA).take(1):
        raise ValueError(f"{table}: malformed, absent or ambiguous extraction timestamp")
    candidates.createOrReplaceTempView("annual_candidates")
    checked = spark.sql(annual_selection(table))
    target = DeltaTable.forName(spark, table)
    invalid, update = annual_conditions(table)
    failures = (checked.alias("source")
                .join(target.toDF().alias("target"), "dispatch_interval_utc", "full_outer")
                .where(invalid).select("dispatch_interval_utc").take(1))
    if failures:
        raise ValueError(f"{table}: duplicate, conflicting or stale history, or invalid demand "
                         f"at {failures[0][0]}. Review Bronze before retrying.")
    latest = checked.select(*candidates.columns)
    (target.alias("target")
     .merge(latest.alias("source"), "target.dispatch_interval_utc = source.dispatch_interval_utc")
     .whenMatchedUpdateAll(condition=update)
     .whenNotMatchedInsertAll()
     .execute())
