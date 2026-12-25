import json
days = (end - start).days + 1
expected = days * 288
tables = {
    "nem_price_demand": ["region", "settlement_time_utc", "period_type"],
    "wem_market_clearing_prices": ["dispatch_interval_utc"],
    "wem_operational_demand": ["dispatch_interval_utc"],
    "wem_facility_scada_readings": ["facility_code", "dispatch_interval_utc"]
}
report = {}
frames = []
for name, keys in tables.items():
    df = spark.table("energy_prod.silver." + name)
    frames.append(df)
    metrics = df.agg(F.count("*").alias("rows"), F.countDistinct(*keys).alias("keys")).first()
    require(metrics.rows > 0 and metrics.rows == metrics["keys"], f"Missing or duplicate keys in {name}")
    report[name] = metrics.rows

nem, prices, demand, scada = frames
nem_counts = nem.filter(F.col("interval_date").between(start,end)).groupBy("region").agg(
    F.countDistinct("settlement_time_utc").alias("intervals")).collect()
report["nem_by_region"] = {r.region:r.intervals for r in nem_counts}
require(report["nem_by_region"] == dict.fromkeys(["NSW1","VIC1","SA1","QLD1"], expected),
        f"NEM interval coverage needs review: {nem_counts}")

key = "dispatch_interval_utc"
timeline = spark.range(expected).select(F.expr(
    f"timestampadd(MINUTE, CAST(id * 5 AS INT), TIMESTAMP '{start} 00:00:00')").alias(key))
coverage = (timeline.join(demand.select(key,"reconciliation_status"),key,"left")
    .join(prices.select(key,"energy_clearing_price"),key,"left")
    .join(scada.groupBy(key).count(),key,"left")
    .agg(F.count_if(F.col("reconciliation_status").isNull()).alias("missing_demand"),
         F.count_if(F.col("energy_clearing_price").isNull()).alias("missing_price"),
         F.count_if(F.col("count").isNull()).alias("missing_scada"),
         F.count_if(~F.col("reconciliation_status").isin("EXACT","WITHIN_TOLERANCE")).alias("bad_demand")))
report.update(coverage.first().asDict())
print(json.dumps(report, indent=2))
require(not any(report[k] for k in ("missing_demand","missing_scada","bad_demand")),
        "Review demand or SCADA coverage in run output")

# Compare all available WEM price intervals to Bronze, preserving genuine source gaps.
raw_prices = spark.table("energy_prod.bronze.wem_market_clearing_prices").select(
    F.to_utc_timestamp(F.try_to_timestamp(F.trim("dispatch_interval"), F.lit("dd/MM/yyyy HH:mm:ss")),
                       "+08:00").alias(key)).distinct()
require(not raw_prices.join(prices, key, "left_anti").take(1), "Price intervals lost in Silver")
# Archive and current publications may contain the same measurements.
# Recompute winning quantities independently of the Silver window selection.
raw = spark.table("energy_prod.bronze.wem_facility_scada_readings")
pub = spark.table("energy_prod.bronze.wem_facility_scada_publications").select(
    "source_file", "content_sha256", "source_modified_at")
keys = ["facility_code", key]
expected_scada = (raw.join(pub, ["source_file", "content_sha256"], "left")
    .select(F.upper(F.trim("facility_code")).alias("facility_code"),
            F.try_to_timestamp(F.trim("dispatch_interval"),
                               F.lit("yyyy-MM-dd'T'HH:mm:ssXXX")).alias(key),
            F.expr("try_cast(trim(quantity_mwh) AS DECIMAL(38,18))").alias("qty"),
            "source_modified_at")
    .groupBy(*keys)
    .agg(F.max_by("qty", "source_modified_at").alias("expected_qty"),
         F.count_if(F.col("source_modified_at").isNull() | F.col("qty").isNull()).alias("bad")))
wrong_scada = (expected_scada.join(scada.select(*keys, "quantity_mwh"), keys, "full_outer")
    .where("bad > 0 OR expected_qty IS NULL OR quantity_mwh IS NULL OR expected_qty <> quantity_mwh"))
require(not wrong_scada.take(1), "SCADA keys or signed quantities differ from latest Bronze history")
dbutils.notebook.exit(json.dumps(report))
