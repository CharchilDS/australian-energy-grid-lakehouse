# Reconcile source paths after all five availableNow streams finish.
paths = set()
for table in ("nem_price_demand", "wem_market_clearing_prices", "wem_operational_demand",
              "wem_facility_scada_publications"):
    frame = spark.table("energy_prod.bronze." + table)
    if "_rescued_data" in frame.columns:
        require(not frame.where("_rescued_data IS NOT NULL").take(1), f"Rescued data in {table}")
    for r in frame.select("source_file").distinct().collect():
        path = r.source_file
        for market in ("nem", "wem"):
            prefix = f"/Volumes/energy_prod/bronze/{market}_landing/"
            if path.startswith(prefix):
                paths.add(market + "/" + path[len(prefix):])
missing = [names[0] for names in manifest if paths.isdisjoint(names)]
require(not missing, f"{len(missing)} publications absent in Bronze: {missing[:5]}")

keys = ["source_file", "content_sha256"]
pub = spark.table("energy_prod.bronze.wem_facility_scada_publications").groupBy(*keys).count()
read = spark.table("energy_prod.bronze.wem_facility_scada_readings").select(*keys).distinct()
require(not pub.filter("count <> 1").take(1), "Duplicate SCADA publications")
require(not read.join(pub, keys, "left_anti").take(1), "Orphan SCADA readings")
require(not pub.join(read, keys, "left_anti").take(1), "SCADA publication without readings")
print(f"Verified {len(manifest)} Bronze publication slots and SCADA lineage")
