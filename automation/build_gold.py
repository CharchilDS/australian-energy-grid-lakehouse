"""Compile an offline Gold task from the versioned Phase 5 notebooks."""
from pathlib import Path

from build import HERE, ROOT, SEP, before, cells


def build_gold(out: Path):
    calendar, locations, market, energy, duck = [
        cells("gold", f"05_0{i}") for i in range(2, 7)
    ]
    helpers = (HERE / "gold_checks.py").read_text(encoding="utf-8")
    parts = [
        helpers, calendar[0],
        before(calendar[1], 'print(f"Date dimension populated'),
        before(calendar[2], 'print("Time dimension populated'),
        before(locations[0], 'spark.table("energy_prod.gold.dim_region")'),
        locations[1],
        before(locations[2], 'print("Facility dimension populated'),
        """validate_dimension("dim_date", date_dimension, "date_key", "calendar_date")
validate_dimension("dim_time", time_dimension, "time_key", "time_label")
validate_dimension("dim_region", region_df, "region_key", "region_code")
validate_dimension("dim_facility", facility_df, "facility_key", "facility_code")""",
        market[0], before(market[1], 'print("=== COMBINED MARKET DATA'),
        before(market[2], 'print("=== FACT TABLE PRE-WRITE'),
        energy[0], before(energy[1], 'print("Facility energy staging'),
        """check_market_sources(nem, wem_prices, wem_demand)
market_count = check_stage(fact_market, "region_key", nem.count() + wem_demand.count())
energy_count = check_stage(fact_facility, "facility_key", scada.count())""",
        before(market[3], "merge_result ="),
        before(energy[3], "merge_result ="),
        """merge_and_check("fact_market_intervals", market_merge_sql, fact_market, market_count)
merge_and_check("fact_facility_energy", facility_merge_sql, fact_facility, energy_count)""",
        duck[0],
        """check_daily_view()
dbutils.notebook.exit(json.dumps(report))""",
    ]
    content = "# Databricks notebook source\n" + SEP.join(parts) + "\n"
    for cell in content.split(SEP):
        compile(cell, "gold.py", "exec")
    if content.count("MERGE INTO energy_prod.gold.") != 6:
        raise ValueError("Review Gold notebook boundaries: expected six merges")
    out.mkdir(parents=True, exist_ok=True)
    (out / "gold.py").write_text(content, encoding="utf-8")


if __name__ == "__main__":
    preview = ROOT / ".backfill-run" / "gold-preview"
    build_gold(preview)
    print("Compiled Gold notebook locally:", preview / "gold.py")
    print("No Azure requests or deployments.")
