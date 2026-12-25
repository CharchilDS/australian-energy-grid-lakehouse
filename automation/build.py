"""Build a minimal deployment directory from the checked-in notebook exports."""
from datetime import date
import json
import base64
import zlib
from pathlib import Path
import shutil
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from backfill_missing import slots, REGIONS, FEEDS

START = date(2024, 1, 1)
END = date(2026, 12, 17)
PILOT = (date(2025, 1, 1), date(2025, 1, 31))
SEP = "\n\n# COMMAND ----------\n\n"
HERE = ROOT / "automation"


def cells(layer, prefix):
    path, = (ROOT / "src" / layer).glob(prefix + "_*.ipynb")
    return ["".join(c["source"]) for c in json.loads(path.read_bytes())["cells"]]


def before(s, marker):
    if marker not in s:
        raise ValueError(f"Notebook changed. Missing section boundary {marker}")
    return s.split(marker, 1)[0].strip()


def build(out, *, daily=False):
    out.mkdir(parents=True, exist_ok=True)
    if not daily:
        shutil.copyfile(ROOT / "databricks.yml", out / "databricks.yml")
    setup = """from pyspark.sql import functions as F
from pyspark.sql.window import Window
from functools import reduce
from datetime import date, timedelta
spark.conf.set("spark.sql.session.timeZone", "UTC")
def require(ok, message):
    if not ok:
        raise ValueError(message)
"""
    setup += f"start = date.fromisoformat('{START}')\n"
    if daily:
        setup += (HERE / "coverage_date.py").read_text(encoding="utf-8")
        setup += '\nend = coverage_date(dbutils.widgets.get("through_date"), start)\n'
    else:
        setup += f"end = date.fromisoformat('{END}')\n"
    def save(name, parts):
        content = "# Databricks notebook source\n" + SEP.join([setup] + parts) + "\n"
        for cell in content.split(SEP):
            compile(cell, name, "exec")
        (out / (name + ".py")).write_text(content, encoding="utf-8")

    def stream(code):
        # Force full discovery so older filenames are visible to existing checkpoints.
        return (before(code, "query.awaitTermination()") + "\nquery.awaitTermination()").replace(
            '.format("cloudFiles")', '.format("cloudFiles")\n    .option("cloudFiles.useIncrementalListing", "false")')
    bronze = [stream(cells("bronze", f"0{i}")[1]) for i in range(1, 4)]
    sc = cells("bronze", "04")
    bronze += [stream(sc[2]), before(sc[3], "source_root ="), stream(sc[4])]
    if daily:
        prefixes = {feed: spec[1] for feed, spec in FEEDS.items()}
        bronze.append((ROOT / "src/publications.py").read_text(encoding="utf-8"))
        plan = f"manifest = [names for names, _, _ in publications(start, end, {REGIONS!r}, {prefixes!r})]"
    else:
        manifest = [list(names) for names, _, _ in slots(START, END)]
        packed = base64.b64encode(zlib.compress(json.dumps(manifest).encode())).decode()
        plan = f"import base64, zlib, json\nmanifest = json.loads(zlib.decompress(base64.b64decode({packed!r})))"
    bronze.append(plan + "\n" + (HERE / "inventory.py").read_text())
    save("bronze", bronze)

    silver = ['''from delta.tables import DeltaTable
def check_rows(df):
    bad = reduce(lambda a,b: a | b, [F.col(c).isNull() for c in df.columns if c != "failure_reason"])
    require(not df.filter(bad).take(1), "Null mandatory Silver fields")
''']
    for i, transform, merge, frame in [(2,3,6,"df_nem_silver"), (3,5,8,"df_wem_prices_silver"),
                                      (4,3,6,"df_wem_demand_silver"), (5,4,7,"df_scada_silver")]:
        c = cells("silver", f"04_0{i}")
        init = before(c[0], {2:"# Inspect sample",3:"# Inspect source",4:"df_wem_demand_bronze.printSchema",5:"# Inspect schemas"}[i])
        silver.append(init.replace("# Databricks notebook source", ""))
        if i > 2:
            silver.append(before(c[1], {3:"# Generate quality",4:"demand_metrics = []",5:"# Profile each SCADA"}[i]))
        silver.append(before(c[transform], "# Inspect") + f"\ncheck_rows({frame})")
        merge_code = c[merge].split("# Display")[0].strip()
        if i == 2:
            silver.append((HERE / "nem_revisions.py").read_text(encoding="utf-8"))
            silver.append("df_nem_silver = resolve_nem(spark, df_nem_silver, silver_table)")
            # The helper orders the full Bronze history by landing time. Multiple
            # snapshots can share a Spark ingestion timestamp or arrive out of order.
            guard = "source.ingested_at > target.ingested_at\n    AND ("
            if merge_code.count(guard) != 1:
                raise ValueError("Review the NEM notebook MERGE guard before deploying.")
            merge_code = merge_code.replace(guard, "(").replace(
                "# Update only newer records with changed business values",
                "# Update changed measurements after resolving landing order")
        if i in (3, 4):
            if i == 3:
                silver.append((HERE / "annual_revisions.py").read_text(encoding="utf-8"))
            profile = {3: "df_wem_prices_profile", 4: "df_wem_demand_profile"}[i]
            merge_code = f"merge_annual(spark, {profile}, {frame}, silver_table)"
        if i == 5:
            # The historical sample notebook intentionally used insert-only SCADA.
            silver.append((HERE / "scada_revisions.py").read_text(encoding="utf-8"))
            merge_code = "merge_scada(spark, df_scada_silver, silver_table)"
        silver.append(merge_code)
    save("silver", silver)
    checks = (HERE / "checks.py").read_text()
    if daily:
        checks = before(checks, "dbutils.notebook.exit(")
        checks += "\n" + (HERE / "daily_checks.py").read_text(encoding="utf-8")
    save("reconcile", [checks])


if __name__ == "__main__":
    build(ROOT / ".backfill-run" / "bundle")
