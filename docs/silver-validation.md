# Phase 4 - Silver validation

Run the six Python notebooks in [src/silver](../src/silver) in numerical order on Azure Databricks with the Phase 3 Bronze tables available. Use a fresh session or run all cells from the top of each notebook. The notebooks share generic variable names. Steps 04_02 through 04_05 create and merge managed Delta tables in energy_prod.silver. Steps 04_01 and 04_06 are read-only.

## Recorded sample results - 21 December 2026

| Table | Business key | Rows |
|---|---|---:|
| nem_price_demand | region, settlement_time_utc, period_type | 54,144 |
| wem_market_clearing_prices | dispatch_interval_utc | 206,409 |
| wem_operational_demand | dispatch_interval_utc | 206,496 |
| wem_facility_scada_readings | facility_code, dispatch_interval_utc | 198,144 |

All 665,193 rows passed the key checks with zero null keys and zero duplicates within each table. Each unchanged rerun reported zero inserts, updates and deletes. The counts are sample baselines. Review the fixed assertions before onboarding additional periods.

- NEM covers NSW1, QLD1, SA1 and VIC1 for November 2024 and 1-17 December 2026. Settlement labels mark interval ends in fixed AEST. Use interval starts when assigning dates.
- WEM dispatch labels use AWST. Join WEM datasets on UTC dispatch time. The 87 demand intervals without prices were absent from the landed price files. Seven were in 2024 and 80 in 2026. Prices remain unfilled. All 3,608 flagged price records were retained.
- Demand plus signed withdrawal matched unscheduled demand exactly for 206,328 rows. The remaining 168 differences were -0.01 MW. The exported profiling cell now uses an explicit decimal scale for the tolerance. The counts came from the signed-difference check and Silver validation.
- Nine SCADA publications covered 1-2 November 2024 and 11-17 December 2026. All 2,592 distinct intervals matched both WEM tables. Aggregate to interval grain before joining market totals. Preserve signed MWh as DECIMAL(38,18).

## Revision handling and limits

The notebooks read full Bronze inputs and merge by business key. NEM stops on repeated source keys and uses ingestion time for changed values. WEM price and demand use extraction time as a provisional revision order and reject ties at the latest source timestamp. SCADA stops on repeated source keys or conflicting persisted quantities or hashes. The unchanged rerun tests did not exercise revised publications.

These results describe the Databricks runs before export. Saved cell outputs and workspace metadata were removed for Git. The corrected demand profiling expression requires a Databricks rerun to verify its displayed counts.
