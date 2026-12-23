# Gold validation and Duck Curve analysis

The historical run reconciled **24,202,656 fact rows** against Silver across five regions. The four dimensions contain 1,468 rows. The daily view returns 5,410 region-days.

![Average five-minute demand profiles for SA, SWIS, Victoria, Queensland and NSW](assets/duck-curve.png)

## Reproduce the checks

Use the [Gold notebooks](../src/gold/) in numerical order in Azure Databricks with the historical Silver tables available. Notebook 01 profiles Silver, 02 and 03 build dimensions, 04 and 05 merge the facts, 06 defines the analytical view and plots demand, and 07 reconciles the results. The fixed assertions describe the historical snapshot through 17 December 2026. Recalculate them before processing later publications.

| Object under energy_prod.gold | Rows | Grain |
|---|---:|---|
| dim_date | 1,096 | Calendar day across 2024–2026 |
| dim_time | 288 | Five-minute local time slot |
| dim_region | 5 | Market region |
| dim_facility | 79 | Observed SWIS facility |
| fact_market_intervals | 1,558,080 | Region and UTC interval start |
| fact_facility_energy | 22,644,576 | Facility and UTC interval start |
| vw_daily_duck_curve | 5,410 | Region and eligible market-local date |

## What reconciled

- All market measurements matched in both directions. The 311,527 WEM price records enrich demand rows through a left join. All 89 missing prices remain null. No price flags were inconsistent.
- All 22,644,576 facility measurements matched on facility, UTC interval and signed MWh. No extra or missing measurements were found.
- Both facts had zero incorrect local date or time mappings. Unchanged reruns of both fact merges inserted, updated and deleted zero rows.

## What the curves show

South Australia had the highest mean daily relative depth at 69.66%, followed by SWIS at 49.62%. NSW had the largest mean absolute depth at 3,697.79 MW. The NEM series measures total demand in fixed AEST and the SWIS series measures operational demand in AWST. The profiles alone cannot establish how much rooftop solar contributed.

Daily depth is the evening maximum from 16:00 to before 21:00 minus the midday minimum from 10:00 to before 15:00. Relative depth divides that difference by the evening maximum. Both windows require 60 readings. The evening ramp is the largest signed change over an exact hour with both endpoints inside the evening window.

The chart uses complete 288-interval days and marks extrema of the average profile. The daily view takes extrema first, so the two measures can differ. SWIS on 1 January 2024 qualifies for the daily view despite missing early hours. The 18 December 2026 boundary has neither window. Ten region-days had incomplete price windows and were excluded from the reported mean price spreads. Midday negative-price frequency uses valid price intervals only.
