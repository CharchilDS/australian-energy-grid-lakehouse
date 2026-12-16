# AEMO source exploration

|Source and sample|What one observation represents|Evidence from the sample|
|-|-|-|
|NEM price and demand, VIC1, November 2024|One region for one five-minute interval|All 8,640 expected interval-ending timestamps appeared exactly once.|
|WA facility SCADA, 1 November 2024 archive|One facility for one dispatch interval|71 facilities across 288 distinct interval labels produced 20,448 unique facility-and-interval pairs.|
|WA market-clearing prices, 2024 archive|Market prices for a dispatch interval, with a separate column for each service|Exactly one row matched 01/11/2024 08:00:00. Its Energy Clearing Price was 45.31 AUD/MWh and its Failure Reason was blank.|

## WA measurement units

AEMO defines Facility SCADA quantity as energy over the dispatch interval, in MWh.
For a five-minute interval, average power in MW equals quantity in MWh multiplied by 12.
The ALBANY\_WF1 reading labelled 2024-11-01T08:00:00+08:00 was 0.002416667 MWh,
equivalent to about 0.029 MW average power.

## Decisions before joining the feeds

* Preserve negative energy prices. The WA sample included -10.04 AUD/MWh.
* Select records by their interval timestamps. The 2024 price archive includes a label on 1 January 2025.
* Use Dispatch Interval for price lookup. Extracted At is a separate field.
* Both WA feeds label the start of the five-minute dispatch interval. Facility SCADA includes its UTC offset. Interpret the price CSV's timestamps using WEM market time (AWST, UTC+8), as defined in WEM Rules clause 1.4.2.
* AEMO publishes Facility SCADA daily at 12:00 AWST for the prior trading day. Use the dispatch interval for analysis and the publication schedule to assess data freshness.
* All 288 SCADA clock labels in the 1 November 2024 sample matched exactly one market price row. No matched energy price was blank.

## Source files

* [NEM VIC1 price and demand CSV](https://www.nemweb.com.au/Reports/CURRENT/WebData/NEM/PRICEANDDEMAND/PRICE_AND_DEMAND_202411_VIC1.CSV)
* [WA facility SCADA ZIP](https://data.wa.aemo.com.au/public/market-data/wemde/facilityScada/previous/FacilityScada_20241101.zip)
* [WA market-clearing prices CSV](https://data.wa.aemo.com.au/public/public-data/datafiles/market-clearing-prices-csv/MarketClearingPrices-2024.csv)


## Regional coverage and WA demand

- November 2024 NEM coverage: VIC1, NSW1, QLD1 and SA1 each had 8,640 records with the same column names. Each region had zero missing, unexpected or duplicated interval labels and zero rows assigned to the wrong region.
- For the SWIS interval starting 1 November 2024 at 08:00 AWST, AEMO reported operational demand of 1,631.73 MW, operational withdrawal of -22.10 MW and unscheduled operational demand of 1,609.63 MW. The energy clearing price for that interval was 45.31 AUD/MWh.
- In both inspected WA rows, operational demand plus signed operational withdrawal equalled unscheduled operational demand. This arithmetic has been checked on two rows.
- Keep the WA Operational Demand and NEM TOTALDEMAND field names visible in comparisons until their measurement definitions have been reconciled.

[WA operational demand and withdrawal CSV](https://data.wa.aemo.com.au/public/public-data/datafiles/operational-demand-withdrawal-csv/OperationalDemandWithdrawal-2024.csv)
