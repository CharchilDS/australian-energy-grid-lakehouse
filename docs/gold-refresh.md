# Gold refresh preview

Run `python automation/build_gold.py` from the repository root. This compiles an ignored local preview at `.backfill-run/gold-preview/gold.py` without Azure access. It does not change the historical bundle or schedule a job.

The generator uses the checked-in transformations from Gold notebooks 02–06. It skips charts, exploration, historical assertions and repeated test merges. Run the generated task only after successful Silver reconciliation, with no concurrent writers.

- Dimensions expand with the Silver date range and observed facilities. The four NEM regions and SWIS are still the project scope.
- Market fact rows must equal NEM rows plus WEM demand rows. Every WEM price must match demand. The expected null price count is the difference between demand and price counts, given unique Silver keys.
- Facility fact rows must equal Silver readings. Both stages require unique entity and UTC interval keys, valid dimension mappings and non-null measurements before either fact merge.
- After each merge, counts and duplicate-aware row differences compare each target with its stage. These checks verify persistence. They do not independently certify upstream freshness or transformation logic.
- Duck Curve eligibility uses 60 distinct local five-minute slots in each of the two windows. Price gaps are reported separately. The task returns JSON metrics only after checks pass.

The first version uses full-history reads and exact comparisons, including a potentially expensive SCADA shuffle. Writes use conditional Delta merges. Individual tables commit separately. Validate cost, identity keys, permissions, Spark execution and unchanged reruns in an isolated deployment before scheduling. Production orchestration must check expected source dates independently.
