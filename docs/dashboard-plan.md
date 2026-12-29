# Road safety dashboard plan

Proposed BI tool: Looker Studio (native BigQuery integration); Power BI is an alternative. No dashboard has been published yet.

## Pages
| Page | Questions | Visuals | Models |
|---|---|---|---|
| Overview | How many crashes, injuries and fatalities? How do they change? | KPI cards, monthly trend, borough comparison | fct_crashes, dim_date, dim_location, agg_daily_crashes |
| Time and geography | When and where are crashes concentrated? | Hour/day heatmap, borough bars, coordinate map | fct_crashes, agg_hourly_crashes |
| Vehicles | Which vehicle profiles appear in crashes? | Vehicle type bars, age distribution, contributing factors | fct_vehicles, dim_vehicle, agg_vehicle_safety |
| People | Who is injured and how severely? | Person type, age and injury breakdown | fct_person, agg_person_injuries |

## Metrics
- Crashes: SUM(crash_count) from fct_crashes.
- Injured and killed: SUM(persons_injured), SUM(persons_killed) from fct_crashes.
- Fatal crashes: COUNTIF(persons_killed > 0).
- Injury crashes: COUNTIF(persons_injured > 0).
- Fatal crashes per 1,000 crashes: 1000 * SAFE_DIVIDE(fatal crashes, crashes).
- Vehicle/person counts: count fact rows at their own grain.
- Weighted average ages: SUM(total age) / SUM(known age count), never average averages.

Filters: crash date, borough, vehicle type or person type where applicable. Keep unknown categories visible. Do not join detailed vehicle and person facts directly to compute crash totals. Use local NYC crash time. Exclude incomplete periods from year-over-year comparisons or label them. No exposure denominator exists: counts are not individual driving risk. Map only valid coordinates; aggregate dense points to avoid expensive queries. Verify aggregate model columns before connecting.

Acceptance: reconcile KPIs against validation SQL, verify filters, label freshness and missing data, capture screenshots and document query costs. Start with overview and time/geography; add other pages after validation.
