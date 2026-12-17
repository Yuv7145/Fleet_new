# Business rules and data caveats

- Fuel alerts: trip MPG below 5.2, gallons exceeding tank capacity (300 gallon fallback), or odometer change below 0/above 1,500 miles. The current source lacks odometer readings.
- Maintenance Risk Index: `0.40 × (miles since last PM / 15,000) + 0.35 × (unscheduled repairs in 90 days / 3) + 0.25 × idle ratio`. MRI ≥ 1.0 marks a truck as dispatch blocked.
- The supplied utilization file has monthly totals but no idle hours or daily odometer. MRI therefore uses documented source-dependent proxies; it is not production dispatch advice.
- SCD Type 2 can only compare snapshots observed by repeated runs. The supplied trucks CSV has no historical CDC records, so the first run creates one current version per truck.
