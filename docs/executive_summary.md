# Mobility director briefing: BIXI and weather data pipeline

**Scope:** Results reported for 2021, 2023, and 2024; deployment evidence through
20 December 2026.

## What is available

The project combines BIXI open trip data with Montréal weather and produces
daily rides, station-day departures and arrivals, daily weather, and seasonal
hour-of-day profiles. These tables are available in PostgreSQL for SQL analysis
and reporting. Source manifests, quality checks, and drift reports provide an
audit trail for the pipeline.

## Findings and caveats

- In the observed 2023 and 2024 hourly profiles, both seasons peaked at **17:00**.
  The distribution comparison was stable on the project's PSI scale; it does not
  prove that travel behaviour was unchanged.
- The source format changed between 2021 and 2023. Membership availability fell
  from 100% to 0%; the newer membership values are **unavailable, not zero**.
  Station identifiers also changed, so individual stations are not reliably
  comparable across that break without a crosswalk.
- Average rides per observed day were approximately 43,650 in 2023 and 35,597 in
  2024. The periods have different date coverage, so this is not a like-for-like
  annual decline. Weather correlations and drift indicators do not establish causes.

## Operational readiness

June 2024 runs succeeded on both a virtual machine and a Scheduler-triggered Cloud
Run job. Repeated Gold row counts matched, and isolated invalid-header tests stopped
with exit code 1 on both paths. Matching counts do not prove that every value was
unchanged. The VM's recurring monthly schedule has not yet been observed; the Cloud
Run demonstration schedule is paused, not a permanent monthly service.

## Decisions and next steps

1. **Prioritize a BIXI/City data agreement** for stable non-personal ride IDs,
   post-2022 station IDs and a historical crosswalk, bike type/e-bike flags, and
   dock capacity and availability.
2. **Before relying on monthly reporting**, assign an owner to check data arrival
   and coverage, establish backfills, and verify failure and missed-run alerts.
3. **Use the marts for descriptive planning**, with aligned date coverage and
   documented uncertainty; do not use them alone to infer unmet demand, individual
   travel patterns, or why usage changed.

See [LIMITATIONS.md](LIMITATIONS.md) for detailed limitations, requests, and
recommended monitoring.
