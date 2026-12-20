# Limitations and data to collect

The Gold marts summarize processed BIXI rides and Montréal weather. They support
descriptive analysis, not a complete account of mobility or the causes of change.
Findings below are based on the 2021, 2023, and 2024 data and deployment evidence
recorded in [readme_draft.md](../readme_draft.md).

## What the marts cannot say

| Limitation | Consequence for interpretation |
|---|---|
| Membership is missing from the newer source format. | `member_share` is NULL in the 2023 and 2024 daily marts. It means **unavailable**, not zero; membership trends across the format break cannot be measured. |
| Station keys change from codes to normalized names in the newer format. | Names can change or collide and are not a verified cross-era mapping. Do not compare station identities across the break without a crosswalk; the 2021-to-2023 station-mix drift is marked `not_comparable`. |
| Ride IDs are derived from timestamps and station keys, not provided by BIXI. | Distinct rides with identical identifying fields can be treated as duplicates, while changes to those fields can prevent a match. Counts are not guaranteed to match a source-native trip count. |
| Bike type and e-bike flag are absent. | The marts cannot separate conventional and electric-bike trips or attribute a change in trip duration or demand to e-bikes. |
| Dock capacity, availability, and rebalancing events are absent. | Station departures and arrivals do not reveal whether a station was full or empty, whether trips were prevented, or what capacity changes are needed. Demand is not the same as observed completed rides. |
| Arrivals in `station_day` are assigned to the ride's start date. | An arrival after midnight is counted on the preceding day; do not use this mart as an exact calendar-day arrival ledger. |
| The rides and weather are aggregated and observational. | Daily association with one Montréal weather location does not establish causation, individual routes, rider demographics, equity of access, or effects of a specific policy. |
| Seasons and observed dates have different coverage. | Raw totals and mean rides per observed day are not automatically like-for-like annual comparisons. Align dates and account for missing observations; missing days are not necessarily zero-ride days. |
| Weather or ride observations can be missing or removed by quality rules. | Aggregates describe retained observations. Missing weather is not always zero precipitation; consult coverage and cleaning records before drawing conclusions. |
| Distribution drift uses samples and heuristic PSI bands. | A stable PSI is not proof of no change, and a statistical flag does not identify a cause. The 2021–2023 station mix is not comparable; other comparisons also require coverage review. |

## Data to request from BIXI and the City

| Priority request | Why it matters |
|---|---|
| Stable, non-personal native ride ID and documented corrections/deletions | Reliable deduplication, source reconciliation, and repeatable history without inventing a trip identity. |
| Persistent station IDs after 2022 and a historical ID/name/location crosswalk with effective dates | Compare stations across renames, relocations, and schema eras. |
| Bike type and an e-bike flag, with consistent definitions over time | Separate fleet types and investigate differences in usage and duration. |
| Dock capacity and time-stamped bike/dock availability, closures, and rebalancing events | Assess operational constraints, observed shortages, and changes in station capacity. |
| A consistently defined membership category where lawful and available | Restore membership analysis without interpreting missing values as non-members. |
| Publication dates, corrections, season coverage, and a documented data dictionary | Detect late or revised files and support fair period comparisons and backfills. |

Request only the minimum fields needed for analysis, with privacy, licensing,
retention, and aggregation requirements agreed with the data owner. No personal
rider identifier is needed for these requests.

## Monitoring: current evidence and next steps

**Already demonstrated:** unknown headers and hard quality-gate failures stop the
pipeline; isolated VM and Cloud Run schema tests both exited with code 1. Run logs,
cleaning counts, and on-demand drift reports provide evidence for investigation.
The Cloud Run scheduled demonstration succeeded, but its temporary Scheduler job is
paused. The VM's recurring monthly schedule was configured, not yet observed.

**Monitor or implement next:**

1. **Data engineer:** check source publication and expected month coverage before
   loading; alert on missing or late files and add a controlled backfill process.
   The existing schedule does not download BIXI files or reliably detect a month
   missing inside an annual file.
2. **Operations owner:** configure and verify notifications for failed or missed
   runs, runtime, task retries, memory, storage, and remote-store connectivity.
   Do not assume that an alerting policy is already active.
3. **Data engineer:** review schema changes, dropped/duplicate counts, missing
   station keys, weather-hour coverage, and source-to-mart reconciliation.
4. **Analyst and data engineer:** track membership availability, station-key
   comparability, and PSI/KS drift with consistent coverage; investigate flags
   rather than treating them as proof of a behavioural cause.
5. **Operations owner:** test recovery and preserve execution logs before deleting
   the VM; verify any future recurring Cloud Run schedule and its month selection.
