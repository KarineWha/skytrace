# Shared table schemas (proposal)

Status: **draft**, to be agreed by all four owners in action-plan step 3.
Once agreed, a schema change needs a PR approved by the producer and every consumer.

All timestamps are UTC. All tables are Parquet.

## `flights` (producer: Person 1, consumers: Persons 3 and 4)

Partitioned by `date`.

| Column | Type | Unit | Notes |
|---|---|---|---|
| `flight_id` | string | | Reconstructed trajectory ID (icao24 + segment number) |
| `icao24` | string | | Aircraft transponder address |
| `callsign` | string | | Trimmed; may be null |
| `ts` | timestamp | UTC | Observation time |
| `lat`, `lon` | double | degrees | lon in [-180, 180) |
| `baro_altitude_m` | double | m | Barometric altitude |
| `velocity_ms` | double | m/s | Ground speed |
| `heading_deg` | double | degrees | |
| `vertical_rate_ms` | double | m/s | |
| `pressure_hpa` | double | hPa | ISA pressure from `baro_altitude_m` |
| `level_hpa` | int | hPa | Nearest configured ERA5 level |
| `grid_key` | string | | `skytrace.common.grid.grid_key` |
| `date` | date | | Partition column |

## `weather` (producer: Person 2, consumers: Persons 3 and 4)

One row per grid cell, level and hour. Partitioned by `date`.

| Column | Type | Unit | Notes |
|---|---|---|---|
| `grid_key` | string | | Same function as `flights.grid_key` |
| `valid_time` | timestamp | UTC | Hourly |
| `lat`, `lon` | double | degrees | Grid-point centre, lon in [-180, 180) |
| `level_hpa` | int | hPa | |
| `temperature_k` | double | K | |
| `specific_humidity` | double | kg/kg | |
| `rh_liquid` | double | fraction | Relative humidity over liquid water |
| `rh_ice` | double | fraction | Ice-relative humidity (computed) |
| `u_wind_ms`, `v_wind_ms` | double | m/s | |
| `date` | date | | Partition column |

Extra fields required by CoCiP (for example vertical velocity, ice water
content, radiation fields) are added once Person 3 confirms the model inputs.

## `contrail_candidates` (producer: Person 3, consumer: Person 4)

`flights` columns plus:

| Column | Type | Notes |
|---|---|---|
| `forms_contrail` | boolean | Schmidt-Appleman criterion met |
| `persistent` | boolean | `forms_contrail` and ice-supersaturated (`rh_ice` > 1) |
| `energy_forcing_j` | double | From CoCiP, where run; null otherwise |
| `scenario` | string | `baseline`, or an altitude-shift label such as `-2000ft` |
| `fuel_delta_kg` | double | Fuel change relative to baseline; 0 for baseline |

## `observed_contrails` (producer: Person 4)

To be defined after inspecting OpenContrails (action-plan step 1).
