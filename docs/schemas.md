# Shared table schemas (proposal)

Status: **draft**, to be agreed by all four owners in action-plan step 3.
Once agreed, a schema change needs the producer and every consumer to agree before it is pushed.

All timestamps are UTC. All tables are Parquet.

## `flights` (producer: Person 1, consumers: Persons 3 and 4)

Partitioned by `date`. Built by `jobs/build_flights.py` from ADSB.lol (decisions 10 and 11).
Rows are cruise positions (barometric altitude ≥ `flights.min_altitude_m`, airborne) inside
the `region` box, at most one per aircraft per `flights.thin_seconds` (30 s).

*Proposed changes since the first draft, for sign-off: `flight_id` format, nullable
`callsign`/`velocity_ms`/`heading_deg`/`vertical_rate_ms`, new `source` column.*

| Column | Type | Unit | Notes |
|---|---|---|---|
| `flight_id` | string | | `<icao24>_<epoch seconds of the segment's first position>`, e.g. `a41131_1705624271`. A new segment starts after a gap > 30 min or a jump implying > 350 m/s ground speed or > 1,000 m per 30 s vertically. Stable across days: a flight crossing 00:00 UTC keeps one ID |
| `icao24` | string | | Aircraft transponder address, 6 lowercase hex characters |
| `callsign` | string | | Always null with ADSB.lol (no callsign column) |
| `ts` | timestamp | UTC | Observation time |
| `lat`, `lon` | double | degrees | lon in [-180, 180) |
| `baro_altitude_m` | double | m | Barometric (pressure) altitude |
| `velocity_ms` | double | m/s | Ground speed; nullable |
| `heading_deg` | double | degrees | Track over ground; nullable |
| `vertical_rate_ms` | double | m/s | Barometric vertical rate; nullable |
| `pressure_hpa` | double | hPa | ISA pressure from `baro_altitude_m` |
| `level_hpa` | int | hPa | Nearest configured ERA5 level (log-pressure) |
| `grid_key` | string | | `skytrace.common.grid.grid_key`; Spark version tested against it |
| `source` | string | | ADSB.lol message source, e.g. `adsb_icao` |
| `date` | date | | UTC day; partition column |

Companion table `aircraft_types` (CSV, `python -m skytrace.flights.aircraft`):
`icao24`, `registration`, `typecode` (ICAO type designator) from the OpenSky aircraft
database; addresses with more than one type are left out.

Companion table `flight_routes` (Parquet, `jobs/build_routes.py`): one row per `flight_id`,
joined to `flights` on `flight_id`. Route fields are null unless exactly one BTS flight
matches (see `docs/data_dictionary.md`).

| Column | Type | Unit | Notes |
|---|---|---|---|
| `flight_id` | string | | As in `flights` |
| `icao24` | string | | As in `flights` |
| `first_ts`, `last_ts` | timestamp | UTC | First and last position of the segment in the region |
| `origin`, `destination` | string | | IATA airport codes, e.g. `ORD` |
| `airline` | string | | IATA reporting-airline code, e.g. `UA` |
| `flight_number` | long | | Flight number of that airline |
| `wheels_off`, `wheels_on` | timestamp | UTC | Of the matched BTS flight |
| `candidates` | int | | BTS flights covering the segment: 0 = not in BTS, 1 = matched, more = ambiguous |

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
