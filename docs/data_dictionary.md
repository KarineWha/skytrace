# Data dictionary

Action-plan step 1: each owner inspects a small sample of their dataset and
fills in the section below. Keep it factual: what you saw in the sample, not
what the documentation promises.

## Flight positions: ADSB.lol (Person 1)

**Why not OpenSky.** On 2026-11-23 the public OpenSky bucket behind "Weekly 24 Hours of
State Vector Data" (`s3.opensky-network.org/data-samples/states/`) held only an empty
`placeholder.txt` dated 2026-11-04; `flights/`, `flightsV5/`, `trino-tables/` and `raw/`
were emptied too. That dataset only covered Mondays of 2017–2022 anyway. OpenSky's Trino
database still needs an approved university account. The OpenSky aircraft database
(`metadata/aircraftDatabase-YYYY-MM.csv`) is still online and is used for aircraft types.
Proposed replacement (decision 10): ADSB.lol, as already used by the codex prototype.

- Access method and requirements: public HTTPS, no account. Mirror on Hugging Face,
  `juliangehring/adsb-core`, pinned to revision `f8a8fa6d6a3a7f86e519efa78864abfcead64222`.
  Download with `python -m skytrace.flights.adsblol --config configs/project.yaml`
  (writes `data/raw/adsblol/YYYY-MM-DD.parquet`).
- File format and size per sampled day: one global Parquet file per UTC day.
  2024-01-15 to 2024-01-21: 362–424 MB each. 2024-01-15 holds 34,628,409 rows in
  37 row groups.
- Columns and units (read from the 2024-01-15 file footer):

  | Column | Type | Unit / meaning | Used as |
  |---|---|---|---|
  | `icao` | string | 24-bit transponder address, hex | `icao24` (lowercased) |
  | `timestamp` | timestamp, ms, UTC | position time | `ts` |
  | `latitude`, `longitude` | decimal(7,5), decimal(8,5) | degrees, lon in [-180, 180] | `lat`, `lon` (double) |
  | `altitude_ft` | int32, nullable | barometric altitude, ft | `baro_altitude_m` (× 0.3048) |
  | `altitude_geom_ft` | int32, nullable | GNSS altitude, ft | not used |
  | `on_ground` | bool | | cleaning filter |
  | `ground_speed_kt` | decimal(5,1), nullable | ground speed, kt | `velocity_ms` (× 1852/3600) |
  | `track_deg` | decimal(4,1), nullable | track over ground, degrees | `heading_deg` |
  | `vertical_rate_fpm` | int32, nullable | barometric vertical rate, ft/min | `vertical_rate_ms` (× 0.00508) |
  | `vertical_rate_geom_fpm` | int32, nullable | GNSS vertical rate, ft/min | not used |
  | `indicated_airspeed_kt`, `roll_deg`, `flags`, `has_extended_data` | | extended data | not used |
  | `source` | string | message source | `source` |

  There is no callsign column, so `flights.callsign` is null.
- Observed sampling interval: not yet measured on a raw day.
  `jobs/build_flights.py` reports it as `sampling_interval_before_thinning`. The pipeline
  keeps at most one position per aircraft per 30 s (`flights.thin_seconds`).
- Dates available: every day from 2023-02-16 to 2026-08-29 except 2024-03-22,
  2024-04-22, 2024-09-16, 2025-10-04, 2025-10-14 and 2026-06-25.
- Known quality issues: addresses that are not 6 hex characters are dropped. Several
  reports can share an aircraft and timestamp; thinning keeps one. Altitude can be null.
  After filtering, the 2024-01-16 sample held only `source = adsb_icao` and lowercase
  addresses. Check a raw day before relying on this.
- Volume after the pipeline (2024-01-15 to 21, 36–46N, 90–80W, ≥ 7,000 m, 30 s):
  4,217,704 positions, 11,476 aircraft, 62,196 flight segments; 4.6M positions for the
  combined 100–80W box. Positions per level: 150 hPa 58,482; 175 223,082; 200 603,871;
  225 801,472; 250 1,185,582; 300 777,788; 350 328,917; 400 238,510.
- License and citation: the mirror is tagged CC0-1.0; the upstream ADSB.lol database
  is ODbL 1.0, so treat derived flight tables as ODbL and credit ADSB.lol
  (<https://github.com/adsblol/globe_history_2024>, <https://huggingface.co/datasets/juliangehring/adsb-core>).
  Aircraft types: OpenSky Network aircraft database, January 2024 snapshot.

## Airline and airports: BTS on-time performance (Person 1)

- What it is: the Bureau of Transportation Statistics "Reporting Carrier On-Time
  Performance" table, one row per scheduled domestic flight of the large US passenger
  airlines that must report, with tail number, airline, flight number, origin,
  destination, scheduled departure (local time at the origin), delay, taxi and
  gate-to-gate minutes. Cargo, international, charter and private flights are not in it.
- Access: one zip per month, no account,
  `https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_<year>_<month>.zip`
  (January 2024: 26 MB, 547,271 flights). `python -m skytrace.flights.routes --config
  configs/project.yaml` downloads the months needed plus the registry snapshot to `data/raw/`.
- Linking to ADS-B: the OpenSky aircraft database
  (`aircraftDatabase-2024-01.csv`, 90 MB) maps icao24 to tail number. Only one-to-one
  pairs are used: 10,804 of the week's 11,476 aircraft.
- Times: the scheduled departure is converted to UTC with the origin airport's time zone
  (`airportsdata`). Wheels-off = departure + delay + taxi-out; wheels-on = departure +
  delay + gate-to-gate - taxi-in. Cancelled, diverted and incomplete records, and
  departures in the skipped or repeated daylight-saving hour, are dropped.
- Matching rule: a segment gets the route of the one BTS flight of the same aircraft
  whose wheels-off to wheels-on window contains the segment's first and last position.
- Result for 2024-01-15 to 21: 98,607 BTS flights of known aircraft in the window;
  34,444 of 62,196 segments (55.4%) matched, none ambiguous, 27,752 not in BTS. Same
  as the prototype, segment for segment.
- License: US government work, public domain. Credit the Bureau of Transportation Statistics.

## ERA5 pressure levels (Person 2)

- Access method and requirements (CDS account, API key, request limits):
- Variables requested:
- Pressure levels and grid:
- File format and size per day for the bounding box:
- Known quality issues:

## OpenContrails (Person 4)

- Access method and requirements:
- What a record is (label mask, detection, scene):
- Spatial coverage relative to the bounding box:
- Dates available and cadence:
- Known limitations (detection completeness, time of day):

## Supplementary inputs (Person 3)

- Aircraft metadata source:
- Extra meteorological or radiation fields CoCiP requires:
