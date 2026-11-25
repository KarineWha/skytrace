# Decision log

Record every project-level decision here: one row each, newest at the bottom.
Open items come from section 9 of the November 2026 minutes.

| # | Decision | Status | Decided on | Outcome | Owner |
|---|---|---|---|---|---|
| 1 | Final bounding box (proposed 36-46N, 100-80W) | Proposed | | 36–46N, 90–80W (eastern half). January 15, 2024 pilot, east vs west vs combined: aircraft 4,571 / 3,261 / 5,454; positions per 1,000 km² 598 / 421 / 509; favorable weather cells 5.45% / 4.58% / 5.02% (codex `results/pilot.csv`; flight counts reproduced by `jobs/build_flights.py`). Needs sign-off | 1, 2, 4 |
| 2 | Study year and sampled days (must overlap all three datasets) | Proposed | | January 15–21, 2024, seven consecutive days (codex study window). OpenContrails labels cover April 2019 to April 2020, so this week has no satellite overlap; the OpenSky weekly files (2017–2022) are offline. Needs sign-off | 1, 2, 4 |
| 3 | Exact contrail dataset; meaning of the "five-minute" cadence | Open | | | 4 |
| 4 | Satellite overlap with the chosen flights and dates | Open | | | 4 |
| 5 | Model inputs and climate metric | Open | | | 3 |
| 6 | Cluster availability for Spark runs | Open | | | 4 |
| 7 | Named owners per workstream | Open | | | All |
| 8 | Integration deadline | Open | | | All |
| 9 | Shared schemas, UTC timestamps, pressure levels, sampling interval | Open | | See `docs/schemas.md` | All |
| 10 | Flight data source | Proposed | | ADSB.lol daily files (Hugging Face `juliangehring/adsb-core`, pinned revision) instead of OpenSky weekly state vectors, whose public files were removed in November 2026. See `docs/data_dictionary.md` | 1 |
| 11 | Flight cleaning and segmentation rules | Proposed | | Barometric altitude ≥ 7,000 m (was 8,000), not on ground, valid 6-hex address; one position per aircraft per 30 s; new segment after a 30 min gap, implied speed > 350 m/s or altitude change > 1,000 m per 30 s; `flight_id = <icao24>_<segment start epoch s>`. Same rules as the codex prototype | 1 |
| 12 | Route attribution | Proposed | | Airline, flight number and airports from BTS on-time data: icao24 → tail number via the OpenSky aircraft database (one-to-one pairs only); a segment takes the route of the single BTS flight of that aircraft airborne for the whole segment, otherwise none. Same rule as the prototype; 55% of segments matched for January 15–21, 2024 | 1 |
