# Exploration results: examples of what the analysis returned

This file keeps concrete examples of the output we got while exploring the dataset, so they can be shown in a presentation. The conclusions drawn from them are in `dataset_analysis.md`.

The raw output of the exploration scripts is stored in `docs/exploration_output/` (one `.txt` file per script in `exploration/`). The large column profile is not committed.

Source file: `data/formula1DataEngineeringDataset.csv`, 518,417 rows and 75 columns (plus an unnamed first column, which is a pandas index). The CSV is one flattened table created by joining about 10 original tables.

Counts of empty values in this file are counted in the flattened table (518,417 rows), not at result level.

## 1. Overview of the dataset

Number of unique values:

| Column | Unique values |
| --- | --- |
| resultId | 4,502 |
| raceId | 232 |
| driverId | 65 |
| constructorId | 20 |
| circuitId | 34 |
| statuses | 65 |

Rows in the file per result (race and driver): mean 115.2, median 108, minimum 1, maximum 414. Every result is repeated about 115 times, because it is joined with every lap and pit stop. After removing duplicates we get the planned fact tables:

| Fact table | Rows |
| --- | --- |
| fact_race_result | 4,502 |
| fact_lap_time | 256,836 |
| fact_pit_stop | 8,975 |
| fact_driver_standings | 4,502 |
| fact_constructor_standings | 2,398 |

Points are identical for every duplicate of a result (0 results with more than one distinct points value).

Columns with the most empty values (rows in the flattened table):

| Column | Empty rows |
| --- | --- |
| sprint_time | 503,851 |
| sprint_date | 495,270 |
| fp3_time | 458,901 |
| fp1_time, fp2_time, quali_time | 444,335 |
| fp3_date | 419,912 |
| fp1_date, fp2_date, quali_date | 396,765 |
| time, milliseconds | 219,863 |
| number_drivers | 32,608 |
| position | 27,714 |
| alt | 4,191 |

`time` and `milliseconds` have exactly the same number of empty rows, which is consistent with the later finding that the text time never exists without its milliseconds.

## 2. Races and results per race

Races per year: 2012: 20, 2013: 19, 2014: 19, 2015: 19, 2016: 21, 2017: 20, 2018: 21, 2019: 21, 2020: 17, 2021: 21, 2022: 22, 2023: 12 (232 in total).

Results per race: mean 19.4, minimum 13, maximum 24.

| Year | Average results per race |
| --- | --- |
| 2012 | 22.4 |
| 2013 | 21.1 |
| 2014 | 19.9 |
| 2015 | 18.3 |
| 2016 | 20.5 |
| 2017 | 17.8 |
| 2018 | 18.2 |
| 2019 | 19.5 |
| 2020 | 18.4 |
| 2021 | 18.9 |
| 2022 | 18.6 |
| 2023 | 19.2 |

Races with the fewest results:

| Year | Round | Race | Results |
| --- | --- | --- | --- |
| 2015 | 1 | Australian Grand Prix | 13 |
| 2020 | 9 | Tuscan Grand Prix | 14 |
| 2015 | 9 | British Grand Prix | 15 |
| 2022 | 17 | Singapore Grand Prix | 15 |
| 2014 | 17 | United States Grand Prix | 16 |
| 2017 | 1 | Australian Grand Prix | 16 |
| 2017 | 4 | Russian Grand Prix | 16 |
| 2018 | 5 | Spanish Grand Prix | 16 |

## 3. Missing races and missing drivers

The 2021 season in the file has rounds 1–11 and 13–22: **round 12 (Belgian Grand Prix) is missing**. The 2023 season in the file stops at round 12 (Belgian Grand Prix), so 10 races are missing. In total the file has 232 of the 243 races of 2012–2023.

Comparison of the number of results with the Jolpica-F1 API:

| Year | Round | Results in file | Results in API |
| --- | --- | --- | --- |
| 2012 | 1 | 19 | 22 |
| 2015 | 1 | 13 | 18 |
| 2017 | 1 | 16 | 20 |
| 2021 | 12 | 0 | 20 |
| 2023 | 13 | 0 | 20 |

Drivers who are in the API but not in the file, for five races (18 drivers in total):

| Race | Driver | Laps | Status |
| --- | --- | --- | --- |
| 2012, round 1 | michael_schumacher | 10 | Gearbox |
| 2012, round 1 | grosjean | 1 | Collision |
| 2012, round 1 | hulkenberg | 0 | Collision |
| 2015, round 1 | grosjean | 0 | Power loss |
| 2015, round 1 | maldonado | 0 | Accident |
| 2015, round 1 | kvyat | 0 | Withdrew |
| 2015, round 1 | kevin_magnussen | 0 | Withdrew |
| 2015, round 1 | bottas | 0 | Withdrew |
| 2017, round 1 | ricciardo | 25 | Power Unit |
| 2017, round 1 | ericsson | 21 | Hydraulics |
| 2017, round 1 | jolyon_palmer | 15 | Brakes |
| 2017, round 1 | grosjean | 13 | Water leak |
| 2014, round 17 | perez | 1 | Collision damage |
| 2014, round 17 | sutil | 0 | Collision |
| 2018, round 5 | raikkonen | 25 | Turbo |
| 2018, round 5 | grosjean | 0 | Collision |
| 2018, round 5 | gasly | 0 | Collision |
| 2018, round 5 | hulkenberg | 0 | Collision |

Observations: all 18 retired or did not start; 12 of them completed 0 or 1 laps, and 6 retired after 10 to 25 laps. This supports the assumption that the join kept only drivers who have at least one lap and one pit stop.

## 4. Extreme and odd values

Longest pit stops (all from the 2022 British Grand Prix, about 51 minutes, almost certainly a red-flag stoppage):

| Driver | Pit stop (ms) |
| --- | --- |
| stroll | 3,069,017 |
| vettel | 3,067,301 |
| mick_schumacher | 3,065,174 |
| kevin_magnussen | 3,063,613 |
| ricciardo | 3,063,314 |

The longest lap is 3,803,459 ms (about 63 minutes): Chilton, lap 2 of the 2014 British Grand Prix.

Results where the last lap in the laps table differs from `laps` (28 of 4,502):

| Race | Drivers | `laps` vs last lap |
| --- | --- | --- |
| Chinese GP 2014 | 9 lead-lap finishers | 54 vs 56 |
| Chinese GP 2014 | 9 drivers one lap down | 53 vs 55 |
| Chinese GP 2014 | ericsson, chilton | 52 vs 54 |
| Hungarian GP 2014 | gutierrez, kobayashi, grosjean, perez, hulkenberg | 33 vs 32, 26 vs 24, 11 vs 10, 23 vs 22, 16 vs 14 |
| Indian GP 2012 | perez, rosa | 21 vs 20, 43 vs 42 |
| Canadian GP 2012 | pic | 69 vs 67 |

In the Chinese GP 2014 `laps` is 2 lower than the last lap for all 20 drivers, so `laps` in the source is probably wrong for this race.

Drivers who share the same three-letter `code` (so `code` cannot be a key):

| code | driverId | Driver |
| --- | --- | --- |
| VER | 830 | Max Verstappen |
| VER | 818 | Jean-Éric Vergne |
| MSC | 30 | Michael Schumacher |
| MSC | 854 | Mick Schumacher |
| HAR | 843 | Brendon Hartley |
| HAR | 837 | Rio Haryanto |

Pit-lane start: Kubica, Belgian GP 2019: `grid` = 0, `positionOrder` = 17, status +1 Lap.

## 5. Fastest lap: what `rank = 0` means

Cross-check of `rank == 0` with an empty `fastestLap`:

| rank == 0 | fastestLap filled | fastestLap empty |
| --- | --- | --- |
| False | 4,488 | 0 |
| True | 0 | 14 |

All 14 rows with `rank = 0`:

| grid | laps | fastestLap | rank | year | round | driverRef | status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 11 | 53 | NaN | 0 | 2015 | 15 | kvyat | Finished |
| 6 | 2 | NaN | 0 | 2021 | 11 | norris | Collision |
| 10 | 2 | NaN | 0 | 2012 | 9 | resta | Collision |
| 13 | 2 | NaN | 0 | 2020 | 15 | stroll | Collision |
| 19 | 3 | NaN | 0 | 2021 | 11 | mazepin | Collision |
| 15 | 3 | NaN | 0 | 2018 | 2 | max_verstappen | Puncture |
| 18 | 6 | NaN | 0 | 2016 | 14 | nasr | Collision damage |
| 18 | 3 | NaN | 0 | 2017 | 2 | giovinazzi | Accident |
| 15 | 1 | NaN | 0 | 2019 | 13 | sainz | Power loss |
| 2 | 57 | NaN | 0 | 2014 | 1 | ricciardo | Disqualified |
| 6 | 56 | NaN | 0 | 2018 | 18 | ocon | Disqualified |
| 6 | 53 | NaN | 0 | 2018 | 14 | grosjean | Disqualified |
| 12 | 56 | NaN | 0 | 2018 | 18 | kevin_magnussen | Disqualified |
| 5 | 2 | NaN | 0 | 2014 | 15 | alonso | Electronics |

Observations:

- Nobody has 0 laps, so `rank = 0` does not mean "did not drive". It means that no fastest lap was recorded.
- 9 rows are drivers who retired within the first 6 laps.
- 4 rows are disqualified drivers who completed 53 to 57 laps. This is our interpretation and was not verified.
- 1 row (Kvyat, 2015 round 15) finished the race without a recorded fastest lap. This is unexplained and is probably a gap in the source.
- In every row `fastestLap` is empty as well, so `rank = 0` can safely be converted to NULL.

## 6. How unclassified drivers are ordered

Query: the 2012 round 1 results sorted by `positionOrder`.

| position | positionText | positionOrder | laps | driverRef | status |
| --- | --- | --- | --- | --- | --- |
| 1 | 1 | 1 | 58 | button | Finished |
| 2 | 2 | 2 | 58 | vettel | Finished |
| 3 | 3 | 3 | 58 | hamilton | Finished |
| 4 | 4 | 4 | 58 | webber | Finished |
| 5 | 5 | 5 | 58 | alonso | Finished |
| 6 | 6 | 6 | 58 | kobayashi | Finished |
| 7 | 7 | 7 | 58 | raikkonen | Finished |
| 8 | 8 | 8 | 58 | perez | Finished |
| 9 | 9 | 9 | 58 | ricciardo | Finished |
| 10 | 10 | 10 | 58 | resta | Finished |
| 11 | 11 | 11 | 58 | vergne | Finished |
| 12 | 12 | 12 | 58 | rosberg | Finished |
| 13 | 13 | 13 | 57 | maldonado | Accident |
| 14 | 14 | 14 | 57 | glock | +1 Lap |
| 15 | 15 | 15 | 53 | pic | +5 Laps |
| 16 | 16 | 16 | 52 | bruno_senna | Collision |
| empty | R | 17 | 46 | massa | Collision |
| empty | R | 18 | 38 | kovalainen | Suspension |
| empty | R | 19 | 34 | petrov | Steering |

Observations:

- Drivers without `position` (`positionText` = R) come after the classified ones and are ordered by the number of laps completed, from most to fewest (46, 38, 34).
- A status other than "Finished" does not mean an empty `position`: Maldonado (Accident) completed 57 laps and is classified 13th.
- The file has 19 drivers for this race, while the API has 22 (see section 3).

## 7. Sessions: dates, times and time zone

Races with a filled session time per year:

| Year | fp1_time | quali_time | sprint_time |
| --- | --- | --- | --- |
| 2012–2021 | 0 | 0 | 0 |
| 2022 | 22 | 22 | 3 |
| 2023 | 12 | 12 | 3 |

Session dates exist from 2021 (the earliest `fp1_date` is 2021-03-26), and 9 races have a sprint. Example for 2021 (Bahrain, round 1): `fp1_date` = 2021-03-26, `fp1_time` is missing. Example for 2023 (Saudi Arabian GP): `fp1_time` = 13:30:00, `quali_time` = 17:00:00.

Decision: session times are not carried over, only session dates are kept.

Time zone: the Jolpica-F1 API returns the race start time with a `Z` suffix, which means UTC.

| Race | API | CSV |
| --- | --- | --- |
| Australian GP 2012 | `06:00:00Z` | `06:00:00` |

For the session times (2023 Australian GP), the local schedule published by [Autosport](https://autosport.motorsport.com/f1/news/2023-f1-australian-grand-prix-session-timings-preview/10449973/) is FP1 12:30 and FP2 16:00 local time (AEDT, UTC+11). In the CSV the same sessions are `01:30:00` and `05:00:00`, which is exactly UTC. The API response for 2021 round 10 contains only session dates, so the session times cannot be verified against the API.

## 8. Other checks

- `driverRef`, `constructorRef` and `circuitRef` are unique (drivers, constructors and circuits), so they are usable as shared keys with the API.
- Statuses that mean "lapped" are `+1 Lap`, `+2 Laps`, `+3 Laps`, `+4 Laps`, `+5 Laps`, `+6 Laps`, `+8 Laps` and `+11 Laps` (8 values).
- Driver dates of birth range from 1969-01-03 (Michael Schumacher) to 2001-04-06, race dates from 2012-03-18 to 2023-07-30. This is why `dim_date` covers 1969-01-01 to 2023-12-31.

## 9. Verifying that the model does not lose data

Script: `exploration/08_data_loss_check.py`. All 23 checks passed on the real dataset (`23/23 checks passed`). Its full output is in `docs/exploration_output/08_data_loss_check.txt`.

| Group of checks | Result |
| --- | --- |
| Deduplication (results, laps, pit stops, driver and constructor standings) | identical in every column, so deduplication is safe |
| Natural keys | one source ID per (`raceId`, `driverId`) and per (`raceId`, `constructorId`) |
| Dropped columns | `time`, `time_laptimes` and `duration` never exist without their milliseconds; `positionText` in the standings equals `position` |
| `fastestLapTime` format | always `M:SS.mmm`, so it can be converted to milliseconds |
| Column sizes | the longest values fit the planned types exactly: `positionText` 2 characters, `code` 3, `fastestLapSpeed` 3 decimals, `lat` 5, `lng` 6, `points` 1; `alt` is always an integer |
| Dates | all dates of birth and race dates fit into `dim_date` |
