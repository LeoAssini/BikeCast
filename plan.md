# BikeCast: Project Plan


### Required by the brief (grading checklist)

- [ ] Data source: live API or a dataset replayed into Kafka, **with a justification of why it fits**
- [ ] **Apache Kafka** for ingestion and **Spark Structured Streaming** for processing (both mandatory)
- [ ] Streaming techniques from class: **cleaning, aggregations, windowing** (plus watermarks and other advanced concepts)
- [ ] ML model fed by stream data, **with results refreshed regularly**
- [ ] Visualization app (Flask/Streamlit/…) whose charts **update automatically**
- [ ] README: project description, architecture and data flow, setup and run instructions
- [ ] `report.pdf` with 7 sections: problem; data source and schema (with an example record); architecture diagram; streaming steps (invalid records, timestamps, keys, windows, watermarks); ML (task, features, training, evaluation); visualization (screenshots and interpretation of a result); limitations and who did what

---

## 1. Product

A Paris cyclist picks a **start**, a **destination** and a **departure time** (now → +2 h). BikeCast shows:

1. **P(at least 1 bike available)** at the start station at departure time, split into mechanical and e-bike.
2. **P(at least 1 free dock)** at the destination station at the estimated **arrival time**. The end of a trip needs a dock, not a bike.
3. **Backup stations** within about 300 m when the chosen station looks risky, plus "P(at least one of the 3 nearest stations works)".
4. **Rain risk** over the trip window (hourly probability plus 15-minute precipitation), with plain advice ("leave before 17:30").
5. A **live model-quality panel**: prediction accuracy compared with the simple baselines, updated as reality comes in.

Trip duration = straight-line distance × 1.3 at about 15 km/h (OSRM is a possible upgrade).
Forecasts only go up to 2 h ahead: beyond that, the model can't beat "this station's usual level at this hour".

---

## 2. Architecture

```
               ┌──────────────────── live mode ────────────────────┐
Vélib' GBFS ──►│ velib-producer (poll 10 s, publish on new version)│──► velib.station_status ─┐
station_info ─►│ station-info producer (daily)                      │──► velib.station_information (compacted)
Open-Meteo ───►│ weather-producer (poll 15 min)                     │──► weather.paris ─────────┤
               └────── replay mode: replay-producer reads bike-sharing-history Parquet ─────────┤
                                                                                                ▼
                                        Spark Structured Streaming (standalone cluster)
                                        1. parse + validate + clean + dedup (watermark)
                                        2. join station info (static) + weather (stream)
                                        3. sliding-window features per station
                                        4. model inference (GBT, optional PyTorch challenger)
                                        5. evaluation: join predictions with real outcomes later
                                                    │                        │
                                   Parquet (history for training)   predictions + metrics store
                                                    │                        │
                                     nightly batch retraining ──► models/    ▼
                                                                    Streamlit dashboard
```

Everything runs locally with `docker compose`; nothing is hosted. Training history comes from the public **bike-sharing-history** archive (see §7), so we don't need a recorder of our own.

---

## 3. Data sources (APIs)

| Source | URL | Refresh | Use |
|---|---|---|---|
| Vélib' station status (GBFS) | `https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json` | about 60 s | bikes (mechanical/e-bike), docks, station state |
| Vélib' station information (GBFS) | `…/Velib_Metropole/station_information.json` | rarely | name, lat/lon, capacity |
| Open-Meteo forecast | `https://api.open-meteo.com/v1/forecast?latitude=48.8566&longitude=2.3522&hourly=precipitation_probability,precipitation,temperature_2m&minutely_15=precipitation` | 15 min to 1 h | rain probability for the dashboard, weather features |
| Open-Meteo historical | `https://archive-api.open-meteo.com/v1/archive` | n/a | weather for the training data |
| (optional) Adresse API | `https://api-adresse.data.gouv.fr/search/?q=…` | n/a | turn an address typed in the dashboard into coordinates |
| **Vélib' history archive** ([MaxHalford/bike-sharing-history](https://github.com/MaxHalford/bike-sharing-history)) | `https://storage.googleapis.com/bike-sharing-history/stations-v3/paris/smovengo/{YYYY}/{Mon}.parquet` | about 12 min, monthly files | **training data** + replay mode (details in §7) |
| Weather forecast archive (same project) | `https://storage.googleapis.com/weather-forecast-history/paris/{YYYY}/{Mon}.parquet` | hourly | weather features for the training data |

All free, no API keys. A single weather point for Paris is enough.

### Verified facts about the Vélib' feed (checked 2026-12-14)

- **1,525 stations.** In one afternoon snapshot, about 8–10% had no bikes and 3–7% had no free docks, so the problem is real.
- Station record: `station_id` (long), `stationCode` (str), `num_bikes_available`, `num_bikes_available_types` = `[{"mechanical": n}, {"ebike": n}]`, `num_docks_available`, `is_installed` / `is_renting` / `is_returning` (0/1), `last_reported` (epoch s). It also has camelCase duplicates (`numBikesAvailable`…), which we ignore.
- **`last_reported` is unreliable**: at least 50 minutes behind for every station, and years old for some (probably closed stations). **Use the feed's `lastUpdatedOther` (our `feed_last_updated`) as event time.**
- **`ttl` says 3600 but the feed actually refreshes about every 60 s.** There are no ETag/Last-Modified headers.
- **Several servers answer with slightly different versions**: consecutive polls flip between e.g. `…556` and `…557`. So "version changed" must be checked as `lastUpdatedOther > max seen so far`, not `!=`.
- The live feed only shows the present. History comes from the bike-sharing-history archive (§7).

---

## 4. Kafka

**Status:** single broker running (Kafka 4.0, KRaft), topic `velib.station_status` created. Producer running.

| Topic | Key | Partitions | Retention | Content |
|---|---|---|---|---|
| `velib.station_status` | station_id | 3 | 48 h | raw station record + `fetched_at`, `feed_last_updated` |
| `velib.station_information` | station_id | 1 | compacted | static station details (TODO) |
| `weather.paris` | `"paris"` | 1 | 7 d | Open-Meteo snapshot (TODO) |
| `bikecast.predictions` | station_id | 3 | 48 h | model output, if we send predictions through Kafka (TODO, see open questions) |

Principles:
- Producers stay "dumb": raw records plus fetch metadata. All cleaning happens in Spark, where it's graded.
- Live mode and replay mode write **the same message format to the same topics**, so Spark doesn't know which is running.

Tasks:
- [x] Kafka + topic creation in docker compose
- [x] `velib-producer`: poll every 10 s, one message per station
- [ ] `velib-producer`: only publish when `lastUpdatedOther > max_seen` (cuts the 6× duplicates)
- [ ] `station-info` producer (or load it once as a static file in Spark)
- [ ] `weather-producer` (Open-Meteo, every 15 min)
- [ ] `replay-producer`: reads archive Parquet files (§7), converts each row to the live message format (`station_id` as a number, 0/1 flags, mechanical/e-bike split, `feed_last_updated` = `scraped_at_utc`), and publishes snapshot by snapshot with adjustable speed-up (1×, 60×)

---

## 5. Spark Structured Streaming

**Status:** standalone cluster (master + 1 worker + driver) running Spark 4.0.1. Baseline job `spark/jobs/stream_station_status.py` reads the topic, parses it with an explicit schema and prints batch summaries. No cleaning yet.

Planned processing steps:

1. **Parse and validate:** `from_json` with an explicit schema. Records that fail to parse, have null keys or impossible values (negative counts, bikes + docks > capacity + margin) go to a **quarantine** output and are counted on the dashboard.
2. **Clean:** drop or flag stations that are `is_installed=0` or `is_renting=0`, and stations whose `last_reported` is days old.
3. **Event time and dedup:** event time = `feed_last_updated`. `withWatermark("event_time", "5 minutes")` then `dropDuplicatesWithinWatermark(["station_id", "event_time"])`. To absorb the 1-second differences between servers, consider deduplicating on the snapshot rounded to the minute.
4. **Enrich:** join with station information (static, broadcast) and with the latest weather.
5. **Windowed features per station:** sliding windows of 15 and 60 minutes, sliding every 5 minutes. Average, minimum and maximum bikes and docks; net change (bikes now − bikes at window start); share of time empty or full.
6. **Inference:** apply the trained model to the feature stream and output `p_bike`, `p_dock` for 15/30/60-minute horizons.
7. **Live evaluation (advanced concept to showcase):** stream-stream join of predictions made at time t with the real station state at t + h, with watermarks on both sides. Produces a rolling Brier score / log-loss / accuracy compared with the baselines.
8. **Sinks:** cleaned snapshots → **Parquet**, partitioned by date (training history); predictions + metrics → the dashboard store.

Cluster notes:
- Kafka partitions = how many tasks read in parallel. Keep keying by station_id.
- Report screenshot: Spark UI with tasks spread over 2 workers (`docker compose up -d --scale spark-worker=2`).

Tasks:
- [x] Cluster in docker compose, baseline job reading Kafka
- [ ] Validation + quarantine output
- [ ] Watermark + dedup
- [ ] Station info + weather joins
- [ ] Windowed feature job
- [ ] Parquet history sink
- [ ] Inference in the stream (with model hot-reload in `foreachBatch`)
- [ ] Live evaluation join

---

## 6. Machine learning

**Status:** not started. No longer blocked: training data = the bike-sharing-history archive (§7).

- **Task:** binary classification. P(bikes ≥ 1) at the start, P(docks ≥ 1) at the destination, for horizons of 15/30/60 min. Optionally split by mechanical/e-bike.
- **Labels:** built from the archive: the station's state at t + h, taken from the snapshot closest to t + h (an as-of join, because snapshots are about 12 min apart, not on a fixed grid).
- **Resolution mismatch (important):** the archive has a snapshot about every 12 min, the live stream every minute. Features must mean the same thing in both, so use lagged values ("bikes 15/30/60 min ago" via as-of lookups) rather than window statistics that depend on how many points fall in a window. Alternatively, downsample the live stream to one snapshot per 10–12 min before computing features.
- **Features:** current bikes, docks and capacity; lagged values and changes (see above); hour, weekday, holiday/school-holiday flag; forecast rain (mm), temperature, wind (all present in both the weather archive and live Open-Meteo; precipitation *probability* is not in the archive, so it is only shown on the dashboard); nearby-station availability (optional).
- **Main model:** Spark ML `GBTClassifier` in a `Pipeline` (`VectorAssembler` → GBT), one model per (target, horizon). Trained in batch on the Parquet history and saved to `models/`. Retrained nightly; the streaming job reloads the newest model in `foreachBatch`.
- **Baselines (to beat, and to report honestly):**
  1. Persistence: "same as now". Very hard to beat at 15 min.
  2. Historical average: P(available) for this station × hour × weekday.
- **Evaluation:** offline time-based split, never a random split. For example, train on Sep 2024 – Aug 2026, validate on Sep–Oct 2026, test on Nov 2026. Also report results on past Christmas holidays (Dec 2024, Dec 2025) separately, since the demo runs during holidays. Metrics: log-loss, Brier score, AUC, **calibration plot** (does "80%" happen 80% of the time?). Online: the live evaluation join from §5.
- **Optional challenger:** a PyTorch GRU over the last 60 minutes of a station's snapshots, plus a learned profile per station. Applied in Spark with `predict_batch_udf`. Only if time allows after the full system works.
- Distributed angle for the report: training and inference both run on the Spark cluster, and the same code would run on a real cluster.

Tasks:
- [ ] Training dataset builder (archive Parquet + weather archive → features + labels)
- [ ] Baselines + offline evaluation notebook/script
- [ ] GBT training script + saved models
- [ ] Hook models into the stream (§5 step 6)
- [ ] (optional) PyTorch GRU challenger

---

## 7. Historical data and hosting

**Status:** source found and checked (2026-12-23). Not downloaded yet.

### Source: [MaxHalford/bike-sharing-history](https://github.com/MaxHalford/bike-sharing-history)

- Saves the GBFS feeds of hundreds of bike-share systems ("git scraping"), Paris included: provider **`smovengo`** = Vélib'. Still active (last push 2026-12-23). Background: [blog post](https://maxhalford.github.io/blog/bike-sharing-forecasting-training-set/).
- **Don't clone the repo** (about 100 GB). Use the **monthly Parquet exports** in a public Google Cloud bucket, readable directly with DuckDB, pandas or Spark:
  - Stations: `https://storage.googleapis.com/bike-sharing-history/stations-v3/paris/smovengo/{YYYY}/{Mon}.parquet` (`{Mon}` = `Jan`, `Feb`, … `Nov`), about 80–110 MB per month
  - Weather: `https://storage.googleapis.com/weather-forecast-history/paris/{YYYY}/{Mon}.parquet`
  - Coverage per month: [ARCHIVES.md](https://github.com/MaxHalford/bike-sharing-history/blob/main/ARCHIVES.md)
- The repo has no license file. Its README has a Citation section: **cite it in the report**.

### Verified facts (checked on the Nov 2026 file)

- **Full snapshots:** every scrape contains all ~1,520 stations, not only the ones that changed. Nov 2026: 5.47 M rows, 1,526 stations, 3,590 scrapes.
- **About 12 min between snapshots** (10th–90th percentile 10.7–13.3 min; longest gap 2 h). The README warns collection is best-effort: a missing snapshot does not mean the station was unavailable.
- **Columns:** `station_id` (VARCHAR; same IDs as the live feed, which has them as numbers), `name`, `short_name` (= live `stationCode`), `latitude`, `longitude`, `capacity`, `num_bikes_available`, `num_docks_available`, `is_installed` / `is_renting` / `is_returning` (BOOLEAN; 0/1 in the live feed), **`scraped_at_utc` (use as event time)**, `committed_at_utc`, and `source_feature_json` (the raw GBFS station record).
- **Mechanical/e-bike split** is only inside the raw JSON: `json_extract(source_feature_json, '$.properties.num_bikes_available_types')` → `[{"mechanical":4},{"ebike":1}]`.
- **Weather archive:** hourly-collected forecasts for the next 24 h: `forecast_at_utc`, `temperature`, `rain` (mm), `wind_speed`. No precipitation probability.
- **Coverage for Paris (rows per month):** Aug 2023 → Nov 2026, about 3.7–4.1 M rows in normal months (5.5 M in Oct–Nov 2026, when scraping became more frequent).
  - **Gap:** Dec 2023 – Jul 2024, apart from a partial Apr 2024.
  - **Thin months:** Aug 2024, Jul 2025, Jul–Aug 2026 (0.6–1.7 M).
  - **Dec 2026 is not exported yet.** Exports are monthly; Nov 2026 is the latest as of 2026-12-23. More recent data is in the `city/paris` branch's git history (README shows how to export it), but that hasn't been tried.

### What this changes

- **No VM recorder needed.** Training uses the archive; our own `velib-producer` provides the 1-minute live stream for the demo.
- Past Christmas holidays (Dec 2024, Dec 2025) are in the archive, so holiday behaviour can be learned and evaluated.
- Differences from the live feed that must be handled: snapshot spacing (12 min vs 1 min, see §6), `station_id` type, booleans vs 0/1, bike-type split only in JSON. The replay producer and the training dataset builder convert archive rows to the live format, so the rest of the pipeline sees one schema.
- No public deployment: graders run `docker compose up` locally.

Tasks:
- [x] Find archived Vélib' data
- [ ] Download script: fetch the chosen months into `data/archive/` (already gitignored)
- [ ] Replay producer (§4)
- [ ] (only if needed) export Dec 2026 from the `city/paris` git branch, or record it ourselves

---

## 8. Visualization (Streamlit)

**Status:** not started.

- Map (pydeck or folium) of stations coloured by predicted availability.
- Inputs: start and destination (station picker; address search via the Adresse API as a bonus), departure time slider (now → +2 h).
- Output cards: P(bike) at the start, P(dock) at the destination, backup stations, rain risk for the trip window, advice text.
- Live panels: recent station counts, model vs baselines metrics over time, quarantined-record count.
- Auto-refresh (e.g. `streamlit-autorefresh`, every 10–30 s).
- Reads from the predictions/metrics store (open question below).

Tasks:
- [ ] Streamlit service in docker compose
- [ ] Route form + probability cards
- [ ] Map + backup stations
- [ ] Rain panel
- [ ] Model-quality panel

---

## 9. Decision log

| Date | Decision | Why |
|---|---|---|
| 2026-12-14 | Live Vélib' GBFS API as the main source, with recorded files replayed as a second mode | Real-time, free, no key; replay makes demos reproducible and the brief allows both |
| 2026-12-14 | Open-Meteo for weather | Free, no key, 15-minute precipitation and historical archive |
| 2026-12-14 | Kafka 4.0 in KRaft mode, single broker, `velib.station_status` with 3 partitions keyed by station_id | No ZooKeeper; per-station ordering; enough parallelism for 2 workers |
| 2026-12-14 | Spark 4.0.1 standalone cluster in Docker, one shared image for master/worker/driver | Python/Spark versions match everywhere; shows a distributed architecture |
| 2026-12-14 | Producer publishes raw records; all cleaning in Spark | Cleaning is graded on the Spark side; the producer stays simple |
| 2026-12-14 | Event time = `feed_last_updated`, not `last_reported` | `last_reported` measured at 50+ min stale |
| 2026-12-14 | Deduplicate in both places: producer skips stale versions, Spark deduplicates within a watermark | Kafka is at-least-once; servers return flipping versions |
| 2026-12-14 | Main model = Spark ML GBT classifier; PyTorch only as an optional challenger | Stays inside the required stack; trees beat neural nets on tabular features |
| 2026-12-14 | Local docker compose for the stack; a VM only for the recorder _(recorder part replaced on 2026-12-23)_ | Course projects are graded locally; recording needs to run 24/7 |
| 2026-12-23 | Training history and replay data = [MaxHalford/bike-sharing-history](https://github.com/MaxHalford/bike-sharing-history) monthly Parquet (Paris / `smovengo`); no recorder or VM | Years of history (incl. past Christmas periods) available now instead of ~3 weeks recorded ourselves; nothing to host |
| 2026-12-23 | Model features must work at the archive's ~12-min resolution (lags via as-of lookups, not window counts) | Training data is ~12 min apart, the live stream 1 min; features must mean the same thing in both |
| 2026-12-23 | Weather features = forecast rain (mm), temperature, wind; precipitation probability only on the dashboard | Only these exist in both the weather archive and live Open-Meteo |

---

## 10. Open questions

- **Store for the dashboard:** Postgres (JDBC from `foreachBatch`) vs Redis vs reading a Kafka topic directly from Streamlit. Leaning towards Postgres: simple SQL from Streamlit and keeps metric history.
- Deduplicate on exact `feed_last_updated` or on the minute?
- Which archive months to train on? Skip the thin months (Aug 2024, Jul 2025, Jul–Aug 2026) or keep them?
- Station-level only, or also "at least one of the k nearest stations" as its own model target?

