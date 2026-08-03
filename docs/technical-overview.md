# Technical Overview: BODS London Bus Pipeline

This document provides a detailed walkthrough of the data pipeline architecture, processing logic, and key design decisions. It is derived from the original project documentation with all identifying institutional and personal information removed.

---

## 1. Ingestion Layer

### 1.1 Timetables — Batch Flow

Timetables are relatively static and only change when an operator updates its published schedule. The flow targets a specific BODS dataset containing TransXChange XML files.

**Processing steps:**

1. **Query the BODS catalogue** (`InvokeHTTP`)
   - Calls the BODS Dataset API once per day for the target dataset.
   - Returns JSON metadata including a download URL for the latest timetable ZIP.

2. **Extract the download URL** (`EvaluateJsonPath`)
   - Reads the `url` field from the JSON response using `$.url`.
   - Stores the result as a FlowFile attribute `dataset.url`.
   - This dynamic approach means the flow automatically picks up new versions when the operator publishes an update.

3. **Download the timetable archive** (`InvokeHTTP`)
   - Uses the `dataset.url` attribute as its target URL.
   - Downloads the ZIP archive containing one or more TransXChange XML files.

4. **Unzip the archive** (`UnpackContent`)
   - Decompresses the ZIP into individual XML files.
   - Each file becomes a separate FlowFile for downstream processing.

5. **Store in MinIO** (`PutS3Object`)
   - Stores each XML file in the `raw-bods` bucket under `bods/timetables/{original_filename}.xml`.
   - The original filename is preserved, making it straightforward to trace any processed record back to its source file.

### 1.2 Vehicle Locations — Streaming Flow

This flow ingests live vehicle location data using the SIRI Vehicle Monitoring API. The API is polled every 10 seconds.

**Processing steps:**

1. **Collect data** (`InvokeHTTP`)
   - Calls the BODS Vehicle Monitoring API every 10 seconds.
   - Receives live bus location data in SIRI XML format.
   - A geographic bounding box limits the response to the selected London area.

2. **Define selected lines** (`UpdateAttribute`)
   - Adds a `selected.lines` attribute containing the bus lines included in the analysis.
   - This list is used by the downstream script to filter the API response.

3. **Validate the response** (`RouteOnContent`)
   - Checks that the response contains the `<Siri>` element.
   - Only valid SIRI XML continues; invalid responses are discarded.

4. **Filter and convert** (`ExecuteScript` — Groovy)
   - Reads each `VehicleActivity`, keeps only records whose `PublishedLineName` matches the selected lines, and converts them from XML into JSON Lines.

5. **Create batches** (`MergeContent`)
   - Combines multiple API responses into larger files.
   - A batch is released after 30 FlowFiles or after a maximum wait of 5 minutes.
   - This reduces the number of small files written to storage.

6. **Store in MinIO** (`PutS3Object`)
   - Each batch receives a timestamped filename and is stored in `raw-bods/bods/vehicle_locations/`.

---

## 2. Storage Layer

MinIO is used as the batch storage solution. The raw datasets are organized within the `raw-bods` bucket into separate folders for timetables and vehicle_locations, providing a structured and scalable repository that supports efficient data management and downstream processing.

| Path | Content | Format |
|------|---------|--------|
| `s3a://raw-bods/bods/timetables/*.xml` | Scheduled timetables | TransXChange XML |
| `s3a://raw-bods/bods/vehicle_locations/*.json` | Live vehicle positions | JSON Lines (SIRI-VM) |

---

## 3. Processing Layer (Spark Notebook)

### 3.1 Loading and Flattening Vehicle Position Data

The live GPS feed arrives as deeply nested JSON (SIRI-VM format). The first step pulls out only the fields needed and gives them clear names: vehicle ID, line, direction, position, timestamp, and aimed departure/arrival times.

**A cleanup worth calling out:** the feed carries two different "line identifiers" for the same bus line — an internal reference code and a public-facing line name. In theory these should always match, but in messy real-world data they sometimes don't. The notebook resolves this by finding, for each public line name, whichever internal code appears most often paired with it, and treating that as the "correct" pairing — then dropping the rarer, inconsistent pairings.

### 3.2 Loading and Flattening Timetable Data

Timetables arrive as TransXChange XML, which is a much more complex nested structure than JSON. The parser walks through the XML and reconstructs, for every scheduled bus trip:
- which stops it visits, in order
- the expected time the bus should reach each stop
- which days of the week that trip runs
- the date range over which that schedule is valid

**Key details:**
- Stop-to-stop travel times are stored as *durations between consecutive stops* (e.g., "2 minutes to the next stop"), not as absolute clock times. The parser adds these durations up, starting from the trip's departure time, to get an actual expected time-of-day at every stop.
- Schedules that had already expired before a defined cutoff date are dropped.
- The output is one row per **stop, per scheduled trip, per day of the week**.

### 3.3 Data Profiling

Before cleaning, a light sanity check confirms that the columns about to be joined on (`line_ref`/`line_id`, `direction_ref`/`direction`, `journey_code`, coordinates) are populated and have a reasonable number of distinct values.

### 3.4 Data Cleaning

**Vehicle position data:**
- Rows missing essential fields (coordinates, vehicle ID, line) are dropped.
- Duplicate readings (same vehicle, line, direction, timestamp) are removed. **This step matters significantly** — the raw feed contains a large number of duplicate readings.
- **Staleness filter:** readings where more than 30 minutes passed between GPS recording and API delivery are dropped.

**Timetable data:**
- Rows missing stop coordinates or expected time are dropped.

### 3.5 Matching GPS Pings to Scheduled Stops

This is the conceptual core of the pipeline. There is no direct signal saying "the bus passed this stop at this time" — that has to be **inferred**.

#### Step A — Infer the scheduled trip (journey code assumption)

The live feed carries a field meant to link a live trip back to its scheduled counterpart (a "journey code"), but this field proved unreliable/inconsistently populated. Instead, the notebook **infers** which scheduled trip a reading belongs to using the trip's *aimed departure time*.

**Logic:**
1. From the timetable, build one row per scheduled trip (line + direction + day of week), using each trip's first stop to get its scheduled departure time.
2. Every live GPS reading also carries the *aimed* departure time for the trip it's on.
3. For each reading, compare its aimed departure time against every scheduled trip sharing the same line, direction, and day of week.
4. Keep only the scheduled trip with the **smallest** time difference.
5. If even the closest match is more than 15 minutes off, the reading is discarded.

The result is a **presumed** journey code for every surviving reading — explicitly labelled as an inference, not a fact read directly from the data.

#### Step B — Match GPS reading to nearest stop

Once a reading is tied to a specific presumed scheduled trip, it's compared against every stop *that trip is scheduled to visit*, and the distance between the bus's GPS position and each stop is calculated.

**Distance simplification:** a flat-map approximation is used (treating degrees of latitude and longitude as fixed distances) rather than haversine. This is a reasoned choice: every stop and vehicle in this dataset sits within London, in a narrow band of latitude where the flat approximation is accurate to within a few meters, and we only care about distances under ~150 m.

Only GPS pings within 150 m count as "the bus was at that stop." Among all pings near a given stop for a given trip, only the *single closest one* is kept.

**Coverage gap:** sometimes a bus passes a stop between two pings without either being close enough. The notebook does **not** estimate a crossing time — that would require assuming constant speed in a straight line. Instead, that stop passage is excluded, and the resulting match rate is reported transparently.

### 3.6 Computing Delay

Once the actual time (from the closest GPS ping) and expected time (from the timetable) are known for a stop-visit, delay is simply:

```
delay_minutes = actual_time − scheduled_time
```

Positive = late; negative = early.

### 3.7 Business Question 1 — Delay Frequency

Every stop-visit is sorted into severity bands:
- **Early** — >1 min ahead of schedule
- **On time** — within −1 to +6 minutes
- **Minor delay** — 6 to 15 minutes late
- **Major delay** — 15 to 30 minutes late
- **Severe delay** — ≥30 minutes late

Rankings are produced by stop and by line, restricted to stops with at least 5 matched passages.

### 3.8 Business Question 2 — Busiest/Quietest Stops

This uses a broader approach than the trip-matched data:
1. Every GPS ping is matched to its nearest stop (within 150 m).
2. Repeated pings at the same stop by the same vehicle within ~10 minutes are collapsed into one passage.
3. Stops are ranked by number of distinct passages.

### 3.9 Business Question 3 — Schedule Deviation (Swing)

Measures how much delay *changes* over the course of a single trip:
- For each trip: compute `swing = max_delay − min_delay` across all its matched stops.
- A large swing means the bus's lateness changed a lot mid-route.
- Lines are ranked by average swing.

### 3.10 Business Question 4 — Fleet Size

Counts distinct `vehicle_ref` values observed per line. This is an estimate of the operating fleet during the capture window, not a claim about total fleet ownership.

### 3.11 Business Question 5 — Service Frequency (Headway)

Measures the gap between consecutive scheduled departures per line and direction:
1. Identify distinct departures per line, direction, and date.
2. Order chronologically and compute gap from previous departure.
3. Average gaps by line; only lines with ≥5 observed gaps are ranked.

### 3.12 Business Question 6 — Average Operating Speed

Estimates speed from consecutive GPS pings per vehicle:
1. For each vehicle, order readings chronologically.
2. Look up previous position and timestamp using a Spark window function.
3. Compute straight-line distance and elapsed time.
4. Filter out speeds above 120 km/h (GPS noise).
5. Average valid speeds by line.

---

## 4. Summary of Key Assumptions

| Assumption | Why It Was Made |
|-----------|-----------------|
| Journey code inferred from closest-matching aimed departure time | The live feed's own journey-code field proved unreliable; departure time is a more dependable signal |
| Presumed match discarded if >15 min off | Avoids forcing a low-confidence trip assignment |
| Readings older than 30 minutes dropped | Old positions no longer represent current bus location |
| Flat-earth distance (not haversine) | Accurate enough at London's scale and at sub-150 m distances; simpler and faster |
| 150 m matching radius for "at a stop" | Balances GPS accuracy (~5–10 m) against false positives |
| No estimated crossing time when bus passes between two pings | Avoids assuming constant speed/straight-line travel |
| Small lateness (up to a few minutes) still counts as "on time" | Reflects operational reality rather than strict zero-tolerance |
| Delay rankings only cover matched stop-visits | Transparency about coverage gaps rather than filling them with estimates |
| Repeated pings near the same stop within 10 min collapse into one passage | A lingering bus shouldn't be counted as multiple visits |
| Intra-journey "swing" used as schedule-deviation metric | Captures the experience of an intermediate passenger, not just the terminus |
| Fleet size counts distinct vehicles *observed reporting* | Reflects what the data can actually show during the capture window |
| Minimum of 5 observed gaps required before ranking headway | Avoids ranking based on 1–2 data points |
| Speed estimated from straight-line distance between consecutive pings, capped at 120 km/h | Straight-line distance is a reasonable short-interval approximation; the cap filters out GPS/timestamp noise |
