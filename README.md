# London Bus Punctuality: Big Data Pipeline

An end-to-end data pipeline that ingests live London bus location data and scheduled timetables from the UK Bus Open Data Service (BODS), stores them in object storage, and analyzes them with Apache Spark to answer operational business questions about service reliability, fleet utilization, and network performance.

> **Note:** This project was completed as part of a group assignment for a graduate course on Modern Data Architectures. It represents collaborative work — I co-led the **Spark processing and analysis layer**, including the data cleaning pipeline, delay-computation framework, and the bus stop utilization business question, and also contributed to building the **NiFi ingestion flows and MinIO storage setup**, while teammates worked on other components of the pipeline. See [My Contribution](#my-contribution) below for details.

---

## Architecture Overview

The pipeline follows a classic Lambda-style architecture with separate batch and streaming ingestion paths, converging on a shared processing layer:

```
┌─────────────────┐     ┌─────────────────┐
│  BODS API       │     │  BODS API       │
│  (Timetables)   │     │  (Vehicle Loc)  │
│  Batch: Daily   │     │  Stream: 10s    │
└────────┬────────┘     └────────┬────────┘
         │                       │
         ▼                       ▼
┌─────────────────┐     ┌─────────────────┐
│  Apache NiFi    │     │  Apache NiFi    │
│  - Fetch ZIP    │     │  - Poll API     │
│  - Extract XML  │     │  - Validate     │
│  - Store to     │     │  - XML→JSON     │
│    MinIO        │     │  - Batch 5min   │
└────────┬────────┘     └────────┬────────┘
         │                       │
         └───────────┬───────────┘
                     ▼
            ┌─────────────────┐
            │  MinIO          │
            │  (S3-compatible)│
            │  raw-bods       │
            │  ├── timetables/│
            │  └── vehicle_/  │
            └────────┬────────┘
                     │
                     ▼
            ┌─────────────────┐
            │  Apache Spark   │
            │  (PySpark)      │
            │  - Flatten      │
            │  - Clean        │
            │  - Match        │
            │  - Analyze      │
            └────────┬────────┘
                     │
                     ▼
            ┌─────────────────┐
            │  Jupyter        │
            │  Notebook       │
            │  (6 Business    │
            │   Questions)     │
            └─────────────────┘
```

### Visual Architecture Diagram

![Architecture Diagram](assets/architecture-diagram.png)

---

## Technologies Used

| Layer | Technology | Purpose |
|-------|-----------|---------|
| **Ingestion** | Apache NiFi 2.x | Orchestrate API polling, validation, format conversion, and object storage writes |
| **Storage** | MinIO | S3-compatible object storage for raw JSON Lines and XML files |
| **Processing** | Apache Spark 3.x (PySpark) | Distributed flattening, cleaning, join/match logic, and aggregation |
| **Analysis** | Jupyter Notebook | Interactive exploration, visualization, and business question answering |
| **Languages** | Python, Groovy | Data transformation, XML parsing, custom NiFi scripts |
| **Data Source** | BODS (UK DfT) | Real-time SIRI-VM vehicle locations + TransXChange timetables |

---

## Data Pipeline

### 1. Ingestion (Apache NiFi)

Two independent NiFi flows handle data collection, running as separate process groups:

![NiFi process groups overview](assets/nifi-flow-overview.png)

#### Timetables — Batch Flow
- **Frequency:** Daily
- **Source:** BODS Dataset API (dataset ID 13649)
- **Steps:**
  1. `InvokeHTTP` — Query catalogue for download URL
  2. `EvaluateJsonPath` — Extract `.url` field dynamically
  3. `InvokeHTTP` — Download ZIP archive
  4. `UnpackContent` — Extract TransXChange XML files
  5. `PutS3Object` — Store in MinIO at `bods/timetables/`

![NiFi Timetables batch flow](assets/nifi-flow-timetables.png)

#### Vehicle Locations — Streaming Flow
- **Frequency:** 10-second polling
- **Source:** BODS SIRI-VM Vehicle Monitoring API
- **Steps:**
  1. `InvokeHTTP` — Poll API with London bounding box
  2. `UpdateAttribute` — Tag selected bus lines (233, 403, 439, 601, 608, 668, B12, HE, S2)
  3. `RouteOnContent` — Validate `<Siri>` XML structure
  4. `ExecuteScript` (Groovy) — Filter by line, convert XML → JSON Lines
  5. `MergeContent` — Batch into 5-minute windows (30 records or 5 min max)
  6. `PutS3Object` — Store in MinIO at `bods/vehicle_locations/`

![NiFi Vehicle Locations streaming flow](assets/nifi-flow-vehicle-location.png)

### 2. Storage (MinIO)

- **Bucket:** `raw-bods`
- **Path structure:**
  ```
  raw-bods/
  ├── bods/
  │   ├── timetables/
  │   │   └── *.xml          (TransXChange schedules)
  │   └── vehicle_locations/
  │       └── bods_vehicle_location_YYYYMMDD_HHMMSS.json
  ```

### 3. Processing (Apache Spark)

The PySpark notebook (`bods-analysis.ipynb`) performs the following transformations:

| Step | Description |
|------|-------------|
| **Flatten** | Extract nested SIRI-VM JSON and parse TransXChange XML into tabular DataFrames |
| **Profile** | Light null-check and distinct-value validation on join columns |
| **Clean** | Drop nulls, deduplicate pings, filter stale readings (>30 min old), resolve inconsistent line identifiers via majority-vote mapping |
| **Match Trips** | Infer journey codes by matching GPS `origin_aimed_departure_time` to scheduled departures (±15 min) |
| **Match Stops** | Link GPS pings to nearest scheduled stop within 150 m using flat-earth approximation |
| **Compute Delay** | `delay_minutes = actual_time − scheduled_time` |
| **Analyze** | Answer 6 business questions via Spark SQL, window functions, and pivot aggregations |

### 4. Business Questions Answered

| # | Question | Technique |
|---|----------|-----------|
| 1 | Which lines/stops have the highest delay frequency? | Severity bands (early/on-time/minor/major/severe), pivot by line/stop |
| 2 | Which lines deviate most from schedule? | Intra-journey "swing" (`max_delay − min_delay`) per trip |
| 3 | Which lines operate the largest fleets? | `countDistinct(vehicle_ref)` by line |
| 4 | Which lines have the smallest gap between consecutive buses? | Window `lag()` on departure times → headway in minutes |
| 5 | Which bus stops are busiest/quietest? | Cross-join pings to stops, 10-minute visit-window collapse |
| 6 | What is the average operating speed per line? | Window `lag()` on GPS coords → distance/time, cap at 120 km/h |

---

## My Contribution

I co-led the **processing and analysis layer** of this pipeline alongside a teammate, and also contributed to the ingestion and storage setup. My primary responsibilities included:

- **Ingestion setup (NiFi + MinIO):** I helped build the NiFi flows (Timetables batch and Vehicle Locations streaming) and set up the MinIO object storage layer — bucket structure, path conventions, and access configuration — that the pipeline writes to.
- **Initial notebook architecture:** I helped design and build the foundational PySpark notebook, including the data cleaning pipeline, deduplication logic, and the core delay-calculation framework that every business question built on.
- **Data quality & matching logic:** I contributed to the GPS-to-stop matching algorithm, the staleness filter (dropping readings >30 minutes old), and the canonical line-mapping logic that resolved inconsistent line identifiers by majority-vote pairing.
- **Bus Stop Utilization analysis:** I owned the "busiest and quietest bus stops" business question, implementing the cross-join ping-to-stop matching, the 10-minute visit-window collapse logic, and the passage distribution analysis.
- **Collaborative validation:** I reviewed and tested ingestion flows, validated analytical outputs against raw data, and contributed to refining the presentation of pipeline architecture and data quality challenges.

While I co-led the Spark analysis layer and contributed to the NiFi/MinIO setup, other business questions and parts of the ingestion pipeline were built collaboratively by the full team.

---

## What I Learned

- **Streaming vs. batch patterns** — Designing different ingestion rhythms (daily batch for static timetables vs. 10-second polling for live locations) within the same pipeline.
- **Real-world data quality** — The BODS feed contained ~80% duplicate GPS pings, inconsistent line identifiers, and unreliable journey codes. Building explicit assumptions and transparent coverage gaps was more valuable than perfect data.
- **Spark window functions** — Using `lag()`, `row_number()`, and `Window.partitionBy()` for time-series analysis (headways, speed estimation, trip matching) without collapsing rows.
- **Geospatial approximations** — At London's latitude, a flat-earth distance approximation is accurate to within meters for sub-150 m matching — a deliberate simplification with documented justification.
- **Collaborative pipeline design** — Creating shared DataFrames (`buses_fresh_df`, `timetable_clean_df`, `stop_delay_df`) so multiple analysts could build on the same cleaned foundation without reprocessing.

---

## How to Run / Replicate

### Prerequisites

- Apache NiFi 2.x
- MinIO Server (or any S3-compatible store)
- Apache Spark 3.x with PySpark
- Jupyter Notebook / JupyterLab
- Python 3.9+ with `xml.etree.ElementTree`

### Setup Steps

1. **Start MinIO** and create a bucket named `raw-bods`
2. **Import NiFi flows** from the `nifi-flows/` directory:
   - `bods-timetables-batch.json`
   - `bods-vehicle-location.json`
3. **Configure credentials** in NiFi controller services:
   - Add your [BODS API key](https://data.bus-data.dft.gov.uk/) to the `InvokeHTTP` processors
   - Add your MinIO access/secret keys to the `AWSCredentialsProviderControllerService`
4. **Run NiFi flows** to populate MinIO with data
5. **Start Jupyter** and open `notebooks/bods-analysis.ipynb`
6. **Update Spark configuration** in the first code cell to match your MinIO endpoint and credentials
7. **Run all cells** sequentially from top to bottom

### Data Source

- [Bus Open Data Service (BODS)](https://data.bus-data.dft.gov.uk/) — UK Department for Transport open data platform

---

## Sample Outputs

> *Charts below are illustrative — rendered from synthetic data shaped like the real Spark output (same columns and delay-band logic as `notebooks/bods-analysis.py`), not from a live pipeline run.*

![Delay Analysis by Line](assets/sample-delay-analysis.png)

![Busiest Stops](assets/sample-busiest-stops.png)

---

## Repository Structure

```
bods-london-bus-pipeline/
├── README.md                          # This file
├── .gitignore                         # Files to exclude from Git
├── notebooks/
│   ├── README.md                      # Notebook setup guide
│   └── bods-analysis.py               # Sanitized Python script version of the notebook
├── nifi-flows/
│   ├── bods-timetables-batch.json     # NiFi flow: batch timetable ingestion
│   └── bods-vehicle-location.json     # NiFi flow: streaming location ingestion
├── docs/
│   └── technical-overview.md          # Detailed pipeline documentation
└── assets/
    ├── architecture-diagram.png       # Full pipeline architecture
    ├── nifi-flow-overview.png         # NiFi process groups overview
    ├── nifi-flow-timetables.png       # NiFi Timetables batch flow detail
    ├── nifi-flow-vehicle-location.png # NiFi Vehicle Locations streaming flow detail
    ├── sample-delay-analysis.png      # Illustrative delay-severity chart
    └── sample-busiest-stops.png       # Illustrative busiest/quietest stops chart
```

> **Note:** The original `.ipynb` notebook file is not committed to Git because it contains large binary outputs and is difficult to diff. The `.py` version in `notebooks/` contains all the code and is easier to review. You can convert between formats using [Jupytext](https://github.com/mwouts/jupytext) or by running `jupyter nbconvert --to script`.

---

## Key Assumptions & Limitations

| Assumption | Rationale |
|-----------|-----------|
| **Journey code inference** | The live feed's `JourneyCode` field is inconsistently populated. We infer trip assignment by matching `origin_aimed_departure_time` to scheduled departures, keeping only matches within ±15 minutes. |
| **Flat-earth distance** | Used for GPS-to-stop matching (1° lat ≈ 111,000 m; 1° lon ≈ 69,000 m at London's latitude). Accurate to within meters for sub-150 m distances — far simpler than haversine with negligible error at this scale. |
| **No interpolated crossings** | Buses passing stops between two GPS pings are excluded rather than estimated. This avoids assuming constant speed/straight-line travel between points. |
| **Speed cap at 120 km/h** | GPS noise or timestamp glitches can produce impossible speeds. Values above 120 km/h are filtered as invalid. |
| **10-minute visit window** | Repeated pings at the same stop within 10 minutes (e.g., boarding, red light) collapse to one passage. A bus returning later counts as a separate passage. |
| **Delay tolerance bands** | "On time" is defined as −1 to +6 minutes, reflecting operational reality rather than strict zero-tolerance. |
| **Match rate transparency** | Delay rankings only cover stop-visits that could be matched to a GPS ping. Low-match lines are flagged rather than filled with estimates. |

---

## Disclaimer

This repository contains a group project completed for a graduate-level course on Modern Data Architectures. While I contributed to specific components as noted above, this was collaborative work with teammates. The project is shared for portfolio and educational purposes only. It is not affiliated with any university, employer, or Transport for London. No proprietary assignment materials, rubrics, or instructor-provided content are included.

---

## License

This project is shared for educational and portfolio purposes. The data source (BODS) is subject to the [UK Department for Transport's open data terms](https://data.bus-data.dft.gov.uk/).
