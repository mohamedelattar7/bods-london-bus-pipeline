# BODS London Bus Analysis
## Modern Data Architectures for Big Data — Group Assignment

This notebook is the group's final deliverable that builds one shared, reusable data pipeline from BODS live vehicle positions and scheduled timetables, then answers every business question the group is submitting

Table of contents:

* [Description](#0)
* [Notebook environment setup](#1)
* [Configuration](#1.1)
* [Step 1 - Load & flatten vehicle location data](#2)
* [Step 2 - Load & flatten timetable data](#3)
* [Step 3 - Data profiling](#4)
* [Step 4 - Data cleaning](#5)
* [Step 5 - Indicator calculation](#6)
  * [5a. Matching GPS pings to scheduled stop passages](#6.1)
  * [5b. Computing delay](#6.2)
* [Step 6 - Business Questions](#7)

  * [Improve Service Reliability](#7.1)
    * [1. Identify stops delays: Which lines have the highest percentage of delayed stop-passages?](#7.1.1)
    * [2. Monitor Schedule Adherence: Which lines deviate most from their expected schedule?](#7.1.2)

  * [Optimize Network Operations](#7.2)
    * [3. Optimize Fleet Utilization: Which lines operate the largest fleets?](#7.2.1)
    * [4. Evaluate Service Frequency: Which lines have the smallest average gap between consecutive buses?](#7.2.2)
    * [5. Bus Stop Utilization: Which bus stops are the busiest/quietest?](#7.2.3)
    * [6. Measure Operational Performance: What is the average operating speed of each Go-Ahead London bus line?](#7.2.4)
<a id='0'></a>
## Description

**Data sources (already ingested into MinIO by our NiFi flows):**

| Source | Format | Bucket path |
|---|---|---|
| BODS AVL — SIRI-VM vehicle locations | JSON Lines | `s3a://raw-bods/bods/vehicle_locations/*.json` |
| BODS Timetables — TransXChange | XML | `s3a://raw-bods/bods/timetables/*.xml` |

**Shared pipeline:**
1. Load and flatten both sources.
2. Profile and clean both DataFrames.
3. Match GPS pings to nearby stops (within a configurable radius) — this shared matching step, and the DataFrames it produces (`buses_fresh_df`, `timetable_clean_df`, `actual_passage_df`, `stop_delay_df`), are what every business question below builds on.
<a id='1'></a>
## Notebook environment setup

Configure Pandas for display, create the Spark Session, and point it at MinIO.
import pandas as pd

pd.set_option('display.max_colwidth', None)
from pyspark.sql.session import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark_session = \
  SparkSession.builder\
              .appName("BODS London Bus Analysis")\
              .getOrCreate()
spark_session.conf.set("spark.sql.shuffle.partitions", "10")

print(f"This cluster relies on Spark '{spark_session.version}'")
spark_session.conf.set("spark.sql.session.timeZone", "UTC")

print("spark.sql.session.timeZone:", spark_session.conf.get("spark.sql.session.timeZone"))
spark_session.createDataFrame([(1,)], ["x"]).select(
    F.current_timestamp().alias("spark_now")
).show(truncate=False)
spark_session.sparkContext._jsc.hadoopConfiguration().set("fs.s3a.access.key", "<YOUR_MINIO_ACCESS_KEY>")
spark_session.sparkContext._jsc.hadoopConfiguration().set("fs.s3a.secret.key", "<YOUR_MINIO_SECRET_KEY>")
spark_session.sparkContext._jsc.hadoopConfiguration().set("fs.s3a.path.style.access", "true")
spark_session.sparkContext._jsc.hadoopConfiguration().set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
spark_session.sparkContext._jsc.hadoopConfiguration().set("fs.s3a.endpoint", "http://localhost:9000")
<a id='1.1'></a>
## Configuration

Every tunable constant used anywhere in this notebook, in one place, so nothing is redefined further down and anyone on the team can adjust a threshold without hunting for where it's used.
# --- Data cleaning ---
STALE_THRESHOLD_MINUTES = 30          # max age (minutes) of a GPS ping before it's dropped as stale

# --- Timetable parsing ---
INACTIVE_CUTOFF_DATE = "2026-06-30"   # services whose OperatingPeriod ends before this are dropped as expired

# --- GPS-to-stop matching (shared by "highest delay frequency" and "busiest stop" questions) ---
MATCH_RADIUS_M = 150                  # a GPS ping within this many metres of a stop counts as "at that stop"

# --- Delay severity bands (used by the "highest delay frequency" question) ---
ON_TIME_EARLY_MIN = -1                # minutes before schedule still considered on time
ON_TIME_LATE_MIN = 6                  # minutes after schedule still considered on time
MINOR_DELAY_MAX_MIN = 15
MAJOR_DELAY_MAX_MIN = 30

DELAY_STATUS_LEVELS = ["1_early", "2_on_time", "3_minor_delay", "4_major_delay", "5_severe_delay"]
EARLY, ON_TIME, MINOR_DELAY, MAJOR_DELAY, SEVERE_DELAY = DELAY_STATUS_LEVELS

MAX_DEPARTURE_DIFF_SECONDS = 900  # discard presumed matches more than 15 min off
<a id='2'></a>
## Step 1 - Load & flatten vehicle location data
locations_raw_df = spark_session.read\
                              .json("s3a://raw-bods/bods/vehicle_locations/*.json")
locations_raw_df.printSchema()
print(f"Total raw location records: {locations_raw_df.count()}")
### Flattening the nested SIRI-VM structure

We navigate into `MonitoredVehicleJourney` (trip/vehicle identification) and the sibling `Extensions.VehicleJourney.Operational.TicketMachine` block, which carries `JourneyCode` — our join key back to the timetable. The column selection below is intentionally wider than strictly needed for question 1 — it also carries what the rest of the team needs for their own business questions: `vehicle_ref` (fleet size, headways), `direction_ref` + `recorded_at` (headways, velocity), `latitude`/`longitude` (velocity), `block_ref` and `bearing` (available for free from the raw feed).
mvj = "Siri.ServiceDelivery.VehicleMonitoringDelivery.VehicleActivity.MonitoredVehicleJourney"
activity = "Siri.ServiceDelivery.VehicleMonitoringDelivery.VehicleActivity"
ticket_machine = "Siri.ServiceDelivery.VehicleMonitoringDelivery.VehicleActivity.Extensions.VehicleJourney.Operational.TicketMachine"

buses_df = locations_raw_df.select(
    F.to_timestamp(F.col("Siri.ServiceDelivery.ResponseTimestamp")).alias("api_response_at"),

    # --- vehicle and line identification ---
    F.col(f"{mvj}.VehicleRef").alias("vehicle_ref"),
    F.col(f"{mvj}.LineRef").alias("line_ref"),
    F.col(f"{mvj}.PublishedLineName").alias("published_line_ref"),
    F.col(f"{mvj}.OperatorRef").alias("operator_ref"),
    F.col(f"{mvj}.DestinationName").alias("destination_name"),
    F.col(f"{mvj}.OriginName").alias("origin_name"),
    F.col(f"{mvj}.DirectionRef").alias("direction_ref"),
    F.col(f"{mvj}.BlockRef").alias("block_ref"),
    F.col(f"{mvj}.Bearing").cast("int").alias("bearing"),

    # --- scheduled journey identification (join key back to the timetable) ---
    #F.col(f"{ticket_machine}.JourneyCode").alias("journey_code"),
    F.col(f"{mvj}.FramedVehicleJourneyRef.DataFrameRef").alias("data_frame_ref"),

    # --- position ---
    F.col(f"{mvj}.VehicleLocation.Latitude").cast("double").alias("latitude"),
    F.col(f"{mvj}.VehicleLocation.Longitude").cast("double").alias("longitude"),

    # --- record timestamp ---
    F.to_timestamp(F.col(f"{activity}.RecordedAtTime")).alias("recorded_at"),
    F.to_timestamp(F.col(f"{mvj}.OriginAimedDepartureTime")).alias("origin_aimed_departure_time"),
    F.to_timestamp(F.col(f"{mvj}.DestinationAimedArrivalTime")).alias("dest_aimed_departure_time"),
)

buses_df = buses_df.withColumn(
    "direction_ref",
    F.when(F.col("direction_ref") == 1, "outbound")
     .when(F.col("direction_ref") == 2, "inbound")
     .otherwise(F.col("direction_ref"))
)

buses_df.printSchema()
# --- Count how often each (line_ref, published_line_ref) combination occurs ---
line_ref_counts_df = buses_df.groupBy("line_ref", "published_line_ref")\
    .agg(F.count("*").alias("num_readings"))

# --- Find the most frequent published_line_ref for each published_line_ref ---
most_frequent_per_line_ref_df = line_ref_counts_df.groupBy("published_line_ref")\
    .agg(F.max("num_readings").alias("max_readings"))

canonical_line_mapping_df = line_ref_counts_df.join(
    most_frequent_per_line_ref_df, on="published_line_ref"
).filter(F.col("num_readings") == F.col("max_readings"))\
 .select("line_ref", "published_line_ref")\
 .dropDuplicates(["published_line_ref"])  # tie-break: if two combos are equally frequent, keep just one

# --- Keep only rows matching the canonical mapping; everything else was a rarer/inconsistent pairing ---
before_count = buses_df.count()

buses_df = buses_df.join(canonical_line_mapping_df, on=["line_ref", "published_line_ref"])

after_count = buses_df.count()
print(f"Rows before canonical line filter: {before_count}")
print(f"Rows after:                        {after_count}")
print(f"Rows dropped (inconsistent line_ref/published_line_ref pairing): {before_count - after_count}")
<a id='3'></a>
## Step 2 - Load & flatten timetable data

The timetable feed arrives as TransXChange XML, not JSON, so it needs a small XML parser instead of a `spark.read.json`/`spark.read.csv` call. We read every file as a `binaryFile`, parse it in Python with `xml.etree.ElementTree`, and turn it into a flat Spark DataFrame via `rdd.flatMap`.
import re
import xml.etree.ElementTree as ET

from pyspark.sql.types import IntegerType, StringType, StructField, StructType

NS = {"tx": "http://www.transxchange.org.uk/"}
DAY_NAMES = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]

# One row = one expected stop time for a given vehicle journey on a given day of week.
TIMETABLE_SCHEMA = StructType(
    [
        StructField("source_file", StringType()),
        StructField("line_id", StringType()),
        StructField("line_name", StringType()),
        StructField("service_code", StringType()),
        StructField("direction", StringType()),
        StructField("origin", StringType()),
        StructField("destination", StringType()),
        StructField("day_of_week", StringType()),
        StructField("operating_period_start", StringType()),
        StructField("operating_period_end", StringType()),
        StructField("vehicle_journey_code", StringType()),
        StructField("journey_code", StringType()),
        StructField("stop_sequence", IntegerType()),
        StructField("stop_ref", StringType()),
        StructField("stop_name", StringType()),
        StructField("stop_latitude", StringType()),
        StructField("stop_longitude", StringType()),
        StructField("expected_time", StringType()),
    ]
)
def _iso_duration_to_seconds(duration):
    """Converts a simplified ISO 8601 duration used by TransXChange (e.g. PT2M, PT1H5M, PT0S) into seconds."""
    if not duration:
        return 0
    match = re.match(r"PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?", duration)
    if not match:
        return 0
    h, m, s = (int(x) if x else 0 for x in match.groups())
    return h * 3600 + m * 60 + s


def _time_to_seconds(hhmmss):
    """Converts a HH:MM:SS string into total seconds since midnight."""
    h, m, s = (int(x) for x in hhmmss.split(":"))
    return h * 3600 + m * 60 + s


def _seconds_to_hhmmss(total_seconds):
    """Converts total seconds back into a HH:MM:SS string, wrapping around midnight for trips that cross it."""
    total_seconds = total_seconds % (24 * 3600)
    h, rem = divmod(total_seconds, 3600)
    m, s = divmod(rem, 60)
    return f"{h:02d}:{m:02d}:{s:02d}"


def _local(tag):
    """Strips the XML namespace prefix from a tag, e.g. '{ns}Monday' -> 'Monday'."""
    return tag.split("}")[-1]
def parse_transxchange(path, content):
    rows = []
    try:
        root = ET.fromstring(content)
    except ET.ParseError:
        return rows

    filename = path.split("/")[-1]

    # --- Stops: map StopPointRef -> (CommonName, Latitude, Longitude) ---
    stop_info = {}
    stop_points_el = root.find("tx:StopPoints", NS)
    if stop_points_el is not None:
        for sp in stop_points_el.findall("tx:AnnotatedStopPointRef", NS):
            ref_el = sp.find("tx:StopPointRef", NS)
            name_el = sp.find("tx:CommonName", NS)
            location_el = sp.find("tx:Location", NS)
            lat_el = location_el.find("tx:Latitude", NS) if location_el is not None else None
            lon_el = location_el.find("tx:Longitude", NS) if location_el is not None else None
            if ref_el is not None:
                stop_info[ref_el.text] = {
                    "name": name_el.text if name_el is not None else None,
                    "latitude": lat_el.text if lat_el is not None else None,
                    "longitude": lon_el.text if lon_el is not None else None,
                }

    # --- JourneyPatternSections: section_id -> ordered list of stop-to-stop links ---
    jp_sections = {}
    jps_el = root.find("tx:JourneyPatternSections", NS)
    if jps_el is not None:
        for section in jps_el.findall("tx:JourneyPatternSection", NS):
            section_id = section.get("id")
            links = []
            for link in section.findall("tx:JourneyPatternTimingLink", NS):
                from_el = link.find("tx:From", NS)
                to_el = link.find("tx:To", NS)
                rt_el = link.find("tx:RunTime", NS)
                run_time = _iso_duration_to_seconds(rt_el.text if rt_el is not None else "PT0S")
                links.append(
                    {
                        "from_ref": from_el.find("tx:StopPointRef", NS).text,
                        "to_ref": to_el.find("tx:StopPointRef", NS).text,
                        "run_time": run_time,
                    }
                )
            jp_sections[section_id] = links

    services_el = root.find("tx:Services", NS)
    if services_el is None:
        return rows

    for service in services_el.findall("tx:Service", NS):
        service_code_el = service.find("tx:ServiceCode", NS)
        service_code = service_code_el.text if service_code_el is not None else None

        op_period = service.find("tx:OperatingPeriod", NS)
        period_start_el = op_period.find("tx:StartDate", NS) if op_period is not None else None
        period_end_el = op_period.find("tx:EndDate", NS) if op_period is not None else None
        period_start = period_start_el.text if period_start_el is not None else None
        period_end = period_end_el.text if period_end_el is not None else None

        # Skip services that are no longer active: if EndDate exists and is
        # before the cutoff, this service has already expired.
        if period_end is not None and period_end < INACTIVE_CUTOFF_DATE:
            continue

        # Days of week this Service operates on (covers the common shorthand tags too)
        days_of_week = []
        op_profile = service.find("tx:OperatingProfile", NS)
        if op_profile is not None:
            dow_el = op_profile.find("tx:RegularDayType/tx:DaysOfWeek", NS)
            if dow_el is not None:
                for day in dow_el:
                    tag = _local(day.tag)
                    if tag in DAY_NAMES:
                        days_of_week.append(tag)
                    elif tag == "MondayToFriday":
                        days_of_week.extend(DAY_NAMES[0:5])
                    elif tag == "MondayToSaturday":
                        days_of_week.extend(DAY_NAMES[0:6])
                    elif tag == "Weekend":
                        days_of_week.extend(["Saturday", "Sunday"])

        lines_el = service.find("tx:Lines", NS)
        line_map = {}
        if lines_el is not None:
            for line in lines_el.findall("tx:Line", NS):
                line_name_el = line.find("tx:LineName", NS)
                line_map[line.get("id")] = {"line_name": line_name_el.text if line_name_el is not None else None}

        std_service = service.find("tx:StandardService", NS)
        origin_el = std_service.find("tx:Origin", NS) if std_service is not None else None
        destination_el = std_service.find("tx:Destination", NS) if std_service is not None else None
        origin = origin_el.text if origin_el is not None else None
        destination = destination_el.text if destination_el is not None else None

        journey_patterns = {}
        if std_service is not None:
            for jp in std_service.findall("tx:JourneyPattern", NS):
                direction_el = jp.find("tx:Direction", NS)
                section_ref_el = jp.find("tx:JourneyPatternSectionRefs", NS)
                journey_patterns[jp.get("id")] = {
                    "direction": direction_el.text if direction_el is not None else None,
                    "section_ref": section_ref_el.text if section_ref_el is not None else None,
                }

        vjs_el = root.find("tx:VehicleJourneys", NS)
        if vjs_el is None:
            continue

        for vj in vjs_el.findall("tx:VehicleJourney", NS):
            service_ref_el = vj.find("tx:ServiceRef", NS)
            if service_ref_el is None or service_ref_el.text != service_code:
                continue

            line_ref_el = vj.find("tx:LineRef", NS)
            jp_ref_el = vj.find("tx:JourneyPatternRef", NS)
            dep_time_el = vj.find("tx:DepartureTime", NS)
            vj_code_el = vj.find("tx:VehicleJourneyCode", NS)
            journey_code_el = vj.find("tx:Operational/tx:TicketMachine/tx:JourneyCode", NS)

            if jp_ref_el is None or dep_time_el is None:
                continue

            jp_info = journey_patterns.get(jp_ref_el.text)
            if jp_info is None:
                continue

            section_links = jp_sections.get(jp_info["section_ref"], [])
            line_info = line_map.get(line_ref_el.text, {}) if line_ref_el is not None else {}
            dep_seconds = _time_to_seconds(dep_time_el.text)

            # Build the ordered stop sequence with cumulative time offset from departure
            stops_in_order = []
            running = 0
            if section_links:
                first = section_links[0]
                stops_in_order.append((1, first["from_ref"], running))
                for i, link in enumerate(section_links, start=2):
                    running += link["run_time"]
                    stops_in_order.append((i, link["to_ref"], running))

            for seq, stop_ref, offset_seconds in stops_in_order:
                stop_data = stop_info.get(stop_ref, {})
                for day in days_of_week or [None]:
                    rows.append(
                        {
                            "source_file": filename,
                            "line_id": line_ref_el.text if line_ref_el is not None else None,
                            "line_name": line_info.get("line_name"),
                            "service_code": service_code,
                            "direction": jp_info["direction"],
                            "origin": origin,
                            "destination": destination,
                            "day_of_week": day,
                            "operating_period_start": period_start,
                            "operating_period_end": period_end,
                            "vehicle_journey_code": vj_code_el.text if vj_code_el is not None else None,
                            "journey_code": journey_code_el.text if journey_code_el is not None else None,
                            "stop_sequence": seq,
                            "stop_ref": stop_ref,
                            "stop_name": stop_data.get("name"),
                            "stop_latitude": stop_data.get("latitude"),
                            "stop_longitude": stop_data.get("longitude"),
                            "expected_time": _seconds_to_hhmmss(dep_seconds + offset_seconds),
                        }
                    )
    return rows
TIMETABLES_INPUT_PATH = "s3a://raw-bods/bods/timetables/*.xml"

timetable_raw_df = spark_session.read.format("binaryFile").load(TIMETABLES_INPUT_PATH)

parsed_rdd = timetable_raw_df.select("path", "content").rdd.flatMap(
    lambda row: parse_transxchange(row["path"], row["content"])
)

timetable_df = spark_session.createDataFrame(parsed_rdd, schema=TIMETABLE_SCHEMA)

print(f"Total rows (line x stop x day): {timetable_df.count()}")
timetable_df.printSchema()
timetable_df.limit(10).toPandas()
<a id='4'></a>
## Step 3 - Data profiling

**Entities:** vehicle, bus stop, scheduled vehicle journey.
**Metrics:** delay in minutes, count of stop passages.
**Dimensions:** line, direction, day of week, stop.

We keep profiling light here — just enough to confirm the columns we're about to join on (`line_ref`/`line_id`, `direction_ref`/`direction`, `journey_code`, latitude/longitude) are populated and reasonably distinct, rather than repeating the full column-by-column treatment for every field.
join_cols_locations = ["published_line_ref", "direction_ref", "latitude", "longitude"]

print("Nulls in vehicle location join columns:")
buses_df.select(
    [F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in join_cols_locations]
).toPandas()
join_cols_timetable = ["line_id", "direction", "day_of_week", "journey_code", "stop_latitude", "stop_longitude", "expected_time"]

print("Nulls in timetable join columns:")
timetable_df.select(
    [F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in join_cols_timetable]
).toPandas()
print("Distinct values in key dimensions:")
print(f"  Location lines:          {buses_df.select('published_line_ref').distinct().count()}")
print(f"  Timetable lines:         {timetable_df.select('line_name').distinct().count()}")
print(f"  Timetable journey codes: {timetable_df.select('journey_code').distinct().count()}")
print(f"  Timetable stops:         {timetable_df.select('stop_ref').distinct().count()}")
<a id='5'></a>
## Step 4 - Data cleaning
buses_clean_df = (
    buses_df
    .filter(
        F.col("latitude").isNotNull()
        & F.col("longitude").isNotNull()
        & F.col("vehicle_ref").isNotNull()
        & F.col("published_line_ref").isNotNull()
    )
    .withColumn(
        "reading_age_minutes",
        (F.col("api_response_at").cast("long") - F.col("recorded_at").cast("long")) / 60
    )
)
print(f"Raw readings: {buses_df.count()}")

print(f"After null cleaning: {buses_clean_df.count()}")

buses_clean_df = buses_clean_df.dropDuplicates(["vehicle_ref","direction_ref", "published_line_ref", "recorded_at"])

print(f"After duplicated cleaning: {buses_clean_df.count()}")

buses_fresh_df = buses_clean_df.filter(F.col("reading_age_minutes") <= STALE_THRESHOLD_MINUTES)

print(f"After staleness filter (<= {STALE_THRESHOLD_MINUTES} min): {buses_fresh_df.count()}")
timetable_clean_df = timetable_df.filter(
    F.col("stop_latitude").isNotNull()
    & F.col("stop_longitude").isNotNull()
    & F.col("expected_time").isNotNull()
)

print(f"Raw scheduled stop-passages: {timetable_df.count()}")
print(f"After cleaning:              {timetable_clean_df.count()}")
<a id='6'></a>
## Step 5 - Indicator calculation

For every scheduled stop passage, infer when the bus actually got there, and how late (or early) it was. The result — `stop_delay_df` — is a shared building block business question 1 uses directly; `buses_fresh_df` and `timetable_clean_df` (cleaned in Step 4) are the shared building blocks every other business question below builds on.
<a id='6.1'></a>
### 5a. Matching GPS pings to scheduled stop passages

We don't have a "bus passed this stop" event, so we infer it: for each scheduled (line, direction, day of week, journey) we look at every GPS ping recorded for that same trip, compute how far it is from each of that trip's stops, and treat the *closest* ping within `MATCH_RADIUS_M` as "the bus was at that stop at that time".

**Distance:** we use a flat-earth (equirectangular) approximation — `1° latitude ≈ 111,000 m`, `1° longitude ≈ 69,000 m` at London's latitude (≈51.5°N) — instead of a general haversine formula. This is a deliberate simplification: every stop and vehicle position in this dataset sits inside London, within about one degree of latitude, so a single fixed longitude-scale constant is accurate to within a few meters anywhere in the data; and we only ever care about distances up to our matching radius (well under 1 km), where Earth's curvature contributes centimeters of error.

BODS pings arrive roughly every 10-30 seconds, so most stops will have a ping nearby. But a bus on a fast road, or a vehicle reporting less frequently, can pass a stop between two pings with neither one close enough. We don't invent a crossing time for that case. We simply exclude that stop passage and report the resulting match rate below, instead of guessing.
buses_with_day_df = buses_fresh_df\
    .withColumn("recorded_at_local", F.from_utc_timestamp(F.col("recorded_at"), "Europe/London"))\
    .withColumn("service_date_local", F.to_date(F.col("recorded_at_local")))\
    .withColumn("day_of_week", F.date_format(F.col("recorded_at_local"), "EEEE"))
time_range = buses_with_day_df.select(
    F.date_format('recorded_at_local', 'yyyy-MM-dd HH:mm:ss').alias('recorded_at_local_str')
).select(
    F.min('recorded_at_local_str').alias('min_time'),
    F.max('recorded_at_local_str').alias('max_time')
).first()

print(f"Minimum and maximum time of the location data: {time_range['min_time']} to {time_range['max_time']} (London Time)")
# --- 1. One row per scheduled trip (line, direction, day), with its departure time ---
journeys_df = timetable_clean_df.filter(F.col("stop_sequence") == 1)\
    .select(
        "line_name",
        "direction",
        "day_of_week",
        "journey_code",
        F.col("expected_time").alias("scheduled_departure_time"),
    ).distinct()

# --- 2. AVL's aimed departure time, converted from UTC to local time ---
buses_with_local_departure_df = buses_with_day_df.withColumn(
    "origin_aimed_departure_local",
    F.from_utc_timestamp(F.col("origin_aimed_departure_time"), "Europe/London")
)

# --- Candidates: join every reading with every trip on the same line/direction/day,
#         and compute the difference (in seconds) between the aimed and scheduled times ---
journey_candidates_df = (
    buses_with_local_departure_df.alias("loc")
    .join(
        journeys_df.alias("j"),
        (F.col("loc.published_line_ref") == F.col("j.line_name"))
        & (F.col("loc.direction_ref") == F.col("j.direction"))
        & (F.col("loc.day_of_week") == F.col("j.day_of_week")),
    )
    .select(
        F.col("loc.vehicle_ref"),
        F.col("loc.published_line_ref"),
        F.col("loc.direction_ref"),
        F.col("loc.service_date_local"),
        F.col("loc.recorded_at"),
        F.col("loc.day_of_week"),
        F.col("loc.latitude"),
        F.col("loc.longitude"),
        F.col("loc.origin_aimed_departure_local"),
        F.col("j.scheduled_departure_time"),
        F.col("j.journey_code"),
        F.col("loc.vehicle_ref")
    )
    .withColumn(
        "scheduled_departure_local",
            F.to_timestamp(F.concat(F.col("service_date_local"), F.lit(" "), F.col("scheduled_departure_time")))
    )
    .withColumn(
        "departure_diff_seconds",
        F.abs(F.col("origin_aimed_departure_local").cast("long") - F.col("scheduled_departure_local").cast("long"))
    )
)


# --- 4. Keep only the closest-in-time trip for each reading ---
PING_KEYS = ["vehicle_ref", "published_line_ref", "direction_ref", "service_date_local", "recorded_at"]

closest_departure_df = journey_candidates_df.groupBy(PING_KEYS)\
    .agg(F.min("departure_diff_seconds").alias("min_departure_diff_seconds"))

tie_break_window = Window.partitionBy(*PING_KEYS).orderBy("departure_diff_seconds", "journey_code")

presumed_journey_df = journey_candidates_df.join(closest_departure_df, on=PING_KEYS)\
    .filter(F.col("departure_diff_seconds") == F.col("min_departure_diff_seconds"))\
    .filter(F.col("departure_diff_seconds") <= MAX_DEPARTURE_DIFF_SECONDS)\
    .withColumn("tie_rank", F.row_number().over(tie_break_window))\
    .filter(F.col("tie_rank") == 1)\
    .drop("tie_rank", "min_departure_diff_seconds", "departure_diff_seconds", "scheduled_departure_local")\
    .withColumnRenamed("journey_code", "journey_code_assumed")

print(f"Readings with a presumed journey: {presumed_journey_df.count()} out of {buses_with_local_departure_df.count()}")
candidate_matches_df = (
    presumed_journey_df.alias("loc")
    .join(
        timetable_clean_df.alias("tt"),
        (F.col("loc.published_line_ref") == F.col("tt.line_name"))
        & (F.col("loc.direction_ref") == F.col("tt.direction"))
        & (F.col("loc.day_of_week") == F.col("tt.day_of_week"))
        & (F.col("loc.journey_code_assumed") == F.col("tt.journey_code")),
    )
    .select(
        F.col("loc.vehicle_ref"),
        F.col("loc.published_line_ref"),
        F.col("loc.direction_ref"),
        F.col("loc.journey_code_assumed"),
        F.col("loc.service_date_local"),
        F.col("loc.origin_aimed_departure_local"),
        F.col("loc.latitude"),
        F.col("loc.longitude"),
        F.col("loc.recorded_at"),
        F.col("tt.stop_ref"),
        F.col("tt.stop_name"),
        F.col("tt.stop_latitude"),
        F.col("tt.stop_longitude"),
        F.col("tt.expected_time"),
    )
)

print(f"Candidate (ping, scheduled stop) pairs: {candidate_matches_df.count()}")
candidate_matches_df = candidate_matches_df.withColumn(
    "distance_m",
    F.sqrt(
        F.pow((F.col("latitude") - F.col("stop_latitude").cast("double")) * 111000, 2)
        + F.pow((F.col("longitude") - F.col("stop_longitude").cast("double")) * 69000, 2)
    )
)

nearby_matches_df = candidate_matches_df.filter(F.col("distance_m") <= MATCH_RADIUS_M)

print(f"Pairs within {MATCH_RADIUS_M}m: {nearby_matches_df.count()}")
JOURNEY_KEYS = ["vehicle_ref", "published_line_ref", "direction_ref", "journey_code_assumed", "stop_ref"]

closest_distance_df = nearby_matches_df.groupBy(JOURNEY_KEYS)\
    .agg(F.min("distance_m").alias("min_distance_m"))

actual_passage_df = nearby_matches_df.join(closest_distance_df, on=JOURNEY_KEYS)\
    .filter(F.col("distance_m") == F.col("min_distance_m"))\
    .drop("min_distance_m")\
    .dropDuplicates(JOURNEY_KEYS)

matched_stop_passages = actual_passage_df.count()
print(f"Matched (journey, stop) passages: {matched_stop_passages}")
actual_passage_df.groupBy('published_line_ref').count().toPandas()
<a id='6.2'></a>
### 5b. Computing delay
stop_delay_df = actual_passage_df.withColumn(
    "expected_timestamp_utc",
    F.to_utc_timestamp(
        F.to_timestamp(F.concat(F.col("service_date_local"), F.lit(" "), F.col("expected_time"))),
        "Europe/London"
    )
).withColumn(
    "delay_minutes",
    (F.col("recorded_at").cast("long") - F.col("expected_timestamp_utc").cast("long")) / 60
)
stop_delay_df.select(F.column("delay_minutes")).describe().toPandas()
stop_delay_df.select(F.column("delay_minutes")).summary().toPandas()
<a id='7'></a>
## Step 6 - Business Questions
<a id='7.1'></a>
### Improve Service Reliability
<a id='7.1.1'></a>
#### **Identify stops delays**: Which lines have the highest percentage of delayed stop-passages?
delay_status_df = stop_delay_df.withColumn(
    "delay_status",
    F.when(F.col("delay_minutes") < ON_TIME_EARLY_MIN, EARLY)
     .when(F.col("delay_minutes") < ON_TIME_LATE_MIN, ON_TIME)
     .when(F.col("delay_minutes") < MINOR_DELAY_MAX_MIN, MINOR_DELAY)
     .when(F.col("delay_minutes") < MAJOR_DELAY_MAX_MIN, MAJOR_DELAY)
     .otherwise(SEVERE_DELAY)
)
total_passages = delay_status_df.count()

delay_status_df.groupBy("delay_status")\
    .agg(F.count("*").alias("num_passages"))\
    .withColumn("percentage", F.round(F.col("num_passages") / total_passages * 100, 2))\
    .orderBy("delay_status")\
    .toPandas()
stop_stats_df = delay_status_df.groupBy("stop_ref", "stop_name")\
    .agg(
        F.count("*").alias("num_passages"),
        F.countDistinct("vehicle_ref").alias("num_vehicles"),
        F.round(F.avg("delay_minutes"), 2).alias("avg_delay_minutes"),
        F.round(F.median("delay_minutes"), 2).alias("median_delay_minutes"),
        F.round(F.stddev("delay_minutes"), 2).alias("stddev_delay_minutes"),
    )\
    .filter(F.col("num_passages") >= 5)

print(f"Stops with at least 5 matched passages: {stop_stats_df.count()}")
stop_severity_pivot_df = delay_status_df.groupBy("stop_ref", "stop_name")\
    .pivot("delay_status", DELAY_STATUS_LEVELS)\
    .agg(F.count("*"))\
    .na.fill(0)

top_delayed_stops_df = stop_severity_pivot_df.join(stop_stats_df, ["stop_ref", "stop_name"])\
    .withColumn(
        "delayed_pct",
        F.round((F.col(MINOR_DELAY)+F.col(MAJOR_DELAY) + F.col(SEVERE_DELAY)) / F.col("num_passages") * 100, 2)
    )\
    .orderBy(F.col("delayed_pct").desc())

print("=== Top lines by % of delay ===")
top_delayed_stops_df.limit(10).toPandas()
line_stats_df = delay_status_df.groupBy("published_line_ref")\
    .agg(
        F.count("*").alias("num_passages"),
        F.countDistinct("vehicle_ref").alias("num_vehicles"),
        F.round(F.avg("delay_minutes"), 2).alias("avg_delay_minutes"),
        F.round(F.median("delay_minutes"), 2).alias("median_delay_minutes"),
        F.round(F.stddev("delay_minutes"), 2).alias("stddev_delay_minutes"),
    )

line_severity_pivot_df = delay_status_df.groupBy("published_line_ref")\
    .pivot("delay_status", DELAY_STATUS_LEVELS)\
    .agg(F.count("*"))\
    .na.fill(0)

top_delayed_lines_df = line_severity_pivot_df.join(line_stats_df, ["published_line_ref"])\
    .withColumn(
        "delayed_pct",
        F.round((F.col(MINOR_DELAY) + F.col(MAJOR_DELAY) + F.col(SEVERE_DELAY)) / F.col("num_passages") * 100, 2)
    )\
    .orderBy(F.col("delayed_pct").desc())

print("=== Top lines by % of delay ===")
top_delayed_lines_df.limit(10).toPandas()
<a id='7.1.2'></a>
#### **Monitor Schedule Adherence**: Which lines deviate most from their expected schedule?
#  "Swing" = max_delay - min_delay in a single journey.
# A high swing means intermediate passengers suffer even if the bus arrives on time at the terminus

# --- Build per-journey stats ---
journey_keys = ["vehicle_ref", "published_line_ref",
                "direction_ref", "origin_aimed_departure_local"]

journey_delay_stats_df = stop_delay_df.groupBy(*journey_keys) \
    .agg(
        F.count("*").alias("stops_observed"),
        F.round(F.avg("delay_minutes"), 2).alias("journey_avg_delay"),
        F.round(F.stddev("delay_minutes"), 2).alias("journey_delay_stddev"),
        F.round(F.min("delay_minutes"), 2).alias("journey_min_delay"),
        F.round(F.max("delay_minutes"), 2).alias("journey_max_delay"),
    ) \
    .withColumn("journey_delay_swing",
        F.round(F.col("journey_max_delay") - F.col("journey_min_delay"), 2)) \
    .filter(F.col("stops_observed") >= 2)

# --- 3a. LINE RANKING (main answer to the business question) ---
line_schedule_deviation_df = journey_delay_stats_df \
    .groupBy("published_line_ref") \
    .agg(
        F.count("*").alias("journeys_observed"),
        F.round(F.avg("journey_delay_swing"), 2)
            .alias("avg_intra_journey_swing_min"),
        F.round(F.avg("journey_delay_stddev"), 2)
            .alias("avg_intra_journey_stddev"),
        F.round(F.avg("journey_avg_delay"), 2)
            .alias("overall_avg_delay_min"),
        F.round(F.max("journey_delay_swing"), 2)
            .alias("worst_single_journey_swing"),
    ) \
    .orderBy(F.col("avg_intra_journey_swing_min").desc())

print("=== Lines ranked by intra-journey schedule deviation ===")
print("Swing = max_delay - min_delay within the SAME trip")
print("Higher swing = bus delay changes more mid-route = worse for intermediate passengers")
line_schedule_deviation_df.toPandas()

# --- 3b. Breakdown by direction ---
line_dir_deviation_df = journey_delay_stats_df \
    .groupBy("published_line_ref", "direction_ref") \
    .agg(
        F.count("*").alias("n_journeys"),
        F.round(F.avg("journey_delay_swing"), 2).alias("avg_swing_min"),
        F.round(F.avg("journey_avg_delay"), 2).alias("avg_delay_min"),
    ) \
    .orderBy("published_line_ref", "direction_ref")

print("=== Deviation breakdown by line + direction ===")
line_dir_deviation_df.toPandas()

# --- 3c. Top 10 most erratic individual journeys (drill-down) ---
print(f"Journeys with >= 2 matched stops: {journey_delay_stats_df.count()}")
journey_delay_stats_df.orderBy(F.col("journey_delay_swing").desc()).limit(10).toPandas()
<a id='7.2'></a>
### Optimize Network Operations
<a id='7.2.1'></a>
#### **Optimize Fleet Utilization**: Which lines operate the largest fleets?
largest_fleet_df = buses_fresh_df\
    .filter(F.col("published_line_ref").isNotNull())\
    .groupBy("published_line_ref")\
    .agg(
        F.countDistinct("vehicle_ref").alias("observed_fleet_size"),
        F.count("*").alias("number_of_location_records")
    )\
    .orderBy(
        F.col("observed_fleet_size").desc(),
        F.col("number_of_location_records").desc()
    )

print("=== Lines with the largest observed fleet ===")
largest_fleet_df.limit(3).toPandas()
<a id='7.2.2'></a>
#### **Evaluate Service Frequency**: Which lines have the smallest average gap between consecutive buses?
journeys_df = buses_fresh_df.select("published_line_ref", "direction_ref", "vehicle_ref", "origin_aimed_departure_time").distinct().withColumn("journey_date", F.to_date("origin_aimed_departure_time"))

print(f"Distinct journeys identified: {journeys_df.count()}")

headway_window = Window.partitionBy("published_line_ref", "direction_ref", "journey_date").orderBy("origin_aimed_departure_time")

headway_df = journeys_df\
    .withColumn("prev_departure", F.lag("origin_aimed_departure_time").over(headway_window))\
    .withColumn("gap_minutes",
        (F.unix_timestamp("origin_aimed_departure_time") - F.unix_timestamp("prev_departure")) / 60)\
    .filter(F.col("gap_minutes").isNotNull())\
    .filter(F.col("gap_minutes") > 0)


print(f"Consecutive-departure gaps measured: {headway_df.count()}")

MIN_GAPS_FOR_RANKING = 5

headway_by_line_df = headway_df.groupBy("published_line_ref")\
    .agg(
        F.count("*").alias("n_gaps"),
        F.round(F.avg("gap_minutes"), 2).alias("avg_gap_minutes"),
        F.round(F.min("gap_minutes"), 2).alias("min_gap_minutes"),
        F.round(F.max("gap_minutes"), 2).alias("max_gap_minutes"),
    ).orderBy("avg_gap_minutes")

print("=== All lines ===")
headway_by_line_df.toPandas()

reliable_df = headway_by_line_df.filter(F.col("n_gaps") >= MIN_GAPS_FOR_RANKING)

top = reliable_df.limit(1).collect()
if top:
    print(f"{top[0]['published_line_ref']} has the smallest average gap between"
          f"consecutive buses, at {top[0]['avg_gap_minutes']} min "
          f"(based on {top[0]['n_gaps']} observed gaps).")
else:
    print("\nNo line reached the minimum sample size - capture more data and re-run.")


<a id='7.2.3'></a>
#### **Bus Stop Utilization**: Which bus stops are the busiest/quietest?
# --- 1. Stop lookup ---
stops_lookup_df = timetable_clean_df.select(
    "stop_ref", "stop_name", "stop_latitude", "stop_longitude"
).distinct()

print(f"Distinct stops available for matching: {stops_lookup_df.count()}")

# --- 2. Every ping, joined against every nearby stop within MATCH_RADIUS_M ---
pings_df = buses_with_day_df.select("vehicle_ref", "recorded_at", "service_date_local", "latitude", "longitude")

stop_pings_df = pings_df.crossJoin(stops_lookup_df).withColumn(
    "distance_m",
    F.sqrt(
        F.pow((F.col("latitude") - F.col("stop_latitude").cast("double")) * 111000, 2)
        + F.pow((F.col("longitude") - F.col("stop_longitude").cast("double")) * 69000, 2)
    )
).filter(F.col("distance_m") <= MATCH_RADIUS_M)

print(f"(ping, stop) pairs within {MATCH_RADIUS_M}m: {stop_pings_df.count()}")

# --- 3. Nearest stop per individual ping ---
PING_KEYS = ["vehicle_ref", "recorded_at"]

closest_stop_distance_df = stop_pings_df.groupBy(PING_KEYS)\
    .agg(F.min("distance_m").alias("min_distance_m"))

nearest_stop_df = stop_pings_df.join(closest_stop_distance_df, on=PING_KEYS)\
    .filter(F.col("distance_m") == F.col("min_distance_m"))\
    .drop("min_distance_m")\
    .dropDuplicates(PING_KEYS)\
    .withColumn("hour_of_day", F.hour("recorded_at"))

print(f"Pings matched to a nearest stop: {nearest_stop_df.count()} out of {pings_df.count()}")

VISIT_GAP_MINUTES = 10  # pings to the same stop by the same vehicle further apart than this count as separate passages

nearest_stop_df = nearest_stop_df.withColumn(
    "visit_bucket",
    (F.col("recorded_at").cast("long") / (VISIT_GAP_MINUTES * 60)).cast("long")
)

# --- 4. Collapse repeated pings into one passage per (vehicle, stop, ~10-min visit) ---
# A bus lingering near a stop can produce several consecutive pings all matched to
# it — those represent a single real-world passage, not several. But if the same
# vehicle passes the same stop again much later (a different loop/trip), that's a
# genuinely separate passage and should count. We approximate "same visit" as
# "within the same VISIT_GAP_MINUTES window" — same "min distance + join back"
# idiom as everywhere else here, just keyed on the visit window instead of the day.
PASSAGE_KEYS = ["vehicle_ref", "stop_ref", "visit_bucket"]

closest_passage_distance_df = nearest_stop_df.groupBy(PASSAGE_KEYS)\
    .agg(F.min("distance_m").alias("min_passage_distance_m"))

stop_passages_df = nearest_stop_df.join(closest_passage_distance_df, on=PASSAGE_KEYS)\
    .filter(F.col("distance_m") == F.col("min_passage_distance_m"))\
    .drop("min_passage_distance_m")\
    .dropDuplicates(PASSAGE_KEYS)

print(f"Passages after collapsing repeated pings per (vehicle, stop, ~{VISIT_GAP_MINUTES}-min window): {stop_passages_df.count()} (was {nearest_stop_df.count()} pings)")
# --- 5. Busiest stops overall ---
stop_traffic_df = stop_passages_df.groupBy("stop_ref", "stop_name")\
    .agg(F.count("*").alias("num_passages"))\
    .orderBy(F.col("num_passages").desc())

print("=== Busiest stops overall (by number of distinct bus passages) ===")
stop_traffic_df.limit(10).toPandas()

 #--- 6. Quietest stops overall ---
print("=== Quietest stops overall (by number of distinct bus passages) ===")
stop_traffic_df.orderBy(F.col("num_passages").asc()).limit(10).toPandas()
# --- 7. Distribution: how many stops have exactly 1 passage, 2 passages, etc. ---
passage_distribution_df = stop_traffic_df.groupBy("num_passages")\
    .agg(F.count("*").alias("number_of_stops"))\
    .orderBy(F.col("num_passages").asc())

print("=== Distribution of stops by number of passages ===")
passage_distribution_df.toPandas()

<a id='7.2.4'></a>
#### **Measure Operational Performance**: What is the average operating speed of each Go-Ahead London bus line?

#Create a Window by vehicle
#A Window in Spark allows you to perform calculations across a group of related rows without collapsing them into a single row, unlike groupBy(). It defines a partition of the data (for example, all records belonging to the same vehicle) and an ordering within that partition (such as by timestamp).}
#To calculate a vehicle's speed, we need to compare each GPS observation with the previous observation of the same vehicle.
#A Window makes this possible using functions such as lag(), which retrieves the previous row within each vehicle's ordered records.
#In summary, a Window is required because estimating a bus's velocity from GPS data depends on comparing consecutive observations of the same vehicle in chronological order. Spark's Window functions provide a direct and efficient way to access those previous observations while preserving every record in the dataset.
#Other option is self join but it can be more complex.
#https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.Window.html

# Create a window for each vehicle ordered by timestamp
vehicle_window = (
    Window
    .partitionBy("vehicle_ref")
    .orderBy("recorded_at")
)

# Get the previous GPS position and timestamp
speed_df = (
    buses_df
    .withColumn("prev_latitude", F.lag("latitude").over(vehicle_window))
    .withColumn("prev_longitude", F.lag("longitude").over(vehicle_window))
    .withColumn("prev_recorded_at", F.lag("recorded_at").over(vehicle_window))
)

# Compute the travelled distance (meters) - Euclidean approximation
speed_df = speed_df.withColumn(
    "distance_m",
    F.sqrt(
        F.pow((F.col("latitude") - F.col("prev_latitude")) * 111000, 2)
        + F.pow((F.col("longitude") - F.col("prev_longitude")) * 69000, 2)
    )
)

# Compute elapsed time (seconds)
speed_df = speed_df.withColumn(
    "time_seconds",
    F.col("recorded_at").cast("long") -
    F.col("prev_recorded_at").cast("long")
)

# Compute speed (km/h) - sometimes we have the same position and time (duplicates) that is why the condition for time_seconds >0
speed_df = speed_df.withColumn(
    "speed_kmh",
    F.when(
        F.col("time_seconds") > 0,
        (F.col("distance_m") / 1000) / (F.col("time_seconds") / 3600)
    )
)

# Remove invalid and unrealistic values
speed_df = speed_df.filter(
    (F.col("speed_kmh").isNotNull()) &
    (F.col("speed_kmh") >= 0) &
    (F.col("speed_kmh") <= 120)
)

# Average speed by line
average_speed_df = (
    speed_df
    .groupBy("published_line_ref")
    .agg(
        F.avg("speed_kmh").alias("average_speed_kmh")
    )
    .orderBy(F.desc("average_speed_kmh"))
)

#Show the result
average_speed_df.limit(10).toPandas()


fastest_line = average_speed_df.first()

print(
    f"The line with the highest average velocity is "
    f"{fastest_line['published_line_ref']} "
    f"with an average speed of "
    f"{fastest_line['average_speed_kmh']:.2f} km/h."
)