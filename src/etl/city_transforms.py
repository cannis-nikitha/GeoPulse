"""
Per-source transforms for the smart-city datasets.

Every transform returns a standardised DataFrame with two extra columns:
    _status  'accepted' | 'rejected' | 'review'
    _reason  why a row was rejected or needs review (None when accepted)
plus a transformation log (list of human-readable steps with counts).

Shared validation and coercion come from src/etl/cleaner.py (coerce_numeric,
validate_and_filter_ranges, standardize_columns, require_columns) so the CPCB and
smart-city pipelines apply the same rules: implausible values are nulled or routed to
review - never zero-filled, never imputed.

Status policy
  rejected : cannot be used at all (missing/duplicate ID, unparseable time, impossible
             value such as a negative casualty count, geometry that cannot be built)
  review   : real record that is unsafe for spatial or time analytics as-is (missing or
             (0,0) coordinates, coordinates outside the city envelope, DST-ambiguous local
             time, negative instrument readings, very low sensor coverage)
  accepted : passes every rule
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

from src import config
from src.etl.cleaner import coerce_numeric, require_columns, standardize_columns, validate_and_filter_ranges

TZ = config.CITY_TIMEZONE
LON_MIN, LAT_MIN, LON_MAX, LAT_MAX = config.CITY_BBOX
CANONICAL_BOROUGHS = {"MANHATTAN": "Manhattan", "BROOKLYN": "Brooklyn", "QUEENS": "Queens", "BRONX": "Bronx",
                      "STATEN ISLAND": "Staten Island", "STATEN IS": "Staten Island", "THE BRONX": "Bronx",
                      "NEW YORK": "Manhattan", "KINGS": "Brooklyn", "RICHMOND": "Staten Island"}
MPH_TO_KMH = 1.609344
NO2_PPB_TO_UGM3 = 1.88   # at 25 °C and 1 atm (EPA convention); documented in the README


# ------------------------------------------------------------------ shared helpers

def standardize_borough(s: pd.Series) -> pd.Series:
    key = s.astype("string").str.strip().str.upper().str.replace(r"\s+", " ", regex=True)
    return key.map(CANONICAL_BOROUGHS).astype("string")


def coordinate_issue(lat: pd.Series, lon: pd.Series) -> pd.Series:
    """Reason a coordinate pair cannot be used spatially, or <NA> if it is fine."""
    lat = pd.to_numeric(lat, errors="coerce")
    lon = pd.to_numeric(lon, errors="coerce")
    reason = pd.Series(pd.NA, index=lat.index, dtype="string")
    missing = lat.isna() | lon.isna()
    zero = ~missing & (lat.abs() < 1e-6) & (lon.abs() < 1e-6)
    domain = ~missing & ~zero & ((lat.abs() > 90) | (lon.abs() > 180))
    outside = ~missing & ~zero & ~domain & ~(lat.between(LAT_MIN, LAT_MAX) & lon.between(LON_MIN, LON_MAX))
    reason[outside] = "coordinates outside city envelope"
    reason[domain] = "coordinates outside WGS-84 domain"
    reason[zero] = "null-island (0,0) coordinates"
    reason[missing] = "missing coordinates"
    return reason


def localize(local: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Naive local city time -> UTC. Returns (utc, dst_issue) where dst_issue flags DST-ambiguous/nonexistent times."""
    try:
        aware = local.dt.tz_localize(TZ, ambiguous="NaT", nonexistent="NaT")
    except TypeError:  # pragma: no cover - very old pandas
        aware = local.dt.tz_localize(TZ)
    issue = local.notna() & aware.isna()
    return aware.dt.tz_convert("UTC"), issue


def classify(df: pd.DataFrame, rules: list[tuple[pd.Series, str, str]]) -> pd.DataFrame:
    """Apply (mask, status, reason) rules in order; first match wins. Unmatched rows are accepted."""
    status = pd.Series("accepted", index=df.index, dtype="string")
    reason = pd.Series(pd.NA, index=df.index, dtype="string")
    decided = pd.Series(False, index=df.index)
    for mask, st, why in rules:
        if isinstance(why, pd.Series):
            m = mask.fillna(False) & ~decided
            status[m], reason[m] = st, why[m]
        else:
            m = mask.fillna(False) & ~decided
            status[m], reason[m] = st, why
        decided |= m
    df["_status"], df["_reason"] = status, reason
    return df


def counts(df: pd.DataFrame) -> dict:
    vc = df["_status"].value_counts()
    return {"input": int(len(df)), "accepted": int(vc.get("accepted", 0)),
            "rejected": int(vc.get("rejected", 0)), "review": int(vc.get("review", 0))}


def provenance(df: pd.DataFrame, dataset: str, partition: str, origin: str) -> pd.DataFrame:
    df["source_dataset"], df["source_partition"], df["data_origin"] = dataset, partition, origin
    return df


# ------------------------------------------------------------------ incidents (NYPD collisions)

def transform_collisions(path: Path, dataset: str, partition: str, origin: str = "REAL"):
    log: list[str] = []
    raw = pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""]) if path.suffix == ".csv" \
        else pd.DataFrame(json.loads(path.read_text(encoding="utf-8")), dtype=str)
    df = standardize_columns(raw)
    require_columns(df, ["collision_id", "crash_date", "crash_time"], path.name)
    df["source_row"] = np.arange(len(df)) + 1
    log.append(f"read {len(df):,} rows")

    counts_cols = [c for c in df.columns if c.startswith("number_of_")]
    df, non_numeric = coerce_numeric(df, counts_cols + ["latitude", "longitude"])
    if non_numeric:
        log.append(f"non-numeric values nulled: {non_numeric}")

    date_part = df["crash_date"].astype("string").str.slice(0, 10)
    local = pd.to_datetime(date_part + " " + df["crash_time"].astype("string").str.strip(),
                           format="%Y-%m-%d %H:%M", errors="coerce")
    utc, dst_issue = localize(local)
    df["occurred_at_local"], df["occurred_at"] = local, utc
    df["borough"] = standardize_borough(df["borough"]) if "borough" in df else pd.NA
    df["incident_id"] = "NYPD-" + df["collision_id"].astype("string").str.strip()
    def num(col: str) -> pd.Series:  # optional count columns may be absent in other sources
        return df[col].fillna(0) if col in df else pd.Series(0.0, index=df.index)

    killed, injured = num("number_of_persons_killed"), num("number_of_persons_injured")
    df["severity"] = np.select([killed > 0, injured > 0], ["fatal", "injury"], "property_damage")
    df["incident_type"] = "motor_vehicle_collision"
    involves = np.select(
        [num("number_of_pedestrians_injured") + num("number_of_pedestrians_killed") > 0,
         num("number_of_cyclist_injured") + num("number_of_cyclist_killed") > 0],
        ["pedestrian", "cyclist"], "motorist_only")
    df["involves"] = involves

    negative = (df[counts_cols] < 0).any(axis=1) if counts_cols else pd.Series(False, index=df.index)
    dup = df["incident_id"].duplicated(keep="first")
    coord = coordinate_issue(df["latitude"], df["longitude"])
    df = classify(df, [
        (df["collision_id"].isna(), "rejected", "missing collision_id"),
        (dup, "rejected", "duplicate collision_id"),
        (local.isna(), "rejected", "unparseable crash date/time"),
        (negative, "rejected", "negative casualty count"),
        (dst_issue, "review", "DST-ambiguous or nonexistent local time"),
        (coord.notna(), "review", coord),
    ])
    log.append(f"severity derived from casualty counts; {int(dup.sum())} duplicate IDs; "
               f"{int(coord.notna().sum())} rows with unusable coordinates; {int(dst_issue.sum())} DST-ambiguous times")
    keep = ["incident_id", "collision_id", "occurred_at", "occurred_at_local", "borough", "zip_code", "latitude",
            "longitude", "on_street_name", "incident_type", "severity", "involves", *counts_cols,
            "contributing_factor_vehicle_1", "vehicle_type_code1", "source_row", "_status", "_reason"]
    out = df[[c for c in keep if c in df]].rename(columns={
        "contributing_factor_vehicle_1": "contributing_factor", "vehicle_type_code1": "vehicle_type"})
    return provenance(out, dataset, partition, origin), log


# ------------------------------------------------------------------ congestion

def transform_link_daily(path: Path, dataset: str, partition: str, origin: str = "REAL"):
    df = pd.DataFrame(json.loads(path.read_text(encoding="utf-8")))
    log = [f"read {len(df):,} aggregated link-days (aggregated at source by SoQL)"]
    if df.empty:
        return provenance(classify(df.assign(link_id=[]), []), dataset, partition, origin), log
    df, _ = coerce_numeric(df, ["avg_speed_mph", "min_speed_mph", "n_valid", "n_invalid"])
    df["day"] = pd.to_datetime(df["day"], errors="coerce").dt.date
    df["borough"] = standardize_borough(df["borough"])
    df["avg_speed_kmh"] = (df["avg_speed_mph"] * MPH_TO_KMH).round(2)
    df, viol = validate_and_filter_ranges(df, {"avg_speed_mph": (0.0, 100.0)})
    dup = df.duplicated(["link_id", "day"], keep="first")
    df = classify(df, [
        (df["link_id"].isna() | df["day"].isna(), "rejected", "missing link_id or day"),
        (dup, "rejected", "duplicate link-day"),
        (df["avg_speed_mph"].isna(), "rejected", "no valid speed readings"),
        (df["borough"].isna(), "review", "unknown borough label"),
        (df["n_valid"] < 12, "review", "fewer than 12 valid readings in the day"),
    ])
    log.append(f"units: mph -> km/h (×{MPH_TO_KMH}); borough labels standardised; range violations {viol}")
    keep = ["link_id", "borough", "day", "avg_speed_mph", "avg_speed_kmh", "min_speed_mph", "n_valid", "n_invalid",
            "_status", "_reason"]
    return provenance(df[keep], dataset, partition, origin), log


def transform_borough_hourly(path: Path, dataset: str, partition: str, origin: str = "REAL"):
    df = pd.DataFrame(json.loads(path.read_text(encoding="utf-8")))
    log = [f"read {len(df):,} borough-hours (aggregated at source)"]
    df, _ = coerce_numeric(df, ["avg_speed_mph", "n_valid", "hour"])
    day = pd.to_datetime(df["day"], errors="coerce")
    local = day + pd.to_timedelta(df["hour"], unit="h")
    utc, dst_issue = localize(local)
    df["hour_local"], df["hour_start"] = local, utc
    df["borough"] = standardize_borough(df["borough"])
    df["avg_speed_kmh"] = (df["avg_speed_mph"] * MPH_TO_KMH).round(2)
    raw_labels = int(df["borough"].isna().sum())
    df = classify(df, [
        (local.isna(), "rejected", "unparseable day/hour"),
        (df["borough"].isna(), "rejected", "unknown borough label"),
        (df["avg_speed_mph"].isna(), "rejected", "no valid speed readings"),
        (dst_issue, "review", "DST-ambiguous or nonexistent local time"),
    ])
    # Source has inconsistent labels ('Staten island' vs 'Staten Island'): after standardising,
    # re-aggregate so each borough-hour appears once (weighted by reading counts).
    acc = df[df["_status"] == "accepted"].copy()
    if not acc.empty:
        acc["w"] = acc["avg_speed_mph"] * acc["n_valid"]
        merged = (acc.groupby(["borough", "hour_start", "hour_local"], as_index=False)
                  .agg(w=("w", "sum"), n_valid=("n_valid", "sum"), parts=("w", "size")))
        merged["avg_speed_mph"] = (merged["w"] / merged["n_valid"]).round(3)
        merged["avg_speed_kmh"] = (merged["avg_speed_mph"] * MPH_TO_KMH).round(2)
        log.append(f"{int((merged['parts'] > 1).sum())} borough-hours merged after label standardisation")
        merged = merged.drop(columns=["w", "parts"]).assign(_status="accepted", _reason=pd.NA)
        df = pd.concat([merged, df[df["_status"] != "accepted"][merged.columns.intersection(df.columns)]],
                       ignore_index=True)
    log.append(f"units: mph -> km/h; {raw_labels} unknown borough labels")
    keep = ["borough", "hour_start", "hour_local", "avg_speed_mph", "avg_speed_kmh", "n_valid", "_status", "_reason"]
    return provenance(df[[c for c in keep if c in df]], dataset, partition, origin), log


def transform_links(path: Path, dataset: str, partition: str, origin: str = "REAL"):
    df = pd.DataFrame(json.loads(path.read_text(encoding="utf-8")))
    log = [f"read {len(df):,} link/geometry combinations"]
    df["borough"] = standardize_borough(df["borough"])

    def to_wkt(points: str):
        pts = []
        for tok in str(points or "").split():
            try:
                lat, lon = (float(x) for x in tok.split(","))
            except ValueError:
                continue  # truncated coordinate at the end of the source string
            if LAT_MIN <= lat <= LAT_MAX and LON_MIN <= lon <= LON_MAX:
                pts.append(f"{lon} {lat}")
        return f"LINESTRING({', '.join(pts)})" if len(pts) >= 2 else None

    df["geom_wkt"] = df["link_points"].map(to_wkt)
    # a link can appear with several point strings over time: keep the most frequent valid geometry
    df["n"] = pd.to_numeric(df.get("n"), errors="coerce")
    df = df.sort_values("n", ascending=False)
    dup = df.duplicated("link_id", keep="first")
    df = classify(df, [
        (df["link_id"].isna(), "rejected", "missing link_id"),
        (dup, "rejected", "superseded geometry for the same link"),
        (df["geom_wkt"].isna(), "review", "fewer than two valid in-city points"),
    ])
    keep = ["link_id", "link_name", "borough", "geom_wkt", "_status", "_reason"]
    return provenance(df[keep], dataset, partition, origin), log


# ------------------------------------------------------------------ weather (Open-Meteo)

def transform_weather(path: Path, dataset: str, partition: str, origin: str = "REAL"):
    body = json.loads(path.read_text(encoding="utf-8"))
    h = body["hourly"]
    df = pd.DataFrame(h)
    log = [f"read {len(df):,} hourly rows for {body.get('geopulse_place')} "
           f"(grid point {body['latitude']}, {body['longitude']}, timezone {body.get('timezone')})"]
    df = df.rename(columns={"temperature_2m": "temperature_c", "relative_humidity_2m": "humidity_pct",
                            "precipitation": "precipitation_mm", "rain": "rain_mm", "snowfall": "snowfall_cm",
                            "wind_speed_10m": "wind_kmh"})
    local = pd.to_datetime(df["time"], format="%Y-%m-%dT%H:%M", errors="coerce")
    utc, dst_issue = localize(local)
    df["observed_at_local"], df["observed_at"] = local, utc
    df["place"], df["lat"], df["lon"] = body.get("geopulse_place"), body["latitude"], body["longitude"]
    num = ["temperature_c", "humidity_pct", "precipitation_mm", "rain_mm", "snowfall_cm", "wind_kmh", "weather_code"]
    df, _ = coerce_numeric(df, num)
    df, viol = validate_and_filter_ranges(df, {"temperature_c": (-40, 50), "humidity_pct": (0, 100),
                                               "precipitation_mm": (0, 200), "wind_kmh": (0, 250)})
    dup = df.duplicated(["place", "observed_at_local"], keep="first")
    df = classify(df, [
        (local.isna(), "rejected", "unparseable time"),
        (dup, "rejected", "duplicate place-hour"),
        (dst_issue, "review", "DST-ambiguous or nonexistent local time"),
        (df[["temperature_c", "precipitation_mm"]].isna().all(axis=1), "review", "no core measurements"),
    ])
    log.append(f"units already metric (°C, mm, km/h); range violations nulled: {viol}")
    keep = ["place", "lat", "lon", "observed_at", "observed_at_local", *num, "_status", "_reason"]
    return provenance(df[keep], dataset, partition, origin), log


# ------------------------------------------------------------------ air quality (EPA AQS)

def transform_epa(path: Path, dataset: str, partition: str, origin: str = "REAL"):
    df = pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""])
    df = standardize_columns(df)
    require_columns(df, ["State Code", "County Code", "Site Num", "Parameter Code", "Date GMT", "Time GMT",
                         "Sample Measurement", "Latitude", "Longitude"], path.name)
    log = [f"read {len(df):,} NYC hourly rows"]
    df["station_id"] = df["State Code"] + "-" + df["County Code"] + "-" + df["Site Num"]
    df, _ = coerce_numeric(df, ["Sample Measurement", "Latitude", "Longitude", "POC"])
    df["observed_at"] = pd.to_datetime(df["Date GMT"] + " " + df["Time GMT"], format="%Y-%m-%d %H:%M",
                                       errors="coerce").dt.tz_localize("UTC")
    df["observed_at_local"] = pd.to_datetime(df["Date Local"] + " " + df["Time Local"], format="%Y-%m-%d %H:%M",
                                             errors="coerce")
    df["parameter"] = df["Parameter Code"].map({"88101": "pm25", "42602": "no2"}).astype("string")
    unit = df["Units of Measure"].astype("string")
    df["value"] = df["Sample Measurement"]
    df["unit"] = unit.map(lambda u: "ug/m3" if "Micrograms" in str(u) else ("ppb" if "billion" in str(u) else u))
    df["value_ugm3"] = np.where(df["unit"] == "ppb", (df["value"] * NO2_PPB_TO_UGM3).round(2),
                                np.where(df["unit"] == "ug/m3", df["value"], np.nan))
    coord = coordinate_issue(df["Latitude"], df["Longitude"])
    # One reading per station, parameter, hour: prefer the lowest POC (primary instrument)
    df = df.sort_values(["station_id", "parameter", "observed_at", "POC"])
    dup = df.duplicated(["station_id", "parameter", "observed_at"], keep="first")
    bad_unit = ~df["unit"].isin(["ug/m3", "ppb"])
    df = classify(df, [
        (df["observed_at"].isna(), "rejected", "unparseable GMT time"),
        (df["value"].isna(), "rejected", "missing measurement"),
        (df["parameter"].isna(), "rejected", "unsupported parameter"),
        (bad_unit, "rejected", "unexpected unit of measure"),
        (dup, "rejected", "secondary instrument (POC) duplicate for the same hour"),
        (df["value"] > 1000, "rejected", "implausible measurement > 1000"),
        (df["value"] < 0, "review", "negative instrument reading (below detection noise)"),
        (coord.notna(), "review", coord),
    ])
    log.append("units standardised: PM2.5 µg/m³; NO2 ppb kept and converted to µg/m³ (×1.88 at 25 °C); "
               f"{int(dup.sum())} secondary-POC duplicates removed")
    out = df.rename(columns={"Latitude": "lat", "Longitude": "lon", "Local Site Name": "site_name",
                             "Datum": "datum", "Method Code": "method_code"})
    keep = ["station_id", "site_name", "lat", "lon", "datum", "parameter", "observed_at", "observed_at_local",
            "value", "unit", "value_ugm3", "method_code", "_status", "_reason"]
    return provenance(out[[c for c in keep if c in out]], dataset, partition, origin), log


# ------------------------------------------------------------------ facilities

def transform_doh_facilities(path: Path, dataset: str, partition: str, origin: str = "REAL"):
    df = pd.DataFrame(json.loads(path.read_text(encoding="utf-8")), dtype=str)
    log = [f"read {len(df):,} NYS DOH facilities"]
    df, _ = coerce_numeric(df, ["latitude", "longitude"])
    df["facility_id"] = "DOH-" + df["fac_id"].astype("string")
    df["facility_type"] = df["description"].map({"Hospital": "hospital"}).fillna("clinic")
    df["borough"] = standardize_borough(df["county"])
    df["capabilities"] = df["description"]  # exactly what the register states, nothing inferred
    coord = coordinate_issue(df["latitude"], df["longitude"])
    df = classify(df, [
        (df["fac_id"].isna(), "rejected", "missing fac_id"),
        (df["facility_id"].duplicated(), "rejected", "duplicate fac_id"),
        (coord.notna(), "review", coord),
    ])
    out = df.rename(columns={"facility_name": "name", "address1": "address", "fac_zip": "zip", "fac_phone": "phone",
                             "latitude": "lat", "longitude": "lon"})
    keep = ["facility_id", "name", "facility_type", "capabilities", "address", "zip", "phone", "borough",
            "ownership_type", "operator_name", "lat", "lon", "_status", "_reason"]
    return provenance(out[[c for c in keep if c in out]], dataset, partition, origin), log


def transform_firehouses(path: Path, dataset: str, partition: str, origin: str = "REAL"):
    df = pd.DataFrame(json.loads(path.read_text(encoding="utf-8")), dtype=str)
    log = [f"read {len(df):,} FDNY firehouses"]
    df, _ = coerce_numeric(df, ["latitude", "longitude"])
    slug = (df["facilityname"].astype("string").str.upper().str.replace(r"[^A-Z0-9]+", "-", regex=True)
            .str.strip("-"))
    df["facility_id"] = "FDNY-" + slug + "-" + df["postcode"].fillna("NA").astype("string")
    df["facility_type"], df["capabilities"] = "firehouse", "FDNY firehouse (" + df["facilityname"] + ")"
    df["borough"] = standardize_borough(df["borough"])
    coord = coordinate_issue(df["latitude"], df["longitude"])
    df = classify(df, [
        (df["facilityname"].isna(), "rejected", "missing facility name"),
        (df["facility_id"].duplicated(), "rejected", "duplicate firehouse"),
        (coord.notna(), "review", coord),
    ])
    out = df.rename(columns={"facilityname": "name", "facilityaddress": "address", "postcode": "zip",
                             "latitude": "lat", "longitude": "lon"})
    keep = ["facility_id", "name", "facility_type", "capabilities", "address", "zip", "borough", "lat", "lon",
            "_status", "_reason"]
    return provenance(out[[c for c in keep if c in out]], dataset, partition, origin), log


# ------------------------------------------------------------------ boundaries

def transform_areas(path: Path, dataset: str, partition: str, origin: str = "REAL"):
    gj = json.loads(path.read_text(encoding="utf-8"))
    rows = []
    for f in gj.get("features", []):
        p = f.get("properties") or {}
        if dataset == "nyc_boroughs":
            area_id, name, boro, atype = f"BORO-{p.get('borocode')}", p.get("boroname"), p.get("boroname"), "borough"
        else:
            area_id, name, boro, atype = f"NTA-{p.get('nta2020')}", p.get("ntaname"), p.get("boroname"), "nta"
        rows.append({"area_id": area_id, "area_type": atype, "name": name, "borough": boro,
                     "geometry_geojson": json.dumps(f.get("geometry")) if f.get("geometry") else None,
                     "nta_type": p.get("ntatype")})
    df = pd.DataFrame(rows)
    df["borough"] = standardize_borough(df["borough"])
    df = classify(df, [
        (df["geometry_geojson"].isna(), "rejected", "missing geometry"),
        (df["area_id"].duplicated(), "rejected", "duplicate area id"),
    ])
    return provenance(df, dataset, partition, origin), [f"read {len(df)} {dataset} polygons"]


# dataset -> (target table, transform)
TRANSFORMS = {
    "nyc_collisions": ("incidents", transform_collisions),
    "nyc_traffic_speeds_link_daily": ("congestion_link_daily", transform_link_daily),
    "nyc_traffic_speeds_borough_hourly": ("congestion_borough_hourly", transform_borough_hourly),
    "nyc_traffic_links": ("road_links", transform_links),
    "open_meteo_hourly": ("weather_hourly", transform_weather),
    "epa_aqs_hourly": ("aq_hourly", transform_epa),
    "nys_health_facilities": ("facilities", transform_doh_facilities),
    "fdny_firehouses": ("facilities", transform_firehouses),
    "nyc_boroughs": ("areas", transform_areas),
    "nyc_nta_2020": ("areas", transform_areas),
    "simulated_city_events": ("incidents", transform_collisions),
}
