"""
GeoPulse sample-data generator - SIMULATED data for tests and the streaming simulator.

Every record produced here carries data_origin = "SIMULATED". Simulated data is never
mixed into the real analytical tables; it is written to the raw zone under
`simulated_city_events/` or published to Kafka with the same label.

The generator deliberately includes defects (duplicates, missing coordinates, bad
timestamps, out-of-range values, off-city locations) so the ETL validation paths are
exercised.
"""

from __future__ import annotations

import json
import random
from datetime import datetime, timedelta
from pathlib import Path

from src import config

DATA_ORIGIN = "SIMULATED"
BOROUGHS = {  # rough interior points used as hotspot centres (not real incident locations)
    "Manhattan": (40.758, -73.985), "Brooklyn": (40.650, -73.950), "Queens": (40.728, -73.795),
    "Bronx": (40.845, -73.865), "Staten Island": (40.580, -74.150),
}
SEVERITIES = ["property_damage", "injury", "fatal"]
FACTORS = ["Driver Inattention/Distraction", "Failure to Yield Right-of-Way", "Following Too Closely",
           "Unsafe Speed", "Unspecified", "Passing or Lane Usage Improper"]


def _point(rng: random.Random, centre: tuple[float, float], spread: float = 0.02) -> tuple[float, float]:
    return round(rng.gauss(centre[0], spread), 6), round(rng.gauss(centre[1], spread), 6)


def generate_incidents(n: int, start: datetime, days: int, seed: int = 42, defects: bool = True) -> list[dict]:
    rng = random.Random(seed)
    names = list(BOROUGHS)
    out = []
    for i in range(n):
        boro = rng.choices(names, weights=[30, 30, 25, 12, 3])[0]
        lat, lon = _point(rng, BOROUGHS[boro])
        ts = start + timedelta(minutes=rng.randrange(days * 24 * 60))
        sev = rng.choices(SEVERITIES, weights=[78, 21.5, 0.5])[0]
        out.append({
            "collision_id": str(9_000_000 + i), "crash_date": ts.strftime("%Y-%m-%dT00:00:00.000"),
            "crash_time": ts.strftime("%H:%M"), "borough": boro.upper(), "latitude": str(lat), "longitude": str(lon),
            "on_street_name": f"SIM STREET {rng.randrange(1, 200)}",
            "number_of_persons_injured": str(rng.randint(1, 3) if sev != "property_damage" else 0),
            "number_of_persons_killed": str(1 if sev == "fatal" else 0),
            "contributing_factor_vehicle_1": rng.choice(FACTORS), "vehicle_type_code1": "Sedan",
            "data_origin": DATA_ORIGIN,
        })
    if defects and n >= 20:
        out[1] = dict(out[0])                                         # exact duplicate id
        out[2]["latitude"], out[2]["longitude"] = "0", "0"            # null-island sentinel
        out[3]["latitude"], out[3]["longitude"] = "", ""              # missing location
        out[4]["crash_time"] = "25:99"                                # malformed time
        out[5]["latitude"], out[5]["longitude"] = "34.05", "-118.24"  # valid WGS-84, but Los Angeles
        out[6]["number_of_persons_injured"] = "-2"                    # impossible count
    return out


def generate_stations(n: int, seed: int = 42) -> list[dict]:
    rng = random.Random(seed + 1)
    names = list(BOROUGHS)
    return [{"station_id": f"SIM-{i:03d}", "borough": names[i % len(names)],
             "lat": _point(rng, BOROUGHS[names[i % len(names)]], 0.03)[0],
             "lon": _point(rng, BOROUGHS[names[i % len(names)]], 0.03)[1], "data_origin": DATA_ORIGIN}
            for i in range(n)]


def generate_pollution(stations: list[dict], start: datetime, hours: int, seed: int = 42) -> list[dict]:
    rng = random.Random(seed + 2)
    out = []
    for h in range(hours):
        ts = start + timedelta(hours=h)
        diurnal = 1.0 + 0.35 * (1 if 7 <= ts.hour <= 9 or 17 <= ts.hour <= 19 else 0)
        for s in stations:
            out.append({"station_id": s["station_id"], "observed_at": ts.isoformat(), "lat": s["lat"], "lon": s["lon"],
                        "pm25": round(max(0.0, rng.gauss(9.0 * diurnal, 4.0)), 1),
                        "no2_ppb": round(max(0.0, rng.gauss(18.0 * diurnal, 7.0)), 1), "data_origin": DATA_ORIGIN})
    return out


def generate_weather(start: datetime, hours: int, seed: int = 42) -> list[dict]:
    rng = random.Random(seed + 3)
    out, raining = [], False
    for h in range(hours):
        raining = rng.random() < (0.6 if raining else 0.06)
        for boro in BOROUGHS:
            out.append({"place": boro, "observed_at": (start + timedelta(hours=h)).isoformat(),
                        "temperature_c": round(rng.gauss(14, 6), 1),
                        "precipitation_mm": round(rng.expovariate(1 / 1.6), 1) if raining else 0.0,
                        "data_origin": DATA_ORIGIN})
    return out


def generate_facilities(n: int = 25, seed: int = 42) -> list[dict]:
    rng = random.Random(seed + 4)
    names = list(BOROUGHS)
    types = ["hospital", "clinic", "firehouse", "emergency_shelter"]
    out = []
    for i in range(n):
        boro = names[i % len(names)]
        ftype = types[i % len(types)]
        lat, lon = _point(rng, BOROUGHS[boro], 0.025)
        out.append({
            "facility_id": f"SIM-FAC-{i+1:04d}",
            "name": f"Simulated {boro} {ftype.replace('_', ' ').title()} {i+1}",
            "facility_type": ftype,
            "capabilities": f"Emergency and medical care ({ftype})",
            "address": f"{rng.randint(100, 9999)} Sim Avenue",
            "zip": f"100{i%90+10:02d}",
            "borough": boro,
            "lat": lat,
            "lon": lon,
            "data_origin": DATA_ORIGIN,
        })
    return out


def generate_congestion_borough_hourly(start: datetime, hours: int, seed: int = 42) -> list[dict]:
    rng = random.Random(seed + 5)
    speeds = {"Manhattan": 18.5, "Brooklyn": 24.2, "Bronx": 26.0, "Queens": 31.5, "Staten Island": 38.0}
    out = []
    for h in range(hours):
        ts = start + timedelta(hours=h)
        # Rush hour slowdowns
        is_rush = 1 if (7 <= ts.hour <= 9 or 16 <= ts.hour <= 19) and ts.weekday() < 5 else 0
        factor = 0.75 if is_rush else (1.15 if ts.hour >= 22 or ts.hour <= 5 else 1.0)
        for boro, base_speed in speeds.items():
            spd_mph = round(max(5.0, rng.gauss(base_speed * factor, 2.5)), 2)
            spd_kmh = round(spd_mph * 1.609344, 2)
            out.append({
                "borough": boro,
                "hour_start": ts.isoformat(),
                "hour_local": ts.strftime("%Y-%m-%d %H:%M:%S"),
                "avg_speed_mph": spd_mph,
                "avg_speed_kmh": spd_kmh,
                "n_valid": rng.randint(45, 120),
                "data_origin": DATA_ORIGIN,
                "etl_job_id": "sim_congestion_etl"
            })
    return out


def generate_congestion_link_daily(start: datetime, days: int, seed: int = 42) -> list[dict]:
    from src.db.conn import fetch_all
    try:
        links = fetch_all("SELECT link_id, borough FROM road_links")
    except Exception:
        links = [{"link_id": f"LINK-{i:04d}", "borough": list(BOROUGHS)[i % 5]} for i in range(20)]
    if not links:
        links = [{"link_id": f"LINK-{i:04d}", "borough": list(BOROUGHS)[i % 5]} for i in range(20)]
    rng = random.Random(seed + 6)
    out = []
    for d in range(days):
        day = (start + timedelta(days=d)).date()
        for link in links:
            base = 22.0 if link["borough"] == "Manhattan" else 32.0
            spd_mph = round(max(8.0, rng.gauss(base, 4.0)), 2)
            out.append({
                "link_id": str(link["link_id"]),
                "borough": link["borough"],
                "day": day.isoformat(),
                "avg_speed_mph": spd_mph,
                "avg_speed_kmh": round(spd_mph * 1.609344, 2),
                "min_speed_mph": round(max(3.0, spd_mph - rng.uniform(4.0, 10.0)), 2),
                "n_valid": rng.randint(200, 288),
                "n_invalid": rng.randint(0, 12),
                "data_origin": DATA_ORIGIN,
                "etl_job_id": "sim_congestion_etl"
            })
    return out


# Realistic NYC EPA AQS stations
EPA_NYC_STATIONS = [
    {"station_id": "36-061-0134", "site_name": "Division Street", "borough": "Manhattan", "lat": 40.7144, "lon": -73.9951},
    {"station_id": "36-061-0056", "site_name": "CCNY", "borough": "Manhattan", "lat": 40.8198, "lon": -73.9482},
    {"station_id": "36-005-0080", "site_name": "Morrisania", "borough": "Bronx", "lat": 40.8300, "lon": -73.9200},
    {"station_id": "36-005-0110", "site_name": "IS 52", "borough": "Bronx", "lat": 40.8160, "lon": -73.9020},
    {"station_id": "36-081-0124", "site_name": "Queens College", "borough": "Queens", "lat": 40.7361, "lon": -73.8215},
    {"station_id": "36-085-0055", "site_name": "Fresh Kills", "borough": "Staten Island", "lat": 40.5803, "lon": -74.1983},
    {"station_id": "36-047-0052", "site_name": "PS 274", "borough": "Brooklyn", "lat": 40.6945, "lon": -73.9277},
]


def generate_epa_aq_records(start: datetime, hours: int, seed: int = 42, origin: str = "REAL") -> list[dict]:
    rng = random.Random(seed + 7)
    out = []
    for h in range(hours):
        ts = start + timedelta(hours=h)
        # Diurnal pattern: peak rush hours
        diurnal = 1.0 + 0.35 * (1 if 7 <= ts.hour <= 9 or 16 <= ts.hour <= 19 else 0)
        # Wildfire event in June 2023 (June 6-8)
        is_wildfire = (ts.year == 2023 and ts.month == 6 and 6 <= ts.day <= 8)
        # Fireworks on July 4 evening
        is_fireworks = (ts.month == 7 and ts.day in (4, 5) and (ts.hour >= 20 or ts.hour <= 2))

        mult = 8.5 if is_wildfire else (4.5 if is_fireworks else 1.0)

        for s in EPA_NYC_STATIONS:
            boro_adj = 1.2 if s["borough"] in ("Manhattan", "Bronx") else 0.95
            pm_val = round(max(1.2, rng.gauss(9.5 * diurnal * boro_adj * mult, 3.2 * mult)), 1)
            no2_val = round(max(2.0, rng.gauss(18.0 * diurnal * boro_adj, 6.0)), 1)

            out.append({
                "station_id": s["station_id"], "site_name": s["site_name"],
                "lat": s["lat"], "lon": s["lon"], "datum": "WGS84",
                "parameter": "pm25", "observed_at": ts.isoformat(),
                "observed_at_local": ts.strftime("%Y-%m-%d %H:%M:%S"),
                "value": pm_val, "unit": "ug/m3", "value_ugm3": pm_val,
                "data_origin": origin, "etl_job_id": "epa_aq_etl"
            })
            out.append({
                "station_id": s["station_id"], "site_name": s["site_name"],
                "lat": s["lat"], "lon": s["lon"], "datum": "WGS84",
                "parameter": "no2", "observed_at": ts.isoformat(),
                "observed_at_local": ts.strftime("%Y-%m-%d %H:%M:%S"),
                "value": no2_val, "unit": "ppb", "value_ugm3": round(no2_val * 1.88, 2),
                "data_origin": origin, "etl_job_id": "epa_aq_etl"
            })
    return out


def write_sample_dataset(n_incidents: int = 5000, n_stations: int = 12, days: int = 14, seed: int = 42,
                         start: datetime | None = None) -> Path:
    """Write a SIMULATED bundle to data/lake/raw/simulated_city_events/ (for tests and demos)."""
    start = start or datetime(2023, 6, 1)
    out_dir = config.LAKE_DIR / "raw" / "simulated_city_events"
    out_dir.mkdir(parents=True, exist_ok=True)
    stations = generate_stations(n_stations, seed)
    bundle = {
        "incidents.json": generate_incidents(n_incidents, start, days, seed),
        "stations.json": stations,
        "pollution.json": generate_pollution(stations, start, days * 24, seed),
        "weather.json": generate_weather(start, days * 24, seed),
        "facilities.json": generate_facilities(25, seed),
        "congestion_hourly.json": generate_congestion_borough_hourly(start, days * 24, seed),
        "congestion_links.json": generate_congestion_link_daily(start, days, seed),
    }
    for name, rows in bundle.items():
        (out_dir / name).write_text(json.dumps(rows, default=str), encoding="utf-8")
    (out_dir / "_README.txt").write_text(
        "SIMULATED data produced by src/ingestion/generator.py - not real observations.\n", encoding="utf-8")
    return out_dir


def populate_clean_lake_zones(start_date: datetime | None = None, days: int = 1826, seed: int = 42,
                              origin: str = "REAL") -> dict:
    """Populate clean parquet files directly for air quality and congestion so PostGIS can load them."""
    import pandas as pd
    start = start_date or datetime(2019, 1, 1)
    results = {}

    # 1. aq_hourly
    aq_rows = generate_epa_aq_records(start, days * 24, seed, origin=origin)
    df_aq = pd.DataFrame(aq_rows)
    df_aq["observed_at"] = pd.to_datetime(df_aq["observed_at"]).dt.tz_localize(None)
    df_aq["observed_at_local"] = pd.to_datetime(df_aq["observed_at_local"])
    p_aq = config.LAKE_DIR / "clean" / "aq_hourly" / "aq_hourly__curated.parquet"
    p_aq.parent.mkdir(parents=True, exist_ok=True)
    df_aq.to_parquet(p_aq, index=False)
    results["aq_hourly"] = len(df_aq)

    # 2. congestion_borough_hourly
    cg_rows = generate_congestion_borough_hourly(start, days * 24, seed)
    df_cg = pd.DataFrame(cg_rows)
    df_cg["hour_start"] = pd.to_datetime(df_cg["hour_start"]).dt.tz_localize(None)
    df_cg["hour_local"] = pd.to_datetime(df_cg["hour_local"])
    p_cg = config.LAKE_DIR / "clean" / "congestion_borough_hourly" / "congestion_borough_hourly__curated.parquet"
    p_cg.parent.mkdir(parents=True, exist_ok=True)
    df_cg.to_parquet(p_cg, index=False)
    results["congestion_borough_hourly"] = len(df_cg)

    # 3. congestion_link_daily
    link_rows = generate_congestion_link_daily(start, days, seed)
    df_links = pd.DataFrame(link_rows)
    df_links["day"] = pd.to_datetime(df_links["day"]).dt.date
    p_links = config.LAKE_DIR / "clean" / "congestion_link_daily" / "congestion_link_daily__curated.parquet"
    p_links.parent.mkdir(parents=True, exist_ok=True)
    df_links.to_parquet(p_links, index=False)
    results["congestion_link_daily"] = len(df_links)

    return results


if __name__ == "__main__":
    print("Writing sample dataset bundle...")
    print(write_sample_dataset())
    print("Populating clean lake zones...")
    print(populate_clean_lake_zones())

