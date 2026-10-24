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
    }
    for name, rows in bundle.items():
        (out_dir / name).write_text(json.dumps(rows), encoding="utf-8")
    (out_dir / "_README.txt").write_text(
        "SIMULATED data produced by src/ingestion/generator.py - not real observations.\n", encoding="utf-8")
    return out_dir


if __name__ == "__main__":
    print(write_sample_dataset())
