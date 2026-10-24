"""
Build cited city reference points for the GeoPulse map.

Source: GeoNames gazetteer (https://www.geonames.org/), India extract IN.zip
(populated places, feature class P), licensed CC BY 4.0. For each city present
in the CPCB data we look up a GeoNames place whose first-level admin region
matches the state given for that city in stations.csv. Exact name / ASCII-name
matches are preferred; alternate-name matches are used only when no exact match
exists (and are flagged). Among candidates, the most populous place wins.

The coordinate is the GeoNames reference point of the *city* — it is NOT the
location of any monitoring station. Cities that cannot be matched
unambiguously are written to the report as unmatched and are not mapped.

Output: data/reference/city_reference_points.csv (committed to the repo)
Usage:  python -m src.spatial.build_city_reference
"""

from __future__ import annotations

import io
import json
import sys
import urllib.request
import zipfile
from datetime import date
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import config

CITIES_URL = "https://download.geonames.org/export/dump/IN.zip"
ADMIN1_URL = "https://download.geonames.org/export/dump/admin1CodesASCII.txt"
GEONAMES_COLS = ["geonameid", "name", "asciiname", "alternatenames", "latitude", "longitude",
                 "feature_class", "feature_code", "country_code", "cc2", "admin1_code",
                 "admin2_code", "admin3_code", "admin4_code", "population", "elevation",
                 "dem", "timezone", "modification_date"]

# GeoNames still names a few states by their pre-reorganisation names.
STATE_ALIASES = {
    "Odisha": {"Odisha", "Orissa"},
    "Telangana": {"Telangana", "Andhra Pradesh"},
    "Delhi": {"Delhi", "NCT"},
    "Chandigarh": {"Chandigarh"},
}

# Matches rejected after manual review (GeoNames id -> reason). A rejected city is
# reported as unmatched and is NOT mapped; we never substitute a guessed location.
REJECTED_MATCHES = {
    11690485: ("GeoNames' only 'Jorapokhar' lies in West Singhbhum district, ~150 km from the "
               "Jharia coalfield (Dhanbad district) where CPCB station JH001 'Tata Stadium, "
               "Jorapokhar' is located; no Jorapokhar exists in GeoNames for Dhanbad."),
}


def _fetch(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=60) as resp:  # noqa: S310 - fixed https URL
        return resp.read()


def load_geonames_india() -> pd.DataFrame:
    raw = zipfile.ZipFile(io.BytesIO(_fetch(CITIES_URL))).read("IN.txt")
    df = pd.read_csv(io.BytesIO(raw), sep="\t", header=None, names=GEONAMES_COLS,
                     dtype={"admin1_code": "string"}, keep_default_na=False, quoting=3)
    df = df[(df["country_code"] == "IN") & (df["feature_class"] == "P")].copy()
    df["population"] = pd.to_numeric(df["population"], errors="coerce").fillna(0).astype("int64")
    admin1 = pd.read_csv(io.BytesIO(_fetch(ADMIN1_URL)), sep="\t", header=None,
                         names=["code", "name", "asciiname", "geonameid"], keep_default_na=False)
    names = dict(zip(admin1["code"], admin1["name"]))
    df["admin1_name"] = ("IN." + df["admin1_code"]).map(names).fillna("")
    return df


def match_city(city: str, state: str | None, gn: pd.DataFrame) -> tuple[dict | None, str]:
    target = city.casefold()
    if state:
        allowed = {a.casefold() for a in STATE_ALIASES.get(state, {state})}
        gn = gn[gn["admin1_name"].str.casefold().apply(lambda a: any(x in a for x in allowed))]
    exact = gn[(gn["name"].str.casefold() == target) | (gn["asciiname"].str.casefold() == target)]
    method = "exact_name"
    if exact.empty:
        alt = gn["alternatenames"].str.casefold().str.split(",")
        exact = gn[alt.apply(lambda xs: target in xs)]
        method = "alternate_name"
    if exact.empty:
        return None, f"no GeoNames populated place named '{city}' in {state or 'India'}"
    best = exact.sort_values("population", ascending=False).iloc[0].to_dict()
    best["match_method"] = method
    return best, "matched"


def build() -> dict:
    stations = pd.read_csv(config.RAW_DIR / config.RAW_FILES["stations"], encoding="utf-8-sig")
    stations.columns = [c.strip() for c in stations.columns]
    city_state = (stations.dropna(subset=["City"]).groupby("City")["State"]
                  .agg(lambda s: s.mode().iat[0] if not s.mode().empty else None).to_dict())
    cities = sorted(pd.read_parquet(config.CITY_DAY_PARQUET, columns=["City"])["City"].unique())

    gn = load_geonames_india()
    rows, unmatched = [], {}
    for city in cities:
        hit, why = match_city(city, city_state.get(city), gn)
        if hit is None:
            unmatched[city] = why
            continue
        if int(hit["geonameid"]) in REJECTED_MATCHES:
            unmatched[city] = "rejected on review: " + REJECTED_MATCHES[int(hit["geonameid"])]
            continue
        rows.append({
            "City": city, "State": city_state.get(city),
            "Latitude": round(float(hit["latitude"]), 5), "Longitude": round(float(hit["longitude"]), 5),
            "geonames_id": int(hit["geonameid"]), "geonames_name": hit["name"],
            "geonames_admin1": hit["admin1_name"], "geonames_population": int(hit["population"]),
            "match_method": hit["match_method"],
            "point_type": "city_reference_point",
            "source": "GeoNames IN.zip (CC BY 4.0)",
            "retrieved": date.today().isoformat(),
        })
    config.REFERENCE_DIR.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_csv(config.CITY_REFERENCE_FILE, index=False)
    report = {"matched": len(rows), "unmatched": unmatched, "output": config.rel(config.CITY_REFERENCE_FILE)}
    (config.REFERENCE_DIR / "city_reference_points_report.json").write_text(
        json.dumps(report, indent=2), encoding="utf-8")
    return report


if __name__ == "__main__":
    print(json.dumps(build(), indent=2))
