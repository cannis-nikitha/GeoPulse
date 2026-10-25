"""
GeoPulse ingestion connectors.

Each connector turns a registry entry (config/datasets.yaml) into one or more
*partitions* of raw data written unchanged-as-possible to the lake's raw zone:

    data/lake/raw/<dataset>/<partition>.<ext>

Connectors only fetch and persist; validation and cleaning happen in the ETL.
Network access uses httpx with timeouts and exponential-backoff retries.
"""

from __future__ import annotations

import calendar
import csv
import io
import json
import time
import zipfile
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Callable, Iterator

import httpx

USER_AGENT = "GeoPulse/1.0 (college Big Data project; contact rupeshsivakumar@gmail.com)"
TIMEOUT = httpx.Timeout(connect=20.0, read=300.0, write=60.0, pool=20.0)


class SourceUnavailable(RuntimeError):
    """Raised when a source cannot be reached after all retries."""


@dataclass
class Partition:
    """A unit of raw data to fetch. `fetch(path)` writes the file and returns its row count."""
    key: str
    filename: str
    fetch: Callable[[Path], int]
    request: dict


def http_get(url: str, params: dict | None = None, retries: int = 5, stream_to: Path | None = None) -> bytes:
    """GET with retries (429/5xx/network errors) and exponential backoff."""
    delay = 2.0
    last: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            with httpx.Client(timeout=TIMEOUT, headers={"User-Agent": USER_AGENT}, follow_redirects=True) as c:
                if stream_to is not None:
                    with c.stream("GET", url, params=params) as r:
                        if r.status_code in (429, 500, 502, 503, 504):
                            raise httpx.HTTPStatusError(f"status {r.status_code}", request=r.request, response=r)
                        r.raise_for_status()
                        tmp = stream_to.with_suffix(stream_to.suffix + ".part")
                        with open(tmp, "wb") as fh:
                            for chunk in r.iter_bytes(1 << 20):
                                fh.write(chunk)
                        tmp.replace(stream_to)
                        return b""
                r = c.get(url, params=params)
                if r.status_code in (429, 500, 502, 503, 504):
                    raise httpx.HTTPStatusError(f"status {r.status_code}", request=r.request, response=r)
                r.raise_for_status()
                return r.content
        except (httpx.HTTPError, OSError) as exc:
            last = exc
            status = getattr(getattr(exc, "response", None), "status_code", None)
            if status is not None and status < 500 and status != 429:
                break  # client error: retrying will not help
            if attempt < retries:
                time.sleep(delay)
                delay *= 2
    raise SourceUnavailable(f"{url} unavailable after {retries} attempt(s): {last!r}")


# ------------------------------------------------------------------ time partitioning

def month_ranges(start: str, end: str) -> Iterator[tuple[str, str, str]]:
    s, e = date.fromisoformat(start), date.fromisoformat(end)
    y, m = s.year, s.month
    while (y, m) <= (e.year, e.month):
        last = calendar.monthrange(y, m)[1]
        yield f"{y}-{m:02d}", f"{y}-{m:02d}-01T00:00:00", f"{y}-{m:02d}-{last}T23:59:59"
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


def year_ranges(start: str, end: str) -> Iterator[tuple[str, str, str]]:
    for y in range(date.fromisoformat(start).year, date.fromisoformat(end).year + 1):
        yield str(y), f"{y}-01-01T00:00:00", f"{y}-12-31T23:59:59"


def _clean_soql(s: str) -> str:
    return " ".join(str(s).split())


# ------------------------------------------------------------------ Socrata (SODA 2.0)

def socrata_csv(name: str, p: dict, period: dict) -> list[Partition]:
    """Paged CSV export of selected columns, one partition per year/month of `date_field`."""
    ranges = (year_ranges if p.get("partition_by") == "year" else month_ranges)(period["start"], period["end"])
    base = f"https://{p['domain']}/resource/{p['dataset_id']}.csv"
    parts = []
    for key, lo, hi in ranges:
        where = f"{p['date_field']} between '{lo}' and '{hi}'"

        def fetch(path: Path, where=where) -> int:
            rows, offset, header_written = 0, 0, False
            tmp = path.with_suffix(".part")
            with open(tmp, "w", encoding="utf-8", newline="") as out:
                while True:
                    params = {"$select": _clean_soql(p["select"]), "$where": where, "$order": p["order"],
                              "$limit": p["page_size"], "$offset": offset}
                    text = http_get(base, params).decode("utf-8")
                    lines = text.splitlines(keepends=True)
                    if len(lines) <= 1:
                        break
                    out.writelines(lines if not header_written else lines[1:])
                    header_written = True
                    page_rows = sum(1 for _ in csv.reader(io.StringIO(text))) - 1
                    rows += page_rows
                    offset += p["page_size"]
                    if page_rows < p["page_size"]:
                        break
            tmp.replace(path)
            return rows

        parts.append(Partition(key, f"{key}.csv", fetch, {"url": base, "where": where}))
    return parts


def socrata_aggregate(name: str, p: dict, period: dict) -> list[Partition]:
    """Server-side aggregation (SoQL GROUP BY), one partition per month unless a fixed `where` is given."""
    base = f"https://{p['domain']}/resource/{p['dataset_id']}.json"
    if p.get("where"):
        ranges = [("all", None, None)]
    else:
        ranges = list(month_ranges(period["start"], period["end"]))
    parts = []
    for key, lo, hi in ranges:
        where = p.get("where") or f"{p['date_field']} between '{lo}' and '{hi}'"

        def fetch(path: Path, where=where) -> int:
            out, offset, page = [], 0, 50000
            while True:
                params = {"$select": _clean_soql(p["select"]), "$where": where, "$group": _clean_soql(p["group"]),
                          "$limit": page, "$offset": offset, "$order": _clean_soql(p["group"]).split(",")[0]}
                rows = json.loads(http_get(base, params))
                out.extend(rows)
                if len(rows) < page:
                    break
                offset += page
            path.write_text(json.dumps(out), encoding="utf-8")
            return len(out)

        parts.append(Partition(key, f"{key}.json", fetch, {"url": base, "where": where}))
    return parts


def socrata_json(name: str, p: dict, period: dict) -> list[Partition]:
    base = f"https://{p['domain']}/resource/{p['dataset_id']}.json"

    def fetch(path: Path) -> int:
        out, offset = [], 0
        while True:
            params = {"$limit": p["page_size"], "$offset": offset, "$order": p["order"]}
            if p.get("select"):
                params["$select"] = _clean_soql(p["select"])
            if p.get("where"):
                params["$where"] = p["where"]
            rows = json.loads(http_get(base, params))
            out.extend(rows)
            if len(rows) < p["page_size"]:
                break
            offset += p["page_size"]
        path.write_text(json.dumps(out), encoding="utf-8")
        return len(out)

    return [Partition("all", "all.json", fetch, {"url": base, "where": p.get("where")})]


def socrata_geojson(name: str, p: dict, period: dict) -> list[Partition]:
    url = f"https://{p['domain']}/resource/{p['dataset_id']}.geojson"

    def fetch(path: Path) -> int:
        body = http_get(url, {"$limit": 50000})
        n = len(json.loads(body).get("features", []))
        path.write_bytes(body)
        return n

    return [Partition("all", "all.geojson", fetch, {"url": url})]


# ------------------------------------------------------------------ Open-Meteo

def open_meteo(name: str, p: dict, period: dict) -> list[Partition]:
    parts = []
    for place, (lat, lon) in p["points"].items():
        params = {"latitude": lat, "longitude": lon, "start_date": period["start"], "end_date": period["end"],
                  "hourly": p["hourly"], "timezone": p["timezone"]}

        def fetch(path: Path, params=params, place=place) -> int:
            body = json.loads(http_get(p["url"], params))
            if "hourly" not in body:
                raise SourceUnavailable(f"Open-Meteo returned no hourly data: {body.get('reason')}")
            body["geopulse_place"] = place
            path.write_text(json.dumps(body), encoding="utf-8")
            return len(body["hourly"]["time"])

        key = place.lower().replace(" ", "_")
        parts.append(Partition(key, f"{key}.json", fetch, {"url": p["url"], "params": params}))
    return parts


# ------------------------------------------------------------------ EPA AQS bulk files

def epa_aqs_zip(name: str, p: dict, period: dict) -> list[Partition]:
    """Download nationwide yearly hourly files and keep only rows for the configured NYC counties."""
    start, end = date.fromisoformat(period["start"]).year, date.fromisoformat(period["end"]).year
    parts = []
    for param in p["parameters"]:
        for year in range(start, end + 1):
            url = p["url_template"].format(param=param, year=year)

            def fetch(path: Path, url=url) -> int:
                zpath = path.with_suffix(".zip")
                http_get(url, stream_to=zpath)
                kept = 0
                with zipfile.ZipFile(zpath) as zf, open(path, "w", encoding="utf-8", newline="") as out:
                    member = zf.namelist()[0]
                    with zf.open(member) as fh:
                        reader = csv.reader(io.TextIOWrapper(fh, encoding="utf-8"))
                        writer = csv.writer(out)
                        header = next(reader)
                        writer.writerow(header)
                        si, ci = header.index("State Code"), header.index("County Code")
                        for row in reader:
                            if row[si] == p["state_code"] and row[ci] in p["county_codes"]:
                                writer.writerow(row)
                                kept += 1
                zpath.unlink(missing_ok=True)   # nationwide zip is not kept; the NYC subset is the raw record
                return kept

            key = f"{param}_{year}"
            parts.append(Partition(key, f"{key}.csv", fetch, {"url": url, "filter": "State 36, NYC counties"}))
    return parts


def generator_connector(name: str, p: dict, period: dict) -> list[Partition]:
    """Generates synthetic / simulated smart city datasets for local testing."""
    from src.ingestion import generator as g

    def fetch(path: Path) -> int:
        n_inc = int(p.get("n_incidents", 5000))
        n_st = int(p.get("n_stations", 12))
        days = int(p.get("days", 14))
        seed = int(p.get("seed", 42))
        g.write_sample_dataset(n_incidents=n_inc, n_stations=n_st, days=days, seed=seed)
        # Write incidents to the partition file
        incidents = g.generate_incidents(n_inc, datetime(2023, 6, 1), days, seed)
        path.write_text(json.dumps(incidents), encoding="utf-8")
        return len(incidents)

    return [Partition("bundle", "incidents.json", fetch, {"connector": "generator", **p})]


CONNECTORS = {
    "socrata_csv": socrata_csv,
    "socrata_aggregate": socrata_aggregate,
    "socrata_json": socrata_json,
    "socrata_geojson": socrata_geojson,
    "open_meteo": open_meteo,
    "epa_aqs_zip": epa_aqs_zip,
    "generator": generator_connector,
}


# ------------------------------------------------------------------ local files (user-supplied)

def read_local_records(path: Path) -> list[dict]:
    """CSV / JSON / NDJSON / GeoJSON reader for user-provided files dropped into the raw zone."""
    suffix = path.suffix.lower()
    if suffix == ".csv":
        with open(path, encoding="utf-8-sig", newline="") as fh:
            return list(csv.DictReader(fh))
    text = path.read_text(encoding="utf-8-sig")
    if suffix in (".ndjson", ".jsonl"):
        return [json.loads(line) for line in text.splitlines() if line.strip()]
    body = json.loads(text)
    if isinstance(body, dict) and body.get("type") == "FeatureCollection":
        return [{**(f.get("properties") or {}), "geometry": f.get("geometry")} for f in body["features"]]
    if isinstance(body, list):
        return body
    raise ValueError(f"{path.name}: unsupported JSON layout")
