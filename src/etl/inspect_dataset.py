"""
GeoPulse dataset inspection.

Profiles every raw CSV in full using chunked reads (bounded memory, including
the ~210 MB station_hour.csv): exact row counts, schema, missing values per
column, duplicate natural keys, timestamp coverage, entity counts and
cross-file join compatibility.

Writes outputs/reports/dataset_inspection_report.{json,md}.

Usage:  python -m src.etl.inspect_dataset
"""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import config
from src.etl.schema import ENTITY_KEYS

CHUNK_ROWS = 250_000
COORD_CANDIDATES = {"latitude", "lat", "longitude", "lon", "lng", "long"}


def format_bytes(size: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024.0:
            return f"{size:.2f} {unit}"
        size /= 1024.0
    return f"{size:.2f} TB"


def _key_hashes(chunk: pd.DataFrame, keys) -> np.ndarray:
    return pd.util.hash_pandas_object(chunk[list(keys)].astype("string"), index=False).to_numpy()


def inspect_file(path: Path, granularity: str | None) -> dict:
    """Profile one CSV. Status is one of OK / MISSING / EMPTY / FAILED."""
    info: dict = {"file": path.name, "path": config.rel(path), "granularity": granularity}
    if not path.exists():
        return {**info, "status": "MISSING", "error": "File not found"}
    size = path.stat().st_size
    info.update(size_bytes=size, size_human=format_bytes(size))
    if size == 0:
        return {**info, "status": "EMPTY", "error": "File has zero bytes", "rows": 0}

    try:
        rows = 0
        missing: dict[str, int] = {}
        numeric_min: dict[str, float] = {}
        numeric_max: dict[str, float] = {}
        dtypes: dict[str, str] = {}
        hashes: list[np.ndarray] = []
        entities: set[str] = set()
        t_min = t_max = None
        keys = ENTITY_KEYS.get(granularity)

        reader = pd.read_csv(path, chunksize=CHUNK_ROWS, encoding="utf-8-sig", low_memory=False)
        for chunk in reader:
            chunk.columns = [c.strip() for c in chunk.columns]
            if not dtypes:
                dtypes = {c: str(t) for c, t in chunk.dtypes.items()}
            rows += len(chunk)
            for col, n in chunk.isna().sum().items():
                missing[col] = missing.get(col, 0) + int(n)
            for col in chunk.select_dtypes("number").columns:
                s = chunk[col].dropna()
                if s.empty:
                    continue
                numeric_min[col] = min(numeric_min.get(col, np.inf), float(s.min()))
                numeric_max[col] = max(numeric_max.get(col, -np.inf), float(s.max()))
            if keys and all(k in chunk.columns for k in keys):
                hashes.append(_key_hashes(chunk, keys))
                entities.update(chunk[keys[0]].dropna().astype(str).unique())
                ts = chunk[keys[1]].dropna().astype(str)
                if not ts.empty:
                    t_min = min(t_min, ts.min()) if t_min else ts.min()
                    t_max = max(t_max, ts.max()) if t_max else ts.max()

        if rows == 0:
            return {**info, "status": "EMPTY", "error": "Header only, no data rows",
                    "rows": 0, "columns": list(dtypes)}

        dup_count = None
        if hashes:
            all_h = np.concatenate(hashes)
            dup_count = int(len(all_h) - len(np.unique(all_h)))

        info.update(
            status="OK",
            rows=rows,
            column_count=len(dtypes),
            columns=list(dtypes),
            dtypes=dtypes,
            missing_counts=missing,
            missing_pct={c: round(100.0 * n / rows, 2) for c, n in missing.items()},
            numeric_min=numeric_min,
            numeric_max=numeric_max,
            natural_key=list(keys) if keys else None,
            duplicate_keys=dup_count,
            entity_count=len(entities) if keys else None,
            entities=sorted(entities) if keys else None,
            time_min=t_min,
            time_max=t_max,
            has_coordinates=bool(COORD_CANDIDATES & {c.lower() for c in dtypes}),
        )
        return info
    except Exception as exc:  # pragma: no cover - exercised via tests with bad files
        return {**info, "status": "FAILED", "error": f"{type(exc).__name__}: {exc}"}


def join_compatibility(files: dict) -> dict:
    """How well the files can be joined on their actual keys."""
    out: dict = {}
    stations = files.get("stations", {})
    station_ids: set[str] = set()
    station_cities: set[str] = set()
    if stations.get("status") == "OK":
        meta = pd.read_csv(config.RAW_DIR / stations["file"], encoding="utf-8-sig")
        meta.columns = [c.strip() for c in meta.columns]
        station_ids = set(meta["StationId"].dropna().astype(str))
        station_cities = set(meta["City"].dropna().astype(str)) if "City" in meta else set()
        out["stations_metadata"] = {
            "station_ids": len(station_ids),
            "duplicate_station_ids": int(meta["StationId"].duplicated().sum()),
            "cities": len(station_cities),
            "has_coordinates": stations.get("has_coordinates", False),
        }
    for name in ("station_day", "station_hour"):
        f = files.get(name, {})
        if f.get("status") == "OK" and station_ids:
            obs_ids = set(f.get("entities") or [])
            out[f"{name}_to_stations"] = {
                "observed_station_ids": len(obs_ids),
                "matched_in_metadata": len(obs_ids & station_ids),
                "unmatched_ids": sorted(obs_ids - station_ids),
                "metadata_stations_without_observations": len(station_ids - obs_ids),
            }
    city_day = files.get("city_day", {})
    if city_day.get("status") == "OK" and station_cities:
        cities = set(city_day.get("entities") or [])
        out["city_day_to_station_cities"] = {
            "city_day_cities": len(cities),
            "cities_with_station_metadata": len(cities & station_cities),
            "cities_without_station_metadata": sorted(cities - station_cities),
        }
    return out


def write_markdown(report: dict, path: Path) -> None:
    lines = ["# GeoPulse Dataset Inspection Report", "",
             f"Generated: {report['generated_at_utc']} (UTC)  ",
             f"Raw directory: `{report['raw_dir']}`", "",
             "## Files", "",
             "| File | Status | Size | Rows | Columns | Key | Duplicate keys | Entities | Coverage | Coordinates |",
             "|---|---|---|---:|---:|---|---:|---:|---|---|"]
    for f in report["files"].values():
        key = ", ".join(f.get("natural_key") or []) or "—"
        cov = f"{f.get('time_min', '—')} → {f.get('time_max', '—')}" if f.get("time_min") else "—"
        lines.append(
            f"| `{f['file']}` | {f['status']} | {f.get('size_human', '—')} | {f.get('rows', 0):,} | "
            f"{f.get('column_count', '—')} | {key} | {f.get('duplicate_keys', '—')} | "
            f"{f.get('entity_count', '—')} | {cov} | {'yes' if f.get('has_coordinates') else 'no'} |")
    lines += ["", "## Missing values (% of rows)", ""]
    for f in report["files"].values():
        if f.get("status") != "OK":
            continue
        lines.append(f"### `{f['file']}`")
        lines.append("")
        lines.append("| Column | dtype | Missing | Missing % |")
        lines.append("|---|---|---:|---:|")
        for col in f["columns"]:
            lines.append(f"| {col} | {f['dtypes'][col]} | {f['missing_counts'].get(col, 0):,} | "
                         f"{f['missing_pct'].get(col, 0)} |")
        lines.append("")
    lines += ["## Join compatibility", "", "```json",
              json.dumps(report["joins"], indent=2), "```", "",
              "## Spatial finding", "",
              report["spatial_finding"], ""]
    path.write_text("\n".join(lines), encoding="utf-8")


def run_inspection(verbose: bool = True) -> dict:
    config.ensure_dirs()
    files = {}
    for name, fname in config.RAW_FILES.items():
        if verbose:
            print(f"-> inspecting {fname} ...", flush=True)
        files[name] = inspect_file(config.RAW_DIR / fname, None if name == "stations" else name)
    joins = join_compatibility(files)
    has_coords = any(f.get("has_coordinates") for f in files.values())
    spatial = ("At least one file carries coordinate columns." if has_coords else
               "None of the raw files contains latitude/longitude columns. Station locations cannot be "
               "mapped from this dataset alone; GeoPulse maps cities at cited GeoNames reference points "
               "and plots stations only if a genuine data/raw/station_coordinates.csv is supplied.")
    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "raw_dir": config.rel(config.RAW_DIR),
        "files": files,
        "joins": joins,
        "spatial_finding": spatial,
    }
    # entity lists can be long; keep them in JSON but they are omitted from markdown
    out_json = config.REPORTS_DIR / "dataset_inspection_report.json"
    out_json.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    write_markdown(report, config.REPORTS_DIR / "dataset_inspection_report.md")
    if verbose:
        for f in files.values():
            print(f"   {f['file']:<18} {f['status']:<8} rows={f.get('rows', 0):>10,}  "
                  f"dup_keys={f.get('duplicate_keys')}  coverage={f.get('time_min')} -> {f.get('time_max')}")
        print(f"[OK] report written to {config.rel(out_json)}")
    return report


if __name__ == "__main__":
    run_inspection()
