"""
GeoPulse data lake on MinIO (S3-compatible).

    python -m src.lake.s3 sync                # upload raw/clean/rejected/review zones (changed files only)
    python -m src.lake.s3 ls curated/

Layout (bucket: S3_BUCKET, versioning enabled)
    raw/<dataset>/<partition>.(csv|json|geojson)
    clean/<table>/<dataset>__<partition>.parquet
    rejected/... review/...                    (same layout as clean)
    curated/<spark_job>/run=<job_id>/part-*.parquet   (written by Spark via s3a://)
    _manifests/<sync_id>.json                  (object keys, sizes, sha256, S3 VersionIds)

Bucket versioning keeps every previous object version, so a re-processed table is a new
dataset version rather than an overwrite. Objects carry sha256 / etl_job_id metadata and are
only uploaded when the local file changed (no duplicate uploads).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import config

SYNC_ZONES = ("raw", "clean", "rejected", "review")


def client():
    import boto3
    from botocore.config import Config

    return boto3.client("s3", endpoint_url=config.S3_ENDPOINT, aws_access_key_id=config.S3_ACCESS_KEY,
                        aws_secret_access_key=config.S3_SECRET_KEY, region_name=config.S3_REGION,
                        config=Config(connect_timeout=5, read_timeout=120, retries={"max_attempts": 3},
                                      s3={"addressing_style": "path"}))


def ensure_bucket(s3=None) -> str:
    s3 = s3 or client()
    names = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
    if config.S3_BUCKET not in names:
        s3.create_bucket(Bucket=config.S3_BUCKET)
    s3.put_bucket_versioning(Bucket=config.S3_BUCKET, VersioningConfiguration={"Status": "Enabled"})
    return config.S3_BUCKET


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _etl_job_of(path: Path) -> str:
    if path.suffix != ".parquet":
        return ""
    try:
        import pyarrow.parquet as pq
        t = pq.read_table(path, columns=["etl_job_id"])
        return str(t.column(0)[0]) if t.num_rows else ""
    except Exception:
        return ""


def sync(zones=SYNC_ZONES) -> dict:
    s3 = client()
    ensure_bucket(s3)
    sync_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]
    manifest = {"sync_id": sync_id, "bucket": config.S3_BUCKET, "endpoint": config.S3_ENDPOINT, "objects": []}
    uploaded = skipped = 0
    for zone in zones:
        root = config.LAKE_DIR / zone
        for path in sorted(p for p in root.rglob("*") if p.is_file() and not p.name.endswith((".part", ".tmp"))):
            key = f"{zone}/{path.relative_to(root).as_posix()}"
            digest = _sha256(path)
            try:
                head = s3.head_object(Bucket=config.S3_BUCKET, Key=key)
                if head.get("Metadata", {}).get("sha256") == digest:
                    skipped += 1
                    manifest["objects"].append({"key": key, "sha256": digest, "version_id": head.get("VersionId"),
                                                "bytes": head["ContentLength"], "status": "unchanged"})
                    continue
            except s3.exceptions.ClientError:
                pass
            meta = {"sha256": digest, "zone": zone, "etl_job_id": _etl_job_of(path), "sync_id": sync_id}
            with open(path, "rb") as fh:
                resp = s3.put_object(Bucket=config.S3_BUCKET, Key=key, Body=fh, Metadata=meta)
            uploaded += 1
            manifest["objects"].append({"key": key, "sha256": digest, "version_id": resp.get("VersionId"),
                                        "bytes": path.stat().st_size, "status": "uploaded"})
    manifest.update(uploaded=uploaded, unchanged=skipped, completed_at_utc=datetime.now(timezone.utc).isoformat())
    s3.put_object(Bucket=config.S3_BUCKET, Key=f"_manifests/{sync_id}.json",
                  Body=json.dumps(manifest, indent=1).encode("utf-8"), ContentType="application/json")
    return {k: manifest[k] for k in ("sync_id", "bucket", "uploaded", "unchanged")}


def list_prefix(prefix: str, s3=None) -> list[dict]:
    s3 = s3 or client()
    out, token = [], None
    while True:
        kw = {"Bucket": config.S3_BUCKET, "Prefix": prefix}
        if token:
            kw["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kw)
        out += [{"key": o["Key"], "bytes": o["Size"], "modified": o["LastModified"].isoformat()}
                for o in resp.get("Contents", [])]
        if not resp.get("IsTruncated"):
            return out
        token = resp["NextContinuationToken"]


def read_parquet_prefix(prefix: str, limit: int | None = None):
    """Read all Parquet parts under a prefix into pandas (small curated results only)."""
    import io

    import pandas as pd

    s3 = client()
    frames = []
    for obj in list_prefix(prefix, s3):
        if obj["key"].endswith(".parquet"):
            body = s3.get_object(Bucket=config.S3_BUCKET, Key=obj["key"])["Body"].read()
            frames.append(pd.read_parquet(io.BytesIO(body)))
    if not frames:
        return pd.DataFrame()
    df = pd.concat(frames, ignore_index=True)
    return df.head(limit) if limit else df


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="GeoPulse MinIO data lake")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("sync")
    ls = sub.add_parser("ls")
    ls.add_argument("prefix", nargs="?", default="")
    a = ap.parse_args(argv)
    if a.cmd == "sync":
        print(json.dumps(sync(), indent=1))
    else:
        for o in list_prefix(a.prefix):
            print(f"{o['bytes']:>12,}  {o['key']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
