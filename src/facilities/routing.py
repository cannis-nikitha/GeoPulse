"""
Emergency-facility analysis: PostGIS candidates + optional OSRM road routing.

* Candidates: nearest facilities by straight-line (great-circle) distance from PostGIS (KNN).
* If an OSRM server is reachable (docker compose --profile routing), road distance and estimated
  free-flow driving time come from the OSRM `table` service (car profile, OpenStreetMap roads,
  no live traffic). Facilities are then ranked by road travel time.
* Without OSRM, ranking falls back to straight-line distance and the response says so.
Capabilities are quoted from the source register; bed or service availability is never inferred.
"""

from __future__ import annotations

import httpx

from src import config
from src.analytics.spatial import nearest_facilities, validate_point

SNAP_WARN_M = 300          # the query point is far from any routable road


def osrm_available(timeout: float = 2.0) -> bool:
    try:
        r = httpx.get(f"{config.OSRM_URL}/nearest/v1/driving/-73.9855,40.758", timeout=timeout)
        return r.status_code == 200 and r.json().get("code") == "Ok"
    except (httpx.HTTPError, ValueError):
        return False


def osrm_table(origin: tuple[float, float], dests: list[tuple[float, float]], timeout: float = 8.0) -> dict:
    """origin/dests are (lat, lon). Returns durations (s), distances (m) and snapping distances."""
    coords = ";".join(f"{lon},{lat}" for lat, lon in [origin, *dests])
    r = httpx.get(f"{config.OSRM_URL}/table/v1/driving/{coords}",
                  params={"sources": "0", "annotations": "duration,distance"}, timeout=timeout)
    r.raise_for_status()
    body = r.json()
    if body.get("code") != "Ok":
        raise RuntimeError(f"OSRM table error: {body.get('code')} {body.get('message', '')}")
    return {"durations": body["durations"][0][1:], "distances": body["distances"][0][1:],
            "origin_snap_m": body["sources"][0].get("distance"),
            "dest_snap_m": [d.get("distance") for d in body["destinations"][1:]]}


def facility_route_analysis(lat: float, lon: float, k: int = 5, types: list[str] | None = None,
                            radius_m: float | None = 15_000, candidates: int = 15) -> dict:
    validate_point(lat, lon)
    cands = nearest_facilities(lat, lon, min(50, max(k, candidates)), types or ["hospital"], radius_m)
    out = {"origin": {"lat": lat, "lon": lon}, "candidates_considered": len(cands), "routing": None, "items": []}
    if not cands:
        out["routing"] = {"engine": None, "status": "NO_CANDIDATES",
                          "message": "no facility of the requested type within the search radius"}
        return out
    for c in cands:
        c.update(straight_line_m=float(c["straight_line_m"]), road_distance_m=None, road_travel_min=None,
                 route_status="NOT_COMPUTED")
    if osrm_available():
        try:
            t = osrm_table((lat, lon), [(c["lat"], c["lon"]) for c in cands])
            for c, dur, dist, snap in zip(cands, t["durations"], t["distances"], t["dest_snap_m"]):
                if dur is None:
                    c["route_status"] = "UNREACHABLE"
                else:
                    c.update(road_travel_min=round(dur / 60, 1), road_distance_m=round(dist, 0), route_status="OK")
                    if snap and snap > SNAP_WARN_M:
                        c["route_status"] = "OK_FACILITY_FAR_FROM_ROAD"
            reachable = [c for c in cands if c["road_travel_min"] is not None]
            reachable.sort(key=lambda c: c["road_travel_min"])
            out["items"] = (reachable + [c for c in cands if c["road_travel_min"] is None])[:k]
            out["routing"] = {"engine": "OSRM (car profile, OpenStreetMap roads)", "status": "OK",
                              "ranked_by": "road_travel_min",
                              "origin_snap_m": round(t["origin_snap_m"] or 0, 1),
                              "warning": ("query point is more than 300 m from a routable road"
                                          if (t["origin_snap_m"] or 0) > SNAP_WARN_M else None),
                              "travel_time_basis": "free-flow estimate from road speeds; no live traffic, signals "
                                                   "or emergency-vehicle priority"}
            return out
        except (httpx.HTTPError, RuntimeError) as exc:
            out["routing"] = {"engine": "OSRM", "status": "ERROR", "message": str(exc)[:200]}
    else:
        out["routing"] = {"engine": None, "status": "UNAVAILABLE",
                          "message": "OSRM not running (optional: scripts/build_osrm.ps1, then "
                                     "docker compose --profile routing up -d)"}
    out["routing"]["ranked_by"] = "straight_line_m"
    out["items"] = sorted(cands, key=lambda c: c["straight_line_m"])[:k]
    return out


def route_geometry(lat: float, lon: float, to_lat: float, to_lon: float) -> dict:
    validate_point(lat, lon)
    validate_point(to_lat, to_lon)
    r = httpx.get(f"{config.OSRM_URL}/route/v1/driving/{lon},{lat};{to_lon},{to_lat}",
                  params={"overview": "simplified", "geometries": "geojson", "steps": "false"}, timeout=8)
    r.raise_for_status()
    body = r.json()
    if body.get("code") != "Ok" or not body.get("routes"):
        return {"status": "UNREACHABLE", "message": body.get("message") or body.get("code")}
    route = body["routes"][0]
    return {"status": "OK", "road_distance_m": round(route["distance"]), "road_travel_min": round(route["duration"] / 60, 1),
            "geometry": route["geometry"], "engine": "OSRM (car profile)"}
