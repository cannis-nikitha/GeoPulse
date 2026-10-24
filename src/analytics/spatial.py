"""
GeoPulse spatial query library (PostGIS). All values are bound parameters; identifiers come
only from fixed allow-lists in this module.

CRS conventions
  * storage:           EPSG:4326 (WGS-84 lon/lat)
  * distances / radii: geography casts (metres on the WGS-84 spheroid)
  * grid hotspots:     EPSG:32618 (UTM zone 18N, metres) - the projected CRS covering NYC
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import date, datetime

from psycopg import sql

from src.db.conn import fetch_all, fetch_one

METRIC_SRID = 32618
SEVERITIES = ("property_damage", "injury", "fatal")
INVOLVES = ("pedestrian", "cyclist", "motorist_only")
FACILITY_TYPES = ("hospital", "clinic", "firehouse")
AREA_TYPES = ("borough", "nta")


class QueryError(ValueError):
    """Invalid user-supplied query parameters (mapped to HTTP 422)."""


@dataclass
class IncidentFilter:
    date_from: date | datetime | None = None
    date_to: date | datetime | None = None
    severity: list[str] = field(default_factory=list)
    involves: list[str] = field(default_factory=list)
    borough: str | None = None
    area_id: str | None = None

    def validate(self) -> "IncidentFilter":
        bad = set(self.severity) - set(SEVERITIES)
        if bad:
            raise QueryError(f"unknown severity {sorted(bad)}; allowed {list(SEVERITIES)}")
        bad = set(self.involves) - set(INVOLVES)
        if bad:
            raise QueryError(f"unknown involves {sorted(bad)}; allowed {list(INVOLVES)}")
        if self.date_from and self.date_to and self.date_from > self.date_to:
            raise QueryError("date_from must be before date_to")
        return self

    def where(self, alias: str = "i") -> tuple[sql.Composable, dict]:
        """WHERE fragment (always valid SQL) + parameters."""
        self.validate()
        parts, p = [sql.SQL("TRUE")], {}
        col = lambda c: sql.Identifier(alias, c)  # noqa: E731
        if self.date_from:
            parts.append(sql.SQL("{} >= %(f_from)s").format(col("occurred_at_local")))
            p["f_from"] = self.date_from
        if self.date_to:
            parts.append(sql.SQL("{} < %(f_to)s::date + 1").format(col("occurred_at_local")))
            p["f_to"] = self.date_to
        if self.severity:
            parts.append(sql.SQL("{} = ANY(%(f_sev)s)").format(col("severity")))
            p["f_sev"] = list(self.severity)
        if self.involves:
            parts.append(sql.SQL("{} = ANY(%(f_inv)s)").format(col("involves")))
            p["f_inv"] = list(self.involves)
        if self.borough:
            parts.append(sql.SQL("{} = %(f_boro)s").format(col("borough")))
            p["f_boro"] = self.borough
        if self.area_id:
            parts.append(sql.SQL("ST_Within({}, (SELECT geom FROM areas WHERE area_id = %(f_area)s))")
                         .format(col("geom")))
            p["f_area"] = self.area_id
        return sql.SQL(" AND ").join(parts), p


INCIDENT_COLUMNS = sql.SQL("""i.incident_id, i.occurred_at, i.occurred_at_local, i.borough, i.nta_id, i.street,
    i.incident_type, i.severity, i.involves, i.persons_injured, i.persons_killed, i.contributing_factor,
    i.vehicle_type, ST_Y(i.geom) AS lat, ST_X(i.geom) AS lon, i.data_origin, i.source_dataset""")


def validate_bbox(min_lon: float, min_lat: float, max_lon: float, max_lat: float) -> None:
    if not (-180 <= min_lon < max_lon <= 180 and -90 <= min_lat < max_lat <= 90):
        raise QueryError("bbox must satisfy -180<=min_lon<max_lon<=180 and -90<=min_lat<max_lat<=90")


def validate_point(lat: float, lon: float) -> None:
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        raise QueryError("lat must be in [-90, 90] and lon in [-180, 180]")


def _page(base: sql.Composable, params: dict, limit: int, offset: int, order: sql.Composable) -> dict:
    total = fetch_one(sql.SQL("SELECT count(*) AS n FROM ({}) q").format(base), params)["n"]
    rows = fetch_all(sql.SQL("{} ORDER BY {} LIMIT %(limit)s OFFSET %(offset)s").format(base, order),
                     {**params, "limit": limit, "offset": offset})
    return {"total": total, "limit": limit, "offset": offset, "items": rows}


# ------------------------------------------------------------------ incidents by geography

def incidents_in_bbox(min_lon, min_lat, max_lon, max_lat, f: IncidentFilter, limit=100, offset=0) -> dict:
    validate_bbox(min_lon, min_lat, max_lon, max_lat)
    where, p = f.where()
    base = sql.SQL("SELECT {} FROM incidents i WHERE i.geom && ST_MakeEnvelope(%(x1)s, %(y1)s, %(x2)s, %(y2)s, 4326) "
                   "AND {}").format(INCIDENT_COLUMNS, where)
    return _page(base, {**p, "x1": min_lon, "y1": min_lat, "x2": max_lon, "y2": max_lat}, limit, offset,
                 sql.SQL("occurred_at DESC, incident_id"))


def incidents_in_radius(lat, lon, radius_m, f: IncidentFilter, limit=100, offset=0) -> dict:
    validate_point(lat, lon)
    if not 0 < radius_m <= 50_000:
        raise QueryError("radius_m must be in (0, 50000]")
    where, p = f.where()
    base = sql.SQL("""SELECT {}, ST_Distance(i.geom::geography, ST_SetSRID(ST_MakePoint(%(lon)s, %(lat)s), 4326)::geography)
                      AS distance_m FROM incidents i
                      WHERE ST_DWithin(i.geom::geography, ST_SetSRID(ST_MakePoint(%(lon)s, %(lat)s), 4326)::geography, %(r)s)
                      AND {}""").format(INCIDENT_COLUMNS, where)
    return _page(base, {**p, "lat": lat, "lon": lon, "r": radius_m}, limit, offset, sql.SQL("distance_m, incident_id"))


def parse_polygon(geojson: dict | str) -> str:
    g = json.loads(geojson) if isinstance(geojson, str) else geojson
    if not isinstance(g, dict) or g.get("type") not in ("Polygon", "MultiPolygon"):
        raise QueryError("polygon must be a GeoJSON Polygon or MultiPolygon geometry")
    check = fetch_one("""SELECT ST_IsValid(g) AS valid, ST_IsValidReason(g) AS reason, ST_Area(g::geography)/1e6 AS km2
                         FROM (SELECT ST_SetSRID(ST_GeomFromGeoJSON(%s), 4326) AS g) s""", (json.dumps(g),))
    if not check["valid"]:
        raise QueryError(f"invalid polygon: {check['reason']}")
    if check["km2"] > 2000:
        raise QueryError("polygon larger than 2000 km² - narrow the area")
    return json.dumps(g)


def incidents_in_polygon(geojson, f: IncidentFilter, limit=100, offset=0) -> dict:
    gj = parse_polygon(geojson)
    where, p = f.where()
    base = sql.SQL("SELECT {} FROM incidents i WHERE ST_Within(i.geom, ST_SetSRID(ST_GeomFromGeoJSON(%(poly)s), 4326)) "
                   "AND {}").format(INCIDENT_COLUMNS, where)
    return _page(base, {**p, "poly": gj}, limit, offset, sql.SQL("occurred_at DESC, incident_id"))


def polygon_summary(geojson, f: IncidentFilter) -> dict:
    """Analytical summary for a user-drawn area: incidents, severity, facilities and AQ stations inside."""
    gj = parse_polygon(geojson)
    where, p = f.where()
    q = sql.SQL("""
        WITH poly AS (SELECT ST_SetSRID(ST_GeomFromGeoJSON(%(poly)s), 4326) AS g)
        SELECT (SELECT ST_Area(g::geography)/1e6 FROM poly) AS area_km2,
               count(*) AS incidents,
               count(*) FILTER (WHERE severity = 'injury') AS injury,
               count(*) FILTER (WHERE severity = 'fatal') AS fatal,
               coalesce(sum(persons_injured), 0) AS persons_injured,
               coalesce(sum(persons_killed), 0) AS persons_killed,
               min(occurred_at_local) AS first_incident, max(occurred_at_local) AS last_incident,
               (SELECT count(*) FROM facilities f, poly WHERE ST_Within(f.geom, poly.g)) AS facilities,
               (SELECT count(*) FROM aq_stations s, poly WHERE ST_Within(s.geom, poly.g)) AS aq_stations
        FROM incidents i, poly WHERE ST_Within(i.geom, poly.g) AND {}""").format(where)
    row = fetch_one(q, {**p, "poly": gj})
    row["incidents_per_km2"] = round(row["incidents"] / row["area_km2"], 2) if row["area_km2"] else None
    return row


# ------------------------------------------------------------------ aggregates

def counts_by_area(area_type: str, f: IncidentFilter, limit=300) -> list[dict]:
    if area_type not in AREA_TYPES:
        raise QueryError(f"area_type must be one of {AREA_TYPES}")
    where, p = f.where()
    q = sql.SQL("""
        SELECT a.area_id, a.name, a.borough, round(a.area_km2::numeric, 3) AS area_km2,
               count(i.incident_id) AS incidents,
               count(i.incident_id) FILTER (WHERE i.severity = 'injury') AS injury,
               count(i.incident_id) FILTER (WHERE i.severity = 'fatal') AS fatal,
               round((count(i.incident_id) / nullif(a.area_km2, 0))::numeric, 2) AS incidents_per_km2
        FROM areas a
        LEFT JOIN incidents i ON ST_Within(i.geom, a.geom) AND {}
        WHERE a.area_type = %(atype)s
        GROUP BY a.area_id, a.name, a.borough, a.area_km2
        ORDER BY incidents DESC LIMIT %(limit)s""").format(where)
    return fetch_all(q, {**p, "atype": area_type, "limit": limit})


def counts_by(dimension: str, f: IncidentFilter, granularity: str = "month") -> list[dict]:
    """Counts by type / severity / borough / involves / contributing_factor or by time bucket."""
    where, p = f.where()
    if dimension == "time":
        if granularity not in ("hour", "day", "week", "month", "year"):
            raise QueryError("granularity must be hour, day, week, month or year")
        q = sql.SQL("SELECT date_trunc(%(g)s, i.occurred_at_local) AS bucket, count(*) AS incidents, "
                    "count(*) FILTER (WHERE severity='injury') AS injury, count(*) FILTER (WHERE severity='fatal') AS fatal "
                    "FROM incidents i WHERE {} GROUP BY 1 ORDER BY 1").format(where)
        return fetch_all(q, {**p, "g": granularity})
    allowed = {"incident_type", "severity", "borough", "involves", "contributing_factor", "vehicle_type"}
    if dimension not in allowed:
        raise QueryError(f"dimension must be 'time' or one of {sorted(allowed)}")
    q = sql.SQL("SELECT {d} AS value, count(*) AS incidents FROM incidents i WHERE {w} GROUP BY 1 "
                "ORDER BY 2 DESC LIMIT 50").format(d=sql.Identifier("i", dimension), w=where)
    return fetch_all(q, p)


def hotspots(f: IncidentFilter, cell_m: int = 500, top: int = 20, min_count: int = 5) -> dict:
    """Grid hotspots: count incidents per square cell (UTM metres); z-score vs non-empty cells."""
    if not 100 <= cell_m <= 5000:
        raise QueryError("cell_m must be between 100 and 5000")
    where, p = f.where()
    q = sql.SQL("""
        WITH cells AS (
            SELECT floor(ST_X(ST_Transform(i.geom, {srid})) / %(c)s)::int AS gx,
                   floor(ST_Y(ST_Transform(i.geom, {srid})) / %(c)s)::int AS gy,
                   count(*) AS n, count(*) FILTER (WHERE severity <> 'property_damage') AS n_casualty
            FROM incidents i WHERE {w} GROUP BY 1, 2),
        stats AS (SELECT avg(n) AS mu, stddev_samp(n) AS sd, count(*) AS cells FROM cells)
        SELECT gx, gy, n AS incidents, n_casualty,
               round(((n - mu) / nullif(sd, 0))::numeric, 2) AS z_score,
               ST_AsGeoJSON(ST_Transform(ST_MakeEnvelope(gx * %(c)s, gy * %(c)s, (gx + 1) * %(c)s, (gy + 1) * %(c)s, {srid}), 4326), 6) AS cell_geojson,
               ST_Y(ST_Transform(ST_SetSRID(ST_MakePoint((gx + 0.5) * %(c)s, (gy + 0.5) * %(c)s), {srid}), 4326)) AS lat,
               ST_X(ST_Transform(ST_SetSRID(ST_MakePoint((gx + 0.5) * %(c)s, (gy + 0.5) * %(c)s), {srid}), 4326)) AS lon,
               stats.cells AS nonempty_cells, round(stats.mu::numeric, 2) AS mean_per_cell
        FROM cells, stats WHERE n >= %(min)s
        ORDER BY n DESC LIMIT %(top)s""").format(srid=sql.Literal(METRIC_SRID), w=where)
    rows = fetch_all(q, {**p, "c": cell_m, "top": top, "min": min_count})
    for r in rows:
        r["cell_geojson"] = json.loads(r["cell_geojson"])
    return {"cell_m": cell_m, "crs_for_grid": f"EPSG:{METRIC_SRID}", "items": rows,
            "method": "count of incidents per square grid cell; z = (n - mean) / sd over non-empty cells"}


# ------------------------------------------------------------------ facilities

def nearest_facilities(lat, lon, k=5, types: list[str] | None = None, radius_m: float | None = None) -> list[dict]:
    validate_point(lat, lon)
    types = types or ["hospital"]
    bad = set(types) - set(FACILITY_TYPES)
    if bad:
        raise QueryError(f"unknown facility type {sorted(bad)}; allowed {list(FACILITY_TYPES)}")
    if not 1 <= k <= 50:
        raise QueryError("k must be between 1 and 50")
    q = """
        SELECT f.facility_id, f.name, f.facility_type, f.capabilities, f.address, f.zip, f.phone, f.borough, f.nta_id,
               ST_Y(f.geom) AS lat, ST_X(f.geom) AS lon,
               round(ST_Distance(f.geom::geography, pt.g)::numeric, 1) AS straight_line_m,
               f.data_origin, f.source_dataset
        FROM facilities f, (SELECT ST_SetSRID(ST_MakePoint(%(lon)s, %(lat)s), 4326)::geography AS g) pt
        WHERE f.facility_type = ANY(%(types)s)
          AND (%(r)s::float8 IS NULL OR ST_DWithin(f.geom::geography, pt.g, %(r)s::float8))
        ORDER BY f.geom::geography <-> pt.g
        LIMIT %(k)s"""
    return fetch_all(q, {"lat": lat, "lon": lon, "types": types, "r": radius_m, "k": k})


# ------------------------------------------------------------------ air quality

def aq_station_summary(parameter: str = "pm25", date_from=None, date_to=None, threshold: float | None = None) -> list[dict]:
    if parameter not in ("pm25", "no2"):
        raise QueryError("parameter must be pm25 or no2")
    q = """
        SELECT s.station_id, s.site_name, s.borough, s.nta_id, ST_Y(s.geom) AS lat, ST_X(s.geom) AS lon,
               count(h.value) AS hours, round(avg(h.value)::numeric, 2) AS mean, round(max(h.value)::numeric, 1) AS max,
               round(percentile_cont(0.95) WITHIN GROUP (ORDER BY h.value)::numeric, 2) AS p95,
               min(h.unit) AS unit,
               count(*) FILTER (WHERE %(thr)s::float8 IS NOT NULL AND h.value > %(thr)s::float8) AS hours_above_threshold,
               min(h.observed_at) AS first_obs, max(h.observed_at) AS last_obs
        FROM aq_stations s JOIN aq_hourly h ON h.station_id = s.station_id AND h.parameter = %(p)s
        WHERE (%(f)s::date IS NULL OR h.observed_at_local >= %(f)s::date)
          AND (%(t)s::date IS NULL OR h.observed_at_local < %(t)s::date + 1)
        GROUP BY s.station_id, s.site_name, s.borough, s.nta_id, s.geom
        ORDER BY mean DESC"""
    return fetch_all(q, {"p": parameter, "f": date_from, "t": date_to, "thr": threshold})


def area_pollution(area_type: str = "borough", parameter: str = "pm25", date_from=None, date_to=None) -> list[dict]:
    """Average pollution by area via a spatial join of stations to area polygons."""
    if area_type not in AREA_TYPES or parameter not in ("pm25", "no2"):
        raise QueryError("invalid area_type or parameter")
    q = """
        SELECT a.area_id, a.name, a.borough, count(DISTINCT s.station_id) AS stations, count(h.value) AS hours,
               round(avg(h.value)::numeric, 2) AS mean, min(h.unit) AS unit
        FROM areas a
        JOIN aq_stations s ON ST_Within(s.geom, a.geom)
        JOIN aq_hourly h ON h.station_id = s.station_id AND h.parameter = %(p)s
        WHERE a.area_type = %(at)s
          AND (%(f)s::date IS NULL OR h.observed_at_local >= %(f)s::date)
          AND (%(t)s::date IS NULL OR h.observed_at_local < %(t)s::date + 1)
        GROUP BY a.area_id, a.name, a.borough ORDER BY mean DESC"""
    return fetch_all(q, {"p": parameter, "at": area_type, "f": date_from, "t": date_to})


def compare_regions(f: IncidentFilter) -> list[dict]:
    """Per-borough traffic incidents, congestion and pollution side by side (each with its own coverage)."""
    where, p = f.where()
    q = sql.SQL("""
        WITH inc AS (SELECT borough, count(*) AS incidents,
                            count(*) FILTER (WHERE severity <> 'property_damage') AS casualty_incidents
                     FROM incidents i WHERE {w} AND borough IS NOT NULL GROUP BY borough),
             cong AS (SELECT borough, round(avg(avg_speed_kmh)::numeric, 2) AS mean_speed_kmh, count(*) AS hours
                      FROM congestion_borough_hourly
                      WHERE (%(f_from)s::date IS NULL OR hour_local >= %(f_from)s::date)
                        AND (%(f_to)s::date IS NULL OR hour_local < %(f_to)s::date + 1)
                      GROUP BY borough),
             aq AS (SELECT s.borough, round(avg(h.value)::numeric, 2) AS mean_pm25, count(h.value) AS pm25_hours
                    FROM aq_stations s JOIN aq_hourly h ON h.station_id = s.station_id AND h.parameter = 'pm25'
                    WHERE (%(f_from)s::date IS NULL OR h.observed_at_local >= %(f_from)s::date)
                      AND (%(f_to)s::date IS NULL OR h.observed_at_local < %(f_to)s::date + 1)
                    GROUP BY s.borough)
        SELECT a.name AS borough, round(a.area_km2::numeric, 1) AS area_km2,
               coalesce(inc.incidents, 0) AS incidents, coalesce(inc.casualty_incidents, 0) AS casualty_incidents,
               round((coalesce(inc.incidents, 0) / nullif(a.area_km2, 0))::numeric, 1) AS incidents_per_km2,
               cong.mean_speed_kmh, cong.hours AS congestion_hours, aq.mean_pm25, aq.pm25_hours
        FROM areas a LEFT JOIN inc ON inc.borough = a.name LEFT JOIN cong ON cong.borough = a.name
        LEFT JOIN aq ON aq.borough = a.name
        WHERE a.area_type = 'borough' ORDER BY incidents DESC""").format(w=where)
    return fetch_all(q, {**p, "f_from": p.get("f_from"), "f_to": p.get("f_to")})
