"""Pydantic request/response models shared by all GeoPulse API routers."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Generic, Literal, TypeVar

from pydantic import BaseModel, ConfigDict, Field, model_validator

from src import config

T = TypeVar("T")


class Meta(BaseModel):
    """Context returned with every response: provenance, paging and timing."""
    model_config = ConfigDict(extra="allow")
    data_origin: str | None = Field(None, description="REAL, SIMULATED or MIXED")
    sources: list[str] = Field(default_factory=list)
    total: int | None = None
    limit: int | None = None
    offset: int | None = None
    elapsed_ms: float | None = None
    notes: list[str] = Field(default_factory=list)


class Envelope(BaseModel, Generic[T]):
    data: T
    meta: Meta = Field(default_factory=Meta)


class ErrorBody(BaseModel):
    code: str
    message: str
    details: Any | None = None


class ErrorResponse(BaseModel):
    error: ErrorBody


# ------------------------------------------------------------------ common query parameter groups

class Paging(BaseModel):
    limit: int = Field(config.API_DEFAULT_LIMIT, ge=1, le=config.API_MAX_LIMIT)
    offset: int = Field(0, ge=0, le=5_000_000)


class IncidentQuery(BaseModel):
    date_from: date | None = Field(None, description="inclusive, local NYC date")
    date_to: date | None = Field(None, description="inclusive, local NYC date")
    severity: list[Literal["property_damage", "injury", "fatal"]] = Field(default_factory=list)
    involves: list[Literal["pedestrian", "cyclist", "motorist_only"]] = Field(default_factory=list)
    borough: Literal["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island"] | None = None
    area_id: str | None = Field(None, pattern=r"^(BORO|NTA)-[A-Za-z0-9]+$")

    @model_validator(mode="after")
    def _order(self):
        if self.date_from and self.date_to and self.date_from > self.date_to:
            raise ValueError("date_from must be on or before date_to")
        return self


class PolygonQuery(IncidentQuery):
    polygon: dict = Field(..., description="GeoJSON Polygon or MultiPolygon in EPSG:4326",
                          examples=[{"type": "Polygon", "coordinates": [[[-73.99, 40.75], [-73.97, 40.75],
                                                                         [-73.97, 40.77], [-73.99, 40.77],
                                                                         [-73.99, 40.75]]]}])
    limit: int = Field(config.API_DEFAULT_LIMIT, ge=1, le=config.API_MAX_LIMIT)
    offset: int = Field(0, ge=0)


# ------------------------------------------------------------------ resources

class Incident(BaseModel):
    incident_id: str
    occurred_at: datetime
    occurred_at_local: datetime
    borough: str | None
    nta_id: str | None
    street: str | None
    incident_type: str
    severity: str
    involves: str | None
    persons_injured: int | None
    persons_killed: int | None
    contributing_factor: str | None
    vehicle_type: str | None
    lat: float
    lon: float
    data_origin: str
    source_dataset: str | None
    distance_m: float | None = None


class Page(BaseModel, Generic[T]):
    total: int
    limit: int
    offset: int
    items: list[T]


class Facility(BaseModel):
    facility_id: str
    name: str
    facility_type: str
    capabilities: str | None = Field(None, description="exactly as stated by the source register")
    address: str | None
    zip: str | None
    phone: str | None = None
    borough: str | None
    nta_id: str | None
    lat: float
    lon: float
    straight_line_m: float = Field(..., description="great-circle distance, not road distance")
    data_origin: str
    source_dataset: str | None


class AreaCount(BaseModel):
    area_id: str
    name: str
    borough: str | None
    area_km2: float | None
    incidents: int
    injury: int
    fatal: int
    incidents_per_km2: float | None


class Hotspot(BaseModel):
    gx: int
    gy: int
    incidents: int
    n_casualty: int
    z_score: float | None
    cell_geojson: dict
    lat: float
    lon: float
    nonempty_cells: int
    mean_per_cell: float
