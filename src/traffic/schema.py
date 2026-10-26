"""
Data dictionary and provenance metadata for GeoPulse Historical Traffic Intelligence.
"""

from __future__ import annotations
from dataclasses import dataclass


@dataclass(frozen=True)
class TrafficDatasetMeta:
    id: str
    title: str
    location_name: str
    country: str
    latitude: float
    longitude: float
    source_citation: str
    granularity: str
    temporal_coverage: str
    measurement_unit: str
    is_hourly: bool


METRO_INTERSTATE_META = TrafficDatasetMeta(
    id="metro_interstate",
    title="Metro Interstate Traffic Volume (I-94 Westbound)",
    location_name="Minneapolis-St. Paul, MN",
    country="United States",
    latitude=44.9778,
    longitude=-93.2650,
    source_citation="Minnesota Department of Transportation (MN DoT) ATR station 301 · UCI ML Repository",
    granularity="Hourly",
    temporal_coverage="2012-10-02 to 2018-09-30",
    measurement_unit="Vehicles / hour",
    is_hourly=True,
)

BANGALORE_TRAFFIC_META = TrafficDatasetMeta(
    id="bangalore_urban",
    title="Bengaluru Urban Corridor Traffic Pulse",
    location_name="Bengaluru, Karnataka",
    country="India",
    latitude=12.9716,
    longitude=77.5946,
    source_citation="Bengaluru Traffic Pulse Open Dataset · 16 Major Corridors across 8 Metropolitan Zones",
    granularity="Corridor / Daily",
    temporal_coverage="2022-01-01 to 2023-12-31",
    measurement_unit="Vehicles / corridor-day",
    is_hourly=False,
)

DATASET_REGISTRY = {
    METRO_INTERSTATE_META.id: METRO_INTERSTATE_META,
    BANGALORE_TRAFFIC_META.id: BANGALORE_TRAFFIC_META,
}

# Peak hour window definitions (hours inclusive)
AM_PEAK_HOURS = (7, 9)
PM_PEAK_HOURS = (16, 18)
OFF_PEAK_HOURS = (1, 4)
