"""Slot extraction for Ask GeoPulse: dates, numbers, places, severities, pollutants, identifiers."""

from __future__ import annotations

import calendar
import re
from dataclasses import dataclass, field
from datetime import date, timedelta

BOROUGHS = {"manhattan": "Manhattan", "brooklyn": "Brooklyn", "queens": "Queens", "bronx": "Bronx",
            "the bronx": "Bronx", "staten island": "Staten Island"}
WORD_NUMBERS = {"one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6, "seven": 7, "eight": 8, "nine": 9,
                "ten": 10, "fifteen": 15, "twenty": 20, "fifty": 50}
MONTHS = {m.lower(): i for i, m in enumerate(calendar.month_name) if m}
MONTHS.update({m.lower(): i for i, m in enumerate(calendar.month_abbr) if m})


@dataclass
class Slots:
    date_from: date | None = None
    date_to: date | None = None
    date_text: str | None = None
    limit: int | None = None
    borough: str | None = None
    area_id: str | None = None
    area_name: str | None = None
    severity: list[str] = field(default_factory=list)
    parameter: str | None = None
    threshold: float | None = None
    incident_id: str | None = None
    lat: float | None = None
    lon: float | None = None
    area_type: str | None = None


def _month_range(y: int, m: int) -> tuple[date, date]:
    return date(y, m, 1), date(y, m, calendar.monthrange(y, m)[1])


def extract_dates(q: str, ref: date) -> tuple[date | None, date | None, str | None]:
    """Resolve date expressions. Relative expressions use `ref` (the latest data date), never today."""
    s = q.lower()
    m = re.search(r"(\d{4}-\d{2}-\d{2})\s*(?:to|and|-|until|through)\s*(\d{4}-\d{2}-\d{2})", s)
    if m:
        return date.fromisoformat(m.group(1)), date.fromisoformat(m.group(2)), f"{m.group(1)} to {m.group(2)}"
    if "last month" in s or "previous month" in s:
        first = ref.replace(day=1)
        prev_end = first - timedelta(days=1)
        a, b = _month_range(prev_end.year, prev_end.month) if ref.day < calendar.monthrange(ref.year, ref.month)[1] \
            else _month_range(ref.year, ref.month)
        return a, b, f"last month relative to the latest data ({a:%B %Y})"
    if "last year" in s or "past year" in s or "previous year" in s:
        y = ref.year if ref.month == 12 and ref.day == 31 else ref.year - 1
        return date(y, 1, 1), date(y, 12, 31), f"last full year relative to the latest data ({y})"
    m = re.search(r"last (\d+|" + "|".join(WORD_NUMBERS) + r") (day|week|month)s?", s)
    if m:
        n = int(m.group(1)) if m.group(1).isdigit() else WORD_NUMBERS[m.group(1)]
        days = {"day": 1, "week": 7, "month": 30}[m.group(2)] * n
        return ref - timedelta(days=days - 1), ref, f"last {n} {m.group(2)}(s) up to {ref}"
    m = re.search(r"(?:in|during|for)\s+(" + "|".join(MONTHS) + r")\.?\s+(\d{4})", s)
    if m:
        a, b = _month_range(int(m.group(2)), MONTHS[m.group(1)])
        return a, b, f"{a:%B %Y}"
    m = re.search(r"since\s+(" + "|".join(MONTHS) + r")\.?\s+(\d{4})", s)
    if m:
        return date(int(m.group(2)), MONTHS[m.group(1)], 1), ref, f"since {m.group(1).title()} {m.group(2)}"
    years = [int(y) for y in re.findall(r"\b(20[0-3]\d)\b", s)]
    if len(years) >= 2 and re.search(r"between|from|to|-", s):
        a, b = min(years), max(years)
        return date(a, 1, 1), date(b, 12, 31), f"{a}-{b}"
    if years:
        return date(years[0], 1, 1), date(years[0], 12, 31), str(years[0])
    return None, None, None


def extract(q: str, ref: date, area_names: dict[str, tuple[str, str]] | None = None) -> Slots:
    s = q.lower()
    out = Slots()
    out.date_from, out.date_to, out.date_text = extract_dates(q, ref)
    m = re.search(r"\b(?:top|first|best|worst)?\s*(\d{1,3}|" + "|".join(WORD_NUMBERS) + r")\s+"
                  r"(?:areas?|neighbou?rhoods?|stations?|hospitals?|boroughs?|places?|zones?|hotspots?|districts?)", s)
    if m:
        out.limit = int(m.group(1)) if m.group(1).isdigit() else WORD_NUMBERS[m.group(1)]
    for k, v in sorted(BOROUGHS.items(), key=lambda kv: -len(kv[0])):
        if re.search(rf"\b{k}\b", s):
            out.borough = v
            break
    if "borough" in s:
        out.area_type = "borough"
    elif re.search(r"neighbou?rhood|\bareas?\b|\bnta", s):
        out.area_type = "nta"
    if area_names:
        for key, (aid, name) in sorted(area_names.items(), key=lambda kv: -len(kv[0])):
            if len(key) >= 6 and key in s:
                out.area_id, out.area_name = aid, name
                break
    if re.search(r"\bfatal|deadly|death|killed", s):
        out.severity = ["fatal"]
    elif re.search(r"\binjur", s):
        out.severity = ["injury", "fatal"]
    if re.search(r"pm\s?2\.?5|particulate|fine particles", s):
        out.parameter = "pm25"
    elif re.search(r"\bno2\b|nitrogen dioxide", s):
        out.parameter = "no2"
    m = re.search(r"(?:above|over|exceed(?:ed|ing|s)?|greater than|more than|>)\s*(\d+(?:\.\d+)?)", s)
    if m:
        out.threshold = float(m.group(1))
    m = re.search(r"\b(nypd-\d{5,9})\b", s)
    if m:
        out.incident_id = m.group(1).upper()
    m = re.search(r"(-?\d{1,2}\.\d+)\s*,\s*(-?\d{1,3}\.\d+)", s)
    if m:
        out.lat, out.lon = float(m.group(1)), float(m.group(2))
    return out
