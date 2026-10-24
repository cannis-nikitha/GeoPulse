"""Plotly template and chart helpers shared by all GeoPulse pages."""

from __future__ import annotations

import plotly.graph_objects as go
import plotly.io as pio
import streamlit as st

from src.etl.schema import AQI_CATEGORIES, AQI_CATEGORY_COLORS, AQI_CATEGORY_ORDER
from ui import theme

SERIES = [theme.TEAL, theme.SKY, theme.VIOLET, "#F59E0B", "#F472B6", "#94A3B8", theme.GREEN]

pio.templates["geopulse"] = go.layout.Template(
    layout=dict(
        font=dict(family="Inter, Segoe UI, sans-serif", size=12, color="#B8C4D6"),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        colorway=SERIES,
        margin=dict(l=10, r=10, t=30, b=10, autoexpand=True),
        xaxis=dict(automargin=True, gridcolor="#1A2436", linecolor=theme.BORDER, zeroline=False,
                   tickfont=dict(color=theme.MUTED, size=11), title=dict(font=dict(color=theme.MUTED, size=11))),
        yaxis=dict(automargin=True, gridcolor="#1A2436", linecolor="rgba(0,0,0,0)", zeroline=False,
                   tickfont=dict(color=theme.MUTED, size=11), title=dict(font=dict(color=theme.MUTED, size=11))),
        legend=dict(orientation="h", yanchor="bottom", y=1.0, xanchor="left", x=0,
                    font=dict(size=11, color="#B8C4D6"), bgcolor="rgba(0,0,0,0)"),
        hoverlabel=dict(bgcolor="#0E1626", bordercolor=theme.BORDER,
                        font=dict(family="Inter, sans-serif", size=12, color=theme.TEXT)),
        hovermode="x unified",
    )
)
pio.templates.default = "geopulse"

PLOT_CONFIG = {"displaylogo": False, "modeBarButtonsToRemove": ["lasso2d", "select2d", "autoScale2d"],
               "toImageButtonOptions": {"format": "png", "scale": 2}}


def show(fig: go.Figure, height: int = 300, key: str | None = None) -> None:
    has_legend = fig.layout.showlegend is not False and sum(1 for t in fig.data if t.showlegend is not False) > 1
    top = fig.layout.margin.t if fig.layout.margin.t is not None and fig.layout.margin.t != 30 else (34 if has_legend else 10)
    fig.update_layout(height=height, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
                      margin=dict(t=top))
    st.plotly_chart(fig, config=PLOT_CONFIG, key=key, width="stretch", theme=None)


def aqi_color(value) -> str:
    try:
        v = float(value)
    except (TypeError, ValueError):
        return theme.FAINT
    if v != v:
        return theme.FAINT
    for upper, _, color in AQI_CATEGORIES:
        if v <= upper:
            return color
    return AQI_CATEGORIES[-1][2]


def aqi_bands(fig: go.Figure, ymax: float, opacity: float = 0.06) -> None:
    """Shade CPCB AQI category bands behind an AQI time series."""
    lower = 0
    for upper, name, color in AQI_CATEGORIES:
        top = min(upper, ymax)
        if lower >= ymax:
            break
        fig.add_hrect(y0=lower, y1=top, fillcolor=color, opacity=opacity, line_width=0, layer="below")
        lower = upper
    fig.update_yaxes(range=[0, ymax])


def hex_to_rgb(color: str) -> list[int]:
    c = color.lstrip("#")
    return [int(c[i:i + 2], 16) for i in (0, 2, 4)]


CATEGORY_COLOR_MAP = AQI_CATEGORY_COLORS
CATEGORY_ORDER = AQI_CATEGORY_ORDER
