"""GeoPulse design tokens and the global CSS layer (on top of .streamlit/config.toml)."""

from __future__ import annotations

import streamlit as st

# ----------------------------------------------------------------- tokens
BG = "#0B1120"
SIDEBAR = "#080D18"
PANEL = "#111B2D"
PANEL_2 = "#151F32"
BORDER = "#263349"
BORDER_SOFT = "#1C2638"
TEAL = "#36D6C5"
SKY = "#60A5FA"
VIOLET = "#A78BFA"
TEXT = "#E6EDF7"
MUTED = "#8796AD"
FAINT = "#5B6B84"
GREEN = "#4ADE80"
AMBER = "#FACC15"
ORANGE = "#FB923C"
RED = "#F87171"

STATE_COLORS = {
    "verified": GREEN, "running": TEAL, "configured": SKY,
    "unavailable": ORANGE, "missing": AMBER, "failed": RED,
}
STATE_LABELS = {
    "verified": "Verified", "running": "Running", "configured": "Configured",
    "unavailable": "Unavailable", "missing": "Missing", "failed": "Failed",
}

CSS = f"""
<style>
/* ---------- shell ---------- */
[data-testid="stHeader"] {{ background: transparent; height: 0; }}
[data-testid="stToolbar"] {{ right: 1rem; top: .35rem; }}
[data-testid="stMainBlockContainer"] {{ max-width: 1480px; padding-left: 2.2rem; padding-right: 2.2rem; }}
[data-testid="stSidebar"] {{ border-right: 1px solid {BORDER_SOFT}; }}
[data-testid="stSidebarHeader"] {{ padding-bottom: .25rem; }}
[data-testid="stSidebarHeader"] img {{ height: 2.35rem !important; max-width: 13rem; }}

/* nav: section labels + active state */
[data-testid="stNavSectionHeader"] {{
  color: {FAINT} !important; font-size: .66rem !important; font-weight: 600 !important;
  letter-spacing: .09em; text-transform: uppercase; margin-top: .7rem;
}}
[data-testid="stSidebarNavLink"] {{ border-radius: 6px; margin: 1px 0; border-left: 2px solid transparent; }}
[data-testid="stSidebarNavLink"] span {{ color: #AEBBD0; font-size: .86rem; }}
[data-testid="stSidebarNavLink"]:hover {{ background: {PANEL}; }}
[data-testid="stSidebarNavLink"][aria-current="page"] {{
  background: linear-gradient(90deg, rgba(54,214,197,.12), rgba(54,214,197,0) 85%);
  border-left: 2px solid {TEAL};
}}
[data-testid="stSidebarNavLink"][aria-current="page"] span {{ color: {TEXT}; font-weight: 600; }}
[data-testid="stSidebarNavLink"][aria-current="page"] [data-testid="stIconMaterial"] {{ color: {TEAL}; }}

/* ---------- typography ---------- */
h1, h2, h3, h4, h5 {{ letter-spacing: -0.01em; }}
[data-testid="stCaptionContainer"] {{ color: {MUTED}; }}
code {{ font-size: .82em; }}

/* ---------- bordered containers become panels ---------- */
[data-testid="stVerticalBlock"]:has(> [data-testid="stElementContainer"] .gp-panel-title),
[class*="st-key-gp_controls"] {{
  background: {PANEL};
}}

/* metrics */
[data-testid="stMetric"] {{ background: {PANEL}; padding: .8rem .95rem .7rem; }}
[data-testid="stMetricLabel"] p {{ color: {MUTED}; font-size: .78rem; font-weight: 500; }}
[data-testid="stMetricValue"] {{ font-variant-numeric: tabular-nums; }}
[data-testid="stMetricDelta"] {{ font-size: .74rem; }}
[data-testid="stMetricDelta"] {{ background: transparent !important; padding: 0 !important; }}
[data-testid="stMetricDelta"] p {{ color: {MUTED} !important; }}

/* widgets */
[data-testid="stWidgetLabel"] p {{ color: {MUTED}; font-size: .78rem; font-weight: 500; }}
[data-baseweb="tag"] {{ background: rgba(54,214,197,.13) !important; border: 1px solid rgba(54,214,197,.38); }}
[data-baseweb="tag"] span, [data-baseweb="tag"] svg {{ color: {TEAL} !important; }}
[data-testid="stTabs"] button p {{ font-size: .85rem; }}
[data-testid="stExpander"] details {{ background: {PANEL}; }}
.stPlotlyChart {{ border-radius: 6px; }}

/* ---------- custom components ---------- */
.gp-header {{ padding: .2rem 0 .85rem; margin-bottom: .9rem; border-bottom: 1px solid {BORDER_SOFT}; }}
.gp-metabar {{ display:flex; justify-content:space-between; align-items:center; gap:.6rem 1.5rem; flex-wrap:wrap; margin-top:.75rem; }}
.gp-eyebrow {{ color:{TEAL}; font-size:.68rem; font-weight:600; letter-spacing:.12em; text-transform:uppercase; }}
.gp-title {{ color:{TEXT}; font-size:1.55rem; font-weight:650; letter-spacing:-.02em; line-height:1.25; margin:.15rem 0 .2rem; }}
.gp-sub {{ color:{MUTED}; font-size:.86rem; max-width: 52rem; }}
.gp-meta {{ display:flex; gap:.45rem; flex-wrap:wrap; }}
.gp-chip {{ display:inline-flex; align-items:center; gap:.4rem; background:{PANEL}; border:1px solid {BORDER};
  border-radius:999px; padding:.22rem .65rem; font-size:.74rem; color:#C8D3E3; white-space:nowrap; }}
.gp-chip b {{ color:{FAINT}; font-weight:600; text-transform:uppercase; font-size:.64rem; letter-spacing:.07em; }}
.gp-dot {{ width:7px; height:7px; border-radius:50%; display:inline-block; flex:none; }}

.gp-panel-title {{ display:flex; align-items:baseline; justify-content:space-between; gap:.75rem; margin:-.1rem 0 .35rem; }}
.gp-panel-title h4 {{ margin:0; padding:0; font-size:.92rem; font-weight:600; color:{TEXT}; }}
.gp-panel-title span {{ color:{FAINT}; font-size:.74rem; }}

.gp-note {{ border:1px solid {BORDER}; border-left:3px solid {SKY}; background:{PANEL_2};
  border-radius:6px; padding:.6rem .85rem; color:#B8C4D6; font-size:.82rem; line-height:1.5; margin:.25rem 0 .9rem; }}
.gp-note.warn {{ border-left-color:{AMBER}; }}
.gp-note.teal {{ border-left-color:{TEAL}; }}
.gp-note b {{ color:{TEXT}; }}

.gp-legend {{ display:flex; flex-wrap:wrap; gap:.35rem .9rem; font-size:.75rem; color:#B8C4D6; }}
.gp-legend span {{ display:inline-flex; align-items:center; gap:.35rem; }}
.gp-legend i {{ width:10px; height:10px; border-radius:50%; display:inline-block; }}

.gp-status-row {{ display:flex; align-items:flex-start; gap:.6rem; padding:.48rem 0; border-bottom:1px solid {BORDER_SOFT}; }}
.gp-status-row:last-child {{ border-bottom:none; }}
.gp-status-row .n {{ color:{TEXT}; font-size:.82rem; font-weight:500; }}
.gp-status-row .d {{ color:{MUTED}; font-size:.74rem; line-height:1.35; }}
.gp-badge {{ margin-left:auto; font-size:.66rem; font-weight:600; letter-spacing:.06em; text-transform:uppercase;
  padding:.12rem .5rem; border-radius:4px; white-space:nowrap; }}

.gp-empty {{ border:1px dashed {BORDER}; border-radius:6px; padding:1.6rem 1rem; text-align:center; color:{MUTED}; font-size:.84rem; }}
.gp-empty b {{ display:block; color:{TEXT}; font-size:.9rem; margin-bottom:.25rem; }}

.gp-kv {{ display:grid; grid-template-columns: max-content 1fr; gap:.3rem .9rem; font-size:.8rem; }}
.gp-kv dt {{ color:{MUTED}; }} .gp-kv dd {{ color:{TEXT}; margin:0; font-variant-numeric: tabular-nums; }}

.gp-side-status {{ font-size:.74rem; color:{MUTED}; }}
.gp-side-status div {{ display:flex; align-items:center; gap:.5rem; padding:.18rem 0; }}
.gp-side-status .lbl {{ color:#AEBBD0; }}
.gp-side-status .st {{ margin-left:auto; font-size:.68rem; }}
.gp-side-h {{ color:{FAINT}; font-size:.66rem; font-weight:600; letter-spacing:.09em; text-transform:uppercase; margin:.2rem 0 .35rem; }}
</style>
"""


def inject_css() -> None:
    st.html(CSS)
