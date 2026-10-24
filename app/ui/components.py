"""Reusable GeoPulse UI components (header, panels, notes, status rows, empty states)."""

from __future__ import annotations

from html import escape

import streamlit as st

from ui import theme


def _chip(label: str, value: str, dot: str | None = None) -> str:
    d = f'<i class="gp-dot" style="background:{dot}"></i>' if dot else ""
    return f'<span class="gp-chip">{d}<b>{escape(label)}</b>{escape(value)}</span>'


def page_header(eyebrow: str, title: str, subtitle: str, chips: list[tuple[str, str]] | None = None,
                services: dict[str, str] | None = None) -> None:
    """Top header: eyebrow, title, subtitle; right side context chips and live service states."""
    chip_html = "".join(_chip(k, v) for k, v in (chips or []))
    svc_html = "".join(
        _chip(name, theme.STATE_LABELS.get(state, state), theme.STATE_COLORS.get(state, theme.MUTED))
        for name, state in (services or {}).items())
    st.html(f"""
    <div class="gp-header">
      <div>
        <div class="gp-eyebrow">{escape(eyebrow)}</div>
        <div class="gp-title">{escape(title)}</div>
        <div class="gp-sub">{escape(subtitle)}</div>
      </div>
      <div style="display:flex;flex-direction:column;gap:.45rem;align-items:flex-end">
        <div class="gp-meta">{chip_html}</div>
        <div class="gp-meta">{svc_html}</div>
      </div>
    </div>""")


def panel_title(title: str, aside: str = "") -> None:
    st.html(f'<div class="gp-panel-title"><h4>{escape(title)}</h4><span>{escape(aside)}</span></div>')


def note(html_body: str, kind: str = "") -> None:
    """Informational strip. `html_body` is trusted, developer-written HTML."""
    st.html(f'<div class="gp-note {kind}">{html_body}</div>')


def empty_state(title: str, body: str) -> None:
    st.html(f'<div class="gp-empty"><b>{escape(title)}</b>{escape(body)}</div>')


def status_badge(state: str) -> str:
    color = theme.STATE_COLORS.get(state, theme.MUTED)
    return (f'<span class="gp-badge" style="color:{color};background:{color}1A;border:1px solid {color}55">'
            f'{escape(theme.STATE_LABELS.get(state, state))}</span>')


def status_rows(checks: list[dict], show_guidance: bool = False) -> None:
    rows = []
    for c in checks:
        guide = (f'<div class="d" style="color:{theme.FAINT}">→ {escape(c["guidance"])}</div>'
                 if show_guidance and c.get("guidance") and c["state"] not in ("verified", "running") else "")
        rows.append(f'<div class="gp-status-row"><i class="gp-dot" style="margin-top:.4rem;background:'
                    f'{theme.STATE_COLORS.get(c["state"], theme.MUTED)}"></i><div><div class="n">'
                    f'{escape(c["name"])}</div><div class="d">{escape(c["detail"])}</div>{guide}</div>'
                    f'{status_badge(c["state"])}</div>')
    st.html("".join(rows))


def kv(pairs: list[tuple[str, str]]) -> None:
    body = "".join(f"<dt>{escape(k)}</dt><dd>{escape(str(v))}</dd>" for k, v in pairs)
    st.html(f'<dl class="gp-kv">{body}</dl>')


def legend(items: list[tuple[str, str]]) -> None:
    st.html('<div class="gp-legend">' + "".join(
        f'<span><i style="background:{c}"></i>{escape(lbl)}</span>' for lbl, c in items) + "</div>")


def fmt_int(n) -> str:
    try:
        return f"{int(n):,}"
    except (TypeError, ValueError):
        return "—"


def fmt_num(x, digits: int = 1) -> str:
    try:
        if x != x:  # NaN
            return "—"
        return f"{float(x):,.{digits}f}"
    except (TypeError, ValueError):
        return "—"
