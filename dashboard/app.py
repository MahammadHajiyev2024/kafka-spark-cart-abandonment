"""Live dashboard: conversion and abandonment from Delta, alerts from Kafka."""

from datetime import UTC, datetime, timedelta

import altair as alt
import pandas as pd
import sources
import streamlit as st
from metrics import unique_alerts, value_by_category, value_over_time, visit_outcomes

RANGES = {
    "Last 15 minutes": (timedelta(minutes=15), "1min"),
    "Last hour": (timedelta(hours=1), "5min"),
    "Last 24 hours": (timedelta(hours=24), "1h"),
    "All data": (None, "1h"),
}

st.set_page_config(page_title="Cart Abandonment", layout="wide")
ORANGE = "#d79b00"
GRAY = "#808495"  # readable on both the light and the dark theme

OUTCOMES = {
    "bought": ("Bought", "#5b8c4a"),
    "abandoned": ("Left items in the cart", ORANGE),
    "neither": ("Only browsed, or emptied the cart", "#bac8d3"),
}


def show_outcomes(shares: dict[str, float]) -> None:
    rows, start = [], 0.0
    for key, (label, color) in OUTCOMES.items():
        end = start + shares[key]
        rows.append(
            {"label": label, "color": color, "start": start, "end": end, "share": shares[key]}
        )
        start = end
    bar = (
        alt.Chart(pd.DataFrame(rows))
        .mark_bar(height=34, x2Offset=-2)
        .encode(
            x=alt.X("start:Q", axis=None, scale=alt.Scale(domain=[0, 1], nice=False)),
            x2="end:Q",
            color=alt.Color("color:N", scale=None),
            tooltip=[
                alt.Tooltip("label:N", title="Outcome"),
                alt.Tooltip("share:Q", title="Share", format=".1%"),
            ],
        )
        .properties(height=40)
        .configure_view(stroke=None)
    )
    st.altair_chart(bar)
    # Each label sits below its part of the bar, but a very small part still gets room for its own.
    columns = st.columns([max(row["share"], 0.15) for row in rows], gap=None)
    for column, row in zip(columns, rows, strict=True):
        column.markdown(f"**{row['share']:.0%}** {row['label']}")


def category_bars(data: pd.DataFrame) -> alt.Chart:
    # Extra room on the right, so the longest bar's label is not cut off.
    room = alt.Scale(domain=[0, max(data["value"].max(), 1) * 1.15], nice=False)
    base = alt.Chart(data).encode(
        x=alt.X("value:Q", axis=None, scale=room),
        y=alt.Y(
            "category:N",
            sort="-x",
            title=None,
            axis=alt.Axis(ticks=False, domain=False, labelFontSize=14),
        ),
    )
    bars = base.mark_bar(color=ORANGE, size=16)
    labels = base.mark_text(align="left", dx=6, fontSize=14, color=GRAY).encode(
        text=alt.Text("value:Q", format="$,.0f")
    )
    return (bars + labels).properties(height=34 * len(data))


def time_bars(data: pd.DataFrame, period: str) -> alt.Chart:
    data = data.assign(until=data["period"] + pd.Timedelta(period) * 0.88)
    return (
        alt.Chart(data)
        .mark_bar(color=ORANGE)
        .encode(
            x=alt.X(
                "period:T",
                title=None,
                axis=alt.Axis(format="%H:%M", grid=False, tickCount=6, labelOverlap=True),
                scale=alt.Scale(type="utc"),
            ),
            x2="until:T",
            y=alt.Y(
                "value:Q", title=None, axis=alt.Axis(format="$,.0f", tickCount=3, domain=False)
            ),
            y2=alt.datum(0),
            tooltip=[
                alt.Tooltip("period:T", title="From", format="%b %d %H:%M"),
                alt.Tooltip("value:Q", title="Left in carts", format="$,.2f"),
            ],
        )
        .properties(height=170)
    )


def show_value_left(sessions: pd.DataFrame, since: datetime | None, period: str) -> None:
    gold = sources.funnel_metrics(since)
    if not gold.empty:
        categories = value_by_category(gold)
        st.markdown(f"**\\${categories['value'].sum():,.0f} left in carts**")
        st.altair_chart(category_bars(categories))
        first = gold["window_start"].min()
        if since and first < since:
            st.caption(f"Added up in whole time windows, starting {first:%H:%M} UTC.")

    over_time = value_over_time(sessions, period)
    if not over_time.empty:
        st.markdown("**When it was left (UTC)**")
        st.altair_chart(time_bars(over_time, period))


def show_alerts() -> None:
    st.markdown("**Latest alerts**")
    try:
        alerts = unique_alerts(sources.recent_alerts())
    except ConnectionError as error:
        st.warning(f"{error}. Alerts will appear when it is back.")
        return
    if not alerts:
        st.caption("No alerts yet.")
        return
    st.dataframe(
        pd.DataFrame(alerts[:12]).assign(
            session_end=lambda d: pd.to_datetime(d["session_end"], utc=True, format="ISO8601")
        ),
        hide_index=True,
        height="content",
        column_order=["session_end", "user_id", "cart_items_left", "estimated_cart_value"],
        column_config={
            "session_end": st.column_config.DatetimeColumn(
                "Last Click (UTC)", format="HH:mm:ss", timezone="UTC"
            ),
            "user_id": "Shopper",
            "cart_items_left": "Items",
            "estimated_cart_value": st.column_config.NumberColumn("Value", format="$%.2f"),
        },
    )


title, picker = st.columns([5, 1], vertical_alignment="bottom")
title.markdown("### Cart Abandonment")
choice = picker.selectbox("Time range", list(RANGES), index=1, label_visibility="collapsed")


@st.fragment(run_every="10s")
def live() -> None:
    length, period = RANGES[choice]
    now = datetime.now(UTC)
    since = now - length if length else None

    sessions = sources.sessions(since)
    if sessions.empty:
        st.info(
            "No finished visits in this time range yet. A visit closes about 25 minutes after "
            "the last click, or a few minutes in demo mode."
        )
        show_alerts()
    else:
        st.markdown(f"**What happened to {len(sessions):,} visits**")
        show_outcomes(visit_outcomes(sessions))
        left, right = st.columns([3, 2], gap="large")
        with left:
            show_value_left(sessions, since, period)
        with right:
            show_alerts()
    st.caption(f"Simulated data. Refreshes every 10 seconds. Updated {now:%H:%M:%S} UTC.")


live()
