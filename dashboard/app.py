"""Live dashboard: conversion and abandonment from Delta, alerts from Kafka."""

from datetime import UTC, datetime, timedelta

import altair as alt
import pandas as pd
import sources
import streamlit as st
from metrics import by_category, conversion_over_time, summarize, unique_alerts

RANGES = {
    "Last 15 minutes": (timedelta(minutes=15), "1min"),
    "Last hour": (timedelta(hours=1), "5min"),
    "Last 24 hours": (timedelta(hours=24), "1h"),
    "All data": (None, "1h"),
}

st.set_page_config(page_title="Cart Abandonment", layout="wide")
LINE = "#e08a5f" if st.context.theme.type == "dark" else "#b4552d"


def trend_line(data: pd.DataFrame) -> alt.Chart:
    return (
        alt.Chart(data)
        .mark_line(
            color=LINE,
            strokeWidth=1.5,
            point=alt.OverlayMarkDef(size=20, color=LINE),
            invalid="break-paths-show-domains",
        )
        .encode(
            x=alt.X(
                "period:T",
                title=None,
                axis=alt.Axis(format="%H:%M", grid=False, tickCount=8, labelOverlap=True),
                scale=alt.Scale(type="utc"),
            ),
            y=alt.Y("conversion_rate:Q", title=None, axis=alt.Axis(format=".0%", tickCount=4)),
            tooltip=[
                alt.Tooltip("period:T", title="From", format="%b %d %H:%M"),
                alt.Tooltip("conversion_rate:Q", title="Conversion", format=".1%"),
                alt.Tooltip("sessions:Q", title="Sessions", format=","),
            ],
        )
        .properties(height=220)
    )


def show_metrics(since: datetime | None, period: str) -> None:
    sessions = sources.sessions(since)
    if sessions.empty:
        st.info(
            "No finished sessions in this time range yet. A session closes about 25 minutes after "
            "the last click, or a few minutes in demo mode."
        )
        return

    totals = summarize(sessions)
    tiles = st.columns(4)
    tiles[0].metric("Sessions", f"{totals['sessions']:,}")
    tiles[1].metric("Converted", f"{totals['conversion_rate']:.1%}")
    tiles[2].metric("Abandoned", f"{totals['abandoned_rate']:.1%}")
    tiles[3].metric("Left in Carts", f"${totals['value_left']:,.2f}")

    trend = conversion_over_time(sessions, period)
    if len(trend) > 1:
        st.markdown("##### Conversion Rate (UTC)")
        st.altair_chart(trend_line(trend))

    gold = sources.funnel_metrics(since)
    if not gold.empty:
        show_categories(by_category(gold))


def show_categories(categories: pd.DataFrame) -> None:
    st.markdown(
        "##### By Category",
        help="A session counts in every category the shopper looked at, but as converted only "
        "where something was bought. These rates are lower than the overall rate.",
    )
    st.dataframe(
        categories.sort_values("abandoned_cart_value", ascending=False).assign(
            conversion_rate=lambda d: d["conversion_rate"] * 100
        ),
        hide_index=True,
        column_order=[
            "category",
            "total_sessions",
            "converted_sessions",
            "conversion_rate",
            "abandoned_sessions",
            "abandoned_cart_value",
        ],
        column_config={
            "category": "Category",
            "total_sessions": "Sessions",
            "converted_sessions": "Converted",
            "conversion_rate": st.column_config.NumberColumn("Rate", format="%.1f%%"),
            "abandoned_sessions": "Abandoned",
            "abandoned_cart_value": st.column_config.NumberColumn("Left in Carts", format="dollar"),
        },
    )


def show_alerts() -> None:
    st.markdown("##### Latest Alerts")
    try:
        alerts = unique_alerts(sources.recent_alerts())
    except ConnectionError as error:
        st.warning(f"{error}. Alerts will appear when it is back.")
        return
    if not alerts:
        st.caption("No alerts yet.")
        return
    st.dataframe(
        pd.DataFrame(alerts[:15]).assign(
            session_end=lambda d: pd.to_datetime(d["session_end"], utc=True, format="ISO8601")
        ),
        hide_index=True,
        height="content",
        column_order=["session_end", "user_id", "cart_items_left", "estimated_cart_value"],
        column_config={
            "session_end": st.column_config.DatetimeColumn(
                "Last Click", format="HH:mm:ss", timezone="UTC"
            ),
            "user_id": "Shopper",
            "cart_items_left": "Items",
            "estimated_cart_value": st.column_config.NumberColumn("Value", format="$%.2f"),
        },
    )


heading, picker = st.columns([4, 1], vertical_alignment="bottom")
heading.markdown("### Cart Abandonment")
choice = picker.selectbox("Time range", list(RANGES), index=1, label_visibility="collapsed")


@st.fragment(run_every="10s")
def live() -> None:
    length, period = RANGES[choice]
    now = datetime.now(UTC)
    main, side = st.columns([2, 1], gap="large")
    with main:
        show_metrics(now - length if length else None, period)
    with side:
        show_alerts()
    st.caption(f"Simulated shoppers. Updated {now:%H:%M:%S} UTC.")


live()
