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

st.set_page_config(page_title="Cart Abandonment", page_icon="🛒", layout="wide")
DARK = st.context.theme.type == "dark"
SERIES = "#338ced" if DARK else "#257de0"
TEXT = "#efefef" if DARK else "#191919"


def category_bars(data: pd.DataFrame, value: str, title: str, label_format: str) -> alt.Chart:
    data = data.sort_values(value, ascending=False)
    x = alt.X(f"{value}:Q", axis=None, scale=alt.Scale(domainMin=0))
    base = alt.Chart(data, title=title).encode(
        x=x,
        y=alt.Y(
            "category:N",
            sort=data["category"].tolist(),
            title=None,
            axis=alt.Axis(ticks=False, domain=False),
        ),
        tooltip=[
            alt.Tooltip("category:N", title="Category"),
            alt.Tooltip("conversion_rate:Q", title="Conversion", format=".1%"),
            alt.Tooltip("total_sessions:Q", title="Sessions", format=","),
            alt.Tooltip("abandoned_sessions:Q", title="Abandoned", format=","),
            alt.Tooltip("abandoned_cart_value:Q", title="Left in carts", format="$,.2f"),
        ],
    )
    bars = base.mark_bar(color=SERIES, size=20, cornerRadiusEnd=4)
    labels = base.mark_text(align="left", dx=6, color=TEXT).encode(
        text=alt.Text(f"{value}:Q", format=label_format)
    )
    return (bars + labels).properties(height=36 * len(data) + 40)


def trend_line(data: pd.DataFrame) -> alt.Chart:
    return (
        alt.Chart(data, title="Conversion Rate Over Time (UTC)")
        .mark_line(
            color=SERIES,
            strokeWidth=2,
            point=alt.OverlayMarkDef(size=64, color=SERIES),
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
    tiles[0].metric("Finished Sessions", f"{totals['sessions']:,}")
    tiles[1].metric("Conversion Rate", f"{totals['conversion_rate']:.1%}")
    tiles[2].metric("Abandonment Rate", f"{totals['abandoned_rate']:.1%}")
    tiles[3].metric("Left in Abandoned Carts", f"${totals['value_left']:,.2f}")

    gold = sources.funnel_metrics(since)
    if not gold.empty:
        categories = by_category(gold)
        left, right = st.columns(2)
        left.altair_chart(
            category_bars(categories, "conversion_rate", "Conversion Rate by Category", ".1%")
        )
        right.altair_chart(
            category_bars(
                categories, "abandoned_cart_value", "Value Left in Carts by Category", "$,.0f"
            )
        )
        st.caption(
            "A session counts in every category the shopper looked at, but as a conversion only "
            "where something was bought. Category rates are therefore lower than the overall rate."
        )
        with st.expander("Category table"):
            st.dataframe(categories, hide_index=True)

    trend = conversion_over_time(sessions, period)
    if len(trend) > 1:
        st.altair_chart(trend_line(trend))


def show_alerts() -> None:
    st.subheader("Latest Abandoned-Cart Alerts")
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
        column_order=["session_end", "user_id", "cart_items_left", "estimated_cart_value"],
        column_config={
            "session_end": st.column_config.DatetimeColumn(
                "Last Click (UTC)", format="MMM D, HH:mm:ss", timezone="UTC"
            ),
            "user_id": "Shopper",
            "cart_items_left": "Items Left",
            "estimated_cart_value": st.column_config.NumberColumn("Cart Value", format="$%.2f"),
        },
    )


st.title("Cart Abandonment, Live")
choice = st.selectbox("Time range", list(RANGES), index=1, width=220)


@st.fragment(run_every="10s")
def live() -> None:
    length, period = RANGES[choice]
    now = datetime.now(UTC)
    show_metrics(now - length if length else None, period)
    show_alerts()
    st.caption(f"Simulated data. Refreshes every 10 seconds. Updated {now:%H:%M:%S} UTC.")


live()
