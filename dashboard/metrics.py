"""Pure calculations for the dashboard. Reading Delta and Kafka stays in sources.py."""

import pandas as pd


def summarize(sessions: pd.DataFrame) -> dict:
    """Overall numbers from Silver, where each session is one row.

    Gold cannot give these: a session appears there once for every category it touched.
    """
    count = len(sessions)
    abandoned = sessions[sessions["is_abandoned"].astype(bool)]
    return {
        "sessions": count,
        "conversion_rate": float((sessions["purchase_count"] > 0).mean()) if count else 0.0,
        "abandoned_rate": len(abandoned) / count if count else 0.0,
        "value_left": float(abandoned["estimated_cart_value"].astype(float).sum()),
    }


def by_category(gold: pd.DataFrame) -> pd.DataFrame:
    """Combine Gold's time windows into one row per category."""
    columns = [
        "total_sessions",
        "converted_sessions",
        "abandoned_sessions",
        "abandoned_cart_value",
    ]
    numbers = gold.assign(abandoned_cart_value=gold["abandoned_cart_value"].astype(float))
    totals = numbers.groupby("category", as_index=False)[columns].sum()
    totals["conversion_rate"] = totals["converted_sessions"] / totals["total_sessions"]
    return totals


def conversion_over_time(sessions: pd.DataFrame, period: str) -> pd.DataFrame:
    """Conversion rate per period. Periods without sessions are empty, so the line breaks."""
    converted = sessions["purchase_count"] > 0
    grouped = converted.groupby(sessions["session_end"].dt.floor(period)).agg(["mean", "size"])
    every_period = pd.date_range(grouped.index.min(), grouped.index.max(), freq=period)
    trend = grouped.reindex(every_period).reset_index()
    return trend.set_axis(["period", "conversion_rate", "sessions"], axis=1)


def unique_alerts(alerts: list[dict]) -> list[dict]:
    """Drop repeats by alert_id (delivery is at least once) and put the newest first."""
    unique = {alert["alert_id"]: alert for alert in alerts}
    return sorted(unique.values(), key=lambda alert: alert["session_end"], reverse=True)
