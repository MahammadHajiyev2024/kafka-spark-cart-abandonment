"""Pure calculations for the dashboard. Reading Delta and Kafka stays in sources.py."""

import pandas as pd


def visit_outcomes(sessions: pd.DataFrame) -> dict[str, float]:
    """Share of visits that ended in each way. The shares add up to 1.

    This uses Silver, where each session is one row. Gold cannot give it: a session appears there
    once for every category it touched.
    """
    bought = float((sessions["purchase_count"] > 0).mean())
    abandoned = float(sessions["is_abandoned"].astype(bool).mean())
    return {"bought": bought, "abandoned": abandoned, "neither": 1 - bought - abandoned}


def value_by_category(gold: pd.DataFrame) -> pd.DataFrame:
    """Value left in carts per category, with Gold's time windows added together."""
    values = gold.assign(value=gold["abandoned_cart_value"].astype(float))
    return values.groupby("category", as_index=False)["value"].sum()


def value_over_time(sessions: pd.DataFrame, period: str) -> pd.DataFrame:
    """Value left in carts per period, by the time of the shopper's last click."""
    abandoned = sessions[sessions["is_abandoned"].astype(bool)]
    values = abandoned["estimated_cart_value"].astype(float)
    totals = values.groupby(abandoned["session_end"].dt.floor(period)).sum()
    return totals.rename_axis("period").reset_index(name="value")


def unique_alerts(alerts: list[dict]) -> list[dict]:
    """Drop repeats by alert_id (delivery is at least once) and put the newest first."""
    unique = {alert["alert_id"]: alert for alert in alerts}
    return sorted(unique.values(), key=lambda alert: alert["session_end"], reverse=True)
