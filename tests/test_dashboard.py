import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest
from deltalake import write_deltalake

DASHBOARD = Path(__file__).resolve().parent.parent / "dashboard"
sys.path.insert(0, str(DASHBOARD))

import sources  # noqa: E402
from metrics import (  # noqa: E402
    unique_alerts,
    value_by_category,
    value_over_time,
    visit_outcomes,
)
from streamlit.testing.v1 import AppTest  # noqa: E402

NOW = datetime.now(UTC).replace(microsecond=0)


def sessions_frame():
    rows = [(1, 1, 0.0, False), (2, 0, 30.0, True), (3, 0, 0.0, False), (4, 0, 10.0, True)]
    return pd.DataFrame(
        {
            "session_end": [NOW - timedelta(minutes=m) for m, *_ in rows],
            "purchase_count": [p for _, p, *_ in rows],
            "estimated_cart_value": [v for *_, v, _ in rows],
            "is_abandoned": [a for *_, a in rows],
        }
    )


def gold_frame():
    start = NOW - timedelta(minutes=10)
    return pd.DataFrame(
        {
            "window_start": [start, start + timedelta(minutes=5), start],
            "window_end": [start + timedelta(minutes=5), NOW, start + timedelta(minutes=5)],
            "category": ["Toys", "Toys", "Books"],
            "total_sessions": [90, 10, 50],
            "converted_sessions": [9, 9, 5],
            "abandoned_sessions": [3, 1, 2],
            "abandoned_cart_value": [30.0, 5.5, 12.0],
        }
    )


def test_outcomes_count_each_visit_once_and_add_up_to_all_of_them():
    shares = visit_outcomes(sessions_frame())
    assert shares == {"bought": 0.25, "abandoned": 0.5, "neither": 0.25}


def test_category_value_adds_up_the_time_windows():
    values = value_by_category(gold_frame()).set_index("category")["value"]
    assert values.to_dict() == {"Books": 12.0, "Toys": 35.5}


def test_value_over_time_counts_only_abandoned_carts():
    frame = pd.DataFrame(
        {
            "session_end": pd.to_datetime(
                ["2026-12-27 14:01", "2026-12-27 14:02", "2026-12-27 14:09", "2026-12-27 14:31"],
                utc=True,
            ),
            "estimated_cart_value": [10.0, 99.0, 5.0, 20.0],
            "is_abandoned": [True, False, True, True],
        }
    )
    over_time = value_over_time(frame, "10min")
    assert over_time["period"].dt.strftime("%H:%M").tolist() == ["14:00", "14:30"]
    assert over_time["value"].tolist() == [15.0, 20.0]


def test_repeated_alerts_are_shown_once_newest_first():
    alerts = [
        {"alert_id": "a", "session_end": "2026-12-27T14:00:00.000Z"},
        {"alert_id": "b", "session_end": "2026-12-27T14:05:00.000Z"},
        {"alert_id": "a", "session_end": "2026-12-27T14:00:00.000Z"},
    ]
    assert [a["alert_id"] for a in unique_alerts(alerts)] == ["b", "a"]


@pytest.fixture
def app(monkeypatch, tmp_path):
    monkeypatch.setattr(sources, "LAKEHOUSE_ROOT", str(tmp_path))
    monkeypatch.setattr(sources, "recent_alerts", lambda: [])
    return AppTest.from_file(str(DASHBOARD / "app.py"), default_timeout=30)


def test_app_explains_itself_before_there_is_data(app):
    app.run()
    assert not app.exception
    assert "No finished visits" in app.info[0].value


def test_app_shows_metrics_from_the_delta_tables(app, tmp_path, monkeypatch):
    write_deltalake(str(tmp_path / "silver" / "sessions"), sessions_frame())
    write_deltalake(str(tmp_path / "gold" / "funnel_metrics"), gold_frame())
    alert = {
        "alert_id": "a",
        "user_id": "user_00001",
        "session_end": NOW.isoformat(),
        "cart_items_left": 2,
        "estimated_cart_value": 30.0,
    }
    monkeypatch.setattr(sources, "recent_alerts", lambda: [alert, alert])
    app.run()
    assert not app.exception
    text = [m.value for m in app.markdown]
    assert "**What happened to 4 visits**" in text
    assert "**50%** Left items in the cart" in text
    assert "**\\$48 left in carts**" in text  # the same Gold numbers as the bars below it
    assert len(app.get("vega_lite_chart")) == 3
    assert len(app.dataframe[-1].value) == 1


def test_app_works_when_no_cart_was_abandoned(app, tmp_path):
    bought = sessions_frame().head(1)
    write_deltalake(str(tmp_path / "silver" / "sessions"), bought)
    gold = gold_frame().assign(abandoned_sessions=0, abandoned_cart_value=0.0)
    write_deltalake(str(tmp_path / "gold" / "funnel_metrics"), gold)
    app.run()
    assert not app.exception
    assert "**What happened to 1 visits**" in [m.value for m in app.markdown]
