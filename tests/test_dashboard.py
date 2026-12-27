import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest
from deltalake import write_deltalake

DASHBOARD = Path(__file__).resolve().parent.parent / "dashboard"
sys.path.insert(0, str(DASHBOARD))

import sources  # noqa: E402
from metrics import by_category, conversion_over_time, summarize, unique_alerts  # noqa: E402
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


def test_summary_counts_each_session_once():
    assert summarize(sessions_frame()) == {
        "sessions": 4,
        "conversion_rate": 0.25,
        "abandoned_rate": 0.5,
        "value_left": 40.0,
    }


def test_summary_of_nothing_is_zero_not_an_error():
    assert summarize(sessions_frame().head(0))["conversion_rate"] == 0


def test_category_rate_is_weighted_by_sessions_not_averaged():
    toys = by_category(gold_frame()).set_index("category").loc["Toys"]
    assert toys["conversion_rate"] == pytest.approx(0.18)  # 18 of 100, not (10% + 90%) / 2
    assert toys["abandoned_cart_value"] == 35.5


def test_conversion_over_time_has_a_gap_where_there_were_no_sessions():
    frame = pd.DataFrame(
        {
            "session_end": pd.to_datetime(
                ["2026-12-27 14:01", "2026-12-27 14:02", "2026-12-27 14:31"], utc=True
            ),
            "purchase_count": [1, 0, 1],
        }
    )
    trend = conversion_over_time(frame, "10min")
    rates = trend["conversion_rate"]
    assert len(trend) == 4  # 14:00, 14:10, 14:20 and 14:30
    assert (rates.iloc[0], rates.iloc[3]) == (0.5, 1.0)
    assert rates.iloc[1:3].isna().all()  # unknown, not zero, so the line breaks here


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
    assert "No finished sessions" in app.info[0].value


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
    assert [m.value for m in app.metric] == ["4", "25.0%", "50.0%", "$40.00"]
    assert len(app.dataframe[-1].value) == 1
