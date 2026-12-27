from monitoring import ProgressMetrics
from prometheus_client import CollectorRegistry


def progress(name, rows=100, sources=(), operators=()):
    return {
        "name": name,
        "numInputRows": rows,
        "durationMs": {"triggerExecution": 3800},
        "sources": list(sources),
        "stateOperators": list(operators),
    }


def test_rows_and_batches_add_up_while_duration_shows_the_last_batch():
    registry = CollectorRegistry()
    metrics = ProgressMetrics(registry)
    metrics.record(progress("bronze_events", rows=100))
    metrics.record(progress("bronze_events", rows=50))

    bronze = {"query": "bronze_events"}
    assert registry.get_sample_value("stream_input_rows_total", bronze) == 150
    assert registry.get_sample_value("stream_batches_total", bronze) == 2
    assert registry.get_sample_value("stream_batch_duration_seconds", bronze) == 3.8


def test_kafka_position_is_kept_per_partition():
    registry = CollectorRegistry()
    source = {
        "description": "KafkaV2[Subscribe[clickstream_events]]",
        "endOffset": {"clickstream_events": {"0": 40, "1": 60}},
    }
    ProgressMetrics(registry).record(progress("bronze_events", sources=[source]))

    labels = {"query": "bronze_events", "topic": "clickstream_events"}
    for partition, offset in (("0", 40), ("1", 60)):
        found = registry.get_sample_value(
            "stream_kafka_position", {**labels, "partition": partition}
        )
        assert found == offset


def test_open_sessions_and_late_rows_come_from_the_state_store():
    registry = CollectorRegistry()
    delta = {"description": "DeltaSource[file:/x]", "endOffset": {"reservoirVersion": 5}}
    state = {"numRowsTotal": 211, "numRowsDroppedByWatermark": 2}
    ProgressMetrics(registry).record(
        progress("silver_sessions", sources=[delta], operators=[state])
    )

    silver = {"query": "silver_sessions"}
    assert registry.get_sample_value("stream_state_rows", silver) == 211
    assert registry.get_sample_value("stream_late_rows_dropped_total", silver) == 2
