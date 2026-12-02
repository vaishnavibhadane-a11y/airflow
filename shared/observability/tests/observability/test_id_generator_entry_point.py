from importlib.metadata import entry_points

from opentelemetry.sdk.trace.id_generator import IdGenerator

from airflow._shared.observability.traces import OverrideableRandomIdGenerator


def test_id_generator_entry_point_resolves():
    entry_point = next(
        iter(entry_points(group="opentelemetry_id_generator", name="airflow"))
    )

    assert entry_point.load() is OverrideableRandomIdGenerator
    assert issubclass(entry_point.load(), IdGenerator)