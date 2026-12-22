from __future__ import annotations

import pytest

from tinybird_sdk import define_datasource, define_kafka_connection, get_modifiers, t
from tinybird_sdk.codegen.type_mapper import clickhouse_type_to_validator
from tinybird_sdk.generator.connection import generate_connection
from tinybird_sdk.generator.datasource import generate_datasource
from tinybird_sdk.migrate.parser_utils import parse_literal_from_datafile


def test_generate_connection_includes_kafka_schema_registry_url() -> None:
    kafka = define_kafka_connection(
        "broker",
        {
            "bootstrap_servers": "localhost:9092",
            "schema_registry_url": "https://registry.example.com",
        },
    )

    generated = generate_connection(kafka)
    assert "KAFKA_SCHEMA_REGISTRY_URL https://registry.example.com" in generated.content


def test_generate_connection_emits_multiline_ssl_ca_pem() -> None:
    pem = "-----BEGIN CERTIFICATE-----\nMIIDXTCCAkWgAwIBAgIJAM\n-----END CERTIFICATE-----"
    kafka = define_kafka_connection(
        "broker",
        {
            "bootstrap_servers": "localhost:9092",
            "ssl_ca_pem": pem,
        },
    )

    generated = generate_connection(kafka)
    assert "KAFKA_SSL_CA_PEM >" in generated.content
    assert "    -----BEGIN CERTIFICATE-----" in generated.content
    assert "    MIIDXTCCAkWgAwIBAgIJAM" in generated.content
    assert "    -----END CERTIFICATE-----" in generated.content


def test_generate_connection_emits_single_line_ssl_ca_pem() -> None:
    kafka = define_kafka_connection(
        "broker",
        {
            "bootstrap_servers": "localhost:9092",
            "ssl_ca_pem": "{{ tb_secret('KAFKA_SSL_CA_PEM') }}",
        },
    )

    generated = generate_connection(kafka)
    assert "KAFKA_SSL_CA_PEM {{ tb_secret('KAFKA_SSL_CA_PEM') }}" in generated.content


def test_generate_datasource_includes_indexes_and_store_raw_value() -> None:
    kafka = define_kafka_connection("broker", {"bootstrap_servers": "localhost:9092"})
    datasource = define_datasource(
        "events",
        {
            "schema": {
                "id": t.int32(),
            },
            "indexes": [
                {
                    "name": "id_set",
                    "expr": "id",
                    "type": "set(100)",
                    "granularity": 1,
                }
            ],
            "kafka": {
                "connection": kafka,
                "topic": "events",
                "store_raw_value": True,
            },
        },
    )

    generated = generate_datasource(datasource)
    assert "INDEXES >" in generated.content
    assert "id_set id TYPE set(100) GRANULARITY 1" in generated.content
    assert "KAFKA_STORE_RAW_VALUE True" in generated.content


def test_generate_datasource_includes_backfill_skip() -> None:
    datasource = define_datasource(
        "daily_page_visits",
        {
            "schema": {
                "date": t.date(),
                "page_url": t.string(),
                "visits": t.uint64(),
            },
            "backfill": "skip",
        },
    )

    generated = generate_datasource(datasource)
    assert "BACKFILL skip" in generated.content


def test_define_datasource_rejects_unsupported_backfill_value() -> None:
    with pytest.raises(ValueError, match="Invalid datasource backfill value"):
        define_datasource("events", {"schema": {"id": t.int32()}, "backfill": "run"})


def test_define_datasource_validates_index_name_and_granularity() -> None:
    with pytest.raises(ValueError, match="Invalid datasource index name"):
        define_datasource(
            "events",
            {
                "schema": {"id": t.int32()},
                "indexes": [
                    {"name": "bad name", "expr": "id", "type": "set(10)", "granularity": 1}
                ],
            },
        )

    with pytest.raises(ValueError, match="granularity must be a positive integer"):
        define_datasource(
            "events",
            {
                "schema": {"id": t.int32()},
                "indexes": [{"name": "idx", "expr": "id", "type": "set(10)", "granularity": 0}],
            },
        )


def test_generate_datasource_ignores_non_string_json_path(monkeypatch: pytest.MonkeyPatch) -> None:
    datasource = define_datasource("events", {"schema": {"id": t.int32()}})

    monkeypatch.setattr(
        "tinybird_sdk.generator.datasource.get_column_json_path",
        lambda *_args, **_kwargs: lambda _value: "$.bad",
    )

    generated = generate_datasource(datasource)
    assert "`json:$.id`" in generated.content


def test_type_validator_default_expr_stores_expression() -> None:
    validator = t.uuid().default_expr("  generateUUIDv4()  ")
    modifiers = get_modifiers(validator)

    assert modifiers.has_default is True
    assert modifiers.default_expression == "generateUUIDv4()"
    assert modifiers.default_value is None


def test_generate_datasource_emits_unquoted_default_expression() -> None:
    datasource = define_datasource(
        "events",
        {
            "schema": {
                "id": t.uuid().default_expr("generateUUIDv4()"),
            }
        },
    )

    generated = generate_datasource(datasource)
    assert "id UUID `json:$.id` DEFAULT generateUUIDv4()" in generated.content


def test_type_validator_default_expr_rejects_empty_expression() -> None:
    with pytest.raises(ValueError, match="Default expression cannot be empty."):
        t.uuid().default_expr("   ")


@pytest.mark.parametrize(
    ("validator", "value", "expected"),
    [
        (t.string(), "it's", "DEFAULT 'it''s'"),
        (t.array(t.string()), ["it's", "app"], "DEFAULT array('it''s', 'app')"),
        (t.array(t.string()), ["web", "app"], "DEFAULT array('web', 'app')"),
        (t.array(t.int32()), [1, 2], "DEFAULT array(1, 2)"),
        (t.array(t.string()), [], "DEFAULT []"),
        (t.array(t.array(t.int32())), [[1, 2], [3]], "DEFAULT array(array(1, 2), array(3))"),
        (t.map(t.string(), t.int32()), {"a": 1, "b": 2}, "DEFAULT map('a', 1, 'b', 2)"),
        (t.json(), {"plan": "free", "seats": 1}, """DEFAULT '{"plan": "free", "seats": 1}'"""),
        (t.json(), {"text": "a\nb"}, """DEFAULT '{"text": "a\\\\nb"}'"""),
    ],
)
def test_generate_datasource_emits_parseable_defaults(validator, value, expected) -> None:
    datasource = define_datasource(
        "events", {"schema": {"id": t.string(), "extra": validator.default(value)}}
    )

    generated = generate_datasource(datasource)
    assert f"`json:$.extra` {expected}\n" in generated.content


def test_default_with_apostrophe_survives_migration() -> None:
    assert parse_literal_from_datafile("'it''s'") == "it's"
    assert parse_literal_from_datafile("'it\\'s'") == "it's"


def test_enum_value_with_apostrophe_survives_migration() -> None:
    generated = t.enum8("it's", "ok")._tinybirdType
    assert generated == "Enum8('it''s' = 1, 'ok' = 2)"

    expected = """t.enum8("it's", 'ok')"""
    assert clickhouse_type_to_validator(generated) == expected
    assert clickhouse_type_to_validator("Enum8('it\\'s' = 1, 'ok' = 2)") == expected
