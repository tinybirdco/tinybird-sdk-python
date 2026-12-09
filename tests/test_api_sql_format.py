from __future__ import annotations

import json
from typing import Any

import pytest

import tinybird_sdk.api.api as api_module
from tinybird_sdk._http import HTTPResponse
from tinybird_sdk.api.api import TinybirdApi

_JSON_RESULT = {
    "meta": [{"name": "cnt", "type": "UInt64"}, {"name": "total", "type": "UInt64"}],
    "data": [{"cnt": 0, "total": 0}],
    "rows": 1,
    "statistics": {"elapsed": 0.001, "rows_read": 0, "bytes_read": 0},
}


def _install_fake_sql_endpoint(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Fake /v0/sql mirroring the documented SQL ``FORMAT`` clause contract.

    Without a ``FORMAT`` clause in the SQL text the endpoint answers in TSV.
    Request parameters are ignored so the fake cannot be satisfied by an
    undocumented ``format=`` query parameter.
    """
    bodies: list[str] = []

    def fake_fetch(url: str, **kwargs: Any) -> HTTPResponse:
        assert url == "https://api.tinybird.co/v0/sql"
        body = kwargs["body"]
        assert isinstance(body, str)
        bodies.append(body)
        if "FORMAT JSON" in body:
            payload = json.dumps(_JSON_RESULT).encode()
            return HTTPResponse(200, {"Content-Type": "application/json"}, payload)
        return HTTPResponse(200, {"Content-Type": "text/tab-separated-values"}, b"0\t0\n")

    monkeypatch.setattr(api_module, "tinybird_fetch", fake_fetch)
    return bodies


def _api() -> TinybirdApi:
    return TinybirdApi({"base_url": "https://api.tinybird.co", "token": "p.token"})


def test_sql_without_format_clause_returns_parsed_json(monkeypatch: pytest.MonkeyPatch) -> None:
    bodies = _install_fake_sql_endpoint(monkeypatch)

    result = _api().sql("SELECT count(*) AS cnt, sum(v) AS total FROM some_datasource")

    assert result == _JSON_RESULT
    assert bodies == ["SELECT count(*) AS cnt, sum(v) AS total FROM some_datasource FORMAT JSON"]


def test_sql_keeps_explicit_format_clause(monkeypatch: pytest.MonkeyPatch) -> None:
    bodies = _install_fake_sql_endpoint(monkeypatch)

    result = _api().sql("SELECT count(*) AS cnt, sum(v) AS total FROM some_datasource FORMAT JSON")

    assert result == _JSON_RESULT
    assert bodies == ["SELECT count(*) AS cnt, sum(v) AS total FROM some_datasource FORMAT JSON"]


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT 1", "SELECT 1 FORMAT JSON"),
        ("SELECT 1;", "SELECT 1 FORMAT JSON;"),
        ("  SELECT 1 ;\n", "  SELECT 1 FORMAT JSON ;\n"),
        ("SELECT 1 -- trailing comment", "SELECT 1 FORMAT JSON -- trailing comment"),
        ("SELECT 1 #\tcomment", "SELECT 1 FORMAT JSON #\tcomment"),
        ("SELECT 1 #\n", "SELECT 1 FORMAT JSON #\n"),
        ("SELECT 1 #\r\n", "SELECT 1 FORMAT JSON #\r\n"),
        ("SELECT 1 #", "SELECT 1 FORMAT JSON #"),
        ("SELECT 1 #! shebang", "SELECT 1 FORMAT JSON #! shebang"),
        ("SELECT 1 /* note */;", "SELECT 1 FORMAT JSON /* note */;"),
        (
            "SELECT 1 SETTINGS max_threads = 1",
            "SELECT 1 SETTINGS max_threads = 1 FORMAT JSON",
        ),
        (
            "SELECT 'x FORMAT CSV' AS s",
            "SELECT 'x FORMAT CSV' AS s FORMAT JSON",
        ),
        (
            "SELECT 'it''s', 'a\\' FORMAT CSV' AS s",
            "SELECT 'it''s', 'a\\' FORMAT CSV' AS s FORMAT JSON",
        ),
        ("SELECT `FORMAT` FROM t", "SELECT `FORMAT` FROM t FORMAT JSON"),
        ("SELECT format FROM t", "SELECT format FROM t FORMAT JSON"),
        ("SELECT format('{}', x) FROM t", "SELECT format('{}', x) FROM t FORMAT JSON"),
        (
            "SELECT * FROM (SELECT 1 /* FORMAT CSV */) -- FORMAT TSV",
            "SELECT * FROM (SELECT 1 /* FORMAT CSV */) FORMAT JSON -- FORMAT TSV",
        ),
        (
            "%\nSELECT {{ String(name, 'FORMAT CSV') }} AS n",
            "%\nSELECT {{ String(name, 'FORMAT CSV') }} AS n FORMAT JSON",
        ),
        (
            "%\nSELECT count(*) FROM events {% if defined(org) %} WHERE org = {{ String(org) }} {% end %}",
            "%\nSELECT count(*) FROM events {% if defined(org) %} WHERE org = {{ String(org) }} {% end %} FORMAT JSON",
        ),
        (
            "%\nSELECT 1 {# don't treat FORMAT CSV in comment #}",
            "%\nSELECT 1 FORMAT JSON {# don't treat FORMAT CSV in comment #}",
        ),
        (
            "%\nSELECT 1 {% if defined(t) %} SETTINGS max_threads = {{ Int32(t) }} {% end %};",
            "%\nSELECT 1 {% if defined(t) %} SETTINGS max_threads = {{ Int32(t) }} {% end %} FORMAT JSON;",
        ),
    ],
)
def test_sql_appends_json_format_when_missing(sql: str, expected: str) -> None:
    assert api_module._with_default_json_format(sql) == expected


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1 FORMAT JSON",
        "SELECT 1 format JSONEachRow;",
        "SELECT 1 FORMAT CSVWithNames -- keep csv",
        "SELECT 1 FORMAT `JSON`",
        "SELECT 1 FORMAT JSON SETTINGS max_threads = 1",
        "SELECT 1\nFORMAT TSV\n;\n",
        "%\nSELECT 1 FORMAT JSON {# comment #}",
        "%\nSELECT 1 {% if defined(fmt) %} FORMAT CSV {% else %} FORMAT JSON {% end %}",
        "%\nSELECT 1 {% if defined(a) %} FORMAT JSON {% end %}",
        "%\nSELECT 1 FORMAT {{ String(fmt, 'JSON') }}",
        "%\nSELECT 1 FORMAT {% if defined(csv) %} CSV {% else %} JSON {% end %}",
        "%\nSELECT 1 FORMAT JSON {% if defined(t) %} SETTINGS max_threads = {{ Int32(t) }} {% end %}",
        "%\n{# only a template comment #}",
        "%\nSELECT 1 {# unterminated",
        "%\nSELECT {{ String(x, 'unterminated",
        "%\nSELECT 1 {% if defined(a) ",
        "",
        "   -- only a comment",
        "SELECT 1; SELECT 2",
        "SELECT 'unterminated",
        "SELECT 1 /* unterminated",
        "SELECT (1",
    ],
)
def test_sql_leaves_query_unchanged(sql: str) -> None:
    assert api_module._with_default_json_format(sql) == sql
