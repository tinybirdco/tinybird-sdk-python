from __future__ import annotations

from typing import Any

import pytest

import tinybird_sdk.api.api as api_module
from tinybird_sdk.api.api import TinybirdApi, TinybirdApiError


def _make_api() -> TinybirdApi:
    return TinybirdApi({"base_url": "https://api.tinybird.co", "token": "p.test"})


def _patch_datasource_sample(monkeypatch: pytest.MonkeyPatch, captured: dict[str, Any]) -> None:
    def fake_datasource_sample(
        self: Any,
        datasource_name: str,
        max_files: int = 1,
        rows: int | None = None,
        max_bytes: str | None = None,
        full_export: bool = False,
    ) -> dict[str, Any]:
        captured["datasource_name"] = datasource_name
        captured["max_files"] = max_files
        captured["rows"] = rows
        captured["max_bytes"] = max_bytes
        captured["full_export"] = full_export
        return {"job_id": "job-1", "status": "waiting"}

    monkeypatch.setattr(api_module.TinyB, "datasource_sample", fake_datasource_sample)


def test_sample_datasource_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}
    _patch_datasource_sample(monkeypatch, captured)

    result = _make_api().sample_datasource("events")

    assert result == {"job_id": "job-1", "status": "waiting"}
    assert captured == {
        "datasource_name": "events",
        "max_files": 1,
        "rows": None,
        "max_bytes": None,
        "full_export": False,
    }


def test_sample_datasource_forwards_max_files(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}
    _patch_datasource_sample(monkeypatch, captured)

    _make_api().sample_datasource("events", {"max_files": 3})

    assert captured["max_files"] == 3


def test_sample_datasource_forwards_dynamodb_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}
    _patch_datasource_sample(monkeypatch, captured)

    _make_api().sample_datasource("ddb_ds", {"rows": 100000})

    assert captured["rows"] == 100000
    assert captured["max_bytes"] is None


def test_sample_datasource_forwards_dynamodb_max_bytes(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}
    _patch_datasource_sample(monkeypatch, captured)

    _make_api().sample_datasource("ddb_ds", {"max_bytes": "1GB"})

    assert captured["max_bytes"] == "1GB"
    assert captured["rows"] is None


def test_sample_datasource_forwards_full_export(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}
    _patch_datasource_sample(monkeypatch, captured)

    _make_api().sample_datasource("ddb_ds", {"full_export": True})

    assert captured["full_export"] is True


def test_sample_datasource_rows_and_max_bytes_mutually_exclusive() -> None:
    with pytest.raises(ValueError, match="mutually exclusive"):
        _make_api().sample_datasource("ddb_ds", {"rows": 10, "max_bytes": "1GB"})


def test_sample_datasource_translates_tinyb_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    from tinybird.tb.client import OperationCanNotBePerformed

    def fake_datasource_sample(self: Any, datasource_name: str, **_kwargs: Any) -> None:
        raise OperationCanNotBePerformed("bad request")

    monkeypatch.setattr(api_module.TinyB, "datasource_sample", fake_datasource_sample)

    with pytest.raises(TinybirdApiError) as exc:
        _make_api().sample_datasource("ddb_ds")
    assert exc.value.status_code == 400
