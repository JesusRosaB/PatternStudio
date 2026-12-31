"""The templates are rules of this release, keyed by the event key fields of the server."""

from __future__ import annotations

import json
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.settings import Settings
from patternstudio.ir import IR_VERSION, Rule

from .conftest import TOKEN
from .fakes import H

TEMPLATE_NAMES = ["high_temperature", "rapid_spike", "order_payment_join", "user_journey"]


def _templates(**settings: Any) -> dict[str, dict[str, Any]]:
    app = create_app(Settings(tokens=(TOKEN,), **settings))
    with TestClient(app, headers=H) as c:
        out: dict[str, dict[str, Any]] = c.get("/v2/templates").json()
    return out


def test_the_four_templates() -> None:
    assert sorted(_templates()) == sorted(TEMPLATE_NAMES)


@pytest.mark.parametrize("name", TEMPLATE_NAMES)
def test_template_partition_by_follows_key_fields(name: str) -> None:
    rule = _templates(event_key_fields=("user_id",))[name]
    assert rule["partition_by"] == ["user_id"] and "sensor_id" not in json.dumps(rule)
    assert rule["ir_version"] == IR_VERSION and rule["id"] == f"tpl_{name}"
    assert Rule.model_validate(rule).model_dump(mode="json") == rule


@pytest.mark.parametrize("name", TEMPLATE_NAMES)
def test_template_of_a_server_without_key_fields_has_no_partition_by(name: str) -> None:
    assert _templates()[name]["partition_by"] == []


def test_two_key_fields_in_their_order() -> None:
    rule = _templates(event_key_fields=("site", "user_id"))["rapid_spike"]
    assert rule["partition_by"] == ["site", "user_id"]
