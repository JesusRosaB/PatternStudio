"""The rules the tests of the web console use come from the real models and cover all of them."""

import json
import subprocess
import sys
import types
from collections.abc import Iterator
from pathlib import Path
from typing import Any, Literal, Union, get_args, get_origin

import pytest
from pydantic import BaseModel

from patternstudio.ir import models
from patternstudio.ir.models import AGGREGATORS, Not, Quantifier, Ref, Rule, WindowNode
from patternstudio.ir.validate import WINDOW_OPS

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "ui" / "src" / "rule" / "fixtures"

MODELS: dict[str, type[BaseModel]] = {
    name: m
    for name, m in vars(models).items()
    if isinstance(m, type) and issubclass(m, BaseModel) and m.__module__ == models.__name__
    if not name.startswith("_")
}


def _documents() -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = json.loads(
        (FIXTURES / "rules.json").read_text(encoding="utf-8")
    )
    return out


def _walk(value: object) -> Iterator[BaseModel]:
    if isinstance(value, BaseModel):
        yield value
        for name in type(value).model_fields:
            yield from _walk(getattr(value, name))
    elif isinstance(value, list):
        for item in value:
            yield from _walk(item)


@pytest.fixture(scope="module")
def seen() -> list[BaseModel]:
    return [m for d in _documents().values() for m in _walk(Rule.model_validate(d))]


def _choices(annotation: object) -> set[object]:
    """Values of the ``Literal`` parts of a field type."""
    if get_origin(annotation) is Literal:
        return set(get_args(annotation))
    if get_origin(annotation) in (Union, types.UnionType):
        return {c for part in get_args(annotation) for c in _choices(part)}
    return set()


def test_fixtures_are_current(tmp_path: Path) -> None:
    done = subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts" / "export_ui_fixtures.py"),
            "--output",
            str(tmp_path),
        ],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    names = sorted(p.name for p in tmp_path.iterdir())
    assert names == sorted(p.name for p in FIXTURES.iterdir())
    for name in names:
        assert (FIXTURES / name).read_bytes() == (tmp_path / name).read_bytes(), (
            f"{name} is out of date: run `python scripts/export_ui_fixtures.py` and commit the result"
        )


def test_fixtures_are_what_the_api_returns() -> None:
    for name, document in _documents().items():
        dumped = Rule.model_validate(document).model_dump(mode="json")
        assert json.dumps(dumped) == json.dumps(document), name


def test_fixtures_have_every_model(seen: list[BaseModel]) -> None:
    assert {type(m).__name__ for m in seen} == set(MODELS)


@pytest.mark.parametrize("name", sorted(MODELS))
def test_fixtures_set_every_field_and_choice(seen: list[BaseModel], name: str) -> None:
    for field, info in MODELS[name].model_fields.items():
        values = [getattr(m, field) for m in seen if type(m) is MODELS[name]]
        choices = _choices(info.annotation)
        if (name, field) == ("WindowNode", "op"):
            choices &= WINDOW_OPS  # validation refuses the others: an aggregate is a number
        missing = choices - {v for v in values if isinstance(v, (str, int))}
        assert not missing, f"{name}.{field} never has {missing}"
        if len(choices) != 1 and not info.is_required():
            default = info.get_default(call_default_factory=True)
            assert any(v != default for v in values), f"{name}.{field} is never set"


def test_fixtures_cover_what_the_types_do_not_say(seen: list[BaseModel]) -> None:
    assert {m.agg for m in seen if isinstance(m, WindowNode)} == set(AGGREGATORS)
    ranges = {(m.min, m.max) for m in seen if isinstance(m, Quantifier)}
    assert (0, 1) in ranges  # optional
    assert any(hi is None for _, hi in ranges)  # no upper limit
    assert any(lo == hi and lo > 1 for lo, hi in ranges)  # exact
    assert any(hi is not None and 1 <= lo < hi for lo, hi in ranges)  # range
    assert any(isinstance(m, Not) and isinstance(m.item, Not) for m in seen)
    assert any(isinstance(m, Ref) for m in seen)
    text = (FIXTURES / "rules.json").read_text(encoding="utf-8")
    assert "12345678901234567890" in text and "30.0" in text  # numbers JavaScript would change
