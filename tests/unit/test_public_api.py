import patternstudio
import patternstudio.ir
from patternstudio import Engine, Match, Rule
from patternstudio.ir import Cmp, EventNode


def test_top_level_exports() -> None:
    assert patternstudio.__version__ == "3.0.0b1"
    assert patternstudio.__all__ == [
        "Engine",
        "Match",
        "Rule",
        "RuleValidationError",
        "__version__",
    ]
    for name in patternstudio.__all__:
        assert hasattr(patternstudio, name), name
    for name in patternstudio.ir.__all__:
        assert hasattr(patternstudio.ir, name), name


def test_no_v1_exports() -> None:
    assert "compile_v1" not in patternstudio.__all__ and not hasattr(patternstudio, "compile_v1")
    assert "compile_v1" not in patternstudio.ir.__all__
    assert not hasattr(patternstudio.ir, "UnsupportedV1Rule")
    assert not hasattr(patternstudio.ir, "compile_v1")


def test_quickstart_end_to_end() -> None:
    rule = Rule(id="hot", name="Hot", pattern=EventNode(where=Cmp(field="temp", op=">", value=80)))
    engine = Engine()
    engine.add_rule(rule)
    [m] = engine.on_event({"temp": 91}, ts_ms=1000)
    assert isinstance(m, Match) and (m.rule_id, m.ts_ms) == ("hot", 1000)
