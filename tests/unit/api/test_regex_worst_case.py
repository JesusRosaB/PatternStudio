"""The time estimate of the regex guard against real searches (short version of the script)."""

from __future__ import annotations

import re
from itertools import product
from typing import Any

import pytest

from patternstudio.api import regexcost, safety
from scripts import regex_worst_case as adversary


def test_no_accepted_rule_exceeds_the_limit() -> None:
    before = adversary.slowness()  # the estimates are for the reference machine
    result = adversary.search(seconds=0, seed=20261224, rules=2, only_random=150)
    assert result.problems(max(before, adversary.slowness())) == []
    assert result.accepted > len(adversary.KNOWN) / 2
    assert result.rules


def test_the_estimate_has_a_margin_over_the_build_of_the_linux_image() -> None:
    """Seconds measured in ``python:3.12-slim`` (Python 3.12.16) on the reference machine; the first
    one was above its estimate there."""
    for pattern, measured in (
        ("()" * 60 + "a*(aa)*$b", 0.091),
        ("()" * 90 + "(?:[^b]?a*a*[^a]){1}", 0.117),
    ):
        assert safety._analyse(pattern, 256)[1] * 0.8 >= measured, pattern


def test_the_known_slow_shapes() -> None:
    refused = {p for p in adversary.KNOWN if adversary.estimate(p) is None}
    assert refused >= {
        "a*a*a*$b",
        "a*a*a*b",
        ".*.*.*x",
        "a*a*a*(?:aa){30}$b",
        "(?i)a*a*" + "(?=(?:a){80})" * 12 + "$b",
        "a*a*(a)*$b",
    }


@pytest.mark.parametrize(
    ("pattern", "measured"),  # seconds on the reference machine
    [
        ("()" * 89 + "(?:.{0,40}a*a*[^a]){1}", 1.29),
        ("()" * 90 + "(?:[^b]?a*a*[^a]){1}", 0.080),
        ("()" * 92 + "(?:a*a*[^a]){1}", 0.040),
        ("()" * 85 + "(?:a{0,90}a{0,90}a{0,20}$b){1}", 0.436),
    ],
)
def test_saved_groups_are_charged_inside_a_repeated_group(pattern: str, measured: float) -> None:
    assert pattern in adversary.KNOWN
    parsed = safety._parser.parse(pattern, 0)
    assert regexcost.worst_case_seconds(parsed, pattern, 256) >= measured


@pytest.mark.parametrize(
    ("pattern", "measured"),  # seconds on the reference machine
    [
        (r"(?=aa){1}a*\B((?:)()??(?=aa){1}(a*(?!b))){1}[^(?(1)a|b)a]", 0.197),
        (r"a*(?:a){3}+\B((?:)()??(?!b)(?:a|b){1}(a*(?!b))){1}[^(?(1)a|b)a]", 0.175),
        ("a*(()(a*)){1}[^a]", 0.044),
    ],
)
def test_leaving_a_group_is_charged_for_every_path_that_does(pattern: str, measured: float) -> None:
    """With a margin: another pattern of the family may be somewhat slower."""
    assert safety._analyse(pattern, 256)[1] >= 1.3 * measured


def test_the_known_shapes_are_judged_by_their_structure_or_cost() -> None:
    """All of them compile: "invalid" would mean that the guard did not understand them, and that
    the search never timed them."""
    for pattern in adversary.KNOWN:
        re.compile(pattern)
        problem = safety._analyse(pattern, 256)[0]
        assert problem is None or problem.startswith("unsafe regex"), pattern
    assert (
        sum(p.count("()") > 12 and adversary.estimate(p) is not None for p in adversary.KNOWN) > 2
    )


def test_a_rule_is_timed_with_all_its_searches() -> None:
    """The first condition is false for "warm" too, so a shared engine would skip the others."""
    pattern = "a*a*$b|warm"
    one = adversary.time_rule(([pattern], "a" * 256))[0]
    twelve = adversary.time_rule(([pattern] * 12, "a" * 256))[0]
    assert twelve > 4 * one


def _arrivals(pattern: str, length: int) -> int:
    """Paths that reach the end of ``pattern``, as the estimate counts them."""
    parsed = safety._parser.parse(pattern, 0)
    walk = regexcost._Walk(parsed, pattern, length)
    state = regexcost._State([1] * (length + 1))
    return sum(walk.walk(parsed, state).paths)


@pytest.mark.parametrize(
    ("pattern", "parts"),
    [
        ("a*a*a*", ["a*", "a*", "a*"]),
        ("a{2,3}a*a?", ["a{2,3}", "a*", "a?"]),
        ("a*(?:aa){2}a+", ["a*", "(?:aa){2}", "a+"]),
        ("(?:aa)*a*", ["(?:aa)*", "a*"]),
        ("a*(?:a|aa|)a", ["a*", "(?:a|aa|)", "a"]),
        ("a*b*a*", ["a*", "b*", "a*"]),
        ("a+ba*", ["a+", "b", "a*"]),
        ("a*[ab]*b", ["a*", "[ab]*", "b"]),
        ("a*(?:ab|b)a?", ["a*", "(?:ab|b)", "a?"]),
    ],
)
def test_paths_are_never_undercounted(pattern: str, parts: list[str]) -> None:
    """Against a count by brute force: every way to cut every text into the parts."""
    length = 6
    compiled = [re.compile(p) for p in parts]

    def ways(text: str, at: int, k: int) -> int:
        if k == len(compiled):
            return 1
        ends = (e for e in range(at, len(text) + 1) if compiled[k].fullmatch(text, at, e))
        # an alternation reaches the same end once per branch; one is enough for a lower bound
        return sum(ways(text, e, k + 1) for e in ends)

    worst = max(
        sum(ways("".join(t), start, 0) for start in range(length + 1))
        for t in product("ab", repeat=length)
    )
    counted = _arrivals(pattern, length)
    assert counted >= worst
    if set(pattern) <= set("a*"):
        assert counted == worst  # exact when everything matches everywhere


@pytest.mark.parametrize(
    ("a", "b"),
    [(r"\d", r"\s"), (r"\w", r"\s"), (r"\w", r"\W"), (r"\d", r"\D"), (r"\s", r"\S"),
     (r"\w", r"\."), (r"[^,]", ","), ("[a-z]", "[0-9]"), (r"[\w-]", r"[\s@]"), (r"\W", "a"),
     (r"[^\W]", "é"), (".", "a"), ("[^b]", "[ab]"), (r"[^\d]", "1"), (r"\w", "½")],
)  # fmt: skip
def test_disjoint_characters_really_are(a: str, b: str) -> None:
    def item(pattern: str) -> Any:
        return safety._parser.parse(pattern, 0).data[0]

    for ascii_flag in (False, True):
        if regexcost._disjoint(item(a), item(b), ascii_flag):
            for flag_a, flag_b in product(("", "a") if ascii_flag else ("",), repeat=2):
                ra, rb = (
                    re.compile(f"(?{f}:{p})" if f else p) for f, p in ((flag_a, a), (flag_b, b))
                )
                both = [c for c in map(chr, range(0x20000)) if ra.match(c) and rb.match(c)]
                assert both == []


def test_characters_that_are_plainly_disjoint_are_seen_as_such() -> None:
    """Without this, a ``_disjoint`` that always says no would pass the test above."""
    for a, b in ((r"\d", r"\s"), (r"\w", r"\W"), ("[a-z]", "[0-9]"), (r"[^,]", ",")):
        items = [safety._parser.parse(p, 0).data[0] for p in (a, b)]
        assert regexcost._disjoint(*items, False), (a, b)


def test_a_run_followed_by_another_character_keeps_one_path() -> None:
    assert _arrivals(r"\d+\.", 256) <= 257
    assert _arrivals(r"\d+1", 256) > 30_000
    assert _arrivals(r"(?i)\d+\.", 256) > 30_000  # not used when the case is ignored
    assert _arrivals("^a*", 256) == 257
    assert _arrivals("(?m)^a*", 256) > 30_000
    assert _arrivals("a*+a", 256) <= 257
