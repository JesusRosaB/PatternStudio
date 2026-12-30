"""Per-call cost of RE2 (google-re2) against Python ``re`` on the regex corpus.

    python tests/benchmarks/regex_bench.py --corpus tests/unit/engine/data/regex_corpus.json

Set ``bench``: every pattern is compiled once and searched in each of its texts, as the engine
does for a condition. Three ways are timed: ``re`` (``Pattern.search``), ``re2.search`` (the
re-like wrapper of google-re2, which builds a match object in Python) and the boolean RE2 call that
the engine needs (``RE2.Match`` of the binding on the UTF-8 bytes, only "found or not"). One run
times all the calls; the per-call time of a run is its total divided by the calls, and the median of
7 runs is printed with its ratio to ``re``. The limit applies to the boolean call. The answers of
the libraries are compared too: a difference is printed, it is not an error.

Set ``worst_case``: only RE2 runs (``re`` can take seconds there). Patterns that RE2 refuses are
counted; for the others the slowest single search is printed, which must stay under 10 ms.

Exit code 1 when the ratio of the boolean call is above ``--max-ratio`` (1.5) or a worst-case search takes 10 ms or more.
"""

from __future__ import annotations

import argparse
import json
import re
import statistics
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import re2
from re2 import _re2  # the binding under the wrapper: one call per search, no match object

RUNS = 7
WORST_LIMIT_S = 0.010


def _quiet() -> Any:
    options = re2.Options()
    options.log_errors = False
    return options


def load(path: Path) -> tuple[list[tuple[str, list[str]]], list[tuple[str, list[str]]]]:
    corpus = json.loads(path.read_text(encoding="utf-8"))
    texts = corpus["texts"]

    def cases(name: str) -> list[tuple[str, list[str]]]:
        return [(c["pattern"], [texts[t] for t in c["texts"]]) for c in corpus["sets"][name]]

    return cases("bench"), cases("worst_case")


Search = Callable[[str], Any]


def found_with_re2(pattern: str) -> Callable[[str], bool]:
    """Whether RE2 finds ``pattern`` in a text, with one call into the binding."""
    regexp = _re2.RE2(pattern.encode(), _quiet())
    if not regexp.ok():
        raise re2.error(regexp.error())
    match, unanchored = regexp.Match, _re2.RE2.Anchor.UNANCHORED

    def found(text: str) -> bool:
        data = text.encode()
        return bool(match(unanchored, data, 0, len(data))[0][0] != -1)

    return found


def per_call(compiled: list[tuple[Search, list[str]]], repeat: int) -> float:
    calls = sum(len(ts) for _, ts in compiled) * repeat
    started = time.perf_counter()
    for _ in range(repeat):
        for search, ts in compiled:
            for text in ts:
                search(text)
    return (time.perf_counter() - started) / calls


def bench(cases: list[tuple[str, list[str]]], repeat: int) -> tuple[dict[str, float], list[str]]:
    ways: dict[str, list[tuple[Search, list[str]]]] = {
        "re": [(re.compile(p).search, ts) for p, ts in cases],
        "re2.search": [(re2.compile(p, _quiet()).search, ts) for p, ts in cases],
        "re2 boolean": [(found_with_re2(p), ts) for p, ts in cases],
    }
    differ = []
    for i, (p, ts) in enumerate(cases):
        for text in ts:
            answers = {name: bool(way[i][0](text)) for name, way in ways.items()}
            if len(set(answers.values())) > 1:
                differ.append(f"{p!a} on {text[:40]!a}: {answers}")
    runs: dict[str, list[float]] = {name: [] for name in ways}
    for _ in range(RUNS):  # interleaved, so that a slow moment of the machine hits all of them
        for name, way in ways.items():
            runs[name].append(per_call(way, repeat))
    return {name: statistics.median(r) for name, r in runs.items()}, differ


def worst(cases: list[tuple[str, list[str]]]) -> tuple[list[str], float, str]:
    refused = []
    slowest = (0.0, "")
    for p, ts in cases:
        try:
            compiled = re2.compile(p, _quiet())
        except re2.error:
            refused.append(p)
            continue
        for text in ts:
            took = min(per_call([(compiled.search, [text])], 1) for _ in range(3))
            slowest = max(slowest, (took, p))
    return refused, *slowest


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--corpus", type=Path, required=True)
    parser.add_argument("--repeat", type=int, default=2000, help="passes over the set in one run")
    parser.add_argument("--max-ratio", type=float, default=1.5)
    args = parser.parse_args()
    cases, worst_cases = load(args.corpus)

    medians, differ = bench(cases, args.repeat)
    calls = sum(len(ts) for _, ts in cases)
    print(
        f"bench: {len(cases)} patterns, {calls} searches per pass, {args.repeat} passes, {RUNS} runs"
    )
    for name, seconds in medians.items():
        print(
            f"  {name:12} median per call {seconds * 1e6:7.3f} us  ratio {seconds / medians['re']:.3f}"
        )
    ratio = medians["re2 boolean"] / medians["re"]
    print(f"  ratio of the boolean call {ratio:.3f} (limit {args.max_ratio:g})")
    for line in differ:
        print(f"  differs: {line}")

    refused, took, pattern = worst(worst_cases)
    print(f"worst_case: {len(worst_cases)} patterns, {len(refused)} refused by RE2")
    for p in refused:
        print(f"  refused: {p!a:.100}")
    print(f"  slowest RE2 search {took * 1e3:.3f} ms  {pattern!a:.100}")

    failed = ratio > args.max_ratio or took >= WORST_LIMIT_S
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
