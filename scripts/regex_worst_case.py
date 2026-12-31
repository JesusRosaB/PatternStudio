"""Adversarial search for rules that the regex guard accepts and that are slow anyway.

    python scripts/regex_worst_case.py --seconds 600 --seed 1

Random patterns are built from everything ``re`` offers and mutated towards the highest
*measured / estimated* time. Each accepted pattern is searched in texts of the maximum length made
to fit it, in a child process that is killed when it takes too long. The worst ones are then
packed into whole rules that use up the limit, and one event is sent through the real engine.

Exit code 1 if a search exceeded its estimate or a rule exceeded the limit. The patterns depend
only on ``--seed`` and on the timings, so two runs do not visit exactly the same ones.
``tests/unit/api/test_regex_worst_case.py`` runs a short version.
"""

from __future__ import annotations

import argparse
import multiprocessing
import random
import re
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from patternstudio.api import safety
from patternstudio.api.limits import MAX_STRING_LEN
from patternstudio.engine.engine import Engine
from patternstudio.ir.models import Rule

HARD_TIMEOUT_S = 20.0
PACED_TIMEOUT_S = 60.0  # when the machine may be several times slower than the reference one
REFERENCE = ("a*a*$b", 0.0155)  # a search and its seconds on the reference machine
NOISE_S = 0.002  # shorter searches are not compared with their estimate
ROUND = 60  # accepted patterns after which the climb starts again from nothing

# Slow or awkward shapes of earlier reviews. Some are refused now; none may be slow and accepted.
KNOWN = [
    "a*a*a*$b",
    "a*a*a*b",
    "a*a*a*(?:aa){30}$b",
    "a*a*(?:aa){30}$b",
    "(?i)a*a*" + "(?=(?:a){80})" * 12 + "$b",
    "a*a*(?=(?:a){80})$b",
    "a*a*$b",
    "a{0,15}a{0,15}a{0,15}$b",
    "a*a*(?:a|a)$b",
    "(?=a*a*$b)a*$b",
    ".*.*.*x",
    "a*a*(a)*$b",
    r"\w*\w*" + r"\w" * 40 + "$b",
    "()" * 60 + "a*(aa)*$b",
    r"(a*)a*\1$b",
    r"(?i)(a*)a*\1$b",
    r"\d+\.\d+\.\d+",
    r"\w*\w*" + r"\B" * 8 + "$b",
    # many groups, saved at every exit of a repeat inside a repeated group
    "()" * 89 + "(?:.{0,40}a*a*[^a]){1}",
    "()" * 90 + "(?:[^b]?a*a*[^a]){1}",
    "()" * 92 + "(?:a*a*[^a]){1}",
    "()" * 85 + "(?:a{0,90}a{0,90}a{0,20}$b){1}",
    # the slowest full rules of a review and of the search that followed it
    r"a*(?:a){3}+\B((?:)(?!b)(?:a|b){1}(?=aa){1}(a*(?!b))){1}[^(?(1)a|b)a]",
    r"a*(?:a){3}+\B((?:)(?!b)()(?:a|b){1}[\w\s\d](a*(?!b))){1}[^(?(1)a|b)a]",
]
# A shape that came close to its estimate, in parts to mutate: every third climb starts here.
CLOSEST = ["a*", "(?:a){3}+", r"\B", "((?:)", "(?!b)", "(a*(?!b))", "){1}", "[^(?(1)a|b)a]"]
# Whole rules whose classes take long to check: characters without case are the slowest with (?i).
# All different, because ``re`` compiles equal patterns once.
KNOWN_CHECKS = [
    [f"(?i)[\uac00-\ud7a3]{{{k}}}[\uac00-\ud7a3]" for k in range(1, 21)],
    ["(?i)" + "[\x01-\uffff]" * 7],
]

# Characters whose tests are slow (numeric only, special case folding, outside the first plane).
CHARS = ["a", "a", "a", "\u00bd", "\u0130", "\U0001d7d8", " "]
ATOMS = ["{c}", "{c}", ".", r"\w", r"\W", r"\d", r"\s", r"\S"]
ATOMS += ["[{c}b]", "[^b]", r"[\w\s\d]", "[^x-z]", r"[^\Wb]", "(?i:{c})", "(?i:[{c}b])"]
ATOMS += ["[{c}\U0001d7d8-\U0001d7e0\U0001d800-\U0001d900]"]
SUFFIX = ["", "", "", "?", "+"]
ZERO_WIDTH = [r"\b", r"\B", "$", "^", r"\Z", r"\A", "()", "(?=)", "(?!b)", "(?<=)", "(?m:^)"]


def _count(rng: random.Random, variable: bool) -> str:
    n = rng.choice([1, 2, 3, 5, 10, 20, 30, 60, 100, 200])
    if not variable:
        return f"{{{n}}}"
    return rng.choice(["*", "*", "*", "+", "?", f"{{0,{n}}}", f"{{{n},}}", f"{{1,{n}}}"])


def _fixed(rng: random.Random, c: str, depth: int = 0) -> str:
    """An element of fixed width, as the guard wants inside a repeat."""
    kind = rng.random()
    if kind < 0.55 or depth > 2:
        return rng.choice(ATOMS).replace("{c}", c)
    body = "".join(_fixed(rng, c, depth + 1) for _ in range(rng.randint(1, 3)))
    group = rng.choice(["({})", "(?:{})", "(?>{})"]).replace("{}", body)
    return group + (_count(rng, False) if kind < 0.85 else "")


def element(rng: random.Random, depth: int = 0) -> str:
    c = rng.choice(CHARS)
    kind = rng.random()
    if kind < 0.35:
        body = _fixed(rng, c)
        if len(body) > 1 and not body.startswith(("[", "(", "\\")):
            body = f"(?:{body})"
        return body + _count(rng, True) + rng.choice(SUFFIX)
    if kind < 0.55 or depth > 1:
        return _fixed(rng, c)
    if kind < 0.65:
        return rng.choice(ZERO_WIDTH)
    if kind < 0.70:
        return rng.choice(ZERO_WIDTH) * rng.randint(2, 40)
    if kind < 0.72:
        return "()" * rng.randint(20, 90)
    inner = "".join(element(rng, depth + 1) for _ in range(rng.randint(0, 3)))
    if kind < 0.78:
        return rng.choice(["(?={})", "(?!{})", "(?>{})"]).replace("{}", inner)
    if kind < 0.81:
        return f"(?<={_fixed(rng, c)})"
    if kind < 0.88:
        other = "".join(element(rng, depth + 1) for _ in range(rng.randint(0, 2)))
        return rng.choice(["(?:{}|@)", "({}|@)"]).replace("{}", inner).replace("@", other)
    if kind < 0.91:
        return "(?:" + "|".join(rng.choice(CHARS) + rng.choice("abc") for _ in range(8)) + ")"
    if kind < 0.95:
        return rng.choice([r"\1", r"(?(1)a|a)", r"(?(1)|a)", r"\1\1\1"])
    return rng.choice(["({})", "(?:{})?", "({})?", "({})??", "(?:{}){1}"]).replace("{}", inner)


def _mutate(rng: random.Random, parts: list[str]) -> list[str]:
    parts = list(parts)
    for _ in range(rng.randint(1, 2)):
        at = rng.randrange(len(parts) + 1)
        what = rng.random()
        if what < 0.45 or not parts:
            parts.insert(at, element(rng))
        elif what < 0.70:
            parts[min(at, len(parts) - 1)] = element(rng)
        elif what < 0.85:
            del parts[min(at, len(parts) - 1)]
        else:
            parts.insert(at, rng.choice(parts))
    return parts


def estimate(pattern: str) -> float | None:
    """Estimated seconds of one search; None when no rule may contain the pattern."""
    problem, seconds, _ = safety._analyse(pattern, MAX_STRING_LEN)
    return None if problem is not None or seconds > safety.MAX_REGEX_SECONDS else seconds


def texts(pattern: str, length: int = MAX_STRING_LEN) -> list[str]:
    """Texts that many elements of ``pattern`` match: runs of its characters, and mixes of two."""
    chars = [c for c in pattern if not c.isascii()]
    chars = list(dict.fromkeys(["a", "\u00bd", " ", *chars]))  # \w is slowest on "\u00bd"
    out = [c * length for c in chars]
    out += [(c + "b") * (length // 2) for c in chars[:1]]
    out += ["a" * (length - 1) + "\n", "a" * (length - 1) + "b", "\n" * length, "1" * length]
    return out


@dataclass
class Measured:
    pattern: str
    estimated: float
    measured: float
    text: str

    @property
    def ratio(self) -> float:
        return self.measured / self.estimated


def time_search(pattern: str) -> tuple[float, str]:
    compiled = re.compile(pattern)
    slowest = (0.0, "")
    for text in texts(pattern):
        started = time.perf_counter()
        compiled.search(text)
        slowest = max(slowest, (time.perf_counter() - started, text))
    started = time.perf_counter()  # again: the lower of the two is less disturbed by the machine
    compiled.search(slowest[1])
    return min(slowest[0], time.perf_counter() - started), slowest[1]


def slowness() -> float:
    """How much slower than the reference machine this one is now (at least 1)."""
    return max(1.0, time_search(REFERENCE[0])[0] / REFERENCE[1])


def paced(kind: str, job: Any) -> tuple[float, str]:
    """Time a search ``(pattern, text)`` or a rule, in seconds of the reference machine.

    Windows can run a background process several times slower than the one next to it, and change
    that at any moment. So the reference search runs in this same process, just before and just
    after. The faster of the two counts and the lowest attempt wins: a change of speed in between
    can only make an attempt look too slow, and then another one decides.
    """
    reference = re.compile(REFERENCE[0])

    def seconds(compiled: re.Pattern[str], text: str) -> float:
        started = time.perf_counter()
        compiled.search(text)
        return time.perf_counter() - started

    def pace() -> float:
        fastest = min(seconds(reference, "a" * MAX_STRING_LEN) for _ in range(2))
        return max(1.0, fastest / REFERENCE[1])

    best = float("inf")
    before = pace()
    for _ in range(5):
        took = seconds(re.compile(job[0]), job[1]) if kind == "search" else time_rule(job)[0]
        after = pace()
        best = min(best, took / min(before, after))
        before = after
    return best, job[1]


def rule_of(patterns: list[str]) -> Rule:
    items = [{"kind": "cmp", "field": "f", "op": "regex", "value": p} for p in patterns]
    where = {"kind": "and", "items": [{"kind": "not", "item": i} for i in items]}
    return Rule.model_validate(
        {"id": "r", "name": "r", "pattern": {"kind": "event", "where": where}}
    )


def time_rule(job: tuple[list[str], str]) -> tuple[float, str]:
    """One event through the engine; the conditions are negated so that all of them run.

    Each repetition has its own engine: a condition remembers the result for its last text.
    """
    patterns, text = job
    rule = rule_of(patterns)
    best = float("inf")
    for _ in range(2):
        engine = Engine(strict=True)
        engine.add_rule(rule)
        started = time.perf_counter()
        engine.on_event({"f": text}, 0, "default", None)
        best = min(best, time.perf_counter() - started)
    return best, text


def _class(rng: random.Random) -> str:
    """A class of a random number of random ranges, which is what takes long to compile."""

    def char(code: int) -> str:
        return f"\\x{code:02x}" if code < 0x80 else chr(code)

    out = []
    for _ in range(rng.choice([1, 1, 2, 5, 20, 60])):
        low = rng.choice([1, 0x61, 0x100, 0x4E00, 0xAC00, 0xF000, 0x10000]) + rng.randrange(200)
        high = rng.choice([low, low + 1, low + 300, low + 11_000, 0xFFFF, 0x10FFFF])
        out.append(char(low) if high <= low else f"{char(low)}-{char(high)}")
    return f"[{rng.choice(['', '^'])}{''.join(out)}]"


def search_checks(seconds: float, seed: int) -> tuple[int, int, float, list[str]]:
    """Time the guard itself, compilation included, on rules full of large classes.

    Returns the rules tried, those accepted, and the slowest accepted check with its patterns.
    """
    rng = random.Random(seed)
    tried = accepted = 0
    slowest: tuple[float, list[str]] = (0.0, [])
    deadline = time.monotonic() + seconds
    todo = list(KNOWN_CHECKS)
    while todo or time.monotonic() < deadline:
        patterns = todo.pop() if todo else []
        for _ in range(0 if patterns else rng.choice([1, 5, 20])):
            pattern = rng.choice(["", "(?i)"])
            while len(pattern) < rng.choice([10, 100, 200]):
                part = _class(rng) if rng.random() < 0.7 else _fixed(rng, "a")
                if len(pattern) + len(part) > safety.MAX_PATTERN_LEN:
                    break
                pattern += part
            patterns.append(pattern)
        if rng.random() < 0.3 and len(patterns[0]) < safety.MAX_PATTERN_LEN:  # one of them 20 times
            patterns = [patterns[0] + chr(0x61 + k) for k in range(20)]
        rule = rule_of(patterns)
        took = float("inf")
        for _ in range(2):
            re.purge()
            started = time.perf_counter()
            problems = safety.check_regex_safety(rule)
            took = min(took, time.perf_counter() - started)
        tried += 1
        accepted += not problems
        if not problems and took > slowest[0]:
            slowest = took, patterns
    return tried, accepted, *slowest


def _child(conn: Any) -> None:
    while True:
        kind, job, in_pace = conn.recv()
        if in_pace:
            conn.send(paced(kind, job))
        else:
            conn.send(time_search(job) if kind == "search" else time_rule(job))


class Timer:
    """Runs timings in a child process, replaced after each one that exceeds the hard timeout."""

    def __init__(self, timeout_s: float = HARD_TIMEOUT_S) -> None:
        self.timeout_s = timeout_s
        self._start()

    def _start(self) -> None:
        context = multiprocessing.get_context("spawn")  # the same on every platform
        self.conn, other = context.Pipe()
        self.process = context.Process(target=_child, args=(other,), daemon=True)
        self.process.start()

    def run(self, kind: str, job: Any, in_pace: bool = False) -> tuple[float, str]:
        self.conn.send((kind, job, in_pace))
        if self.conn.poll(self.timeout_s):
            result: tuple[float, str] = self.conn.recv()
            return result
        self.close()
        self._start()
        return float("inf"), ""

    def close(self) -> None:
        self.process.kill()
        self.process.join()


@dataclass
class Result:
    tried: int
    accepted: int
    searches: list[Measured]  # highest ratio first
    rules: list[tuple[float, list[str]]]  # slowest first

    def problems(self) -> list[str]:
        out = [
            f"search above its estimate: {m.pattern!a} {m.measured:.4f} s > {m.estimated:.4f} s"
            for m in self.searches
            if m.measured > max(m.estimated, NOISE_S)
        ]
        limit = safety.MAX_REGEX_SECONDS
        for took, patterns in self.rules:
            if took > limit:
                out.append(f"rule above {limit:g} s: {took:.2f} s {patterns!a}")
        return out


def search(
    seconds: float,
    seed: int,
    rules: int = 10,
    only_random: int | None = None,
    in_pace: bool = False,
) -> Result:
    """Look for slow accepted patterns during about ``seconds``, then time ``rules`` full rules.

    ``only_random``: time ``KNOWN`` and this number of random patterns instead, without mutating
    the slow ones; then the patterns depend on the seed alone.
    ``in_pace``: what takes too long is timed again relative to the speed of this machine
    (``paced``). Without it the seconds are those of the clock, as on the reference machine.
    """
    rng = random.Random(seed)
    timer = Timer(PACED_TIMEOUT_S if in_pace else HARD_TIMEOUT_S)
    found: list[Measured] = []
    pool: list[tuple[float, list[str]]] = []  # (ratio, parts) to mutate
    seen: set[str] = set()
    tried = 0
    deadline = time.monotonic() + seconds
    todo = [[p] for p in KNOWN]
    best: dict[int, Measured] = {}  # of each round, so that the rules are not all of one family
    try:
        while todo or (
            time.monotonic() < deadline if only_random is None else tried < len(KNOWN) + only_random
        ):
            if todo:
                parts = todo.pop()
            elif only_random is None and pool and rng.random() < 0.7:
                parts = _mutate(rng, rng.choice(pool)[1])
            else:
                parts = [element(rng) for _ in range(rng.randint(2, 6))]
                if rng.random() < 0.7:  # a cheap prefix of many paths makes the rest matter
                    parts = ["a*", "a*", *parts, "$b"]
            pattern = "".join(parts)
            tried += 1
            if pattern in seen:
                continue
            seen.add(pattern)
            estimated = estimate(pattern)
            if estimated is None:
                continue
            took, text = timer.run("search", pattern)
            if took > estimated and took > NOISE_S:  # a pause of the machine, or a real finding?
                if not in_pace:
                    took, text = min(timer.run("search", pattern) for _ in range(3))
                elif text:  # without one it timed out, which no change of speed explains
                    took, text = timer.run("search", (pattern, text), in_pace=True)
            m = Measured(pattern, estimated, took, text)
            found.append(m)
            this_round = len(found) // ROUND
            if len(found) % ROUND == 0:
                pool = [(0.0, CLOSEST)] if this_round % 3 == 1 else []
            if took > NOISE_S:
                if this_round not in best or m.ratio > best[this_round].ratio:
                    best[this_round] = m
                pool.append((m.ratio, parts))
                pool.sort(key=lambda x: -x[0])
                del pool[40:]
        found.sort(key=lambda m: -(m.ratio if m.measured > NOISE_S else 0.0))
        timed = []
        for m in sorted(best.values(), key=lambda m: -m.ratio)[:rules]:
            copies = min(safety.MAX_REGEX_PER_RULE, int(safety.MAX_REGEX_SECONDS / m.estimated))
            patterns = [m.pattern] * copies
            if safety.check_regex_safety(rule_of(patterns)):
                raise AssertionError(f"the guard refuses {copies} x {m.pattern!a}")
            took = timer.run("rule", (patterns, m.text))[0]
            if in_pace and took > safety.MAX_REGEX_SECONDS:
                took = timer.run("rule", (patterns, m.text), in_pace=True)[0]
            timed.append((took, patterns))
    finally:
        timer.close()
    timed.sort(key=lambda x: -x[0])
    return Result(tried, len(found), found, timed)


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--seconds", type=float, default=60.0)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--rules", type=int, default=20, help="full rules timed at the end")
    args = parser.parse_args()
    result = search(args.seconds, args.seed, args.rules)
    print(f"{result.tried} patterns tried, {result.accepted} accepted by the guard and timed")
    groups = sum(re.compile(m.pattern).groups > 12 for m in result.searches)
    print(f"{groups} of the accepted ones have more than 12 capture groups")
    slow = [m for m in result.searches if m.measured > NOISE_S]
    print(f"{len(slow)} of them took more than {NOISE_S * 1e3:g} ms")
    print("highest measured/estimated time of one search:")
    for m in slow[:10]:
        print(f"  {m.ratio:.2f}  {m.measured * 1e3:7.1f} ms  {m.pattern!a:.100}")
    if slow:
        m = max(slow, key=lambda m: m.measured)
        print(f"slowest single search: {m.measured:.3f} s  {m.pattern!a:.100}")
    print("slowest rules filled up to the limit, one event through the engine:")
    for took, patterns in result.rules[:10]:
        print(f"  {took:.3f} s  {len(patterns)} x {patterns[0]!a:.100}")
    tried, accepted, took, patterns = search_checks(args.seconds / 10, args.seed)
    print(f"checks of rules with large classes: {tried} tried, {accepted} accepted")
    print(f"  slowest accepted check: {took:.3f} s  {len(patterns)} patterns, {patterns!a:.100}")
    problems = result.problems()
    for line in problems:
        print("PROBLEM:", line)
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())
