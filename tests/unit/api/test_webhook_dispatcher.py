"""The webhook dispatcher of one server outlives an alert log that cannot be read, and every alert
that a webhook did not get counts in ``lost``; ``create_app`` leaves no connection open."""

from __future__ import annotations

import logging
import queue
import sqlite3
import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from patternstudio.api import app as app_module
from patternstudio.api.app import create_app
from patternstudio.api.settings import Settings
from patternstudio.api.sqlite_alert_log import SqliteAlertLog, connect
from patternstudio.api.sqlite_webhooks import SqliteWebhookStore
from patternstudio.api.store import SqliteRuleStore
from patternstudio.api.streams import SqliteStreamRegistry
from patternstudio.api.webhooks import CATCH_UP_THREAD, THREAD_NAME, WebhookRegistry

from .conftest import TOKEN
from .serving import wait_until
from .test_sqlite_persistence import BOX, URL_UP, Recorder, alert, made, public


class Sub:
    """A subscription of the feed; ``dropped`` as the feed drops a slow one."""

    def __init__(self, dropped: bool = False) -> None:
        self.items: queue.Queue[dict[str, Any]] = queue.Queue()
        self.dropped = dropped

    def get(self, timeout: float) -> dict[str, Any] | None:
        try:
            return self.items.get(timeout=timeout)
        except queue.Empty:
            return None

    def close(self) -> None:
        pass


class Feed:
    """The first subscription is dropped at once: the dispatcher reads the log for what it
    missed, then takes the live alerts of the second."""

    def __init__(self, first_dropped: bool) -> None:
        self.subs = [Sub(dropped=True), Sub()] if first_dropped else [Sub()]
        self.latest_seq = 0

    def subscribe(self) -> Sub:
        return self.subs.pop(0) if len(self.subs) > 1 else self.subs[0]

    @property
    def live(self) -> Sub:
        return self.subs[-1]


class Flaky:
    """The alert log, whose reads fail ``failures`` times in the threads named ``thread``, and
    whose ``newest`` fails if ``newest_fails``."""

    def __init__(
        self, log: SqliteAlertLog, thread: str, failures: int, newest_fails: bool = False
    ) -> None:
        self.log, self.thread, self.failures = log, thread, failures
        self.newest_fails = newest_fails
        self.failed = 0

    def read(self, after: int, limit: int) -> list[dict[str, Any]]:
        if threading.current_thread().name.startswith(self.thread) and self.failed < self.failures:
            self.failed += 1
            raise OSError("disk I/O error")
        return self.log.read(after, limit)

    def newest(self) -> int:
        if self.newest_fails and threading.current_thread().name.startswith(CATCH_UP_THREAD):
            raise OSError("disk I/O error")
        return self.log.newest()


def _catching_up() -> bool:
    """Whether a thread of a webhook that catches up from the alert log still runs."""
    return any(t.name.startswith(CATCH_UP_THREAD) and t.is_alive() for t in threading.enumerate())


@pytest.fixture
def db(tmp_path: Path) -> Path:
    path = tmp_path / "one.db"
    SqliteRuleStore(str(path)).close()
    return path


@pytest.fixture
def registries() -> Iterator[list[WebhookRegistry]]:
    made_here: list[WebhookRegistry] = []
    yield made_here
    for registry in made_here:
        registry.stop(0.5)


def _registry(
    db: Path, history: Flaky, sender: Recorder, registries: list[WebhookRegistry]
) -> WebhookRegistry:
    registry = WebhookRegistry(resolver=public, sender=sender)
    registry.keep_in(SqliteWebhookStore(connect(str(db)), BOX), history)  # type: ignore[arg-type]
    registries.append(registry)
    return registry


def _dispatcher_alive() -> bool:
    return any(t.name == THREAD_NAME for t in threading.enumerate())


def test_the_dispatcher_survives_a_failing_log_read(
    db: Path, registries: list[WebhookRegistry], caplog: pytest.LogCaptureFixture
) -> None:
    made(db, {"url": URL_UP})
    log = SqliteAlertLog(connect(str(db)))
    log.append_many([alert(n) for n in (1, 2, 3)])
    history = Flaky(log, THREAD_NAME, failures=2)
    sender = Recorder()
    registry = _registry(db, history, sender, registries)
    feed = Feed(first_dropped=True)
    with caplog.at_level(logging.ERROR, "patternstudio.api"):
        registry.start(feed)  # type: ignore[arg-type]
        wait_until(lambda: history.failed == 2 and sender.seqs() == [1, 2, 3])
        assert _dispatcher_alive()
        log.append_many([alert(4)])
        feed.live.items.put(alert(4) | {"seq": 4})
        wait_until(lambda: sender.seqs() == [1, 2, 3, 4])
    assert registry.log_read_failures == 2
    said = "the alerts they missed could not be read from the alert log: OSError"
    assert caplog.text.count(said) == 1  # at most once a minute
    assert registry.lost() == {}
    log.close()


@pytest.mark.parametrize("newest_fails", [False, True])
def test_a_failed_catch_up_counts_what_the_webhook_lost(
    db: Path, registries: list[WebhookRegistry], newest_fails: bool
) -> None:
    (wid,) = made(db, {"url": URL_UP})
    log = SqliteAlertLog(connect(str(db)))
    log.append_many([alert(n) for n in range(1, 6)])
    history = Flaky(log, CATCH_UP_THREAD, failures=1, newest_fails=newest_fails)
    sender = Recorder()
    registry = _registry(db, history, sender, registries)
    feed = Feed(first_dropped=False)
    feed.latest_seq = 5
    registry.start(feed)  # type: ignore[arg-type]
    # until the catch-up has given up: an alert that comes while it runs is its own, and one that
    # comes before it counts what it lost is lost too (it waited for the catch-up)
    wait_until(lambda: history.failed == 1 and not _catching_up())
    log.append_many([alert(6)])
    feed.live.items.put(alert(6) | {"seq": 6})
    wait_until(lambda: sender.seqs() == [6])
    assert registry.lost() == {wid: 5}  # 1 to 5: the log held them, the webhook never got them
    registry.remove(wid)
    assert registry.lost() == {}
    log.close()


def test_a_removed_webhook_leaves_no_count(db: Path, registries: list[WebhookRegistry]) -> None:
    (wid,) = made(db, {"url": URL_UP})
    SqliteAlertLog(connect(str(db)), max_rows=2).append_many([alert(n) for n in range(1, 6)])
    log = SqliteAlertLog(connect(str(db)), max_rows=2)
    sender = Recorder()
    registry = _registry(db, Flaky(log, "none", failures=0), sender, registries)
    registry.start(Feed(first_dropped=False))  # type: ignore[arg-type]
    wait_until(lambda: sender.seqs() == [4, 5])
    assert registry.lost() == {wid: 3}
    registry.remove(wid)
    assert registry.lost() == {}
    log.close()


class Closes:
    """Counts the connections made and closes that ``create_app`` left open."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.conns: list[Any] = []
        self.closed: list[str] = []
        real_connect = app_module.connect

        def counted(path: str) -> Any:
            conn = real_connect(path)
            self.conns.append(conn)
            return conn

        monkeypatch.setattr(app_module, "connect", counted)
        for cls in (SqliteRuleStore, SqliteStreamRegistry):
            real_close = cls.close

            def close(this: Any, _real: Any = real_close, _name: str = cls.__name__) -> None:
                self.closed.append(_name)
                _real(this)

            monkeypatch.setattr(cls, "close", close)

    def open_connections(self) -> int:
        return sum(_is_open(conn) for conn in self.conns)


def _is_open(conn: Any) -> bool:
    try:
        conn.execute("SELECT 1")
    except sqlite3.ProgrammingError:  # closed
        return False
    return True


def test_create_app_closes_what_it_opened_when_it_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    closes = Closes(monkeypatch)

    def broken(conn: Any) -> Any:
        raise OSError("disk full")

    monkeypatch.setattr(app_module, "SqliteEngineSnapshot", broken)
    with pytest.raises(OSError, match="disk full"):
        create_app(Settings(tokens=(TOKEN,), db_path=str(tmp_path / "one.db")))
    assert len(closes.conns) == 3 and closes.open_connections() == 0
    assert sorted(closes.closed) == ["SqliteRuleStore", "SqliteStreamRegistry"]


def test_create_app_closes_the_store_when_the_secret_key_is_wrong(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    closes = Closes(monkeypatch)
    key = tmp_path / "bad.key"
    key.write_text("not a key")
    with pytest.raises(ValueError):
        create_app(
            Settings(tokens=(TOKEN,), db_path=str(tmp_path / "one.db"), secret_key_file=str(key))
        )
    assert closes.conns == []
    assert sorted(closes.closed) == ["SqliteRuleStore", "SqliteStreamRegistry"]


def test_close_database_closes_everything(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    closes = Closes(monkeypatch)
    app = create_app(Settings(tokens=(TOKEN,), db_path=str(tmp_path / "one.db")))
    assert closes.open_connections() == 3
    app.state.close_database()
    assert closes.open_connections() == 0
    assert sorted(closes.closed) == ["SqliteRuleStore", "SqliteStreamRegistry"]
