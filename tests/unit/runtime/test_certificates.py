"""Days left of the certificates in the files of the Kafka clients, their metric and warnings."""

from __future__ import annotations

import logging
import shutil
import socket
import subprocess
import threading
import time
import urllib.request
from calendar import timegm
from pathlib import Path

import pytest

from patternstudio.api.metrics import Metrics as ApiMetrics
from patternstudio.runtime import certificates
from patternstudio.runtime.certificates import (
    MAX_FILE_BYTES,
    WARN_DAYS,
    CertificateError,
    CertificateWatch,
    certificate_files,
    days_left,
    not_after_ms,
)
from patternstudio.runtime.metrics import certificate_text

from ..certs import TestCerts, make_test_certs

DAY_MS = 86_400_000
LOGGER = "patternstudio.runtime.certificates"


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


def _certs(tmp_path: Path, name: str, days: int) -> TestCerts:
    return make_test_certs(tmp_path / name, ["localhost"], days=days)


def _openssl_end_ms(path: Path) -> int:
    openssl = shutil.which("openssl")
    assert openssl
    done = subprocess.run(
        [openssl, "x509", "-in", str(path), "-noout", "-enddate"],
        capture_output=True, text=True, timeout=60, check=True,
    )  # fmt: skip
    text = " ".join(done.stdout.strip().partition("=")[2].split())
    return timegm(time.strptime(text, "%b %d %H:%M:%S %Y GMT")) * 1000


def _label(path: Path) -> str:
    return str(path).replace("\\", "\\\\")  # as Prometheus writes it


def _render_api(metrics: ApiMetrics) -> str:
    return metrics.render(backend={}, rules_by_status=None, webhooks={}, sse={})


@pytest.mark.parametrize("days", [30, 10_000])  # the second ends after 2049: a GeneralizedTime
def test_days_left_is_what_openssl_says(tmp_path: Path, days: int) -> None:
    certs = _certs(tmp_path, "c", days)
    now = _now_ms()
    for path in (certs.ca, certs.cert):
        assert days_left(path, now) == (_openssl_end_ms(path) - now) / DAY_MS


def test_31_days_give_no_warning(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    certs = _certs(tmp_path, "c", 31)
    watch = CertificateWatch([certs.ca, certs.cert])
    with caplog.at_level(logging.WARNING, LOGGER):
        watch.check()
    assert caplog.records == []
    assert set(watch.gauges()) == {str(certs.ca), str(certs.cert)}
    assert all(30 < days <= 31 for days in watch.gauges().values())


def test_29_days_give_a_warning_with_the_file(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    certs = _certs(tmp_path, "c", 29)
    with caplog.at_level(logging.WARNING, LOGGER):
        CertificateWatch([certs.cert]).check()
    [record] = caplog.records
    assert record.levelno == logging.WARNING
    assert str(certs.cert) in record.getMessage() and "29 days" in record.getMessage()
    assert WARN_DAYS == 30


def test_an_expired_certificate_is_negative_and_named(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    certs = _certs(tmp_path, "c", 30)
    later = _now_ms() + 40 * DAY_MS
    assert -10.01 < days_left(certs.cert, later) < -9.99
    watch = CertificateWatch([certs.cert], now_ms=lambda: later)
    with caplog.at_level(logging.WARNING, LOGGER):
        watch.check()
    [record] = caplog.records
    assert record.levelno == logging.ERROR
    assert str(certs.cert) in record.getMessage() and "expired" in record.getMessage()
    assert -10.01 < watch.gauges()[str(certs.cert)] < -9.99


@pytest.mark.parametrize("ca_first", [True, False])
def test_a_file_with_the_ca_and_its_own_certificate_gives_the_smaller(
    tmp_path: Path, ca_first: bool
) -> None:
    longer, shorter = _certs(tmp_path, "long", 60), _certs(tmp_path, "short", 40)
    parts = [shorter.cert.read_text(), longer.ca.read_text()]
    if ca_first:
        parts.reverse()
    both = tmp_path / "both.pem"
    both.write_text("".join(parts))
    now = _now_ms()
    assert days_left(both, now) == days_left(shorter.cert, now)
    assert 39 < days_left(both, now) < 40


def test_a_key_in_the_file_is_left_out(tmp_path: Path) -> None:
    """Kafka's keystore of PEM type holds the key and the certificate."""
    certs = _certs(tmp_path, "c", 50)
    both = tmp_path / "node.pem"
    both.write_text(certs.key.read_text() + certs.cert.read_text())
    now = _now_ms()
    assert days_left(both, now) == days_left(certs.cert, now)


def test_a_replaced_file_is_seen_without_a_restart(tmp_path: Path) -> None:
    old, new = _certs(tmp_path, "old", 20), _certs(tmp_path, "new", 400)
    path = tmp_path / "node.crt"
    shutil.copyfile(old.cert, path)
    now = _now_ms()
    watch = CertificateWatch([path], now_ms=lambda: now)
    assert 19 < watch.gauges()[str(path)] < 20
    shutil.copyfile(new.cert, path)
    assert 399 < watch.gauges()[str(path)] < 400


def test_an_unreadable_file_is_named_and_the_metrics_go_on(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    certs = _certs(tmp_path, "c", 50)
    missing, garbage, cut = tmp_path / "missing.pem", tmp_path / "garbage.pem", tmp_path / "cut.pem"
    garbage.write_text("not a certificate\n")
    text = certs.cert.read_text()
    cut.write_text(text[:60] + "\n" + text[-26:])  # the frame of a PEM block, nearly no content
    watch = CertificateWatch([missing, garbage, cut, certs.cert])
    with caplog.at_level(logging.WARNING, LOGGER):
        watch.check()
    said = [record.getMessage() for record in caplog.records]
    assert len(said) == 3
    for path in (missing, garbage, cut):
        assert sum(str(path) in line for line in said) == 1, path
    assert list(watch.gauges()) == [str(certs.cert)]
    assert watch.unreadable() == [str(missing), str(garbage), str(cut)]

    runtime = certificate_text(watch)
    assert f'patternstudio_certificate_days_left{{file="{_label(certs.cert)}"}} ' in runtime
    assert f'patternstudio_certificate_unreadable{{file="{_label(missing)}"}} 1' in runtime
    assert "# TYPE patternstudio_certificate_days_left gauge" in runtime
    api = ApiMetrics()
    api.certificates = watch
    text = _render_api(api)
    assert f'patternstudio_certificate_days_left{{file="{_label(certs.cert)}"}} ' in text
    assert f'patternstudio_certificate_unreadable{{file="{_label(garbage)}"}} 1' in text


def test_an_unreadable_file_is_logged_once_by_the_metrics(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A scrape every few seconds must not fill the log."""
    watch = CertificateWatch([tmp_path / "missing.pem"])
    with caplog.at_level(logging.WARNING, LOGGER):
        for _ in range(5):
            assert watch.gauges() == {}
    assert len(caplog.records) == 1


def test_no_files_no_metrics() -> None:
    watch = CertificateWatch([])
    assert certificate_text(watch) == ""
    assert "certificate" not in _render_api(ApiMetrics())


def test_the_check_runs_at_the_start_and_again_after_a_day(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A day of the wall clock: a machine that sleeps does not put the warning off.

    The thread waits for nothing but ``started``: otherwise its 25 h can pass before the test has
    looked at the check of the start, which then finds two warnings already."""
    certs = _certs(tmp_path, "c", 10)
    clock = [_now_ms()]
    waits: list[float] = []
    started, done = threading.Event(), threading.Event()

    def wait(seconds: float) -> bool:
        assert started.wait(10)
        waits.append(seconds)
        clock[0] += 5 * 3_600_000  # each wait seems to last 5 h
        if len(waits) == 6:  # 30 h
            done.set()
            return True  # stopped
        return False

    watch = CertificateWatch([certs.cert], wait=wait, now_ms=lambda: clock[0])
    with caplog.at_level(logging.WARNING, LOGGER):
        watch.start()
        assert len(caplog.records) == 1  # at the start, before it returns
        started.set()
        assert done.wait(10)
        watch.stop()
    assert waits == [3_600.0] * 6  # it looks every hour
    assert len(caplog.records) == 2  # after 25 h, not before


def test_a_watch_without_files_starts_no_thread() -> None:
    before = threading.active_count()
    watch = CertificateWatch([])
    watch.start()
    assert threading.active_count() == before
    watch.stop()


def test_the_files_of_the_client_options() -> None:
    shared = {"ssl.ca.location": "/certs/ca.pem", "sasl.password": "x"}
    consumer = {**shared, "ssl.certificate.location": "/certs/client.crt"}
    producer = {**shared, "ssl.ca.location": "probe", "ssl.key.location": "/certs/client.key"}
    files = certificate_files([shared, consumer, producer], ["/certs/node.crt", "/certs/ca.pem"])
    assert files == [Path("/certs/ca.pem"), Path("/certs/client.crt"), Path("/certs/node.crt")]


def test_a_directory_of_cas_is_left_out(tmp_path: Path) -> None:
    """librdkafka takes a directory too; its files have other names."""
    assert certificate_files([{"ssl.ca.location": str(tmp_path)}]) == []


# ------------------------------------------------------------------------------ the programs
def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def test_the_worker_serves_and_names_the_days_of_its_certificates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Those of its connection, and with --certificate the broker's of its machine."""
    from patternstudio.runtime import ManualClock
    from patternstudio.runtime.__main__ import EXIT_OK, build_parser, run
    from tests.unit.runtime.fakes import FakeCluster, FakeConsumer, FakeProducer, _rule_json

    client, broker = _certs(tmp_path, "client", 20), _certs(tmp_path, "broker", 400)
    monkeypatch.setenv("PATTERNSTUDIO_KAFKA_SSL_CA_LOCATION", str(client.ca))
    cluster = FakeCluster()
    cluster.produce("rules", 0, b"a", _rule_json("a"))
    port = _free_port()
    args = build_parser().parse_args(
        ["worker", "--bootstrap", "b:1", "--state-dir", str(tmp_path / "state"),
         "--events", "t=default", "--rules-topic", "rules", "--metrics-port", str(port),
         "--metrics-host", "127.0.0.1", "--certificate", str(broker.cert)]
    )  # fmt: skip
    served: list[str] = []
    steps = iter(range(2000))

    def stop() -> bool:
        if served or next(steps, None) is None:
            return True
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5) as r:
                text = r.read().decode()
        except OSError:
            return False
        if "patternstudio_partitions_owned" in text:
            served.append(text)
        return False

    with caplog.at_level(logging.WARNING, LOGGER):
        code = run(
            args,
            stop,
            consumer_factory=lambda conf: FakeConsumer(conf, cluster),
            producer_factory=FakeProducer,
            clock=ManualClock(0),
            idle_sleep=lambda s: time.sleep(0.001),
        )
    assert code == EXIT_OK and served
    for path in (client.ca, broker.cert):
        assert f'patternstudio_certificate_days_left{{file="{_label(path)}"}} ' in served[0]
    [warning] = [r.getMessage() for r in caplog.records if r.name == LOGGER]
    assert str(client.ca) in warning and "ends in 20 days" in warning


def test_the_api_watches_the_certificates_of_its_connection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from patternstudio.api.__main__ import build_parser, start_certificate_watch

    certs = _certs(tmp_path, "c", 50)
    monkeypatch.setenv("PATTERNSTUDIO_KAFKA_SSL_CA_LOCATION", str(certs.ca))
    metrics = ApiMetrics()
    args = build_parser().parse_args(["serve", "--bootstrap", "b:1"])
    watch = start_certificate_watch(args, metrics)
    try:
        assert watch is not None and metrics.certificates is watch
        assert f'_days_left{{file="{_label(certs.ca)}"}} ' in _render_api(metrics)
    finally:
        watch.stop()
    embedded = build_parser().parse_args(["serve", "--embedded"])
    assert start_certificate_watch(embedded, ApiMetrics()) is None


@pytest.mark.parametrize("where", [["--embedded"], ["--bootstrap", "b:1"]])
def test_the_api_watches_the_certificate_that_it_serves(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, where: list[str]
) -> None:
    """With or without Kafka; the file holds the chain up to the CA if it is not the CA itself."""
    from patternstudio.api.__main__ import build_parser, start_certificate_watch

    certs = _certs(tmp_path, "c", 50)
    chain = tmp_path / "chain.pem"
    chain.write_bytes(certs.cert.read_bytes() + certs.ca.read_bytes())
    monkeypatch.delenv("PATTERNSTUDIO_KAFKA_SSL_CA_LOCATION", raising=False)
    metrics = ApiMetrics()
    tls = ["--tls-cert", str(chain), "--tls-key", str(certs.key)]
    watch = start_certificate_watch(build_parser().parse_args(["serve", *where, *tls]), metrics)
    try:
        assert watch is not None and watch.paths == [chain]
        assert f'_days_left{{file="{_label(chain)}"}} ' in _render_api(metrics)
    finally:
        watch.stop()


# ------------------------------------------------------------------------------ review fixes
def _der(tag: int, content: bytes) -> bytes:
    assert len(content) < 128
    return bytes([tag, len(content)]) + content


def _with_end(text: bytes, tag: int = 0x17) -> bytes:
    """Just enough of a certificate for the reader: version, serial, signature, issuer, validity."""
    validity = _der(0x30, _der(0x17, b"000101000000Z") + _der(tag, text))
    tbs = _der(0xA0, _der(0x02, b"\x02")) + _der(0x02, b"\x01") + _der(0x30, b"") + _der(0x30, b"")
    return _der(0x30, _der(0x30, tbs + validity))


@pytest.mark.parametrize(
    ("text", "date"),
    [
        (b"500101000000Z", (1950, 1, 1, 0, 0, 0)),
        (b"991231235959Z", (1999, 12, 31, 23, 59, 59)),
        (b"000101000000Z", (2000, 1, 1, 0, 0, 0)),
        (b"491231235959Z", (2049, 12, 31, 23, 59, 59)),
    ],
)
def test_two_digit_years_are_of_the_right_century(text: bytes, date: tuple[int, ...]) -> None:
    """RFC 5280: 50 to 99 are 19YY, 00 to 49 are 20YY."""
    assert not_after_ms(_with_end(text)) == timegm((*date, 0, 0, 0)) * 1000


def test_unfinished_blocks_take_no_time(tmp_path: Path) -> None:
    """A broken or hostile file must not stop a scrape or the start."""
    begin = b"-----BEGIN CERTIFICATE-----\n"
    path = tmp_path / "broken.pem"
    path.write_bytes(begin * (MAX_FILE_BYTES // len(begin) - 1))  # just below the limit
    started = time.monotonic()
    with pytest.raises(CertificateError, match="no certificate"):
        days_left(path, _now_ms())
    assert time.monotonic() - started < 2


def test_a_file_above_one_mebibyte_is_not_read(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    begin = b"-----BEGIN CERTIFICATE-----\n"
    path = tmp_path / "big.pem"
    path.write_bytes(begin * (int(1.1 * 1024 * 1024) // len(begin)))
    assert MAX_FILE_BYTES == 1024 * 1024
    started = time.monotonic()
    with pytest.raises(CertificateError, match="too large"):
        days_left(path, _now_ms())
    watch = CertificateWatch([path])
    with caplog.at_level(logging.WARNING, LOGGER):
        assert watch.gauges() == {}
    assert time.monotonic() - started < 2
    assert watch.unreadable() == [str(path)] and "too large" in caplog.text


def test_a_place_that_cannot_be_looked_at_is_kept(monkeypatch: pytest.MonkeyPatch) -> None:
    """Path.is_dir raises PermissionError when the directory cannot be searched: the file stays in
    the list, so that the watch names it, instead of a traceback at the start."""

    def refuse(self: Path) -> bool:
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr(certificates.Path, "is_dir", refuse)
    assert certificate_files([{"ssl.ca.location": "/certs/ca.pem"}]) == [Path("/certs/ca.pem")]


def test_an_unreadable_file_is_named_at_most_twice_a_day(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A scrape names it first; the check of the same hour does not name it again, the next day's does."""
    clock = [_now_ms()]
    watch = CertificateWatch([tmp_path / "missing.pem"], now_ms=lambda: clock[0])
    with caplog.at_level(logging.WARNING, LOGGER):
        watch.gauges()
        watch.check()
        watch.gauges()
        assert len(caplog.records) == 1
        clock[0] += 13 * 3_600_000
        watch.check()
        assert len(caplog.records) == 2
