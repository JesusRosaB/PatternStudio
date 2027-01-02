"""The envelope of secrets at rest (R18): AES-256-GCM with the record key as associated data."""

from __future__ import annotations

import base64
import hashlib
import os
import stat
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from patternstudio.api import secret_box
from patternstudio.api.secret_box import (
    KeyFileError,
    SecretBox,
    SecretKeyMismatch,
    SecretUnreadable,
    create_key_file,
    key_id,
    load_key_file,
)
from patternstudio.api.settings import Settings
from tests.skips import skip_when

KEY = bytes(range(32))  # dummy keys, only for these tests
OTHER = bytes(range(100, 132))
AAD = b"webhook:ops-pager"


def test_key_id_is_the_first_8_bytes_of_the_sha256_in_hex() -> None:
    assert key_id(KEY) == hashlib.sha256(KEY).digest()[:8].hex()
    assert len(key_id(KEY)) == 16
    assert key_id(KEY) != key_id(OTHER)


def test_a_sealed_secret_opens_with_the_same_key_and_associated_data() -> None:
    box = SecretBox(KEY)
    sealed = box.seal("s3cret value", AAD)
    assert set(sealed) == {"kid", "n", "ct"}
    assert sealed["kid"] == key_id(KEY)
    assert len(base64.b64decode(sealed["n"], validate=True)) == 12
    assert "s3cret" not in sealed["ct"]
    assert box.open(sealed, AAD) == "s3cret value"


def test_a_ciphertext_moved_to_another_webhook_cannot_be_read() -> None:
    box = SecretBox(KEY)
    sealed = box.seal("s3cret value", AAD)
    with pytest.raises(SecretUnreadable) as caught:
        box.open(sealed, b"webhook:other-hook")
    assert caught.value.aad == b"webhook:other-hook"
    assert "webhook:other-hook" in str(caught.value)


def test_a_changed_ciphertext_or_nonce_cannot_be_read() -> None:
    box = SecretBox(KEY)
    sealed = box.seal("s3cret value", AAD)
    raw = bytearray(base64.b64decode(sealed["ct"]))
    raw[0] ^= 1
    for bad in (
        {**sealed, "ct": base64.b64encode(bytes(raw)).decode()},
        {**sealed, "n": base64.b64encode(bytes(12)).decode()},
        {**sealed, "n": base64.b64encode(bytes(8)).decode()},
        {**sealed, "ct": "not base64!"},
        {"kid": sealed["kid"], "n": sealed["n"]},
    ):
        with pytest.raises(SecretUnreadable):
            box.open(bad, AAD)


def test_the_previous_key_opens_its_records_and_new_seals_use_the_current_one() -> None:
    old = SecretBox(OTHER).seal("old secret", AAD)
    box = SecretBox(KEY, previous=OTHER)
    assert box.open(old, AAD) == "old secret"
    assert box.seal("new secret", AAD)["kid"] == key_id(KEY)
    assert box.open(box.seal("new secret", AAD), AAD) == "new secret"


def test_an_unknown_key_id_names_both_ids() -> None:
    sealed = SecretBox(OTHER).seal("s3cret value", AAD)
    with pytest.raises(SecretKeyMismatch) as caught:
        SecretBox(KEY).open(sealed, AAD)
    assert caught.value.kid == key_id(OTHER)
    assert caught.value.known == (key_id(KEY),)
    assert key_id(OTHER) in str(caught.value)
    assert key_id(KEY) in str(caught.value)


def test_a_key_id_read_from_a_record_is_shown_on_one_line() -> None:
    sealed = SecretBox(OTHER).seal("s3cret value", AAD) | {"kid": "k1\nERROR forged line"}
    with pytest.raises(SecretKeyMismatch) as caught:
        SecretBox(KEY).open(sealed, AAD)
    assert "\n" not in str(caught.value) and "'k1\\nERROR forged line'" in str(caught.value)


def test_10000_seals_have_10000_nonces() -> None:
    box = SecretBox(KEY)
    nonces = {box.seal("x", AAD)["n"] for _ in range(10_000)}
    assert len(nonces) == 10_000


def test_a_key_that_is_not_32_bytes_is_refused_and_keys_are_not_in_the_repr() -> None:
    with pytest.raises(ValueError, match="32 bytes"):
        SecretBox(KEY[:31])
    with pytest.raises(ValueError, match="32 bytes"):
        SecretBox(KEY, previous=OTHER + b"x")
    assert KEY.hex() not in repr(SecretBox(KEY, previous=OTHER))
    assert repr(KEY) not in repr(SecretBox(KEY, previous=OTHER))


def test_a_key_file_holds_32_raw_bytes_or_one_base64_line_of_them(tmp_path: Path) -> None:
    raw = tmp_path / "raw.key"
    raw.write_bytes(KEY)
    assert load_key_file(raw) == KEY
    line = tmp_path / "b64.key"
    line.write_bytes(base64.b64encode(KEY) + b"\n")
    assert load_key_file(line) == KEY
    crlf = tmp_path / "crlf.key"
    crlf.write_bytes(base64.b64encode(KEY) + b"\r\n")
    assert load_key_file(crlf) == KEY


@pytest.mark.parametrize(
    "content",
    [
        bytes(31),
        bytes(33),
        b"",
        b"not base64 at all!\n",
        base64.b64encode(bytes(31)) + b"\n",
        base64.b64encode(KEY[:16]) + b"\n" + base64.b64encode(KEY[16:]) + b"\n",
    ],
)
def test_a_bad_key_file_names_its_path_and_size(tmp_path: Path, content: bytes) -> None:
    path = tmp_path / "bad.key"
    path.write_bytes(content)
    with pytest.raises(KeyFileError) as caught:
        load_key_file(path)
    assert caught.value.path == path
    assert caught.value.size == len(content)
    assert str(path) in str(caught.value)
    assert f"{len(content)} bytes" in str(caught.value)


def test_create_key_file_writes_32_random_bytes_and_never_overwrites(tmp_path: Path) -> None:
    path = tmp_path / "rules.db.key"
    key = create_key_file(path)
    assert len(key) == 32
    assert path.read_bytes() == key
    assert load_key_file(path) == key
    assert create_key_file(tmp_path / "second.key") != key
    with pytest.raises(FileExistsError):
        create_key_file(path)
    assert path.read_bytes() == key


def test_create_key_file_asks_for_mode_600(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    modes: list[int] = []
    real_open = os.open

    def recording_open(file: Any, flags: int, mode: int = 0o777, **kw: Any) -> int:
        modes.append(mode)
        return real_open(file, flags, mode, **kw)

    monkeypatch.setattr(secret_box.os, "open", recording_open)
    create_key_file(tmp_path / "a.key")
    assert modes == [0o600]


@skip_when(os.name == "nt", "platform", "POSIX permissions")
def test_a_created_key_file_has_mode_600(tmp_path: Path) -> None:
    path = tmp_path / "a.key"
    create_key_file(path)
    assert stat.S_IMODE(path.stat().st_mode) == 0o600


def test_the_settings_read_the_key_files_from_the_environment() -> None:
    p = "PATTERNSTUDIO_API_"
    settings = Settings.from_env(
        {
            p + "SECRET_KEY_FILE": " /keys/secret.key ",
            p + "PREVIOUS_SECRET_KEY_FILE": "/keys/old.key",
        }
    )
    assert settings.secret_key_file == "/keys/secret.key"
    assert settings.previous_secret_key_file == "/keys/old.key"
    default = Settings.from_env({})
    assert default.secret_key_file == ""
    assert default.previous_secret_key_file == ""


def test_an_empty_associated_data_is_refused() -> None:
    box = SecretBox(KEY)
    with pytest.raises(ValueError, match="associated data"):
        box.seal("whsec_x", b"")
    sealed = box.seal("whsec_x", AAD)
    with pytest.raises(ValueError, match="associated data"):
        box.open(sealed, b"")


def test_key_ids_name_the_current_key_first() -> None:
    other = bytes(range(1, 33))
    assert SecretBox(KEY).key_ids() == (key_id(KEY),)
    assert SecretBox(KEY, other).key_ids() == (key_id(KEY), key_id(other))
    assert SecretBox(KEY, KEY).key_ids() == (key_id(KEY),)


def test_a_key_file_that_others_can_read_gives_a_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    path = tmp_path / "secret.key"
    path.write_bytes(KEY)
    path.chmod(0o644)  # on Windows the mode says readable by all in any case
    monkeypatch.setattr(secret_box, "POSIX", True)
    assert load_key_file(path) == KEY
    assert f"the secret key file {path} can be read by other users" in caplog.text
    assert KEY.hex() not in caplog.text


@skip_when(os.name == "nt", "platform", "POSIX permissions")
def test_a_key_file_with_mode_600_gives_no_warning(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = tmp_path / "secret.key"
    path.write_bytes(KEY)
    path.chmod(0o600)
    assert load_key_file(path) == KEY
    assert "can be read" not in caplog.text


def test_a_server_and_a_worker_that_keep_no_secret_do_not_load_cryptography() -> None:
    # some MB of memory at start-up (design 13 of 3.0: memory of one server and of a worker);
    # the library is loaded where a secret is sealed or opened, or a rule signed or verified
    code = (
        "import sys\n"
        "import patternstudio.api.__main__, patternstudio.api.app, patternstudio.runtime.__main__\n"
        "print(sorted(m for m in sys.modules if m.split('.')[0] == 'cryptography'))\n"
    )
    out = subprocess.run(
        [sys.executable, "-c", code], check=False, capture_output=True, text=True, timeout=60
    )
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == "[]"
    box = SecretBox(KEY)
    assert box.open(box.seal("s3cret", AAD), AAD) == "s3cret"  # loads it when needed
