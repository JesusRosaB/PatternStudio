"""SDK exceptions. None of them ever carries the API token."""

from __future__ import annotations

from typing import Any

MAX_MESSAGE_CHARS = 500


def _restore(cls: type[BaseException], args: tuple[Any, ...]) -> BaseException:
    return cls.__new__(cls, *args)


class _SdkError(Exception):
    """Pickles and copies by its state: the arguments of ``__init__`` are not ``args`` here."""

    def __reduce__(self) -> tuple[Any, ...]:
        return _restore, (type(self), self.args), self.__dict__


class ApiClientError(_SdkError):
    """The API answered with an error, or gave no usable answer at all (``status`` 0)."""

    def __init__(
        self,
        status: int,
        code: str,
        message: str,
        details: Any = None,
    ) -> None:
        super().__init__(f"{status} {code}: {message}")
        self.status = status
        self.code = code
        self.message = message
        self.details = details


class AuthError(ApiClientError):
    """401 or 403: the token is missing, unknown or not allowed."""


class RateLimited(ApiClientError):
    """429. Never retried automatically; wait ``retry_after_s`` (``None``: not given)."""

    def __init__(
        self,
        code: str,
        message: str,
        details: Any = None,
        retry_after_s: float | None = None,
    ) -> None:
        super().__init__(429, code, message, details)
        self.retry_after_s = retry_after_s


class ApiConnectionError(ApiClientError):
    """The server could not be reached (after the retries of an idempotent call)."""

    def __init__(self, message: str) -> None:
        super().__init__(0, "connection_error", message)


class IngestError(_SdkError):
    """An ``ingest`` call failed part-way through its chunks.

    ``accepted``: events that a 202 of the server confirmed: those of the chunks that succeeded
    before the failure, and those of the failing chunk that a 202 of one of its tries confirmed.
    ``rejected``: their rejections (``index`` relative to the whole input).
    ``failed_from``: index of the first event of the failing chunk. Events before it were
    delivered or rejected; from it on nothing is confirmed. When the cause is a connection error
    or a 5xx the failing chunk may still have been accepted. ``accepted`` counts the events of
    the failing chunk that a 202 of one of its tries confirmed; other tries may have stored more
    of them. Sending that chunk again with a new key can store those twice.
    ``failed``: indexes of valid events that the server says it did not store, before the
    failing chunk (from its 202 answers) and in it (from ``details.failed`` of a 503): these are
    safe to send again. After a 503 that names them, the other events of that chunk are in
    ``rejected`` with a reason that says the server gave none. Events of ``failed`` of an earlier
    202 whose next try then failed without a list are in neither list: their fate is unknown.
    """

    def __init__(
        self,
        cause: ApiClientError,
        *,
        accepted: int,
        rejected: list[dict[str, Any]],
        failed_from: int,
        failed: list[int] | None = None,
    ) -> None:
        super().__init__(
            f"ingest failed at event {failed_from} after {accepted} accepted: {cause.message}"
        )
        self.cause = cause
        self.accepted = accepted
        self.rejected = rejected
        self.failed_from = failed_from
        self.failed = [] if failed is None else failed
