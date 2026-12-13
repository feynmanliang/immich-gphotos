"""Prevent the HTTP stack from replaying a non-idempotent Google commit."""

import sys
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from types import TracebackType
from typing import Any, Self

import requests
from requests.adapters import HTTPAdapter, Retry

from immich_gphotos.gphotos.protocol import GPhotosError

_AUTH_URL = "https://android.googleapis.com/auth"


class _CommitSession:
    def __init__(self, session: requests.Session, endpoint: str, claim: Callable[[], None]) -> None:
        self._session = session
        self._endpoint = endpoint
        self._claim = claim
        self._entered: requests.Session | None = None
        self._retries: list[tuple[HTTPAdapter, Retry]] = []

    def __enter__(self) -> Self:
        self._entered = self._session.__enter__()
        try:
            seen = set()
            for adapter in self._entered.adapters.values():
                if id(adapter) in seen:
                    continue
                seen.add(id(adapter))
                self._retries.append((adapter, adapter.max_retries))
                adapter.max_retries = Retry(total=0, connect=0, read=0, redirect=0, status=0, other=0)
        except BaseException:
            self.__exit__(*sys.exc_info())
            raise
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool | None:
        try:
            return self._session.__exit__(exc_type, exc, traceback)
        finally:
            for adapter, retries in self._retries:
                adapter.max_retries = retries

    def post(self, url: str, **kwargs: Any) -> requests.Response:  # noqa: ANN401 - SDK request boundary
        if self._entered is None or url not in {self._endpoint, _AUTH_URL}:
            raise GPhotosError("Unexpected request in the upload commit transport")
        if url == self._endpoint:
            self._claim()
        kwargs["allow_redirects"] = False
        response = self._entered.post(url, **kwargs)
        if response.history or response.url != url or 300 <= response.status_code < 400:
            response.close()
            raise GPhotosError("Upload commit returned an indirect response; verification required")
        return response


@contextmanager
def single_commit_transport(
    api: Any,  # noqa: ANN401 - SDK instance
    endpoint: str,
    before_commit: Callable[[], None] | None = None,
) -> Iterator[None]:
    """Scope one commit POST to this SDK instance, preserving its session factory.

    A bearer-token refresh may occur first. Neither authentication nor commit
    requests may redirect or retry while this boundary is active. Other SDK
    operations keep their existing session behavior. The callback must finish
    saving its receipt before the first commit POST can enter Requests.
    """
    name = "_new_session"
    original = getattr(api, name)
    had_override = name in vars(api)
    issued = False
    lock = threading.Lock()

    def claim() -> None:
        nonlocal issued
        with lock:
            if issued:
                raise GPhotosError("SDK attempted more than one commit POST")
            issued = True
            if before_commit is not None:
                before_commit()

    def session() -> _CommitSession:
        return _CommitSession(original(), endpoint, claim)

    setattr(api, name, session)
    try:
        yield
    finally:
        if had_override:
            setattr(api, name, original)
        else:
            delattr(api, name)
