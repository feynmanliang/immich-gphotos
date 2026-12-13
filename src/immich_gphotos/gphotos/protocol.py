from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Protocol

from immich_gphotos.models import ErrorClass


class GPhotosError(Exception):
    def __init__(self, message: str, error_class: ErrorClass = ErrorClass.UNKNOWN) -> None:
        super().__init__(message)
        self.error_class = error_class


class CommitRejectedError(GPhotosError):
    """Google explicitly rejected the commit, so retrying cannot duplicate it."""


def validate_lookup_result(media_key: object) -> str | None:
    """Only an explicit absence result may permit an upload."""
    if media_key is None:
        return None
    # The SDK's untyped protobuf decoder can return falsey malformed values.
    # Never let those become a missing-item decision in either upload path.
    if (
        not isinstance(media_key, str)
        or not media_key
        or any(character.isspace() or not character.isprintable() for character in media_key)
    ):
        raise GPhotosError("hash lookup returned an invalid media key; upload skipped", ErrorClass.UNKNOWN)
    return media_key


class GooglePhotosClient(Protocol):
    def exists(self, checksum: str) -> str | None: ...
    def upload(
        self,
        path: Path,
        *,
        checksum: str,
        filename: str,
        before_commit: Callable[[], None] | None = None,
    ) -> str: ...
    def verify_original(self, media_key: str, *, checksum: str, size: int) -> None: ...
    def upload_live_photo(
        self,
        still: Path,
        motion: Path,
        *,
        checksum: str,
        motion_checksum: str,
        filename: str,
        motion_filename: str,
        existing_key: str | None = None,
        before_commit: Callable[[], None] | None = None,
    ) -> str: ...
    def verify_live_photo(
        self,
        media_key: str,
        *,
        checksum: str,
        motion_checksum: str,
        size: int,
        motion_size: int,
    ) -> bool: ...
    def create_album(self, name: str, media_keys: Sequence[str]) -> str: ...
    def add_to_album(self, album_id: str, media_keys: Sequence[str]) -> None: ...
    def trash(self, checksums: Sequence[str]) -> None: ...
