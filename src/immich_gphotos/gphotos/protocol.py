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


class GooglePhotosClient(Protocol):
    def exists(self, checksum: str) -> str | None: ...
    def upload(self, path: Path, *, checksum: str, filename: str) -> str: ...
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
