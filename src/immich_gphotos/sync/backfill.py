import json
import threading
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta

from immich_gphotos.clock import Clock, SystemClock
from immich_gphotos.config import Settings
from immich_gphotos.immich.protocol import ImmichClient, ImmichError
from immich_gphotos.models import Priority
from immich_gphotos.store.assets import AssetRepo
from immich_gphotos.store.kv import CursorRepo

BACKFILL_CURSOR = "backfill"
FULL_RECONCILE_INTERVAL = timedelta(days=7)
MANIFEST_INTERVAL = timedelta(days=1)
MANIFEST_BATCH = 100


class StalledPaginationError(Exception):
    """Raised when Immich returns a next_page that fails to advance.

    A repeated or regressed page number would otherwise make a slice re-walk the
    same page forever instead of making progress through the library.
    """


@dataclass(frozen=True)
class BackfillProgress:
    page: int = 0
    scanned: int = 0
    enqueued: int = 0
    done: bool = True
    unreadable: int = 0


class BackfillJob:
    """Walks the whole library once, at the lowest priority.

    Runs in slices so a library of any size never blocks the event path: a photo
    taken today is claimed before eighteen thousand from 2014.
    """

    def __init__(
        self,
        immich: ImmichClient,
        assets: AssetRepo,
        cursors: CursorRepo,
        settings: Settings,
        clock: Clock | None = None,
    ) -> None:
        self._immich = immich
        self._assets = assets
        self._cursors = cursors
        self._settings = settings
        self._clock = clock or SystemClock()
        self._lock = threading.RLock()

    def is_running(self) -> bool:
        return self._cursors.get(BACKFILL_CURSOR) is not None

    def start(self, *, manifest_only: bool = False) -> None:
        with self._lock:
            self._start(manifest_only=manifest_only)

    def _start(self, *, manifest_only: bool) -> None:
        manifest = sorted(self._immich.inventory_asset_ids())
        self._cursors.set("backfill_manifest", json.dumps(manifest))
        self._cursors.set("backfill_errors", "{}")
        self._cursors.set("backfill_id", str(uuid.uuid4()))
        self._cursors.set("backfill_started_at", self._clock.now().isoformat())
        self._cursors.set("backfill_mode", "manifest" if manifest_only else "full")
        self._cursors.delete("backfill_missing")
        self._cursors.set(BACKFILL_CURSOR, "manifest" if manifest_only else "1")

    def start_if_due(self, now: datetime) -> None:
        with self._lock:
            self._start_if_due(now)

    def _start_if_due(self, now: datetime) -> None:
        if self.is_running():
            return
        full = self._cursors.get("backfill_completed_at")
        manifest = self._cursors.get("manifest_completed_at")
        # Periodic audits start only after the user has enabled the first backfill.
        counts = self._assets.counts_by_state()
        if (
            full
            and now - datetime.fromisoformat(full) >= FULL_RECONCILE_INTERVAL
            and not counts.get("pending")
            and not counts.get("uploading")
        ):
            self.start()
        elif manifest and now - datetime.fromisoformat(manifest) >= MANIFEST_INTERVAL:
            self.start(manifest_only=True)

    def reset(self) -> None:
        with self._lock:
            for name in ("backfill_missing", "backfill_completed_at", "manifest_completed_at"):
                self._cursors.delete(name)
            self._cursors.delete(BACKFILL_CURSOR)

    def run_slice(self, pages: int = 1) -> BackfillProgress:
        with self._lock:
            return self._run_slice(pages)

    def _run_slice(self, pages: int) -> BackfillProgress:
        raw = self._cursors.get(BACKFILL_CURSOR)
        if not raw:
            return BackfillProgress()

        if self._cursors.get("backfill_id") is None:
            # Older cursors have no per-pass markers; the manifest recovers unmarked pages.
            self._cursors.set("backfill_id", str(uuid.uuid4()))
            self._cursors.set("backfill_started_at", self._clock.now().isoformat())
            self._cursors.set("backfill_mode", "full")
        if raw == "manifest":
            return self._reconcile_manifest()

        page = int(raw)
        scanned = enqueued = 0

        for _ in range(pages):
            requested_page = page
            result = self._immich.search_assets(
                updated_after=None,
                page=page,
                size=self._settings.reconcile_page_size,
                updated_before=datetime.fromisoformat(self._cursors.get("backfill_started_at")),
            )
            for asset in result.assets:
                scanned += 1
                if self._assets.upsert_pending(
                    asset, Priority.BACKFILL, scan_id=self._cursors.get("backfill_id"), audit=True
                ):
                    enqueued += 1
            if result.next_page is None:
                self._cursors.set(BACKFILL_CURSOR, "manifest")
                check = self._reconcile_manifest()
                return BackfillProgress(
                    page, scanned + check.scanned, enqueued + check.enqueued, check.done, check.unreadable
                )
            page = result.next_page
            if page <= requested_page:
                raise StalledPaginationError(
                    f"backfill pagination did not advance: page {requested_page} was"
                    f" followed by next_page {page}"
                )

        self._cursors.set(BACKFILL_CURSOR, str(page))
        return BackfillProgress(page=page, scanned=scanned, enqueued=enqueued, done=False)

    def _reconcile_manifest(self) -> BackfillProgress:
        raw = self._cursors.get("backfill_missing")
        errors = json.loads(self._cursors.get("backfill_errors") or "{}")
        manifest_only = self._cursors.get("backfill_mode") == "manifest"
        scan_id = self._cursors.get("backfill_id")
        if raw is None:
            current = self._immich.inventory_asset_ids()
            initial = set(json.loads(self._cursors.get("backfill_manifest") or "[]"))
            self._cursors.set("backfill_manifest", json.dumps(sorted(current)))
            seen = self._assets.inventory_ids(None if manifest_only else scan_id)
            missing = sorted((current | initial) - seen - errors.keys())
        else:
            missing = json.loads(raw)
        scanned = enqueued = 0
        batch = min(MANIFEST_BATCH, self._settings.reconcile_page_size)
        for asset_id in missing[:batch]:
            try:
                asset = self._immich.get_asset(asset_id)
            except ImmichError as exc:
                if exc.status not in (403, 404):
                    raise
                errors[asset_id] = exc.status
                continue
            scanned += 1
            enqueued += self._assets.upsert_pending(
                asset,
                Priority.BACKFILL,
                scan_id=scan_id,
                audit=not manifest_only,
            )
        self._cursors.set("backfill_errors", json.dumps(errors))
        remaining = missing[batch:]
        if remaining:
            self._cursors.set("backfill_missing", json.dumps(remaining))
        elif missing:
            # Re-read the ID set after filling gaps; imports may still be arriving.
            self._cursors.delete("backfill_missing")
        else:
            now = self._clock.now().isoformat()
            self._cursors.set("manifest_completed_at", now)
            if not manifest_only:
                self._cursors.set("backfill_completed_at", now)
            self._cursors.delete("backfill_missing")
            self._cursors.delete(BACKFILL_CURSOR)
        return BackfillProgress(
            scanned=scanned, enqueued=enqueued, done=not self.is_running(), unreadable=len(errors)
        )
