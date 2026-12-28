import json
import sqlite3
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import datetime, timedelta

from immich_gphotos.clock import Clock
from immich_gphotos.logging import Redactor
from immich_gphotos.models import (
    ALBUM_EXCLUDED_REASON,
    ASSET_EXCLUDED_REASON,
    Asset,
    AssetState,
    CommitPhase,
    ErrorClass,
    Outcome,
    PendingCommitSourceChangedError,
    Priority,
    StoredAsset,
)


def _row_to_stored(row: sqlite3.Row) -> StoredAsset:
    asset = Asset(
        immich_id=row["immich_id"],
        checksum=row["checksum"],
        filename=row["filename"],
        type=row["type"],
        size_bytes=row["size_bytes"],
        immich_updated_at=row["immich_updated_at"],
        taken_at=row["taken_at"],
        live_photo_video_id=row["live_photo_video_id"],
        original_path=row["original_path"],
        visibility=row["visibility"],
        is_offline=bool(row["is_offline"]),
        is_trashed=bool(row["is_trashed"]),
        tags=tuple(json.loads(row["tags"])),
    )
    return StoredAsset(
        asset=asset,
        state=AssetState(row["state"]),
        outcome=Outcome(row["outcome"]) if row["outcome"] else None,
        media_key=row["media_key"],
        priority=Priority(row["priority"]),
        attempts=row["attempts"],
        next_attempt_at=row["next_attempt_at"],
        error_class=ErrorClass(row["error_class"]) if row["error_class"] else None,
        last_error=row["last_error"],
        ineligible_reason=row["ineligible_reason"],
        revision=row["revision"],
        motion_checksum=row["motion_checksum"],
        commit_started_at=row["commit_started_at"],
        commit_phase=CommitPhase(row["commit_phase"]) if row["commit_phase"] else None,
        verified_at=row["verified_at"],
        content_checksum=row["content_checksum"],
        motion_source_checksum=row["motion_source_checksum"],
    )


class AssetRepo:
    """The asset table is also the work queue."""

    def __init__(self, conn: sqlite3.Connection, clock: Clock, redactor: Redactor | None = None) -> None:
        self._conn = conn
        self._clock = clock
        # Defaults to a secret-less Redactor: it still scrubs the auth_data
        # shape by pattern, so persisted error text is never worse off even
        # when a caller (tests, older call sites) does not wire one in.
        self._redactor = redactor if redactor is not None else Redactor(())

    def upsert_pending(
        self,
        asset: Asset,
        priority: Priority,
        *,
        scan_id: str | None = None,
        audit: bool = False,
    ) -> bool:
        """Refresh source metadata and enqueue new, changed, or explicitly audited assets.

        A full scan audits each terminal row once. Ordinary overlapping discovery
        preserves terminal receipts and promotes, never demotes, queued priorities.
        """
        now = self._clock.now().isoformat()
        with self._conn.lock:
            previous = self._conn.execute(
                "SELECT * FROM asset WHERE immich_id = ?", (asset.immich_id,)
            ).fetchone()
            if (
                previous
                and previous["immich_updated_at"]
                and asset.immich_updated_at
                and datetime.fromisoformat(asset.immich_updated_at)
                < datetime.fromisoformat(previous["immich_updated_at"])
            ):
                return False
            if audit:
                self._conn.execute(
                    "UPDATE asset SET state = ?, verified_at = NULL, attempts = 0, next_attempt_at = NULL,"
                    " error_class = NULL, last_error = NULL, ineligible_reason = NULL, priority = ?"
                    " WHERE immich_id = ? AND state IN (?,?,?)"
                    " AND (? IS NULL OR last_backfill_id IS NOT ?)",
                    (
                        AssetState.PENDING.value,
                        int(priority),
                        asset.immich_id,
                        AssetState.SYNCED.value,
                        AssetState.FAILED.value,
                        AssetState.INELIGIBLE.value,
                        scan_id,
                        scan_id,
                    ),
                )
            self._conn.execute(
                "UPDATE asset SET state = ?, revision = revision + 1, ineligible_reason = NULL"
                " WHERE immich_id = ? AND state = ? AND (visibility != ? OR is_offline != ?"
                " OR is_trashed != ?)",
                (
                    AssetState.PENDING.value,
                    asset.immich_id,
                    AssetState.INELIGIBLE.value,
                    asset.visibility,
                    asset.is_offline,
                    asset.is_trashed,
                ),
            )
            old = _row_to_stored(previous).asset if previous else None
            path_version_changed = bool(
                old
                and (old.has_path_checksum or asset.has_path_checksum)
                and (
                    old.immich_updated_at != asset.immich_updated_at
                    or old.size_bytes != asset.size_bytes
                    or old.original_path != asset.original_path
                )
            )
            checksum_changed = bool(old and old.checksum != asset.checksum)
            pairing_changed = bool(old and old.live_photo_video_id != asset.live_photo_video_id)
            # A path or metadata change requires rehashing, but is not proof that
            # the bytes changed. Retain old content identity and ambiguous commit
            # receipts until record_content_checksums can compare actual bytes.
            known_content_changed = bool(
                checksum_changed and not old.has_path_checksum and not asset.has_path_checksum
            )
            # Relinking a companion is not evidence of changed bytes. Preserve
            # commit identity until the current originals can be compared.
            self._conn.execute(
                "UPDATE asset SET state = ?, revision = revision + 1,"
                " media_key = CASE WHEN ? THEN NULL ELSE media_key END,"
                " content_checksum = CASE WHEN ? THEN NULL ELSE content_checksum END,"
                " motion_checksum = CASE WHEN ? THEN NULL ELSE motion_checksum END,"
                " motion_source_checksum = CASE WHEN ? THEN NULL ELSE motion_source_checksum END,"
                " commit_started_at = CASE WHEN ? THEN NULL ELSE commit_started_at END,"
                " commit_phase = CASE WHEN ? THEN NULL ELSE commit_phase END, verified_at = NULL,"
                " outcome = NULL, synced_at = NULL, attempts = 0, next_attempt_at = NULL,"
                " error_class = NULL, last_error = NULL, ineligible_reason = NULL"
                " WHERE immich_id = ? AND ?",
                (
                    AssetState.PENDING.value,
                    known_content_changed,
                    known_content_changed,
                    known_content_changed,
                    known_content_changed,
                    known_content_changed,
                    known_content_changed,
                    asset.immich_id,
                    checksum_changed or pairing_changed or (path_version_changed and not asset.is_trashed),
                ),
            )
            # Hidden motion assets can change without changing their parent's checksum.
            self._conn.execute(
                "UPDATE asset SET state = ?, revision = revision + 1,"
                " motion_source_checksum = ?, verified_at = NULL,"
                " outcome = NULL, synced_at = NULL, attempts = 0, next_attempt_at = NULL,"
                " error_class = NULL, last_error = NULL"
                " WHERE live_photo_video_id = ? AND motion_checksum IS NOT NULL"
                " AND (COALESCE(motion_source_checksum, motion_checksum) != ? OR ?)",
                (
                    AssetState.PENDING.value,
                    asset.checksum,
                    asset.immich_id,
                    asset.checksum,
                    path_version_changed,
                ),
            )
            row = self._conn.execute(
                "INSERT INTO asset (immich_id, checksum, filename, type, size_bytes,"
                " immich_updated_at, taken_at, original_path, visibility, is_offline, is_trashed,"
                " tags, state, priority, first_seen_at, live_photo_video_id, last_backfill_id)"
                " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
                " ON CONFLICT(immich_id) DO UPDATE SET"
                "  state = CASE"
                "    WHEN state = ? AND ineligible_reason IN (?,?) THEN ?"
                "    ELSE state"
                "  END,"
                "  priority = CASE"
                "    WHEN state = ? THEN priority"
                "    WHEN state = ? AND ineligible_reason NOT IN (?,?) THEN priority"
                "    ELSE MIN(priority, excluded.priority)"
                "  END,"
                "  ineligible_reason = CASE"
                "    WHEN state = ? AND ineligible_reason IN (?,?) THEN NULL"
                "    ELSE ineligible_reason"
                "  END,"
                "  is_trashed = excluded.is_trashed,"
                "  checksum = excluded.checksum,"
                "  filename = excluded.filename,"
                "  type = excluded.type,"
                "  size_bytes = excluded.size_bytes,"
                "  original_path = excluded.original_path,"
                "  live_photo_video_id = excluded.live_photo_video_id,"
                "  last_backfill_id = COALESCE(excluded.last_backfill_id, last_backfill_id),"
                "  taken_at = excluded.taken_at,"
                "  visibility = excluded.visibility,"
                "  immich_updated_at = excluded.immich_updated_at,"
                "  is_offline = excluded.is_offline,"
                "  tags = excluded.tags"
                " RETURNING state",
                (
                    asset.immich_id,
                    asset.checksum,
                    asset.filename,
                    asset.type,
                    asset.size_bytes,
                    asset.immich_updated_at,
                    asset.taken_at,
                    asset.original_path,
                    asset.visibility,
                    int(asset.is_offline),
                    int(asset.is_trashed),
                    json.dumps(list(asset.tags)),
                    AssetState.PENDING.value,
                    int(priority),
                    now,
                    asset.live_photo_video_id,
                    scan_id,
                    # Reconsider mutable policy exclusions during discovery.
                    AssetState.INELIGIBLE.value,
                    ALBUM_EXCLUDED_REASON,
                    ASSET_EXCLUDED_REASON,
                    AssetState.PENDING.value,
                    # priority CASE: SYNCED keeps its priority unconditionally;
                    # INELIGIBLE keeps it only for a genuinely terminal reason.
                    # A reopened policy-excluded row falls through to the
                    # MIN(...) branch like any other non-terminal row.
                    AssetState.SYNCED.value,
                    AssetState.INELIGIBLE.value,
                    ALBUM_EXCLUDED_REASON,
                    ASSET_EXCLUDED_REASON,
                    # ineligible_reason CASE: clear it along with the reopen
                    # above, so a row back in PENDING does not keep showing a
                    # stale reason it no longer has.
                    AssetState.INELIGIBLE.value,
                    ALBUM_EXCLUDED_REASON,
                    ASSET_EXCLUDED_REASON,
                ),
            ).fetchone()
        return not AssetState(row["state"]).is_terminal()

    def claim_next(self, limit: int = 1) -> list[StoredAsset]:
        now = self._clock.now().isoformat()
        with self._conn.lock:
            rows = self._conn.execute(
                "UPDATE asset SET state = ?, claimed_at = ?, bandwidth_deferred_at = NULL"
                " WHERE immich_id IN ("
                "  SELECT immich_id FROM asset WHERE state = ?"
                "   AND (next_attempt_at IS NULL OR next_attempt_at <= ?)"
                "   ORDER BY priority ASC, first_seen_at ASC LIMIT ?"
                ") RETURNING *",
                (AssetState.UPLOADING.value, now, AssetState.PENDING.value, now, limit),
            ).fetchall()
        return [_row_to_stored(r) for r in rows]

    def mark_synced(
        self,
        immich_id: str,
        media_key: str,
        outcome: Outcome,
        *,
        expected_revision: int | None = None,
        motion_checksum: str | None = None,
        content_checksum: str | None = None,
        verified: bool = False,
    ) -> bool:
        with self._conn.lock:
            return (
                self._conn.execute(
                    "UPDATE asset SET state = ?, outcome = ?, media_key = ?, synced_at = ?,"
                    " motion_checksum = ?, content_checksum = COALESCE(?, content_checksum),"
                    " verified_at = ?, commit_started_at = NULL, commit_phase = NULL,"
                    " error_class = NULL, last_error = NULL, claimed_at = NULL WHERE immich_id = ?"
                    " AND (? IS NULL OR revision = ?)",
                    (
                        AssetState.SYNCED.value,
                        outcome.value,
                        media_key,
                        self._clock.now().isoformat(),
                        motion_checksum,
                        content_checksum,
                        self._clock.now().isoformat() if verified else None,
                        immich_id,
                        expected_revision,
                        expected_revision,
                    ),
                ).rowcount
                == 1
            )

    def record_content_checksums(
        self,
        stored: StoredAsset,
        checksum: str,
        *,
        motion_checksum: str | None = None,
        motion_source_checksum: str | None = None,
    ) -> StoredAsset | None:
        """Keep source identity separate from Google content identity.

        A changed path or metadata timestamp need not mean changed bytes. Only
        actual changed still content retires the previous Google key/commit receipt.
        A still-only commit survives motion changes. Unresolved native commits
        retain their original motion identity and wait for review if it changes.
        The revision guard prevents a slow download from replacing newer work.
        """
        still_changed = "(content_checksum IS NOT NULL AND content_checksum != ?)"
        changed = still_changed + " OR (motion_checksum IS NOT NULL AND motion_checksum IS NOT ?)"
        with self._conn.lock:
            previous = self._conn.execute(
                "SELECT content_checksum, motion_checksum, commit_started_at, commit_phase"
                " FROM asset WHERE immich_id = ? AND revision = ? AND state = ?",
                (stored.asset.immich_id, stored.revision, AssetState.UPLOADING.value),
            ).fetchone()
            if previous is None:
                return None
            new_still = previous["content_checksum"] is not None and previous["content_checksum"] != checksum
            new_motion = (
                previous["motion_checksum"] is not None and previous["motion_checksum"] != motion_checksum
            )
            if (
                previous["commit_started_at"] is not None
                and previous["commit_phase"] in (None, CommitPhase.LIVE_PHOTO.value)
                and new_motion
                and not new_still
            ):
                raise PendingCommitSourceChangedError(
                    "Motion changed while a previous Live Photo commit is unresolved; review required"
                )
            row = self._conn.execute(
                "UPDATE asset SET"
                " media_key = CASE WHEN content_checksum IS NOT NULL AND content_checksum != ?"
                " THEN NULL ELSE media_key END,"
                f" commit_started_at = CASE WHEN {still_changed} THEN NULL ELSE commit_started_at END,"
                f" commit_phase = CASE WHEN {still_changed} THEN NULL ELSE commit_phase END,"
                f" verified_at = CASE WHEN {changed} THEN NULL ELSE verified_at END,"
                " content_checksum = ?, motion_checksum = ?, motion_source_checksum = ?"
                " WHERE immich_id = ? AND revision = ? AND state = ? RETURNING *",
                (
                    checksum,
                    checksum,
                    checksum,
                    checksum,
                    motion_checksum,
                    checksum,
                    motion_checksum,
                    motion_source_checksum,
                    stored.asset.immich_id,
                    stored.revision,
                    AssetState.UPLOADING.value,
                ),
            ).fetchone()
        return _row_to_stored(row) if row else None

    @contextmanager
    def _durable_write(self) -> Iterator[None]:
        """Sync a receipt before an external side effect, then restore the setting.

        WAL/NORMAL survives a process restart but can lose recent transactions
        after an OS crash. Intent and presence witnesses need WAL/FULL before
        Google work continues. The connection lock also excludes other users
        while its connection-local setting changes.
        """
        with self._conn.lock:
            if self._conn.in_transaction:
                raise RuntimeError("Upload receipts require an autocommit connection")
            if self._conn.execute("PRAGMA journal_mode").fetchone()[0].lower() != "wal":
                raise RuntimeError("Upload receipts require WAL mode")
            previous = self._conn.execute("PRAGMA synchronous").fetchone()[0]
            if previous not in (0, 1, 2, 3):
                raise RuntimeError("Unknown SQLite synchronization setting")
            try:
                if previous < 2:
                    self._conn.execute("PRAGMA synchronous=FULL")
                if self._conn.execute("PRAGMA synchronous").fetchone()[0] < 2:
                    raise RuntimeError("SQLite receipt synchronization unavailable")
                yield
            finally:
                if previous < 2:
                    self._conn.execute(f"PRAGMA synchronous={previous}")

    def takeout_video_digest(self, stored: StoredAsset, key: str) -> str | None:
        """Only an explicit Takeout verification creates this optional evidence table."""
        asset = stored.asset
        if (
            asset.type != "VIDEO"
            or stored.media_key != key
            or stored.commit_started_at
            or stored.commit_phase
            or asset.live_photo_video_id
            or self.is_live_photo_motion(asset.immich_id)
        ):
            return None
        with self._conn.lock:
            if not self._conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='takeout_video'"
            ).fetchone():
                return None
            proof = self._conn.execute(
                "SELECT sha256 FROM takeout_video WHERE immich_id=? AND revision=? "
                "AND media_key=? AND checksum=? AND size_bytes=?",
                (asset.immich_id, stored.revision, key, stored.google_checksum, asset.size_bytes),
            ).fetchone()
            return proof[0] if proof else None

    def record_existing_key(self, stored: StoredAsset, media_key: str) -> bool:
        """Retain a presence witness if verification fails, without inventing a commit.

        Preserve any earlier receipt; a fresh lookup may return another key for
        the same content, but only successful verification may replace it.
        """
        with self._durable_write():
            return (
                self._conn.execute(
                    "UPDATE asset SET media_key = COALESCE(media_key, ?)"
                    " WHERE immich_id = ? AND revision = ? AND state = ?",
                    (media_key, stored.asset.immich_id, stored.revision, AssetState.UPLOADING.value),
                ).rowcount
                == 1
            )

    def mark_commit_started(
        self,
        stored: StoredAsset,
        motion_checksum: str | None,
        media_key: str | None,
        *,
        phase: CommitPhase | None = None,
    ) -> bool:
        phase = phase or (CommitPhase.LIVE_PHOTO if motion_checksum else CommitPhase.ORIGINAL)
        with self._durable_write():
            return (
                self._conn.execute(
                    "UPDATE asset SET commit_started_at = ?, commit_phase = ?,"
                    " motion_checksum = ?, media_key = ?"
                    " WHERE immich_id = ? AND revision = ? AND commit_started_at IS NULL AND state = ?"
                    " AND (media_key IS NULL OR media_key IS ?)",
                    (
                        self._clock.now().isoformat(),
                        phase.value,
                        motion_checksum,
                        media_key,
                        stored.asset.immich_id,
                        stored.revision,
                        AssetState.UPLOADING.value,
                        media_key,
                    ),
                ).rowcount
                == 1
            )

    def mark_uploaded(self, stored: StoredAsset, media_key: str) -> None:
        with self._conn.lock:
            self._conn.execute(
                "UPDATE asset SET media_key = ?, commit_started_at = COALESCE(commit_started_at, ?)"
                " WHERE immich_id = ? AND revision = ?",
                (media_key, self._clock.now().isoformat(), stored.asset.immich_id, stored.revision),
            )

    def clear_rejected_commit(self, stored: StoredAsset) -> None:
        with self._conn.lock:
            self._conn.execute(
                "UPDATE asset SET commit_started_at = NULL, commit_phase = NULL"
                " WHERE immich_id = ? AND revision = ?",
                (stored.asset.immich_id, stored.revision),
            )

    def finish_verified_still_commit(self, stored: StoredAsset, media_key: str) -> bool:
        """Advance a verified standalone still to native pairing without losing its receipt."""
        with self._durable_write():
            return (
                self._conn.execute(
                    "UPDATE asset SET media_key = ?, commit_started_at = NULL, commit_phase = NULL"
                    " WHERE immich_id = ? AND revision = ? AND state = ?"
                    " AND commit_started_at IS NOT NULL"
                    " AND (commit_phase = ? OR (commit_phase = ? AND live_photo_video_id IS NOT NULL))"
                    " AND (media_key IS NULL OR media_key IS ?)",
                    (
                        media_key,
                        stored.asset.immich_id,
                        stored.revision,
                        AssetState.UPLOADING.value,
                        CommitPhase.LIVE_PHOTO_STILL.value,
                        CommitPhase.ORIGINAL.value,
                        media_key,
                    ),
                ).rowcount
                == 1
            )

    def mark_ineligible(self, immich_id: str, reason: str, *, expected_revision: int | None = None) -> None:
        with self._conn.lock:
            self._conn.execute(
                "UPDATE asset SET state = ?, ineligible_reason = ?, claimed_at = NULL WHERE immich_id = ?"
                " AND (? IS NULL OR revision = ?)",
                (AssetState.INELIGIBLE.value, reason, immich_id, expected_revision, expected_revision),
            )

    def mark_retry(
        self,
        immich_id: str,
        error_class: ErrorClass,
        message: str,
        next_attempt_at: datetime,
        *,
        expected_revision: int | None = None,
    ) -> None:
        message = self._redactor.scrub(message)
        with self._conn.lock:
            self._conn.execute(
                "UPDATE asset SET state = ?, attempts = attempts + 1, next_attempt_at = ?,"
                " error_class = ?, last_error = ?, claimed_at = NULL WHERE immich_id = ?"
                " AND (? IS NULL OR revision = ?)",
                (
                    AssetState.PENDING.value,
                    next_attempt_at.isoformat(),
                    error_class.value,
                    message[:500],
                    immich_id,
                    expected_revision,
                    expected_revision,
                ),
            )

    def requeue(
        self, immich_id: str, next_attempt_at: datetime, *, expected_revision: int | None = None
    ) -> None:
        """Return a row to pending WITHOUT counting an attempt.

        Used when the failure belongs to the account rather than the asset, so a
        long credential outage cannot quarantine the whole library.
        """
        with self._conn.lock:
            self._conn.execute(
                "UPDATE asset SET state = ?, next_attempt_at = ?, claimed_at = NULL WHERE immich_id = ?"
                " AND (? IS NULL OR revision = ?)",
                (
                    AssetState.PENDING.value,
                    next_attempt_at.isoformat(),
                    immich_id,
                    expected_revision,
                    expected_revision,
                ),
            )

    def defer_for_bandwidth(
        self,
        immich_id: str,
        next_attempt_at: datetime,
        *,
        expected_revision: int | None = None,
    ) -> None:
        """Requeue a row whose upload wait was too long to sleep out inline,
        marking the deadline as derived from the bandwidth cap.

        Same as `requeue` (no attempt counted -- a cap the user configured is
        not the asset's fault) plus the marker. The marker is what lets a
        later cap change release exactly these rows: `next_attempt_at` alone
        cannot be told apart from a failure backoff, a halt retry or a
        schedule-window defer, and blanket-clearing those would defeat the
        backoff and re-hammer a failing remote. It is cleared again by
        `claim_next` the moment the row is picked up, so it only ever marks a
        row that is genuinely still parked on a cap-derived deadline.
        """
        with self._conn.lock:
            self._conn.execute(
                "UPDATE asset SET state = ?, next_attempt_at = ?, bandwidth_deferred_at = ?,"
                " claimed_at = NULL WHERE immich_id = ? AND (? IS NULL OR revision = ?)",
                (
                    AssetState.PENDING.value,
                    next_attempt_at.isoformat(),
                    self._clock.now().isoformat(),
                    immich_id,
                    expected_revision,
                    expected_revision,
                ),
            )

    def release_bandwidth_deferrals(self) -> int:
        """Make every row parked on a cap-derived deadline claimable again.

        Called when the bandwidth cap setting changes (including being
        cleared), because those deadlines were arithmetic against the *old*
        cap: nothing else ever revisits them, so a user who raises or removes
        a cap would otherwise keep waiting out the old one -- days or weeks
        for a large backlog -- with no way to fix it short of editing the
        database by hand. The bucket is rebuilt with the graph, so the
        released rows are simply re-metered against the new cap (or not
        metered at all, if it was cleared) on their next claim.

        Only rows carrying the `bandwidth_deferred_at` marker are touched, so
        failure backoffs, halt retries and schedule-window defers keep their
        deadlines. Returns how many rows were released.
        """
        with self._conn.lock:
            cur = self._conn.execute(
                "UPDATE asset SET next_attempt_at = NULL, bandwidth_deferred_at = NULL"
                " WHERE state = ? AND bandwidth_deferred_at IS NOT NULL",
                (AssetState.PENDING.value,),
            )
            return cur.rowcount

    def mark_failed(
        self,
        immich_id: str,
        error_class: ErrorClass,
        message: str,
        *,
        expected_revision: int | None = None,
    ) -> None:
        message = self._redactor.scrub(message)
        with self._conn.lock:
            self._conn.execute(
                "UPDATE asset SET state = ?, attempts = attempts + 1, error_class = ?,"
                " last_error = ?, claimed_at = NULL WHERE immich_id = ? AND (? IS NULL OR revision = ?)",
                (
                    AssetState.FAILED.value,
                    error_class.value,
                    message[:500],
                    immich_id,
                    expected_revision,
                    expected_revision,
                ),
            )

    def get(self, immich_id: str) -> StoredAsset | None:
        with self._conn.lock:
            row = self._conn.execute("SELECT * FROM asset WHERE immich_id = ?", (immich_id,)).fetchone()
        return _row_to_stored(row) if row else None

    def counts_by_state(self) -> dict[str, int]:
        with self._conn.lock:
            rows = self._conn.execute("SELECT state, COUNT(*) AS n FROM asset GROUP BY state").fetchall()
        return {r["state"]: r["n"] for r in rows}

    def media_key_for_checksum(self, checksum: str) -> str | None:
        with self._conn.lock:
            rows = self._conn.execute(
                "SELECT * FROM asset WHERE (content_checksum = ? OR checksum = ?) AND media_key IS NOT NULL",
                (checksum, checksum),
            ).fetchall()
        return next(
            (row["media_key"] for row in rows if _row_to_stored(row).google_checksum == checksum), None
        )

    def is_live_photo_motion(self, immich_id: str) -> bool:
        with self._conn.lock:
            return (
                self._conn.execute(
                    "SELECT 1 FROM asset WHERE live_photo_video_id = ? LIMIT 1", (immich_id,)
                ).fetchone()
                is not None
            )

    def inventory_ids(self, scan_id: str | None = None) -> set[str]:
        with self._conn.lock:
            rows = self._conn.execute(
                "SELECT immich_id FROM asset WHERE ? IS NULL OR last_backfill_id = ?", (scan_id, scan_id)
            ).fetchall()
        return {row["immich_id"] for row in rows}

    def coverage(self) -> dict[str, int]:
        with self._conn.lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS synced, COUNT(verified_at) AS verified,"
                " SUM(CASE WHEN verified_at IS NOT NULL AND live_photo_video_id IS NOT NULL"
                " THEN 1 ELSE 0 END)"
                " AS live_photos FROM asset WHERE state = ?",
                (AssetState.SYNCED.value,),
            ).fetchone()
        return {
            "verified_originals": row["verified"],
            "catalog_only": row["synced"] - row["verified"],
            "verified_live_photos": row["live_photos"] or 0,
        }

    def synced_count(self) -> int:
        with self._conn.lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS n FROM asset WHERE state = ?", (AssetState.SYNCED.value,)
            ).fetchone()
        return row["n"]

    def trashed_synced(self) -> list[StoredAsset]:
        with self._conn.lock:
            rows = self._conn.execute(
                "SELECT * FROM asset WHERE state = ? AND is_trashed = 1 AND media_key IS NOT NULL",
                (AssetState.SYNCED.value,),
            ).fetchall()
        return [_row_to_stored(r) for r in rows]

    def mark_deleted(self, ids: Sequence[str]) -> None:
        """Terminal, but keeps the media key so a re-added asset resolves instantly."""
        with self._conn.lock:
            self._conn.executemany(
                "UPDATE asset SET state = ?, ineligible_reason = 'deleted_from_immich' WHERE immich_id = ?",
                [(AssetState.INELIGIBLE.value, i) for i in ids],
            )

    def failures(self, limit: int = 200) -> list[StoredAsset]:
        with self._conn.lock:
            rows = self._conn.execute(
                "SELECT * FROM asset WHERE state = ? ORDER BY first_seen_at DESC LIMIT ?",
                (AssetState.FAILED.value, limit),
            ).fetchall()
        return [_row_to_stored(r) for r in rows]

    def retry_now(self, immich_id: str) -> bool:
        """Recheck a failed row without discarding an uncertain external commit."""
        with self._conn.lock:
            cur = self._conn.execute(
                "UPDATE asset SET state = ?, attempts = 0, next_attempt_at = NULL,"
                " error_class = NULL, last_error = NULL"
                " WHERE immich_id = ? AND state = ?",
                (AssetState.PENDING.value, immich_id, AssetState.FAILED.value),
            )
            return cur.rowcount > 0

    def requeue_stale_uploading(self, older_than: timedelta) -> int:
        """Recover rows a crash left claimed."""
        cutoff = (self._clock.now() - older_than).isoformat()
        with self._conn.lock:
            cur = self._conn.execute(
                "UPDATE asset SET state = ?, claimed_at = NULL"
                " WHERE state = ? AND claimed_at IS NOT NULL AND claimed_at <= ?",
                (AssetState.PENDING.value, AssetState.UPLOADING.value, cutoff),
            )
            return cur.rowcount
