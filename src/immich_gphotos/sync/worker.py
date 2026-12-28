import hashlib
import logging
import threading
import time
from collections.abc import Callable
from contextlib import AbstractContextManager, ExitStack, nullcontext
from dataclasses import dataclass, replace
from datetime import timedelta
from pathlib import Path
from typing import Any

from immich_gphotos.checksum import normalize_checksum
from immich_gphotos.clock import Clock
from immich_gphotos.config import Filters, RetryPolicy
from immich_gphotos.gphotos.live_photos import PrepareDownloadNotFound, verify_source
from immich_gphotos.gphotos.protocol import CommitRejectedError, GooglePhotosClient, GPhotosError
from immich_gphotos.immich.protocol import ImmichError
from immich_gphotos.models import (
    ASSET_EXCLUDED_REASON,
    Asset,
    AssetState,
    CommitPhase,
    ErrorClass,
    Outcome,
    PendingCommitSourceChangedError,
    StoredAsset,
)
from immich_gphotos.store.assets import AssetRepo
from immich_gphotos.sync.backoff import next_delay, should_quarantine
from immich_gphotos.sync.bytes import ByteResolver, contains_motion
from immich_gphotos.sync.eligibility import check_eligibility, is_asset_excluded
from immich_gphotos.sync.throttle import TokenBucket

HALT_RETRY_DELAY = timedelta(minutes=10)

# How long a transfer-window-deferred asset waits before being reclaimed. Long
# enough that an idle background loop (which ticks every couple of seconds)
# does not re-run the remote hash check dozens of times a minute for the
# whole closed window; short enough that transfer resumes promptly once the
# window reopens or is widened.
WINDOW_RETRY_DELAY = timedelta(minutes=15)

# The most `_throttle_upload` will ever block the calling thread for. Below
# this, the wait is short enough that sleeping right here -- on whatever
# thread called `process()`, which for the single background-loop tick is
# the *only* thread driving reconcile, backfill, album sync, the deletion
# sweep, requeue_stale_uploading and the pause-retry -- is a tolerable,
# bounded delay. At or above it, that same thread would otherwise be frozen
# for as long as the configured bandwidth cap and this file's size imply --
# up to hours at the documented minimum, `MIN_BANDWIDTH_BYTES_PER_SECOND` in
# `api.routes` -- so the wait is paid by requeuing the asset for `now + wait`
# instead (see the `deferred` branch in `_throttle_upload`), the same
# mechanism the schedule-window path above already uses. 30s is well under
# every other timer in this module (WINDOW_RETRY_DELAY, HALT_RETRY_DELAY)
# and a small multiple of IDLE_SLEEP_SECONDS, so it costs at most a handful
# of idle ticks' worth of responsiveness for any wait that clears it.
MAX_INLINE_THROTTLE_WAIT_SECONDS = 30.0

logger = logging.getLogger(__name__)


def _source_checksum(asset: Asset, path: Path) -> str:
    if asset.has_path_checksum:
        if asset.size_bytes is not None and path.stat().st_size != asset.size_bytes:
            raise GPhotosError(
                "Original size differs from Immich metadata; refresh the source before retrying",
                ErrorClass.ASSET_UNAVAILABLE,
            )
        with path.open("rb") as source:
            return normalize_checksum(hashlib.file_digest(source, "sha1").digest())
    verify_source(path, asset.checksum)
    return asset.checksum


@dataclass(frozen=True)
class WorkerResult:
    state: AssetState
    outcome: Outcome | None = None
    media_key: str | None = None
    reason: str | None = None
    error_class: ErrorClass | None = None
    halt: bool = False
    deferred: bool = False


class Worker:
    """Process one queued asset, retaining ambiguous native commits for verification."""

    def __init__(
        self,
        assets: AssetRepo,
        gphotos: GooglePhotosClient,
        resolver: ByteResolver,
        filters: Filters,
        retry: RetryPolicy,
        clock: Clock,
        *,
        bandwidth: TokenBucket | None = None,
        gate: AbstractContextManager[Any] | None = None,
        sleep: Callable[[float], None] = time.sleep,
        verify_originals: bool = False,
    ) -> None:
        self._assets = assets
        self._gphotos = gphotos
        self._resolver = resolver
        self._filters = filters
        self._retry = retry
        self._clock = clock
        self._verify_originals = verify_originals
        # Shared across every worker thread that calls this same Worker
        # instance's process() -- one bucket, not one per thread, or the cap
        # would be wrong by a factor of the pool size. None means no cap and
        # must add no overhead (see _throttle_upload below).
        self._bandwidth = bandwidth
        # The process-wide upload gate (Task 6): one instance -- production
        # passes a `threading.Semaphore` sized to the global `worker_threads`
        # -- shared by every account's Worker, so N accounts' pools cannot
        # multiply the effective upload concurrency by N. Any context
        # manager works; None (the default) means no gate and costs nothing
        # extra. See the acquire site in `process` for exactly what it wraps
        # and why.
        self._gate = gate
        # Injectable so tests can drive the wait with a FakeClock and assert
        # on it without a real sleep; production uses the real time.sleep.
        self._sleep = sleep
        # Ids for which a previous call already charged the bucket (via
        # `TokenBucket.take`) but deferred rather than sleeping out the
        # result -- see `_throttle_upload`. When such an asset is reclaimed,
        # metering it again would charge the same bytes against the bucket
        # twice for a transfer that has only ever happened once; since the
        # bucket's capacity never exceeds one second's worth of tokens, that
        # second charge would recreate nearly the same wait on every
        # subsequent retry and the asset would never actually upload. This
        # is in-memory only, same as the bucket itself -- lost on restart,
        # which just re-meters the asset fresh from a newly-full bucket
        # rather than double-charging a debt no longer tracked, a fine
        # degradation and not a correctness bug. An entry lives only as long
        # as its asset is genuinely still in flight: `process` drops it on
        # every exit except the two deliberate defer returns, so an asset
        # that goes terminal (or fails) between the defer and the retry does
        # not leave its id here for the life of the process.
        self._throttle_prepaid: set[str] = set()
        self._throttle_prepaid_lock = threading.Lock()

    def process(
        self,
        stored: StoredAsset,
        *,
        transfer_allowed: bool = True,
        album_allowlist_ids: frozenset[str] | None = None,
    ) -> WorkerResult:
        """Process one asset.

        `transfer_allowed` gates only the byte-moving step (resolving bytes
        off Immich and uploading them to Google). Eligibility, the local
        duplicate lookup and the remote hash check can run regardless for
        managed originals without exact verification. External originals need
        bytes read before their hash lookup and therefore obey the window.
        An asset that clears eligibility and both dedup
        checks but still needs bytes moved, and is asked outside the
        schedule window, is handed back to the queue rather than uploaded --
        see the `deferred` branch below.

        `album_allowlist_ids` is the set of Immich asset ids the runtime
        resolved (once per tick, from `filters.album_allowlist`) as
        belonging to an allowed album. It is only consulted when
        `filters.album_allowlist` is actually set.
        """
        asset = stored.asset
        # `_throttle_prepaid` must only ever hold assets that are genuinely
        # still in flight -- i.e. ones this process deliberately handed back
        # to the queue to wait out a charge the bucket has already taken.
        # Every other way out of this call ends that transfer's life for
        # now, so the entry is dropped: `_throttle_upload` is skipped
        # entirely by the eligibility, local-dedup and remote-dedup returns
        # and by any exception, and an asset that lands in a terminal state
        # there (trashed between the defer and the retry, say) is never
        # claimed again, so nothing would ever come back to clear it. Hence
        # the flag rather than a blanket `finally`: the two defer returns
        # are exactly the paths that must keep it.
        retain_prepaid = False
        try:
            try:
                if is_asset_excluded(asset, self._filters):
                    self._assets.mark_ineligible(
                        asset.immich_id, ASSET_EXCLUDED_REASON, expected_revision=stored.revision
                    )
                    return WorkerResult(AssetState.INELIGIBLE, reason=ASSET_EXCLUDED_REASON)
                if self._verify_originals or asset.live_photo_video_id or asset.has_path_checksum:
                    self._assets.upsert_pending(self._resolver.refresh(asset), stored.priority)
                    current = self._assets.get(asset.immich_id)
                    if current.revision != stored.revision:
                        return WorkerResult(AssetState.PENDING, reason="source changed; newer version queued")
                    asset = current.asset
                    stored = replace(stored, asset=asset)
                reason = check_eligibility(asset, self._filters, album_allowlist_ids)
                if reason is None and self._assets.is_live_photo_motion(asset.immich_id):
                    reason = "live_photo_motion"
                if reason is not None:
                    self._assets.mark_ineligible(asset.immich_id, reason, expected_revision=stored.revision)
                    return WorkerResult(AssetState.INELIGIBLE, reason=reason)

                if not transfer_allowed and (
                    asset.live_photo_video_id or self._verify_originals or asset.has_path_checksum
                ):
                    self._assets.requeue(
                        asset.immich_id,
                        self._clock.now() + WINDOW_RETRY_DELAY,
                        expected_revision=stored.revision,
                    )
                    retain_prepaid = True
                    return WorkerResult(
                        AssetState.PENDING,
                        reason="deferred: outside the transfer window",
                        deferred=True,
                    )
                if asset.live_photo_video_id:
                    result = self._process_live_photo(stored)
                    retain_prepaid = result.deferred
                    return result

                result = self._process_original(stored, transfer_allowed=transfer_allowed)
                retain_prepaid = result.deferred
                return result

            except PendingCommitSourceChangedError as exc:
                return self._handle_failure(stored, ErrorClass.ASSET_UNAVAILABLE, str(exc))
            except GPhotosError as exc:
                return self._handle_failure(stored, exc.error_class, str(exc))
            except OSError as exc:
                return self._handle_failure(stored, ErrorClass.ASSET_UNAVAILABLE, str(exc))
            except ImmichError as exc:
                return self._handle_failure(stored, ErrorClass.ASSET_UNAVAILABLE, str(exc))
            except Exception as exc:  # noqa: BLE001 - never let one asset kill the worker
                # last_error only keeps a 500-char truncated message with no traceback,
                # so the full exception must be captured here or it is lost forever.
                logger.exception("unexpected error processing asset %s", asset.immich_id)
                return self._handle_failure(stored, ErrorClass.UNKNOWN, str(exc))
        finally:
            # No bucket configured means nothing was ever charged and the
            # set is always empty, so the uncapped path stays lock-free.
            if not retain_prepaid and self._bandwidth is not None:
                with self._throttle_prepaid_lock:
                    self._throttle_prepaid.discard(asset.immich_id)

    def _process_original(self, stored: StoredAsset, *, transfer_allowed: bool) -> WorkerResult:
        asset = stored.asset
        checksum = asset.checksum
        with ExitStack() as cleanup:
            resolved = None
            if asset.has_path_checksum:
                # Path hashes are not Google identities. Hash the original before
                # even asking Google, and retain this copy for a possible upload.
                resolved = self._resolver.resolve(asset)
                cleanup.callback(self._resolver.release, resolved)
                checksum = _source_checksum(asset, resolved.path)
                current = self._assets.record_content_checksums(stored, checksum)
                if current is None:
                    return WorkerResult(AssetState.PENDING, reason="source changed; newer version queued")
                stored = current

            # A local receipt is not proof that the item still exists in Google.
            remote_key = self._gphotos.exists(checksum)
            if remote_key is None and stored.commit_started_at:
                remote_key = stored.media_key
            if remote_key:
                if stored.media_key is None and not self._assets.record_existing_key(stored, remote_key):
                    return WorkerResult(AssetState.PENDING, reason="source changed; newer version queued")
                if self._verify_originals:
                    if resolved is None:
                        resolved = self._resolver.resolve(asset)
                        cleanup.callback(self._resolver.release, resolved)
                        verify_source(resolved.path, checksum)
                    size = resolved.path.stat().st_size
                    try:
                        self._gphotos.verify_original(remote_key, checksum=checksum, size=size)
                    except PrepareDownloadNotFound:
                        expected = self._assets.takeout_video_digest(stored, remote_key)
                        if not expected or size != asset.size_bytes:
                            raise
                        with resolved.path.open("rb") as source:
                            if hashlib.file_digest(source, "sha256").hexdigest() != expected:
                                raise
                outcome = Outcome.UPLOADED if stored.commit_started_at else Outcome.ALREADY_PRESENT
                return self._mark_synced(stored, remote_key, outcome)
            if stored.commit_started_at:
                raise GPhotosError(
                    "Upload commit outcome is pending; waiting for the original to become available",
                    ErrorClass.TRANSIENT,
                )
            if stored.media_key:
                raise GPhotosError(
                    "Previously backed-up Google item is missing or trashed; review required",
                    ErrorClass.ASSET_UNAVAILABLE,
                )
            if not transfer_allowed:
                self._assets.requeue(
                    asset.immich_id,
                    self._clock.now() + WINDOW_RETRY_DELAY,
                    expected_revision=stored.revision,
                )
                return WorkerResult(
                    AssetState.PENDING, reason="deferred: outside the transfer window", deferred=True
                )
            if resolved is None:
                resolved = self._resolver.resolve(asset)
                cleanup.callback(self._resolver.release, resolved)
                if self._verify_originals:
                    verify_source(resolved.path, checksum)
            defer_wait = self._throttle_upload(asset.immich_id, resolved.path)
            if defer_wait is not None:
                # Preserve the already-paid charge only after successfully parking
                # the row. A cap change releases these marked deferrals.
                self._assets.defer_for_bandwidth(
                    asset.immich_id,
                    self._clock.now() + timedelta(seconds=defer_wait),
                    expected_revision=stored.revision,
                )
                return WorkerResult(
                    AssetState.PENDING,
                    reason="deferred: bandwidth cap would block the loop too long",
                    deferred=True,
                )
            commit_attempted = False

            def before_commit() -> None:
                nonlocal commit_attempted
                if not self._assets.mark_commit_started(stored, None, None):
                    raise GPhotosError(
                        "Source changed or another upload commit is in progress",
                        ErrorClass.ASSET_UNAVAILABLE,
                    )
                commit_attempted = True

            # The shared gate bounds only Google uploads, never source downloads
            # or throttle waits, which must not stall other accounts' transfers.
            try:
                with self._gate if self._gate is not None else nullcontext():
                    media_key = self._gphotos.upload(
                        resolved.path, checksum=checksum, filename=asset.filename, before_commit=before_commit
                    )
            except CommitRejectedError:
                self._assets.clear_rejected_commit(stored)
                raise
            if commit_attempted:
                self._assets.mark_uploaded(stored, media_key)
            elif not self._assets.record_existing_key(stored, media_key):
                return WorkerResult(AssetState.PENDING, reason="source changed; newer version queued")
            if self._verify_originals:
                self._gphotos.verify_original(media_key, checksum=checksum, size=resolved.path.stat().st_size)
            outcome = Outcome.UPLOADED if commit_attempted else Outcome.ALREADY_PRESENT
            return self._mark_synced(stored, media_key, outcome)

    def _mark_synced(
        self,
        stored: StoredAsset,
        media_key: str,
        outcome: Outcome,
        *,
        motion_checksum: str | None = None,
    ) -> WorkerResult:
        if not self._assets.mark_synced(
            stored.asset.immich_id,
            media_key,
            outcome,
            expected_revision=stored.revision,
            motion_checksum=motion_checksum,
            content_checksum=stored.google_checksum,
            verified=motion_checksum is not None or self._verify_originals,
        ):
            return WorkerResult(
                AssetState.PENDING, reason="source changed while processing; newer version queued"
            )
        return WorkerResult(AssetState.SYNCED, outcome, media_key)

    def _process_live_photo(self, stored: StoredAsset) -> WorkerResult:
        asset = stored.asset
        motion = self._resolver.motion_asset(asset)
        self._assets.upsert_pending(motion, stored.priority)
        if self._assets.get(asset.immich_id).revision != stored.revision:
            return WorkerResult(AssetState.PENDING, reason="source changed; newer version queued")
        with ExitStack() as cleanup:
            still_bytes = self._resolver.resolve(asset)
            cleanup.callback(self._resolver.release, still_bytes)
            motion_bytes = self._resolver.resolve(motion)
            cleanup.callback(self._resolver.release, motion_bytes)
            checksum = _source_checksum(asset, still_bytes.path)
            motion_checksum = _source_checksum(motion, motion_bytes.path)
            current = self._assets.record_content_checksums(
                stored, checksum, motion_checksum=motion_checksum, motion_source_checksum=motion.checksum
            )
            if current is None:
                return WorkerResult(AssetState.PENDING, reason="source changed; newer version queued")
            stored = current
            embedded = contains_motion(still_bytes.path, motion_bytes.path)
            verification = {
                "checksum": checksum,
                "motion_checksum": motion_checksum,
                "size": still_bytes.path.stat().st_size,
                "motion_size": motion_bytes.path.stat().st_size,
            }
            still_uploaded = False

            def checkpoint_still(key: str, *, committed: bool) -> bool:
                nonlocal stored, still_uploaded
                self._gphotos.verify_original(key, checksum=checksum, size=verification["size"])
                if committed:
                    if not self._assets.finish_verified_still_commit(stored, key):
                        return False
                    still_uploaded = True
                stored = replace(stored, media_key=key, commit_started_at=None, commit_phase=None)
                return True

            def verify(key: str) -> bool:
                if embedded:
                    self._gphotos.verify_original(key, checksum=checksum, size=verification["size"])
                    return True
                return self._gphotos.verify_live_photo(key, **verification)

            key = self._gphotos.exists(checksum)
            still_phases = {CommitPhase.ORIGINAL, CommitPhase.LIVE_PHOTO_STILL}
            recorded_still = stored.commit_phase in still_phases and stored.media_key
            if recorded_still or (key is None and stored.commit_started_at):
                key = stored.media_key
            if key is None and stored.media_key:
                raise GPhotosError(
                    "Previously backed-up Google item is missing or trashed; review required",
                    ErrorClass.ASSET_UNAVAILABLE,
                )
            if key and stored.media_key is None and not self._assets.record_existing_key(stored, key):
                return WorkerResult(AssetState.PENDING, reason="source changed; newer version queued")
            if stored.commit_phase in still_phases:
                if not key:
                    raise GPhotosError(
                        "Live Photo still commit outcome is pending; waiting for its original",
                        ErrorClass.TRANSIENT,
                    )
                if not checkpoint_still(key, committed=True):
                    return WorkerResult(AssetState.PENDING, reason="source changed; newer version queued")
            if key and verify(key):
                outcome = (
                    Outcome.UPLOADED
                    if stored.commit_started_at or still_uploaded
                    else Outcome.ALREADY_PRESENT
                )
                return self._mark_synced(stored, key, outcome, motion_checksum=motion_checksum)
            if stored.commit_started_at:
                raise GPhotosError(
                    "Live Photo commit outcome is pending; waiting for both original downloads",
                    ErrorClass.TRANSIENT,
                )
            paths = (
                [still_bytes.path]
                if embedded
                else [motion_bytes.path]
                if key
                else [still_bytes.path, motion_bytes.path]
            )
            delay = self._throttle_upload(asset.immich_id, *paths)
            if delay is not None:
                self._assets.defer_for_bandwidth(
                    asset.immich_id,
                    self._clock.now() + timedelta(seconds=delay),
                    expected_revision=stored.revision,
                )
                return WorkerResult(AssetState.PENDING, reason="deferred: bandwidth cap", deferred=True)

            commit_attempted = False
            still_commit_attempted = False

            def before_still_commit() -> None:
                nonlocal still_commit_attempted
                if not self._assets.mark_commit_started(
                    stored, motion_checksum, None, phase=CommitPhase.LIVE_PHOTO_STILL
                ):
                    raise GPhotosError(
                        "Source changed or another Live Photo still commit is in progress",
                        ErrorClass.ASSET_UNAVAILABLE,
                    )
                still_commit_attempted = True

            def before_commit() -> None:
                nonlocal commit_attempted
                if not self._assets.mark_commit_started(stored, motion_checksum, key):
                    raise GPhotosError(
                        "Source changed or another Live Photo commit is in progress",
                        ErrorClass.ASSET_UNAVAILABLE,
                    )
                commit_attempted = True

            try:
                with self._gate if self._gate is not None else nullcontext():
                    if not embedded and key is None and self._gphotos.exists(motion_checksum):
                        # A standalone movie needs a still destination for the native commit.
                        # Its own durable phase must survive a lost reply or delayed lookup.
                        key = self._gphotos.upload(
                            still_bytes.path,
                            checksum=checksum,
                            filename=asset.filename,
                            before_commit=before_still_commit,
                        )
                        if still_commit_attempted:
                            self._assets.mark_uploaded(stored, key)
                        elif not self._assets.record_existing_key(stored, key):
                            return WorkerResult(
                                AssetState.PENDING, reason="source changed; newer version queued"
                            )
                        if not checkpoint_still(key, committed=still_commit_attempted):
                            return WorkerResult(
                                AssetState.PENDING, reason="source changed; newer version queued"
                            )
                    if embedded:
                        key = self._gphotos.upload(
                            still_bytes.path,
                            checksum=checksum,
                            filename=asset.filename,
                            before_commit=before_commit,
                        )
                    else:
                        key = self._gphotos.upload_live_photo(
                            still_bytes.path,
                            motion_bytes.path,
                            checksum=checksum,
                            motion_checksum=motion_checksum,
                            filename=asset.filename,
                            motion_filename=motion.filename,
                            existing_key=key,
                            before_commit=before_commit,
                        )
            except CommitRejectedError:
                self._assets.clear_rejected_commit(stored)
                raise
            if commit_attempted:
                self._assets.mark_uploaded(stored, key)
            elif not self._assets.record_existing_key(stored, key):
                return WorkerResult(AssetState.PENDING, reason="source changed; newer version queued")
            if not verify(key):
                raise GPhotosError("Live Photo original downloads are not ready yet", ErrorClass.TRANSIENT)
            outcome = Outcome.UPLOADED if commit_attempted or still_uploaded else Outcome.ALREADY_PRESENT
            return self._mark_synced(stored, key, outcome, motion_checksum=motion_checksum)

    def _throttle_upload(self, immich_id: str, path: Path, *additional: Path) -> float | None:
        """Make the caller wait its share of the configured upload bandwidth cap,
        or say how long the *asset* should wait instead, when that share is
        too long for this thread to sleep on.

        Only the upload leg is metered, not the download/resolve leg: the cap
        is documented (and read back from the API) as "cap on upload
        throughput" -- it protects the outbound link to Google, which is
        often the metered/constrained one (e.g. a residential or mobile
        upstream), not the local read from Immich's own volume or API, which
        is a different link entirely and, in the direct-read fast path, may
        not even cross the network. Metering it too would throttle local disk
        reads for no reason the setting claims to cover.

        No bucket configured (`self._bandwidth is None`, i.e. no cap) takes
        this branch and returns immediately -- no lock, no clock call, no
        stat() -- so an unconfigured cap adds no overhead.

        Returns `None` when the caller may proceed with the upload right
        away (no cap, a wait it already slept out inline, or an asset whose
        debt was already paid by an earlier call -- see `_throttle_prepaid`
        on `__init__`). Returns the number of seconds the caller should defer
        the asset by instead of sleeping, when the computed wait is at or
        above MAX_INLINE_THROTTLE_WAIT_SECONDS.
        """
        if self._bandwidth is None:
            return None
        with self._throttle_prepaid_lock:
            if immich_id in self._throttle_prepaid:
                # A previous call already charged the bucket for this exact
                # transfer and deferred rather than sleeping; charging it
                # again here would double-count the same bytes. Upload now,
                # unmetered a second time -- the real wait already elapsed
                # while this asset sat requeued.
                self._throttle_prepaid.discard(immich_id)
                return None
        try:
            size = sum(p.stat().st_size for p in (path, *additional))
        except OSError:
            # Can't size the file (already gone, races with release, ...) --
            # never let metering itself fail the upload.
            return None
        wait = self._bandwidth.take(size)
        if wait < MAX_INLINE_THROTTLE_WAIT_SECONDS:
            if wait > 0:
                self._sleep(wait)
            return None
        with self._throttle_prepaid_lock:
            self._throttle_prepaid.add(immich_id)
        return wait

    def _handle_failure(self, stored: StoredAsset, error_class: ErrorClass, message: str) -> WorkerResult:
        asset_id = stored.asset.immich_id

        if error_class.halts_transfer():
            self._assets.requeue(
                asset_id, self._clock.now() + HALT_RETRY_DELAY, expected_revision=stored.revision
            )
            return WorkerResult(AssetState.PENDING, error_class=error_class, halt=True)

        attempts = stored.attempts + 1
        if should_quarantine(attempts, self._retry):
            self._assets.mark_failed(asset_id, error_class, message, expected_revision=stored.revision)
            return WorkerResult(AssetState.FAILED, error_class=error_class, reason=message)

        delay = next_delay(attempts, self._retry)
        self._assets.mark_retry(
            asset_id, error_class, message, self._clock.now() + delay, expected_revision=stored.revision
        )
        return WorkerResult(AssetState.PENDING, error_class=error_class, reason=message)
