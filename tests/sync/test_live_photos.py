import base64
import hashlib
from dataclasses import replace
from datetime import timedelta
from unittest.mock import Mock

import pytest

from immich_gphotos.clock import FakeClock
from immich_gphotos.config import Filters, RetryPolicy
from immich_gphotos.gphotos.fake import FakeGooglePhotosClient
from immich_gphotos.gphotos.protocol import CommitRejectedError, GPhotosError
from immich_gphotos.immich.fake import FakeImmichClient
from immich_gphotos.models import Asset, AssetState, ErrorClass, Outcome, Priority
from immich_gphotos.store.assets import AssetRepo
from immich_gphotos.store.db import connect
from immich_gphotos.sync.bytes import ByteResolver
from immich_gphotos.sync.worker import Worker


def digest(data):
    return base64.b64encode(hashlib.sha1(data).digest()).decode()


@pytest.fixture
def rig(tmp_path):
    clock = FakeClock()
    parent = Asset(
        "still",
        digest(b"still"),
        "original.heic",
        "IMAGE",
        5,
        "2026-01-01T12:00:00Z",
        None,
        "timeline",
        False,
        False,
        live_photo_video_id="motion",
    )
    motion = replace(
        parent,
        immich_id="motion",
        checksum=digest(b"motion"),
        filename="original.mov",
        type="VIDEO",
        size_bytes=6,
        visibility="hidden",
        live_photo_video_id=None,
    )
    immich = FakeImmichClient([parent, motion], {"still": b"still", "motion": b"motion"})
    assets = AssetRepo(connect(tmp_path / "state.db"), clock)
    remote = FakeGooglePhotosClient()
    resolver = ByteResolver(immich, tmp_path / "scratch")
    worker = Worker(assets, remote, resolver, Filters(), RetryPolicy(jitter=0), clock)
    assets.upsert_pending(parent, Priority.WEBHOOK)
    return worker, assets, immich, remote, clock, parent, motion


def claim(assets):
    return next(item for item in assets.claim_next(limit=20) if item.asset.immich_id == "still")


def change_generated_pairing(assets, immich, remote, parent, motion, scenario):
    if scenario in {"ordinary_late_pairing", "missing_still_link_removed"}:
        link = "motion" if scenario == "ordinary_late_pairing" else None
        parent = replace(parent, live_photo_video_id=link, immich_updated_at="2026-01-01T12:01:00Z")
        immich.assets[0] = parent
        assets.upsert_pending(parent, Priority.WEBHOOK)
    elif scenario == "missing_still_link_replaced_same_bytes":
        replacement = replace(motion, immich_id="replacement-motion")
        parent = replace(
            parent, live_photo_video_id=replacement.immich_id, immich_updated_at="2026-01-01T12:01:00Z"
        )
        immich.assets = [parent, replacement]
        immich.contents[replacement.immich_id] = b"motion"
        assets.upsert_pending(parent, Priority.WEBHOOK)
    else:
        replacement = replace(
            motion,
            checksum=digest(b"changed-motion"),
            size_bytes=14,
            immich_updated_at="2026-01-01T12:01:00Z",
        )
        immich.assets[1] = replacement
        immich.contents[replacement.immich_id] = b"changed-motion"
        remote.present[replacement.checksum] = "generated-new-existing-motion"
        assets.upsert_pending(replacement, Priority.WEBHOOK)


def process_after_source_refresh(worker, assets, clock):
    for _ in range(3):
        clock.advance(timedelta(minutes=30))
        result = worker.process(claim(assets))
        if "source changed" not in (result.reason or ""):
            return result
    raise AssertionError("Generated metadata did not settle")


@pytest.mark.parametrize(
    "scenario",
    [
        "ordinary_late_pairing",
        "missing_still_motion_replaced",
        "missing_still_link_replaced_same_bytes",
        "missing_still_link_removed",
    ],
)
@pytest.mark.parametrize("known_key", [False, True])
@pytest.mark.parametrize("reopen", [False, True])
def test_pairing_change_preserves_uncertain_still_and_recovers_without_reupload(
    rig,
    tmp_path,
    scenario,
    known_key,
    reopen,
):
    worker, assets, immich, remote, clock, parent, motion = rig
    worker._verify_originals = True
    if scenario == "ordinary_late_pairing":
        parent = replace(parent, live_photo_video_id=None)
        immich.assets[0] = parent
        assets.upsert_pending(parent, Priority.WEBHOOK)
    else:
        remote.present[motion.checksum] = "generated-existing-motion"
    original_upload = remote.upload
    if known_key:
        remote.fail_methods["verify_original"] = GPhotosError("Generated verification unavailable")
    else:

        def lost_reply(*args, **kwargs):
            original_upload(*args, **kwargs)
            raise GPhotosError("Generated lost accepted reply")

        remote.upload = lost_reply
    first = worker.process(claim(assets))
    assert first.state is AssetState.PENDING
    prior = assets.get("still")
    original_key = remote.present[parent.checksum]
    assert prior.commit_started_at is not None and bool(prior.media_key) == known_key
    assert len(remote.uploads) == 1 and not remote.live_uploads
    remote.upload = original_upload
    remote.fail_methods.clear()
    exists = remote.exists
    remote.exists = lambda checksum: None if checksum == parent.checksum else exists(checksum)
    change_generated_pairing(assets, immich, remote, parent, motion, scenario)
    assert assets.get("still").commit_started_at == prior.commit_started_at
    if reopen:
        assets._conn.close()
        assets = AssetRepo(connect(tmp_path / "state.db"), clock)
        worker._assets = assets
    if not known_key:
        waiting = process_after_source_refresh(worker, assets, clock)
        assert waiting.state is AssetState.PENDING
        assert assets.get("still").commit_started_at == prior.commit_started_at
        assert len(remote.uploads) == 1 and not remote.live_uploads
        remote.exists = exists
    result = process_after_source_refresh(worker, assets, clock)
    assert result.state is AssetState.SYNCED
    assert result.media_key == original_key
    assert len(remote.uploads) == 1
    assert len(remote.live_uploads) == (0 if scenario == "missing_still_link_removed" else 1)
    assert remote._next_key == 1 and assets.get("still").commit_started_at is None
    assert remote.trashed == []


@pytest.mark.parametrize("legacy", [False, True])
@pytest.mark.parametrize(
    "scenario",
    ["missing_still_motion_replaced", "missing_still_link_replaced_same_bytes"],
)
def test_native_intent_keeps_its_motion_identity_across_source_changes(rig, legacy, scenario):
    worker, assets, immich, remote, clock, parent, motion = rig
    original_upload = remote.upload_live_photo

    def lost_reply(*args, **kwargs):
        original_upload(*args, **kwargs)
        raise GPhotosError("Generated lost native reply")

    remote.upload_live_photo = lost_reply
    assert worker.process(claim(assets)).state is AssetState.PENDING
    if legacy:
        assets._conn.execute("UPDATE asset SET commit_phase=NULL WHERE immich_id='still'")
    prior = assets.get("still")
    remote.upload_live_photo = original_upload
    exists = remote.exists
    remote.exists = lambda checksum: None if checksum == parent.checksum else exists(checksum)
    change_generated_pairing(assets, immich, remote, parent, motion, scenario)
    waiting = process_after_source_refresh(worker, assets, clock)
    assert waiting.state is AssetState.PENDING
    after = assets.get("still")
    assert after.commit_started_at == prior.commit_started_at
    assert after.commit_phase == prior.commit_phase and after.motion_checksum == motion.checksum
    assert not remote.uploads and len(remote.live_uploads) == 1
    if scenario == "missing_still_motion_replaced":
        assert "Motion changed" in waiting.reason
        restored = replace(motion, immich_updated_at="2026-01-01T12:02:00Z")
        immich.assets[1] = restored
        immich.contents[restored.immich_id] = b"motion"
        assets.upsert_pending(restored, Priority.WEBHOOK)
    remote.exists = exists
    recovered = process_after_source_refresh(worker, assets, clock)
    assert recovered.state is AssetState.SYNCED
    assert not remote.uploads and len(remote.live_uploads) == 1 and remote._next_key == 1


@pytest.mark.parametrize("original_phase", [False, True])
def test_changed_still_bytes_can_progress_as_new_content_after_an_uncertain_old_version(rig, original_phase):
    worker, assets, immich, remote, clock, parent, motion = rig
    if original_phase:
        parent = replace(parent, live_photo_video_id=None)
        immich.assets[0] = parent
        assets.upsert_pending(parent, Priority.WEBHOOK)
    method = "upload" if original_phase else "upload_live_photo"
    original_upload = getattr(remote, method)

    def lost_reply(*args, **kwargs):
        original_upload(*args, **kwargs)
        raise GPhotosError("Generated lost old-version reply")

    setattr(remote, method, lost_reply)
    assert worker.process(claim(assets)).state is AssetState.PENDING
    setattr(remote, method, original_upload)
    replacement = replace(
        parent, checksum=digest(b"new-still"), size_bytes=9, immich_updated_at="2026-01-01T12:01:00Z"
    )
    immich.assets[0] = replacement
    immich.contents[replacement.immich_id] = b"new-still"
    assets.upsert_pending(replacement, Priority.WEBHOOK)
    assert assets.get("still").commit_started_at is None
    result = process_after_source_refresh(worker, assets, clock)
    assert result.state is AssetState.SYNCED and remote._next_key == 2
    assert parent.checksum in remote.present and replacement.checksum in remote.present


def test_motion_only_checkpoint_write_failure_preserves_intent_and_recovers(rig, tmp_path):
    worker, assets, _, remote, clock, parent, motion = rig
    remote.present[motion.checksum] = "standalone-motion"
    require_existing_still_for_separate_motion(remote)
    assets._conn.execute(
        "CREATE TRIGGER generated_checkpoint_fault BEFORE UPDATE OF commit_started_at ON asset "
        "WHEN OLD.commit_phase='live_photo_still' AND NEW.commit_started_at IS NULL "
        "BEGIN SELECT RAISE(ABORT,'generated checkpoint failure'); END"
    )
    result = worker.process(claim(assets))
    assert result.state is AssetState.PENDING
    interrupted = assets.get("still")
    assert interrupted.commit_phase == "live_photo_still" and interrupted.commit_started_at is not None
    assert interrupted.media_key == remote.present[parent.checksum]
    assert len(remote.uploads) == 1 and remote.live_uploads == []
    assert assets._conn.execute("PRAGMA synchronous").fetchone()[0] == 1
    assets._conn.execute("DROP TRIGGER generated_checkpoint_fault")
    assets._conn.close()
    restarted = AssetRepo(connect(tmp_path / "state.db"), clock)
    worker._assets = restarted
    lookup = remote.exists
    remote.exists = lambda checksum: None if checksum == parent.checksum else lookup(checksum)
    clock.advance(timedelta(minutes=30))
    result = worker.process(claim(restarted))
    assert result.state is AssetState.SYNCED
    assert len(remote.uploads) == 1 and len(remote.live_uploads) == 1
    assert remote.present[motion.checksum] == "standalone-motion"
    assert restarted.get("still").commit_started_at is None


def test_legacy_native_intent_never_becomes_a_new_still_commit(rig):
    worker, assets, _, remote, _, _, motion = rig
    remote.present[motion.checksum] = "standalone-motion"
    stored = claim(assets)
    assert assets.mark_commit_started(stored, motion.checksum, None)
    assets._conn.execute("UPDATE asset SET commit_phase=NULL WHERE immich_id='still'")
    legacy = assets.get("still")
    result = worker.process(legacy)
    assert result.state is AssetState.PENDING
    assert remote.uploads == [] and remote.live_uploads == []
    assert assets.get("still").commit_started_at == legacy.commit_started_at


def test_definitive_still_rejection_can_retry_without_erasing_an_accepted_commit(rig):
    worker, assets, _, remote, clock, _, motion = rig
    remote.present[motion.checksum] = "standalone-motion"
    upload = remote.upload

    def rejected(*args, before_commit=None, **kwargs):
        assert before_commit is not None
        before_commit()
        raise CommitRejectedError("Generated definite rate rejection", ErrorClass.RATE_LIMITED)

    remote.upload = rejected
    result = worker.process(claim(assets))
    assert result.state is AssetState.PENDING
    assert remote.uploads == [] and remote.live_uploads == []
    assert assets.get("still").commit_started_at is None
    assert assets.get("still").commit_phase is None
    remote.upload = upload
    clock.advance(timedelta(minutes=30))
    result = worker.process(claim(assets))
    assert result.state is AssetState.SYNCED
    assert len(remote.uploads) == 1 and len(remote.live_uploads) == 1


def test_native_pair_is_one_upload_and_both_scratch_files_are_released(rig, tmp_path):
    worker, assets, immich, remote, _, parent, motion = rig
    result = worker.process(claim(assets))
    assert result.state is AssetState.SYNCED
    assert remote.live_uploads == [(parent.checksum, motion.checksum)]
    assert remote.uploads == []
    assert immich.downloads == ["still", "motion"]
    assert assets.get("still").verified_at is not None
    assert assets.get("still").motion_checksum == motion.checksum
    assert assets.get("still").commit_started_at is None
    assert list((tmp_path / "scratch").iterdir()) == []


def test_complete_remote_pair_is_deduplicated_even_without_a_motion_hash_hit(rig):
    worker, assets, _, remote, _, parent, motion = rig
    remote.present[parent.checksum] = "native-existing"
    remote.live_photos["native-existing"] = (parent.checksum, motion.checksum)
    result = worker.process(claim(assets))
    assert result.outcome is Outcome.ALREADY_PRESENT
    assert remote.exists(motion.checksum) is None
    assert remote.live_uploads == []


def test_still_only_match_gets_motion_repaired_before_becoming_synced(rig):
    worker, assets, _, remote, _, parent, motion = rig
    remote.present[parent.checksum] = "original-photo"
    result = worker.process(claim(assets))
    assert result.outcome is Outcome.UPLOADED
    assert result.media_key == "original-photo"
    assert remote.live_photos["original-photo"] == (parent.checksum, motion.checksum)
    assert remote.uploads == []


def test_separate_existing_originals_are_repaired_once_and_deduplicated_from_an_empty_ledger(rig, tmp_path):
    worker, assets, _, remote, clock, parent, motion = rig
    remote.present[parent.checksum] = "original-photo"
    remote.present[motion.checksum] = "original-video"
    result = worker.process(claim(assets))
    assert result.outcome is Outcome.UPLOADED
    assert result.media_key == "original-photo"
    assert assets.get("still").verified_at is not None
    assert assets.get("still").motion_checksum == motion.checksum
    assert remote.trashed == []

    fresh = AssetRepo(connect(tmp_path / "empty-ledger.db"), clock)
    fresh.upsert_pending(parent, Priority.BACKFILL)
    replacement = Worker(fresh, remote, worker._resolver, Filters(), RetryPolicy(jitter=0), clock)
    repeated = replacement.process(claim(fresh))
    assert repeated.outcome is Outcome.ALREADY_PRESENT
    assert repeated.media_key == "original-photo"
    assert fresh.get("still").verified_at is not None
    assert remote.live_uploads == [(parent.checksum, motion.checksum)]
    assert remote.uploads == []
    assert remote.trashed == []


def test_closed_window_moves_neither_live_photo_component(rig):
    worker, assets, immich, remote, _, _, _ = rig
    result = worker.process(claim(assets), transfer_allowed=False)
    assert result.deferred
    assert immich.downloads == []
    assert remote.live_uploads == []


def test_conflicting_remote_motion_is_held_instead_of_overwritten(rig):
    worker, assets, _, remote, _, parent, _ = rig
    remote.present[parent.checksum] = "conflict"
    remote.live_photos["conflict"] = (parent.checksum, "different-motion")
    result = worker.process(claim(assets))
    assert result.state is not AssetState.SYNCED
    assert result.error_class is ErrorClass.UNSUPPORTED_MEDIA
    assert remote.live_uploads == []


@pytest.mark.parametrize("existing", [False, True])
def test_an_embedded_motion_clip_needs_only_the_unchanged_original_photo(rig, existing):
    worker, assets, source, remote, _, parent, motion = rig
    content = b"photo" + b"motion" + b"trailer"
    parent = replace(parent, checksum=digest(content), size_bytes=len(content))
    source.assets[0] = parent
    source.contents["still"] = content
    assets.upsert_pending(parent, Priority.WEBHOOK)
    if existing:
        remote.present[parent.checksum] = "embedded-original"
    result = worker.process(claim(assets))
    assert result.state is AssetState.SYNCED
    assert assets.get("still").motion_checksum == motion.checksum
    assert assets.get("still").verified_at
    assert len(remote.uploads) == (0 if existing else 1)
    assert remote.live_uploads == []


def test_missing_motion_keeps_the_parent_incomplete_and_releases_the_still(rig, tmp_path):
    worker, assets, immich, remote, _, _, _ = rig
    immich.assets = immich.assets[:1]
    result = worker.process(claim(assets))
    assert result.state is AssetState.PENDING
    assert result.error_class is ErrorClass.ASSET_UNAVAILABLE
    assert remote.live_uploads == []
    assert assets.get("still").verified_at is None


def test_source_drift_blocks_a_remote_hash_match(rig):
    worker, assets, immich, remote, _, parent, motion = rig
    remote.present[parent.checksum] = "existing"
    remote.live_photos["existing"] = (parent.checksum, motion.checksum)
    immich.contents["still"] = b"changed source bytes"
    result = worker.process(claim(assets))
    assert result.state is AssetState.PENDING
    assert result.error_class is ErrorClass.ASSET_UNAVAILABLE
    assert remote.live_uploads == []


def test_uncertain_commit_is_recovered_after_restart_without_another_upload(rig, tmp_path):
    worker, assets, _, remote, clock, _, _ = rig
    real_upload = remote.upload_live_photo

    def lose_reply(*args, **kwargs):
        real_upload(*args, **kwargs)
        raise GPhotosError("connection lost after Google accepted the commit", ErrorClass.TRANSIENT)

    remote.upload_live_photo = lose_reply
    assert worker.process(claim(assets)).state is AssetState.PENDING
    assert assets.get("still").commit_started_at is not None
    assert assets.synced_count() == 0
    clock.advance(timedelta(hours=1))
    restarted = AssetRepo(connect(tmp_path / "state.db"), clock)
    replacement = Worker(restarted, remote, worker._resolver, Filters(), RetryPolicy(jitter=0), clock)
    assert replacement.process(claim(restarted)).state is AssetState.SYNCED
    assert len(remote.live_uploads) == 1
    assert restarted.get("still").verified_at is not None


def test_accepted_but_processing_pair_waits_for_verification(rig):
    worker, assets, _, remote, clock, _, _ = rig
    verify = remote.verify_live_photo
    remote.verify_live_photo = Mock(return_value=False)
    assert worker.process(claim(assets)).state is AssetState.PENDING
    row = assets.get("still")
    assert row.media_key and row.commit_started_at and row.verified_at is None
    assert assets.synced_count() == 0
    clock.advance(timedelta(hours=1))
    assert worker.process(claim(assets)).state is AssetState.PENDING
    assert len(remote.live_uploads) == 1
    remote.verify_live_photo = verify
    clock.advance(timedelta(hours=1))
    assert worker.process(claim(assets)).state is AssetState.SYNCED
    assert len(remote.live_uploads) == 1


def test_explicit_commit_rejection_can_be_retried_after_credentials_recover(rig):
    worker, assets, _, remote, clock, _, _ = rig
    real_upload = remote.upload_live_photo

    def reject(*args, **kwargs):
        kwargs["before_commit"]()
        raise CommitRejectedError("Google rejected authentication", ErrorClass.AUTH_INVALID)

    remote.upload_live_photo = reject
    assert worker.process(claim(assets)).halt
    assert assets.get("still").commit_started_at is None
    remote.upload_live_photo = real_upload
    clock.advance(timedelta(hours=1))
    assert worker.process(claim(assets)).state is AssetState.SYNCED


def test_a_concurrent_source_change_prevents_stale_commit_and_stale_completion(rig):
    worker, assets, _, remote, _, parent, _ = rig
    real_upload = remote.upload_live_photo

    def change_source(*args, **kwargs):
        assets.upsert_pending(replace(parent, checksum=digest(b"new still")), Priority.WEBHOOK)
        return real_upload(*args, **kwargs)

    remote.upload_live_photo = change_source
    assert worker.process(claim(assets)).state is AssetState.PENDING
    current = assets.get("still")
    assert current.asset.checksum == digest(b"new still")
    assert current.state is AssetState.PENDING and current.attempts == 0
    assert current.media_key is None and current.verified_at is None
    assert remote.live_uploads == []


def test_linked_motion_is_not_uploaded_separately_even_if_visible(rig):
    worker, assets, _, remote, _, _, motion = rig
    assets.upsert_pending(replace(motion, visibility="timeline"), Priority.WEBHOOK)
    item = next(row for row in assets.claim_next(20) if row.asset.immich_id == "motion")
    result = worker.process(item)
    assert result.state is AssetState.INELIGIBLE
    assert result.reason == "live_photo_motion"
    assert remote.uploads == []


def test_bandwidth_accounts_for_both_components_and_preserves_the_paid_deferral(rig):
    worker, assets, _, remote, clock, _, _ = rig
    bandwidth = Mock()
    bandwidth.take.return_value = 100
    worker._bandwidth = bandwidth
    assert worker.process(claim(assets)).deferred
    bandwidth.take.assert_called_once_with(11)
    assert remote.live_uploads == []
    clock.advance(timedelta(seconds=100))
    assert worker.process(claim(assets)).state is AssetState.SYNCED
    bandwidth.take.assert_called_once_with(11)


def test_existing_still_repair_meters_only_motion_upload_bytes(rig):
    worker, assets, _, remote, _, parent, _ = rig
    remote.present[parent.checksum] = "existing"
    worker._bandwidth = Mock()
    worker._bandwidth.take.return_value = 100
    assert worker.process(claim(assets)).deferred
    worker._bandwidth.take.assert_called_once_with(6)


def require_existing_still_for_separate_motion(remote):
    native = remote.upload_live_photo

    def guarded(*args, **kwargs):
        if not kwargs.get("existing_key") and kwargs["motion_checksum"] in remote.present:
            raise GPhotosError(
                "A separate motion component exists in Google Photos; automatic pairing is not supported",
                ErrorClass.UNSUPPORTED_MEDIA,
            )
        return native(*args, **kwargs)

    remote.upload_live_photo = Mock(side_effect=guarded)


def test_motion_only_match_creates_one_still_then_pairs_and_deduplicates(rig, tmp_path):
    worker, assets, _, remote, clock, parent, motion = rig
    remote.present[motion.checksum] = "original-video"
    require_existing_still_for_separate_motion(remote)

    result = worker.process(claim(assets))

    assert result.state is AssetState.SYNCED
    assert result.outcome is Outcome.UPLOADED
    assert remote.uploads == [(parent.checksum, parent.filename)]
    assert remote.live_uploads == [(parent.checksum, motion.checksum)]
    assert result.media_key == remote.present[parent.checksum]
    assert remote.upload_live_photo.call_args.kwargs["existing_key"] == result.media_key
    assert remote.present[motion.checksum] == "original-video"
    assert assets.get("still").verified_at is not None
    assert assets.get("still").motion_checksum == motion.checksum
    assert assets.get("still").commit_started_at is None
    assert remote.trashed == []
    assert list((tmp_path / "scratch").iterdir()) == []

    fresh = AssetRepo(connect(tmp_path / "motion-only-empty-ledger.db"), clock)
    fresh.upsert_pending(parent, Priority.BACKFILL)
    replacement = Worker(fresh, remote, worker._resolver, Filters(), RetryPolicy(jitter=0), clock)
    repeated = replacement.process(claim(fresh))
    assert repeated.outcome is Outcome.ALREADY_PRESENT
    assert repeated.media_key == result.media_key
    assert len(remote.uploads) == len(remote.live_uploads) == 1


@pytest.mark.parametrize("failure_phase", ["still_reply", "still_verification", "native_reply"])
def test_motion_only_partial_work_recovers_after_restart_without_reupload(rig, tmp_path, failure_phase):
    worker, assets, _, remote, clock, parent, motion = rig
    remote.present[motion.checksum] = "original-video"
    require_existing_still_for_separate_motion(remote)
    upload_still = remote.upload
    upload_native = remote.upload_live_photo
    verify_original = remote.verify_original

    def lose_still_reply(*args, **kwargs):
        upload_still(*args, **kwargs)
        raise GPhotosError("Still accepted but reply lost", ErrorClass.TRANSIENT)

    def lose_native_reply(*args, **kwargs):
        upload_native(*args, **kwargs)
        raise GPhotosError("Native commit accepted but reply lost", ErrorClass.TRANSIENT)

    if failure_phase == "still_reply":
        remote.upload = lose_still_reply
    elif failure_phase == "still_verification":
        remote.verify_original = Mock(
            side_effect=GPhotosError("Still original is not ready", ErrorClass.TRANSIENT)
        )
    else:
        remote.upload_live_photo = lose_native_reply

    result = worker.process(claim(assets))
    assert result.state is AssetState.PENDING
    assert assets.synced_count() == 0
    assert assets.get("still").verified_at is None
    photo_key = remote.present[parent.checksum]
    assert remote.uploads == [(parent.checksum, parent.filename)]
    if failure_phase == "native_reply":
        assert assets.get("still").commit_started_at is not None
        assert assets.get("still").commit_phase == "live_photo"
        assert assets.get("still").media_key == photo_key
        # The recorded destination must recover a committed pair even when the
        # checksum lookup temporarily misses it after restart.
        del remote.present[parent.checksum]
    else:
        assert assets.get("still").commit_started_at is not None
        assert assets.get("still").commit_phase == "live_photo_still"
        assert remote.live_uploads == []
        if failure_phase == "still_verification":
            lookup = remote.exists
            remote.exists = lambda checksum: None if checksum == parent.checksum else lookup(checksum)

    remote.upload = upload_still
    remote.upload_live_photo = upload_native
    remote.verify_original = verify_original
    clock.advance(timedelta(hours=1))
    restarted = AssetRepo(connect(tmp_path / "state.db"), clock)
    replacement = Worker(restarted, remote, worker._resolver, Filters(), RetryPolicy(jitter=0), clock)
    recovered = replacement.process(claim(restarted))
    assert recovered.state is AssetState.SYNCED
    assert recovered.media_key == photo_key
    assert restarted.get("still").verified_at is not None
    assert restarted.get("still").commit_phase is None
    assert len(remote.uploads) == len(remote.live_uploads) == 1
    assert remote.present[motion.checksum] == "original-video"
    assert remote.trashed == []


def test_motion_only_repair_meters_both_components_before_creating_the_still(rig):
    worker, assets, _, remote, clock, parent, motion = rig
    remote.present[motion.checksum] = "original-video"
    require_existing_still_for_separate_motion(remote)
    bandwidth = Mock()
    bandwidth.take.return_value = 100
    worker._bandwidth = bandwidth
    assert worker.process(claim(assets)).deferred
    bandwidth.take.assert_called_once_with(parent.size_bytes + motion.size_bytes)
    assert remote.uploads == []
    assert remote.live_uploads == []

    clock.advance(timedelta(seconds=100))
    assert worker.process(claim(assets)).state is AssetState.SYNCED
    bandwidth.take.assert_called_once_with(parent.size_bytes + motion.size_bytes)
    assert len(remote.uploads) == len(remote.live_uploads) == 1


def test_motion_only_lost_still_reply_waits_through_a_negative_lookup_after_restart(rig, tmp_path):
    worker, assets, _, remote, clock, parent, motion = rig
    remote.present[motion.checksum] = "original-video"
    require_existing_still_for_separate_motion(remote)
    upload = remote.upload
    lookup = remote.exists

    def lost_reply(*args, **kwargs):
        upload(*args, **kwargs)
        raise GPhotosError("Generated lost still response", ErrorClass.TRANSIENT)

    remote.upload = lost_reply
    assert worker.process(claim(assets)).state is AssetState.PENDING
    first = assets.get("still")
    assets._conn.close()
    remote.upload = upload
    remote.exists = lambda checksum: None if checksum == parent.checksum else lookup(checksum)
    clock.advance(timedelta(hours=1))
    reopened = AssetRepo(connect(tmp_path / "state.db"), clock)
    replacement = Worker(reopened, remote, worker._resolver, Filters(), RetryPolicy(jitter=0), clock)
    held = replacement.process(claim(reopened))
    assert len(remote.uploads) == 1 and remote.live_uploads == []
    assert held.state is AssetState.PENDING and first.commit_started_at is not None
    assert first.commit_phase == "live_photo_still" and reopened.get("still").commit_started_at is not None
    remote.exists = lookup
    clock.advance(timedelta(hours=1))
    recovered = replacement.process(claim(reopened))
    assert recovered.state is AssetState.SYNCED
    assert len(remote.uploads) == len(remote.live_uploads) == 1
    assert remote.present[motion.checksum] == "original-video" and remote.trashed == []
