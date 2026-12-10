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
