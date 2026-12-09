import base64
import hashlib
from dataclasses import replace
from datetime import timedelta

import pytest

from immich_gphotos.clock import FakeClock
from immich_gphotos.config import Filters, RetryPolicy
from immich_gphotos.gphotos.fake import FakeGooglePhotosClient
from immich_gphotos.gphotos.protocol import GPhotosError
from immich_gphotos.immich.fake import FakeImmichClient
from immich_gphotos.models import Asset, AssetState, ErrorClass, Outcome, Priority
from immich_gphotos.store.assets import AssetRepo
from immich_gphotos.store.db import connect
from immich_gphotos.sync.bytes import ByteResolver
from immich_gphotos.sync.worker import Worker


@pytest.fixture
def rig(tmp_path):
    clock = FakeClock()
    original = b"original video bytes"
    asset = Asset(
        immich_id="video",
        checksum=base64.b64encode(hashlib.sha1(original).digest()).decode(),
        filename="video.mov",
        type="VIDEO",
        size_bytes=len(original),
        immich_updated_at=clock.now().isoformat(),
        original_path=None,
        visibility="timeline",
        is_offline=False,
        is_trashed=False,
    )
    source = FakeImmichClient([asset], {asset.immich_id: original})
    remote = FakeGooglePhotosClient()
    assets = AssetRepo(connect(tmp_path / "state.db"), clock)
    assets.upsert_pending(asset, Priority.BACKFILL)
    worker = Worker(
        assets,
        remote,
        ByteResolver(source, tmp_path / "scratch"),
        Filters(),
        RetryPolicy(jitter=0),
        clock,
        verify_originals=True,
    )
    return worker, assets, source, remote, clock, asset


def test_existing_match_requires_source_and_remote_verification(rig):
    worker, assets, source, remote, _, asset = rig
    remote.present[asset.checksum] = "existing"
    result = worker.process(assets.claim_next()[0])
    assert result.outcome is Outcome.ALREADY_PRESENT
    assert source.downloads == [asset.immich_id]
    assert remote.uploads == []
    assert assets.coverage() == {"verified_originals": 1, "catalog_only": 0, "verified_live_photos": 0}


def test_source_drift_does_not_accept_an_existing_google_hash(rig):
    worker, assets, source, remote, _, asset = rig
    remote.present[asset.checksum] = "existing"
    source.contents[asset.immich_id] = b"changed without an Immich rescan"
    result = worker.process(assets.claim_next()[0])
    assert result.error_class is ErrorClass.ASSET_UNAVAILABLE
    assert assets.get(asset.immich_id).verified_at is None
    assert remote.uploads == []


def test_a_late_motion_link_is_discovered_before_uploading_the_still(rig):
    worker, assets, source, remote, _, asset = rig
    source.assets[0] = replace(asset, type="IMAGE", live_photo_video_id="late-motion")
    result = worker.process(assets.claim_next()[0])
    assert result.state is AssetState.PENDING
    assert assets.get(asset.immich_id).asset.live_photo_video_id == "late-motion"
    assert source.downloads == [] and remote.uploads == []


def test_a_queued_asset_trashed_in_immich_is_not_uploaded(rig):
    worker, assets, source, remote, _, asset = rig
    source.assets[0] = replace(asset, is_trashed=True)
    assert worker.process(assets.claim_next()[0]).state is AssetState.INELIGIBLE
    assert source.downloads == [] and remote.uploads == []


def test_accepted_upload_is_reverified_after_restart_without_uploading_again(rig, tmp_path):
    worker, assets, source, remote, clock, asset = rig
    remote.fail_methods["verify_original"] = GPhotosError("processing", ErrorClass.TRANSIENT)
    result = worker.process(assets.claim_next()[0])
    assert result.state is AssetState.PENDING
    assert assets.get(asset.immich_id).commit_started_at is not None
    assert len(remote.uploads) == 1
    remote.fail_methods.clear()
    remote.exists = lambda checksum: None  # The hash index still lags the accepted original.
    clock.advance(timedelta(minutes=1))
    restarted = Worker(
        assets,
        remote,
        ByteResolver(source, tmp_path / "scratch"),
        Filters(),
        RetryPolicy(),
        clock,
        verify_originals=True,
    )
    result = restarted.process(assets.claim_next()[0])
    assert result.state is AssetState.SYNCED
    assert result.outcome is Outcome.UPLOADED
    assert len(remote.uploads) == 1


def test_closed_window_defers_original_verification_without_moving_bytes(rig):
    worker, assets, source, remote, _, asset = rig
    remote.present[asset.checksum] = "existing"
    assert worker.process(assets.claim_next()[0], transfer_allowed=False).deferred
    assert source.downloads == []
    assert remote.uploads == []


def test_failed_hash_lookup_never_falls_through_to_upload(rig):
    worker, assets, source, remote, _, _ = rig
    remote.fail_methods["exists"] = GPhotosError("lookup unavailable", ErrorClass.TRANSIENT)
    result = worker.process(assets.claim_next()[0])
    assert result.state is AssetState.PENDING
    assert source.downloads == []
    assert remote.uploads == []


def test_a_known_google_item_that_disappears_is_not_recreated(rig):
    worker, assets, source, remote, _, asset = rig
    assets.mark_synced(asset.immich_id, "previous-original", Outcome.ALREADY_PRESENT, verified=True)
    assets.upsert_pending(asset, Priority.BACKFILL, scan_id="audit", audit=True)
    result = worker.process(assets.claim_next()[0])
    assert result.state is AssetState.PENDING
    assert result.error_class is ErrorClass.ASSET_UNAVAILABLE
    assert assets.get(asset.immich_id).verified_at is None
    assert source.downloads == [] and remote.uploads == []


def test_old_failure_cannot_overwrite_a_new_source_revision(rig):
    worker, assets, _, remote, _, asset = rig

    def changed_during_lookup(checksum):
        assets.upsert_pending(replace(asset, checksum="new checksum"), Priority.WEBHOOK)
        raise GPhotosError("old attempt failed", ErrorClass.TRANSIENT)

    remote.exists = changed_during_lookup
    worker.process(assets.claim_next()[0])
    current = assets.get(asset.immich_id)
    assert current.asset.checksum == "new checksum"
    assert current.attempts == 0 and current.last_error is None
    assert current.state is AssetState.PENDING
