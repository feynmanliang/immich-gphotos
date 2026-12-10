import base64
import hashlib
from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from immich_gphotos.clock import FakeClock
from immich_gphotos.config import DeletionPolicy, Filters, RetryPolicy, Settings
from immich_gphotos.gphotos.fake import FakeGooglePhotosClient
from immich_gphotos.gphotos.protocol import GPhotosError
from immich_gphotos.immich.fake import FakeImmichClient
from immich_gphotos.models import Asset, AssetState, ErrorClass, Outcome, Priority
from immich_gphotos.store.assets import AssetRepo
from immich_gphotos.store.db import connect
from immich_gphotos.sync.bytes import ByteResolver
from immich_gphotos.sync.deletions import DeletionSweeper
from immich_gphotos.sync.worker import Worker


def digest(data):
    return base64.b64encode(hashlib.sha1(data).digest()).decode()


@pytest.fixture
def rig(tmp_path):
    clock = FakeClock()
    assets = AssetRepo(connect(tmp_path / "state.db"), clock)
    source = FakeImmichClient()
    remote = FakeGooglePhotosClient()
    remote.exists = Mock(wraps=remote.exists)
    resolver = ByteResolver(source, tmp_path / "scratch", allow_direct=False)
    worker = Worker(assets, remote, resolver, Filters(), RetryPolicy(jitter=0), clock, verify_originals=True)
    return SimpleNamespace(
        clock=clock, assets=assets, source=source, remote=remote, worker=worker, root=tmp_path
    )


def add(rig, asset_id="still", data=b"original still", *, motion_id=None, video=False):
    path = f"/external/family photos/{asset_id}.{'mov' if video else 'heic'}"
    asset = Asset(
        immich_id=asset_id,
        checksum=digest(f"path:{path}".encode()),
        filename=path.rsplit("/", 1)[1],
        type="VIDEO" if video else "IMAGE",
        size_bytes=len(data),
        immich_updated_at="2026-12-09T12:00:00Z",
        original_path=path,
        visibility="timeline",
        is_offline=False,
        is_trashed=False,
        live_photo_video_id=motion_id,
    )
    rig.source.assets.append(asset)
    rig.source.contents[asset_id] = data
    rig.assets.upsert_pending(asset, Priority.RECONCILE)
    return asset


def claim(rig, asset_id="still"):
    return next(item for item in rig.assets.claim_next(20) if item.asset.immich_id == asset_id)


def update(rig, asset, **changes):
    current = replace(asset, immich_updated_at="2026-12-09T13:00:00Z", **changes)
    rig.source.assets[rig.source.assets.index(asset)] = current
    rig.assets.upsert_pending(current, Priority.RECONCILE)
    return current


@pytest.mark.parametrize("video", [False, True])
@pytest.mark.parametrize("verify", [False, True])
def test_external_dedup_uses_original_bytes_with_uploads_disabled(rig, video, verify):
    asset = add(rig, video=video)
    checksum = digest(rig.source.contents["still"])
    rig.worker._verify_originals = verify
    rig.remote.present[checksum] = "preexisting-google-item"
    rig.remote.upload = Mock(side_effect=AssertionError("uploads disabled"))
    rig.remote.upload_live_photo = Mock(side_effect=AssertionError("uploads disabled"))
    result = rig.worker.process(claim(rig))
    assert result.outcome is Outcome.ALREADY_PRESENT
    assert result.media_key == "preexisting-google-item"
    rig.remote.exists.assert_called_once_with(checksum)
    rig.remote.upload.assert_not_called()
    rig.remote.upload_live_photo.assert_not_called()
    row = rig.assets.get("still")
    assert row.asset.checksum == asset.checksum != checksum
    assert row.content_checksum == row.google_checksum == checksum
    assert (row.verified_at is not None) == verify
    assert rig.source.downloads == ["still"]
    assert list((rig.root / "scratch").iterdir()) == []
    assert rig.assets.media_key_for_checksum(checksum) == result.media_key
    assert rig.assets.media_key_for_checksum(asset.checksum) is None


def test_missing_external_original_uploads_once_using_its_content_hash(rig):
    asset = add(rig)
    checksum = digest(rig.source.contents["still"])
    result = rig.worker.process(claim(rig))
    assert result.outcome is Outcome.UPLOADED
    assert rig.remote.uploads == [(checksum, asset.filename)]
    assert rig.source.downloads == ["still"]
    assert rig.assets.get("still").verified_at
    rig.assets.upsert_pending(asset, Priority.BACKFILL, audit=True, scan_id="audit")
    assert rig.worker.process(claim(rig)).outcome is Outcome.ALREADY_PRESENT
    assert len(rig.remote.uploads) == 1


def test_external_original_defers_without_reading_outside_transfer_window(rig):
    add(rig)
    assert rig.worker.process(claim(rig), transfer_allowed=False).deferred
    assert rig.source.downloads == []
    rig.remote.exists.assert_not_called()


def test_changed_bytes_at_the_same_external_path_are_discovered_incrementally(rig):
    asset = add(rig, data=b"old contents")
    old_key = rig.worker.process(claim(rig)).media_key
    rig.source.contents["still"] = b"new contents"
    current = update(rig, asset)
    assert current.checksum == asset.checksum
    assert rig.assets.get("still").state is AssetState.PENDING
    result = rig.worker.process(claim(rig))
    assert result.outcome is Outcome.UPLOADED
    assert result.media_key != old_key
    assert rig.assets.get("still").content_checksum == digest(b"new contents")
    assert [item[0] for item in rig.remote.uploads] == [digest(b"old contents"), digest(b"new contents")]


def test_full_audit_rehashes_even_when_external_metadata_did_not_change(rig):
    asset = add(rig)
    rig.worker.process(claim(rig))
    rig.source.contents["still"] = b"modified still"
    rig.assets.upsert_pending(asset, Priority.BACKFILL, audit=True, scan_id="audit")
    assert rig.worker.process(claim(rig)).outcome is Outcome.UPLOADED
    assert rig.assets.get("still").content_checksum == digest(rig.source.contents["still"])


@pytest.mark.parametrize("rename", [False, True])
def test_metadata_or_path_change_preserves_an_unchanged_google_receipt(rig, rename):
    asset = add(rig)
    key = rig.worker.process(claim(rig)).media_key
    changes = {}
    if rename:
        path = "/external/renamed/照片.heic"
        changes = {"original_path": path, "checksum": digest(f"path:{path}".encode())}
    update(rig, asset, **changes)
    result = rig.worker.process(claim(rig))
    assert result.outcome is Outcome.ALREADY_PRESENT and result.media_key == key
    assert len(rig.remote.uploads) == 1


def test_metadata_change_does_not_recreate_a_previously_deleted_google_original(rig):
    asset = add(rig)
    key = rig.worker.process(claim(rig)).media_key
    rig.remote.present.clear()
    update(rig, asset)
    result = rig.worker.process(claim(rig))
    assert result.error_class is ErrorClass.ASSET_UNAVAILABLE
    assert "missing or trashed" in result.reason
    assert rig.assets.get("still").media_key == key
    assert len(rig.remote.uploads) == 1


def test_newer_source_metadata_during_download_prevents_stale_google_lookup(rig):
    asset = add(rig)
    download = rig.source.download_original

    def change_source(asset_id, destination):
        download(asset_id, destination)
        update(rig, asset)

    rig.source.download_original = change_source
    result = rig.worker.process(claim(rig))
    assert result.state is AssetState.PENDING
    assert rig.assets.get("still").content_checksum is None
    rig.remote.exists.assert_not_called()
    assert rig.remote.uploads == []
    assert list((rig.root / "scratch").iterdir()) == []


@pytest.mark.parametrize("existing", ["none", "still", "pair"])
def test_external_live_photo_uses_both_content_hashes_and_replay_preserves_receipt(rig, existing):
    parent = add(rig, motion_id="motion")
    motion = add(rig, "motion", b"original motion", video=True)
    still_hash, motion_hash = digest(b"original still"), digest(b"original motion")
    if existing != "none":
        rig.remote.present[still_hash] = "existing"
    if existing == "pair":
        rig.remote.live_photos["existing"] = (still_hash, motion_hash)
        rig.remote.upload_live_photo = Mock(side_effect=AssertionError("uploads disabled"))
    result = rig.worker.process(claim(rig))
    assert result.state is AssetState.SYNCED
    assert result.outcome is (Outcome.ALREADY_PRESENT if existing == "pair" else Outcome.UPLOADED)
    row = rig.assets.get("still")
    assert row.content_checksum == still_hash
    assert row.motion_checksum == motion_hash
    assert row.motion_source_checksum == motion.checksum != motion_hash
    assert rig.remote.uploads == []
    if existing == "pair":
        rig.remote.upload_live_photo.assert_not_called()
    else:
        assert rig.remote.live_uploads == [(still_hash, motion_hash)]
    rig.assets.upsert_pending(motion, Priority.RECONCILE)
    rig.assets.upsert_pending(parent, Priority.WEBHOOK)
    assert rig.assets.get("still") == row


def test_external_embedded_motion_keeps_the_unchanged_single_original(rig):
    parent = add(rig, data=b"image + original motion + trailer", motion_id="motion")
    add(rig, "motion", b"original motion", video=True)
    assert rig.worker.process(claim(rig)).state is AssetState.SYNCED
    assert rig.remote.live_uploads == []
    assert rig.remote.uploads == [(digest(rig.source.contents["still"]), parent.filename)]


def test_external_ambiguous_commit_survives_metadata_refresh_and_restart(rig):
    parent = add(rig, motion_id="motion")
    add(rig, "motion", b"original motion", video=True)
    upload = rig.remote.upload_live_photo

    def lose_reply(*args, **kwargs):
        upload(*args, **kwargs)
        raise GPhotosError("lost commit reply", ErrorClass.TRANSIENT)

    rig.remote.upload_live_photo = lose_reply
    assert rig.worker.process(claim(rig)).state is AssetState.PENDING
    intent = rig.assets.get("still").commit_started_at
    assert intent
    update(rig, parent)
    assert rig.assets.get("still").commit_started_at == intent
    rig.clock.advance(timedelta(hours=1))
    rig.assets = AssetRepo(connect(rig.root / "state.db"), rig.clock)
    rig.worker = Worker(
        rig.assets,
        rig.remote,
        rig.worker._resolver,
        Filters(),
        RetryPolicy(jitter=0),
        rig.clock,
        verify_originals=True,
    )
    lookup = rig.remote.exists
    rig.remote.exists = Mock(return_value=None)
    assert rig.worker.process(claim(rig)).state is AssetState.PENDING
    assert len(rig.remote.live_uploads) == 1
    rig.remote.exists = lookup
    rig.clock.advance(timedelta(hours=1))
    assert rig.worker.process(claim(rig)).state is AssetState.SYNCED
    assert len(rig.remote.live_uploads) == 1


@pytest.mark.parametrize("changed_bytes", [False, True])
def test_external_motion_updates_recheck_the_parent_without_overwriting_a_conflict(rig, changed_bytes):
    add(rig, motion_id="motion")
    motion = add(rig, "motion", b"original motion", video=True)
    assert rig.worker.process(claim(rig)).state is AssetState.SYNCED
    if changed_bytes:
        rig.source.contents["motion"] = b"modified motion"
    update(rig, motion)
    assert rig.assets.get("still").state is AssetState.PENDING
    result = rig.worker.process(claim(rig))
    if changed_bytes:
        assert result.error_class is ErrorClass.UNSUPPORTED_MEDIA
        assert rig.assets.get("still").verified_at is None
    else:
        assert result.outcome is Outcome.ALREADY_PRESENT
    assert len(rig.remote.live_uploads) == 1


@pytest.mark.parametrize("has_content_receipt", [False, True])
def test_deletions_use_content_receipts_and_never_send_path_hashes(rig, has_content_receipt):
    asset = add(rig)
    if has_content_receipt:
        assert rig.worker.process(claim(rig)).state is AssetState.SYNCED
    else:
        rig.assets.mark_synced("still", "legacy", Outcome.UPLOADED)
    update(rig, asset, is_trashed=True)
    policy = DeletionPolicy(max_fraction=1.0)
    sweeper = DeletionSweeper(
        rig.remote, rig.assets, Settings(deletions_enabled=True, deletion_policy=policy)
    )
    plan = sweeper.plan()
    assert plan.blocked is not has_content_receipt
    assert sweeper.execute(plan) == int(has_content_receipt)
    assert rig.remote.trashed == ([digest(b"original still")] if has_content_receipt else [])


def test_external_original_size_mismatch_is_held_before_google_lookup(rig):
    add(rig)
    rig.source.contents["still"] = b"partial"
    result = rig.worker.process(claim(rig))
    assert result.error_class is ErrorClass.ASSET_UNAVAILABLE
    assert "size differs" in result.reason
    assert rig.assets.get("still").content_checksum is None
    rig.remote.exists.assert_not_called()
    assert rig.remote.uploads == []
