import hashlib
import io
import json
from dataclasses import replace
from unittest.mock import MagicMock

import httpx
import pytest
import requests

from immich_gphotos import takeout
from immich_gphotos.checksum import normalize_checksum
from immich_gphotos.clock import FakeClock
from immich_gphotos.config import Filters, RetryPolicy
from immich_gphotos.gphotos.fake import FakeGooglePhotosClient
from immich_gphotos.gphotos.live_photos import PrepareDownloadNotFound
from immich_gphotos.gphotos.protocol import GPhotosError
from immich_gphotos.immich.fake import FakeImmichClient
from immich_gphotos.models import Asset, AssetState, ErrorClass, Outcome, Priority
from immich_gphotos.store.assets import AssetRepo
from immich_gphotos.store.db import connect
from immich_gphotos.store.kv import SettingRepo
from immich_gphotos.sync.bytes import ByteResolver
from immich_gphotos.sync.worker import Worker

VIDEO = b"original MOV"
SHA = normalize_checksum(hashlib.sha1(VIDEO).digest())
ASSET = Asset(
    "test", SHA, "renamed.mov", "VIDEO", len(VIDEO), "2026-12-01T00:00:00Z", None, "timeline", False, False
)


def export(video=VIDEO, key="abc"):
    sidecar = {"title": "video.mov", "url": "https://photos.google.com/photo/" + key}
    return io.BytesIO(json.dumps(sidecar).encode() + b"\n" + video)


def prepare_error(status):
    response = requests.Response()
    response.status_code = status
    return requests.HTTPError(response=response)


@pytest.fixture
def rig(tmp_path, monkeypatch):
    db = connect(tmp_path / "t.db")
    for key in ("immich_url", "immich_api_key", "google_auth_data"):
        SettingRepo(db).set(key, "fixture")
    repo = AssetRepo(db, FakeClock())
    repo.upsert_pending(ASSET, Priority.BACKFILL)
    repo.mark_failed("test", ErrorClass.ASSET_UNAVAILABLE, "unavailable")
    immich = MagicMock()
    immich.get_asset.return_value = ASSET
    immich._client.stream.return_value.__enter__.return_value = httpx.Response(200, content=VIDEO)
    google = MagicMock()
    google.exists.return_value = "abc"
    google._client.api.get_download_urls.side_effect = prepare_error(404)
    monkeypatch.setattr(takeout, "HttpImmichClient", lambda *a: immich)
    monkeypatch.setattr(takeout, "GpmcClient", lambda *a: google)
    yield db, repo, immich, google
    db.close()


@pytest.mark.parametrize("prior_key", [None, "abc"])
def test_dry_run_apply_and_recheck(rig, prior_key):
    db, repo, _, google = rig
    db.execute("UPDATE asset SET media_key = ?", (prior_key,))
    db.execute("PRAGMA query_only=1")
    assert "dry run" in takeout.verify(db, "test", export())
    assert repo.get("test").state == AssetState.FAILED
    db.execute("PRAGMA query_only=0")
    takeout.verify(db, "test", export(), apply=True)
    receipt = repo.get("test")
    assert receipt.state == AssetState.SYNCED and receipt.outcome == Outcome.ALREADY_PRESENT
    assert receipt.media_key == "abc" and receipt.verified_at
    assert repo.takeout_video_digest(receipt, "abc") == hashlib.sha256(VIDEO).hexdigest()
    assert not repo.retry_now("test")
    before = db.total_changes
    takeout.verify(db, "test", export(), apply=True)
    db.execute("PRAGMA query_only=1")
    takeout.verify(db, "test", export(), check=True)
    assert db.total_changes == before
    google.upload.assert_not_called()


@pytest.mark.parametrize(
    "case",
    [
        "short",
        "excess",
        "mismatch",
        "wrong_url",
        "wrong_key",
        "missing",
        "trash",
        "ready",
        "intent",
        "pair",
        "linked",
        "new_version",
        "stale",
        "account",
        "check",
        "rollback",
        "other_owner",
    ],
)
def test_refusal_leaves_no_proof(rig, case, monkeypatch):
    db, repo, immich, google = rig
    stream = export()
    if case == "short":
        stream = export(VIDEO[:-1])
    elif case == "excess":
        stream = export(VIDEO + b"!")
    elif case == "mismatch":
        stream = export(VIDEO.upper())
    elif case == "wrong_url":
        stream = export(key="wrong")
    elif case == "wrong_key":
        db.execute("UPDATE asset SET media_key = 'other'")
    elif case == "missing":
        google.exists.side_effect = ["abc", None]
    elif case == "trash":
        google._client.api.get_download_urls.side_effect = prepare_error(410)
    elif case == "ready":
        google._client.api.get_download_urls.side_effect = None
    elif case == "intent":
        db.execute("UPDATE asset SET commit_started_at = 'yesterday'")
    elif case == "pair":
        db.execute("UPDATE asset SET live_photo_video_id = 'motion'")
    elif case == "linked":
        repo.upsert_pending(replace(ASSET, immich_id="parent", live_photo_video_id="test"), Priority.WEBHOOK)
    elif case == "new_version":
        immich.get_asset.side_effect = [ASSET, replace(ASSET, checksum="changed")]
    elif case == "stale":
        google.exists.side_effect = lambda *_: repo.retry_now("test") and "abc"
    elif case == "account":

        def change_auth(*args):
            SettingRepo(db).set("google_auth_data", "other")
            return "abc"

        google.exists.side_effect = change_auth
    elif case == "rollback":
        monkeypatch.setattr(AssetRepo, "mark_synced", lambda *a, **kw: False)
    elif case == "other_owner":
        repo.upsert_pending(replace(ASSET, immich_id="other"), Priority.WEBHOOK)
        repo.mark_synced("other", "abc", Outcome.ALREADY_PRESENT)
    with pytest.raises(takeout.Refused):
        takeout.verify(db, "test", stream, apply=case != "check", check=case == "check")
    assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='takeout_video'").fetchone()
    assert repo.get("test").state != AssetState.SYNCED
    google.upload.assert_not_called()


@pytest.mark.parametrize("case", ["same", "key", "missing", "digest", "revision", "generic_error", "online"])
def test_weekly_audit_demands_live_lookup_and_exact_source(rig, tmp_path, case):
    db, repo, _, _ = rig
    takeout.verify(db, "test", export(), apply=True)
    repo.upsert_pending(ASSET, Priority.BACKFILL, audit=True, scan_id="next")
    if case == "digest":
        db.execute("UPDATE takeout_video SET sha256='wrong'")
    if case == "revision":
        db.execute("UPDATE asset SET revision=revision+1")
    immich = FakeImmichClient(assets=[ASSET], contents={"test": VIDEO})
    google = FakeGooglePhotosClient({SHA: "other" if case == "key" else "abc"})
    if case == "missing":
        google.present.clear()
    if case != "online":
        error = GPhotosError if case == "generic_error" else PrepareDownloadNotFound
        google.fail_methods["verify_original"] = error("no original", ErrorClass.ASSET_UNAVAILABLE)
    worker = Worker(
        repo,
        google,
        ByteResolver(immich, scratch=tmp_path / "scratch"),
        Filters(),
        RetryPolicy(max_attempts=1),
        FakeClock(),
        verify_originals=True,
    )
    result = worker.process(repo.claim_next()[0])
    assert (result.state == AssetState.SYNCED) == (case in ("same", "online"))
    assert not google.uploads


def test_external_video_requires_recorded_content_digest(rig):
    db, repo, immich, _ = rig
    path = "/external/clip.mov"
    path_hash = normalize_checksum(hashlib.sha1(("path:" + path).encode()).digest())
    external = replace(ASSET, original_path=path, checksum=path_hash)
    db.execute("UPDATE asset SET original_path=?, checksum=?", (path, path_hash))
    immich.get_asset.return_value = external
    with pytest.raises(takeout.Refused):
        takeout.verify(db, "test", export(), apply=True)
    db.execute("UPDATE asset SET content_checksum=?", (SHA,))
    takeout.verify(db, "test", export(), apply=True)
    receipt = repo.get("test")
    assert receipt.asset.has_path_checksum
    assert receipt.google_checksum == SHA
    assert receipt.verified_at
