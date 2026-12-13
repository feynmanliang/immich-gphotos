import json
from dataclasses import replace

import pytest

from immich_gphotos.accounts.build import build_account_services
from immich_gphotos.clock import FakeClock
from immich_gphotos.composition import rebuild_runtime
from immich_gphotos.config import MAX_EXCLUSION_FILE_BYTES, Filters, RetryPolicy, load_asset_exclusions
from immich_gphotos.models import ASSET_EXCLUDED_REASON, Asset, AssetState, Outcome, Priority
from immich_gphotos.store.assets import AssetRepo
from immich_gphotos.store.db import connect
from immich_gphotos.sync.eligibility import check_eligibility
from immich_gphotos.sync.throttle import TokenBucket
from immich_gphotos.sync.worker import Worker

EXCLUDED = "a9cc9db6-5079-4b53-a175-c942ae67a2d4"
ORIGINAL = "43b12b62-5d9e-4412-bf7c-d72a030d4718"
MOTION = "71ac7f05-42fe-4cda-938a-9a6ce407751f"
ASSET = Asset(
    immich_id=EXCLUDED,
    checksum="qvTGHdzF6KLavt4PO0gs2a6pQ00=",
    filename="example-Apple-restore.jpg",
    type="IMAGE",
    size_bytes=1024,
    immich_updated_at="2026-01-01T00:00:00Z",
    original_path="/nonexistent/source.jpg",
    visibility="archive",
    is_offline=False,
    is_trashed=False,
)


class NoIO:
    def __init__(self):
        self.calls = []

    def __getattr__(self, name):
        self.calls.append(name)
        raise AssertionError("excluded asset attempted I/O")


def test_policy_is_optional_and_normalizes_uuid_case(tmp_path):
    assert load_asset_exclusions(None) == frozenset()
    path = tmp_path / "excluded.json"
    path.write_text(json.dumps([EXCLUDED, EXCLUDED.upper(), ORIGINAL]))
    assert load_asset_exclusions(str(path)) == frozenset({EXCLUDED, ORIGINAL})
    path.write_text("[]")
    assert load_asset_exclusions(str(path)) == frozenset()


@pytest.mark.parametrize(
    "content",
    [
        b"{",
        b"null",
        b"{}",
        b'"uuid"',
        b"[null]",
        b"[123]",
        b"[true]",
        b"[[]]",
        b'["not-a-uuid"]',
        json.dumps([EXCLUDED.replace("-", "")]).encode(),
        json.dumps(["{" + EXCLUDED + "}"]).encode(),
        json.dumps([" " + EXCLUDED]).encode(),
        b"\xff",
        b" " * (MAX_EXCLUSION_FILE_BYTES + 1),
    ],
)
def test_invalid_policy_stops_before_creating_ledger(tmp_path, content):
    path = tmp_path / "invalid.json"
    path.write_bytes(content)
    account = tmp_path / "account"
    with pytest.raises((ValueError, OSError)):
        build_account_services(account, env={"IGP_EXCLUDED_ASSET_IDS_FILE": str(path)})
    assert not account.exists()


@pytest.mark.parametrize("path", ["", "missing.json"])
def test_unreadable_policy_stops_before_creating_ledger(tmp_path, path):
    account = tmp_path / "account"
    value = str(tmp_path / path) if path else ""
    with pytest.raises((ValueError, OSError)):
        build_account_services(account, env={"IGP_EXCLUDED_ASSET_IDS_FILE": value})
    assert not account.exists()


def test_exact_identity_not_filename_or_archive_status():
    filters = Filters(excluded_asset_ids=frozenset({EXCLUDED}))
    assert check_eligibility(ASSET, filters) == ASSET_EXCLUDED_REASON
    assert check_eligibility(replace(ASSET, immich_id=ORIGINAL), filters) is None
    assert check_eligibility(replace(ASSET, filename="unrelated.jpg"), filters) == ASSET_EXCLUDED_REASON
    assert check_eligibility(replace(ASSET, immich_id=ORIGINAL, visibility="hidden"), filters) == "hidden"


def test_excluded_motion_blocks_the_linked_live_photo_before_io(tmp_path):
    clock = FakeClock()
    conn = connect(tmp_path / "ledger.db")
    repo = AssetRepo(conn, clock)
    parent = replace(ASSET, immich_id=ORIGINAL, live_photo_video_id=MOTION)
    filters = Filters(excluded_asset_ids=frozenset({MOTION}))
    assert check_eligibility(parent, filters) == ASSET_EXCLUDED_REASON
    assert check_eligibility(replace(parent, live_photo_video_id=None), filters) is None
    repo.upsert_pending(parent, Priority.BACKFILL)
    claimed = repo.claim_next()[0]
    google, resolver = NoIO(), NoIO()
    worker = Worker(repo, google, resolver, filters, RetryPolicy(), clock, verify_originals=True)
    assert worker.process(claimed).reason == ASSET_EXCLUDED_REASON
    assert google.calls == resolver.calls == []
    assert repo.get(MOTION) is None
    assert repo.upsert_pending(parent, Priority.RECONCILE)
    assert check_eligibility(repo.get(ORIGINAL).asset, Filters()) is None
    conn.close()


@pytest.mark.parametrize("kind,motion", [("IMAGE", None), ("IMAGE", MOTION), ("VIDEO", None)])
def test_excluded_asset_never_refreshes_downloads_or_contacts_google(tmp_path, kind, motion):
    clock = FakeClock()
    conn = connect(tmp_path / "ledger.db")
    repo = AssetRepo(conn, clock)
    asset = replace(ASSET, type=kind, live_photo_video_id=motion)
    repo.upsert_pending(asset, Priority.BACKFILL)
    claimed = repo.claim_next()[0]
    google, resolver = NoIO(), NoIO()
    worker = Worker(
        repo,
        google,
        resolver,
        Filters(excluded_asset_ids=frozenset({EXCLUDED})),
        RetryPolicy(),
        clock,
        verify_originals=True,
        bandwidth=TokenBucket(rate_bytes_per_second=5 * 1024 * 1024, clock=clock),
    )
    worker._throttle_prepaid.add(EXCLUDED)
    result = worker.process(claimed)
    assert result.state == AssetState.INELIGIBLE
    assert result.reason == ASSET_EXCLUDED_REASON
    assert repo.get(EXCLUDED).ineligible_reason == ASSET_EXCLUDED_REASON
    assert google.calls == resolver.calls == []
    assert worker._throttle_prepaid == set()
    conn.close()


def test_exclusion_preserves_uncertain_commit_across_reopen_and_removal(tmp_path):
    path = tmp_path / "ledger.db"
    clock = FakeClock()
    conn = connect(path)
    repo = AssetRepo(conn, clock)
    repo.upsert_pending(replace(ASSET, live_photo_video_id=MOTION), Priority.BACKFILL)
    claimed = repo.claim_next()[0]
    claimed = repo.record_content_checksums(
        claimed,
        ASSET.checksum,
        motion_checksum="motion-google-hash",
        motion_source_checksum="motion-source-hash",
    )
    assert repo.mark_commit_started(claimed, "motion-google-hash", "existing-google-key")
    before = repo.get(EXCLUDED)
    google, resolver = NoIO(), NoIO()
    worker = Worker(
        repo,
        google,
        resolver,
        Filters(excluded_asset_ids=frozenset({EXCLUDED})),
        RetryPolicy(),
        clock,
        verify_originals=True,
    )
    assert worker.process(before).reason == ASSET_EXCLUDED_REASON
    conn.close()
    conn = connect(path)
    repo = AssetRepo(conn, clock)
    after = repo.get(EXCLUDED)
    for field in (
        "media_key",
        "content_checksum",
        "motion_checksum",
        "motion_source_checksum",
        "commit_started_at",
    ):
        assert getattr(after, field) == getattr(before, field)
    assert after.commit_started_at is not None
    assert repo.upsert_pending(after.asset, Priority.RECONCILE)
    reconsidered = repo.get(EXCLUDED)
    assert reconsidered.state == AssetState.PENDING
    assert reconsidered.ineligible_reason is None
    assert reconsidered.commit_started_at == before.commit_started_at
    assert reconsidered.media_key == before.media_key
    assert check_eligibility(reconsidered.asset, Filters()) is None
    assert google.calls == resolver.calls == []
    conn.close()


def test_existing_synced_receipt_is_not_requeued_by_discovery(tmp_path):
    clock = FakeClock()
    conn = connect(tmp_path / "ledger.db")
    repo = AssetRepo(conn, clock)
    repo.upsert_pending(ASSET, Priority.BACKFILL)
    assert repo.mark_synced(
        EXCLUDED,
        "original-receipt",
        Outcome.UPLOADED,
        content_checksum=ASSET.checksum,
        motion_checksum="motion-hash",
        verified=True,
    )
    before = repo.get(EXCLUDED)
    assert not repo.upsert_pending(ASSET, Priority.RECONCILE)
    assert repo.get(EXCLUDED) == before
    assert repo.claim_next() == []
    conn.close()


def test_startup_restart_and_settings_rebuild_keep_policy_and_limits(tmp_path):
    path = tmp_path / "policy.json"
    path.write_text(json.dumps([EXCLUDED]))
    env = {"IGP_EXCLUDED_ASSET_IDS_FILE": str(path), "IGP_ALLOW_DIRECT_READS": "false"}
    limits = {"worker_threads": 1, "bandwidth_bytes_per_second": 5 * 1024 * 1024}
    for _ in range(2):
        services, _ = build_account_services(tmp_path / "account", env=env, global_settings=limits)
        try:
            for quality in ("original", "saver", "original"):
                rebuild_runtime(services, settings=replace(services.settings, quality=quality))
                assert services.settings.filters.excluded_asset_ids == frozenset({EXCLUDED})
                assert services.runtime._worker._filters.excluded_asset_ids == frozenset({EXCLUDED})
                assert services.settings.worker_threads == 1
                assert services.settings.bandwidth_bytes_per_second == 5 * 1024 * 1024
                assert (
                    check_eligibility(replace(ASSET, immich_id=ORIGINAL), services.settings.filters) is None
                )
        finally:
            services.runtime.close()
            services.conn.close()
    path.unlink()
    with pytest.raises(FileNotFoundError):
        build_account_services(tmp_path / "account", env=env, global_settings=limits)
