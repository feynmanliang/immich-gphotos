"""Exercise receipt ordering and failure behavior against actual SQLite WAL."""

import sqlite3
from dataclasses import replace

import pytest

from immich_gphotos.clock import FakeClock
from immich_gphotos.models import Asset, AssetState, ErrorClass, Priority
from immich_gphotos.store.assets import AssetRepo
from immich_gphotos.store.db import connect


@pytest.fixture
def receipt_repo(tmp_path):
    connection = connect(tmp_path / "generated-receipts.db")
    levels = []

    class ObservedConnection:
        def __getattr__(self, name):
            return getattr(connection, name)

        def execute(self, statement, parameters=()):
            if statement.startswith(
                (
                    "UPDATE asset SET commit_started_at",
                    "UPDATE asset SET media_key = COALESCE",
                    "UPDATE asset SET media_key = ?, commit_started_at = NULL",
                )
            ):
                levels.append(connection.execute("PRAGMA synchronous").fetchone()[0])
            return connection.execute(statement, parameters)

    repo = AssetRepo(ObservedConnection(), FakeClock())
    asset = Asset(
        immich_id="generated-receipt-asset",
        checksum="generated-checksum",
        filename="generated.jpg",
        type="IMAGE",
        size_bytes=10,
        immich_updated_at="2026-12-12T00:00:00Z",
        original_path=None,
        visibility="timeline",
        is_offline=False,
        is_trashed=False,
    )
    repo.upsert_pending(asset, Priority.WEBHOOK)
    stored = repo.claim_next(limit=1)[0]
    yield repo, stored, connection, levels
    connection.close()


@pytest.mark.parametrize("operation", ["intent", "presence"])
@pytest.mark.parametrize("initial", [0, 1, 2, 3])
def test_receipt_syncs_before_return_and_preserves_connection_setting(receipt_repo, operation, initial):
    repo, stored, connection, levels = receipt_repo
    connection.execute(f"PRAGMA synchronous={initial}")
    if operation == "intent":
        assert repo.mark_commit_started(stored, None, None)
        assert repo.get(stored.asset.immich_id).commit_started_at is not None
    else:
        assert repo.record_existing_key(stored, "generated-existing-key")
        assert repo.get(stored.asset.immich_id).media_key == "generated-existing-key"
        assert repo.get(stored.asset.immich_id).commit_started_at is None
    assert levels == [max(initial, 2)]
    assert connection.execute("PRAGMA synchronous").fetchone()[0] == initial


@pytest.mark.parametrize("phase", [None, "live_photo"])
@pytest.mark.parametrize("known_still", [False, True])
@pytest.mark.parametrize("new_motion", [None, "generated-new-motion"])
def test_unresolved_native_motion_identity_is_not_rewritten(receipt_repo, phase, known_still, new_motion):
    from immich_gphotos.models import CommitPhase, PendingCommitSourceChangedError

    repo, stored, connection, _ = receipt_repo
    stored = repo.record_content_checksums(stored, "generated-still", motion_checksum="generated-old-motion")
    assert repo.mark_commit_started(stored, "generated-old-motion", None, phase=CommitPhase.LIVE_PHOTO)
    if phase is None:
        connection.execute("UPDATE asset SET commit_phase=NULL")
    if not known_still:
        connection.execute("UPDATE asset SET content_checksum=NULL")
    prior = repo.get(stored.asset.immich_id)
    changes = connection.total_changes
    with pytest.raises(PendingCommitSourceChangedError, match="Motion changed"):
        repo.record_content_checksums(prior, "generated-still", motion_checksum=new_motion)
    assert repo.get(stored.asset.immich_id) == prior and connection.total_changes == changes


@pytest.mark.parametrize("stale", ["revision", "claim"])
def test_motion_conflict_check_cannot_mutate_or_misclassify_a_stale_claim(receipt_repo, stale):
    from immich_gphotos.models import CommitPhase

    repo, stored, _, _ = receipt_repo
    stored = repo.record_content_checksums(stored, "generated-still", motion_checksum="generated-old-motion")
    assert repo.mark_commit_started(stored, "generated-old-motion", None, phase=CommitPhase.LIVE_PHOTO)
    if stale == "revision":
        repo.upsert_pending(replace(stored.asset, live_photo_video_id="generated-new-link"), Priority.WEBHOOK)
    else:
        repo.mark_failed(stored.asset.immich_id, ErrorClass.TRANSIENT, "Generated claim released")
    prior = repo.get(stored.asset.immich_id)
    assert repo.record_content_checksums(stored, "generated-still", motion_checksum="new-motion") is None
    assert repo.get(stored.asset.immich_id) == prior


@pytest.mark.parametrize("initial", [0, 1, 2, 3])
def test_late_pairing_checkpoints_the_verified_original_before_native_commit(receipt_repo, initial):
    from immich_gphotos.models import CommitPhase

    repo, stored, connection, levels = receipt_repo
    assert repo.mark_commit_started(stored, None, None, phase=CommitPhase.ORIGINAL)
    repo.upsert_pending(replace(stored.asset, live_photo_video_id="generated-late-link"), Priority.WEBHOOK)
    current = repo.claim_next(limit=1)[0]
    assert current.commit_phase is CommitPhase.ORIGINAL
    levels.clear()
    connection.execute(f"PRAGMA synchronous={initial}")
    assert repo.finish_verified_still_commit(current, "generated-verified-original")
    after = repo.get(stored.asset.immich_id)
    assert after.media_key == "generated-verified-original" and after.commit_started_at is None
    assert levels == [max(initial, 2)] and connection.execute("PRAGMA synchronous").fetchone()[0] == initial


@pytest.mark.parametrize("operation", ["intent", "presence"])
def test_receipt_failure_restores_sync_and_keeps_row_unchanged(receipt_repo, operation):
    repo, stored, connection, levels = receipt_repo
    connection.execute(
        "CREATE TRIGGER generated_fault BEFORE UPDATE OF media_key ON asset "
        "BEGIN SELECT RAISE(ABORT, 'generated receipt write failure'); END"
    )
    with pytest.raises(sqlite3.IntegrityError, match="generated receipt write failure"):
        if operation == "intent":
            repo.mark_commit_started(stored, None, None)
        else:
            repo.record_existing_key(stored, "generated-existing-key")
    after = repo.get(stored.asset.immich_id)
    assert after == stored
    assert levels == [2] and connection.execute("PRAGMA synchronous").fetchone()[0] == 1


@pytest.mark.parametrize("operation", ["intent", "presence"])
def test_receipt_refuses_an_uncommitted_outer_transaction(receipt_repo, operation):
    repo, stored, connection, levels = receipt_repo
    connection.execute("BEGIN IMMEDIATE")
    try:
        with pytest.raises(RuntimeError, match="autocommit"):
            if operation == "intent":
                repo.mark_commit_started(stored, None, None)
            else:
                repo.record_existing_key(stored, "generated-existing-key")
        assert connection.in_transaction and levels == []
        assert repo.get(stored.asset.immich_id) == stored
    finally:
        connection.execute("ROLLBACK")


def test_receipt_refuses_a_non_wal_database(receipt_repo):
    repo, stored, connection, levels = receipt_repo
    assert connection.execute("PRAGMA journal_mode=DELETE").fetchone()[0] == "delete"
    with pytest.raises(RuntimeError, match="WAL mode"):
        repo.mark_commit_started(stored, None, None)
    assert levels == [] and repo.get(stored.asset.immich_id) == stored


def test_new_presence_witness_blocks_a_stale_ordinary_commit(receipt_repo):
    repo, stored, _, _ = receipt_repo
    assert repo.record_existing_key(stored, "generated-existing-key")
    assert not repo.mark_commit_started(stored, None, None)
    after = repo.get(stored.asset.immich_id)
    assert after.media_key == "generated-existing-key" and after.commit_started_at is None


def test_presence_witness_does_not_overwrite_an_earlier_receipt(receipt_repo):
    repo, stored, _, _ = receipt_repo
    assert repo.record_existing_key(stored, "generated-original-key")
    assert repo.record_existing_key(stored, "generated-other-key")
    assert repo.get(stored.asset.immich_id).media_key == "generated-original-key"
    assert not repo.mark_commit_started(stored, "generated-motion", "generated-other-key")
    assert repo.mark_commit_started(stored, "generated-motion", "generated-original-key")


@pytest.mark.parametrize("operation", ["intent", "presence"])
def test_stale_revision_cannot_write_a_receipt(receipt_repo, operation):
    repo, stored, _, _ = receipt_repo
    repo.upsert_pending(replace(stored.asset, checksum="generated-new-content"), Priority.WEBHOOK)
    before = repo.get(stored.asset.immich_id)
    if operation == "intent":
        assert not repo.mark_commit_started(stored, None, None)
    else:
        assert not repo.record_existing_key(stored, "generated-existing-key")
    assert repo.get(stored.asset.immich_id) == before


@pytest.mark.parametrize("media_key", [None, "generated-known-key"])
def test_manual_retry_preserves_uncertain_commit_and_existing_receipt(receipt_repo, media_key):
    repo, stored, _, _ = receipt_repo
    assert repo.mark_commit_started(stored, None, media_key)
    prior = repo.get(stored.asset.immich_id)
    repo.mark_failed(stored.asset.immich_id, ErrorClass.TRANSIENT, "Generated uncertain commit")
    assert repo.retry_now(stored.asset.immich_id)
    after = repo.get(stored.asset.immich_id)
    assert after.state is AssetState.PENDING and after.attempts == 0
    assert after.commit_started_at == prior.commit_started_at and after.media_key == media_key


@pytest.mark.parametrize("initial", [0, 1, 2, 3])
def test_still_checkpoint_syncs_key_before_clearing_uncertainty(receipt_repo, initial):
    from immich_gphotos.models import CommitPhase

    repo, stored, connection, levels = receipt_repo
    assert repo.mark_commit_started(stored, "motion", None, phase=CommitPhase.LIVE_PHOTO_STILL)
    levels.clear()
    connection.execute(f"PRAGMA synchronous={initial}")
    assert repo.finish_verified_still_commit(stored, "verified-still-key")
    after = repo.get(stored.asset.immich_id)
    assert after.media_key == "verified-still-key"
    assert after.commit_started_at is None and after.commit_phase is None
    assert levels == [max(initial, 2)]
    assert connection.execute("PRAGMA synchronous").fetchone()[0] == initial


@pytest.mark.parametrize("phase", [None, "original", "live_photo"])
def test_still_checkpoint_cannot_clear_a_different_or_legacy_commit(receipt_repo, phase):
    repo, stored, connection, _ = receipt_repo
    assert repo.mark_commit_started(stored, "motion", "known-key")
    connection.execute("UPDATE asset SET commit_phase=?", (phase,))
    before = repo.get(stored.asset.immich_id)
    assert not repo.finish_verified_still_commit(stored, "known-key")
    assert repo.get(stored.asset.immich_id) == before


def test_still_checkpoint_cannot_replace_a_different_key_or_stale_revision(receipt_repo):
    from immich_gphotos.models import CommitPhase

    repo, stored, _, _ = receipt_repo
    assert repo.mark_commit_started(stored, "motion", "known-key", phase=CommitPhase.LIVE_PHOTO_STILL)
    before = repo.get(stored.asset.immich_id)
    assert not repo.finish_verified_still_commit(stored, "different-key")
    assert repo.get(stored.asset.immich_id) == before
    repo.upsert_pending(replace(stored.asset, checksum="generated-new-content"), Priority.WEBHOOK)
    newer = repo.get(stored.asset.immich_id)
    assert not repo.finish_verified_still_commit(stored, "known-key")
    assert repo.get(stored.asset.immich_id) == newer
