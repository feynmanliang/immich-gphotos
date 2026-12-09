from dataclasses import replace
from datetime import timedelta

import pytest

from immich_gphotos.clock import FakeClock
from immich_gphotos.config import Settings
from immich_gphotos.immich.fake import FakeImmichClient
from immich_gphotos.immich.protocol import AssetPage, ImmichError
from immich_gphotos.models import Asset, AssetState, Outcome, Priority
from immich_gphotos.store.assets import AssetRepo
from immich_gphotos.store.db import connect
from immich_gphotos.store.kv import CursorRepo
from immich_gphotos.sync.backfill import BACKFILL_CURSOR, BackfillJob, StalledPaginationError


def asset(i: str) -> Asset:
    return Asset(
        immich_id=i,
        checksum=f"sum-{i}",
        filename=f"{i}.jpg",
        type="IMAGE",
        size_bytes=1,
        immich_updated_at="2026-09-17T10:00:00Z",
        original_path=None,
        visibility="timeline",
        is_offline=False,
        is_trashed=False,
    )


@pytest.fixture
def rig(tmp_path):
    clock = FakeClock()
    conn = connect(tmp_path / "t.db")
    immich = FakeImmichClient(assets=[asset(str(i)) for i in range(5)])
    job = BackfillJob(
        immich, AssetRepo(conn, clock), CursorRepo(conn), Settings(reconcile_page_size=2), clock
    )
    return job, AssetRepo(conn, clock), CursorRepo(conn)


def test_backfill_does_nothing_until_started(rig):
    job, _, _ = rig
    immich = job._immich
    assert job.is_running() is False
    assert job.run_slice().scanned == 0
    assert immich.searches == []


def test_a_slice_walks_one_page_and_remembers_the_next(rig):
    job, assets, cursors = rig
    job.start()
    progress = job.run_slice(pages=1)
    assert (progress.scanned, progress.done) == (2, False)
    assert cursors.get(BACKFILL_CURSOR) == "2"
    assert assets.get("0").priority is Priority.BACKFILL


def test_running_to_completion_marks_done_and_clears_the_cursor(rig):
    job, assets, cursors = rig
    job.start()
    while not job.run_slice(pages=1).done:
        pass
    assert job.is_running() is False
    assert cursors.get(BACKFILL_CURSOR) is None
    assert len(assets.claim_next(limit=99)) == 5


def test_backfill_enqueues_at_the_lowest_priority(rig):
    job, assets, _ = rig
    job.start()
    job.run_slice(pages=99)
    assert assets.get("3").priority is Priority.BACKFILL


def test_reset_clears_progress(rig):
    job, _, cursors = rig
    job.start()
    job.run_slice(pages=1)
    job.reset()
    assert cursors.get(BACKFILL_CURSOR) is None
    assert job.is_running() is False


def test_full_audit_requeues_previously_synced_assets(rig):
    job, assets, _ = rig
    for i in range(5):
        assets.upsert_pending(asset(str(i)), Priority.WEBHOOK)
    assets.claim_next(limit=5)
    for i in range(5):
        assets.mark_synced(str(i), f"key-{i}", Outcome.UPLOADED)

    job.start()
    progress = job.run_slice(pages=99)
    assert progress.scanned == 5
    assert progress.enqueued == 5
    assert len(assets.claim_next(limit=99)) == 5


def test_pagination_that_does_not_advance_raises_instead_of_looping_forever(tmp_path):
    """A server bug or retried response repeating a page number must not spin
    a slice forever — it must fail loudly rather than re-walking one page."""
    clock = FakeClock()
    conn = connect(tmp_path / "t.db")

    class Stuck(FakeImmichClient):
        def search_assets(self, **kwargs):
            page = kwargs.get("page", 1)
            return AssetPage(assets=[asset("0")], next_page=page)

    immich = Stuck(assets=[asset("0")])
    cursors = CursorRepo(conn)
    job = BackfillJob(immich, AssetRepo(conn, clock), cursors, Settings(reconcile_page_size=2))
    job.start()

    with pytest.raises(StalledPaginationError):
        job.run_slice(pages=1)
    assert cursors.get(BACKFILL_CURSOR) == "1"


def finish(job):
    for _ in range(100):
        if job.run_slice().done:
            return
    pytest.fail("inventory failed to converge")


def test_manifest_recovers_omitted_search_rows_and_arrivals_after_the_watermark(rig):
    job, assets, cursors = rig
    source = job._immich
    source.search_assets = lambda **kwargs: AssetPage([asset("0")], None)
    job.start()
    source.assets.append(asset("late"))
    first = job.run_slice()
    assert not first.done and first.scanned == 3  # One search row plus a bounded two-ID gap batch.
    # A new job resumes the persisted remainder instead of discarding the skipped IDs.
    resumed = BackfillJob(source, assets, cursors, job._settings, job._clock)
    finish(resumed)
    assert assets.inventory_ids() == {"0", "1", "2", "3", "4", "late"}


def test_a_full_audit_requeues_each_receipt_once_even_if_a_page_repeats(rig):
    job, assets, _ = rig
    job.start()
    job.run_slice()
    for item in assets.claim_next(limit=20):
        assets.mark_synced(item.asset.immich_id, "key", Outcome.ALREADY_PRESENT, verified=True)
    job._immich.search_assets = lambda **kwargs: AssetPage([asset("0"), asset("1")], None)
    finish(job)
    assert assets.get("0").state is AssetState.SYNCED
    assert assets.get("0").verified_at is not None


def test_inaccessible_manifest_ids_remain_reported_and_transient_errors_do_not_advance(rig):
    job, _, cursors = rig
    source = job._immich
    source.search_assets = lambda **kwargs: AssetPage([], None)
    original = source.get_asset

    def unavailable(asset_id):
        if asset_id == "0":
            raise ImmichError("unavailable", 403)
        return original(asset_id)

    source.get_asset = unavailable
    job.start()
    job.run_slice()
    pending = cursors.get("backfill_missing")
    source.get_asset = lambda _: (_ for _ in ()).throw(ImmichError("temporary", 503))
    with pytest.raises(ImmichError):
        job.run_slice()
    assert cursors.get("backfill_missing") == pending
    source.get_asset = unavailable
    finish(job)
    assert cursors.get("backfill_errors") == '{"0": 403}'


def test_manifest_refreshes_hidden_motion_and_invalidates_its_parent_receipt(rig):
    job, assets, _ = rig
    parent = replace(asset("still"), live_photo_video_id="motion")
    motion = replace(asset("motion"), visibility="hidden", type="VIDEO")
    job._immich.assets = [parent, motion]
    job._immich.search_assets = lambda **kwargs: AssetPage([parent], None)
    assets.upsert_pending(parent, Priority.WEBHOOK)
    assets.claim_next(limit=1)
    assets.mark_synced("still", "key", Outcome.UPLOADED, motion_checksum="old", verified=True)
    job.start()
    finish(job)
    assert assets.get("motion").asset.checksum == motion.checksum
    assert assets.get("still").state is AssetState.PENDING
    assert assets.get("still").media_key == "key"
    assert assets.get("still").verified_at is None
    assert assets.get("still").revision == 1


def test_periodic_manifest_and_full_audits_require_initial_opt_in_and_stop_on_reset(rig):
    job, _, cursors = rig
    clock = job._clock
    clock.advance(timedelta(days=30))
    job.start_if_due(clock.now())
    assert not job.is_running()
    job.start()
    finish(job)
    for item in job._assets.claim_next(limit=99):
        job._assets.mark_synced(item.asset.immich_id, "key", Outcome.UPLOADED)
    clock.advance(timedelta(days=1))
    job.start_if_due(clock.now())
    assert cursors.get(BACKFILL_CURSOR) == "manifest"
    finish(job)
    clock.advance(timedelta(days=6))
    job.start_if_due(clock.now())
    assert cursors.get(BACKFILL_CURSOR) == "1"
    job.reset()
    clock.advance(timedelta(days=30))
    job.start_if_due(clock.now())
    assert not job.is_running()


def test_backfill_watermark_is_fixed_across_pages(rig):
    job, _, _ = rig
    job.start()
    watermark = job._clock.now()
    job.run_slice()
    job._clock.advance(timedelta(minutes=5))
    finish(job)
    assert {s["updated_before"] for s in job._immich.searches} == {watermark}


def test_weekly_audit_does_not_requeue_verified_work_ahead_of_an_unfinished_backfill(rig):
    job, _, cursors = rig
    job.start()
    finish(job)
    job._clock.advance(timedelta(days=8))
    job.start_if_due(job._clock.now())
    assert cursors.get(BACKFILL_CURSOR) == "manifest"
