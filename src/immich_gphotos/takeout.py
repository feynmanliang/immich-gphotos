"""Verify one unsupported Google video against a trusted Takeout export."""

import argparse
import hashlib
import json
import logging
import sqlite3
import sys
from contextlib import closing
from pathlib import Path
from typing import BinaryIO

import requests

from immich_gphotos.checksum import normalize_checksum
from immich_gphotos.clock import SystemClock
from immich_gphotos.gphotos.client import GpmcClient
from immich_gphotos.immich.client import HttpImmichClient
from immich_gphotos.models import AssetState, ErrorClass, Outcome
from immich_gphotos.storage_keys import GOOGLE_AUTH_KEY, IMMICH_KEY_KEY, IMMICH_URL_KEY
from immich_gphotos.store.assets import AssetRepo
from immich_gphotos.store.db import LockingConnection
from immich_gphotos.store.kv import SettingRepo


class Refused(Exception):
    """A safe-to-display message without account or media identifiers."""


def _credentials(settings):
    values = tuple(settings.get(k) for k in (IMMICH_URL_KEY, IMMICH_KEY_KEY, GOOGLE_AUTH_KEY))
    if not all(isinstance(v, str) and v for v in values):
        raise Refused("account is not configured")
    return values


def _compare(immich, asset, checksum, export: BinaryIO) -> str:
    # Compare the streams directly. Never trust a path checksum or an operator-provided digest.
    digest = hashlib.sha256()
    sha1 = hashlib.sha1()
    size = 0
    with immich._client.stream(
        "GET", f"/assets/{asset.immich_id}/original", params={"edited": "false"}
    ) as response:
        if response.status_code != 200:
            raise Refused("Immich original unavailable")
        for chunk in response.iter_bytes(1024 * 1024):
            size += len(chunk)
            if size > asset.size_bytes or export.read(len(chunk)) != chunk:
                raise Refused("originals differ")
            sha1.update(chunk)
            digest.update(chunk)
    if size != asset.size_bytes or export.read(1) or normalize_checksum(sha1.digest()) != checksum:
        raise Refused("original size or content identity changed")
    return digest.hexdigest()


def _has_proof(conn, proof):
    return (
        conn.execute(
            "SELECT 1 FROM takeout_video WHERE immich_id=? AND revision=? AND media_key=? "
            "AND checksum=? AND size_bytes=? AND sha256=?",
            proof,
        ).fetchone()
        is not None
    )


def verify(conn, asset_id: str, export: BinaryIO, *, apply=False, check=False) -> str:
    settings = SettingRepo(conn)
    credentials = _credentials(settings)
    assets = AssetRepo(conn, SystemClock())
    row = assets.get(asset_id)
    if not row:
        raise Refused("unknown asset")
    asset = row.asset
    if (
        asset.type != "VIDEO"
        or asset.visibility not in ("timeline", "archive")
        or asset.is_offline
        or asset.is_trashed
        or not asset.size_bytes
        or asset.size_bytes < 0
        or not row.google_checksum
        or (not asset.has_path_checksum and asset.checksum != row.google_checksum)
        or asset.live_photo_video_id
        or assets.is_live_photo_motion(asset_id)
        or row.commit_started_at
        or row.commit_phase
        or row.motion_checksum
        or row.motion_source_checksum
    ):
        raise Refused("expected an available standalone video without an uncertain commit")
    synced = row.state == AssetState.SYNCED
    if not synced and (
        check or row.state != AssetState.FAILED or row.error_class != ErrorClass.ASSET_UNAVAILABLE
    ):
        raise Refused("unexpected receipt state")
    line = export.readline(1024 * 1024)
    if not line.endswith(b"\n"):
        raise Refused("missing Takeout sidecar")
    sidecar = json.loads(line)
    if not isinstance(sidecar, dict) or not sidecar.get("title"):
        raise Refused("invalid Takeout sidecar")
    url, key, auth = credentials
    with closing(HttpImmichClient(url, key)) as immich:
        if immich.get_asset(asset_id) != asset:
            raise Refused("Immich metadata changed")
        digest = _compare(immich, asset, row.google_checksum, export)
        google = GpmcClient(auth)
        media = google.exists(row.google_checksum)
        if not media or (row.media_key is not None and media != row.media_key):
            raise Refused("Google lookup missing or changed")
        if sidecar.get("url") != "https://photos.google.com/photo/" + media:
            raise Refused("Takeout and live Google IDs differ")
        # Confirm the SDK's prepare-download RPC itself returned 404. An expired
        # signed URL, 410, mismatched bytes or auth failure is never sufficient.
        try:
            google._client.api.get_download_urls(media)
        except requests.HTTPError as exc:
            if exc.response is None or exc.response.status_code != 404 or exc.response.history:
                raise Refused("unexpected Google response") from None
        else:
            raise Refused("use ordinary Google verification")
        if google.exists(row.google_checksum) != media or immich.get_asset(asset_id) != asset:
            raise Refused("source or destination changed")
    # No network I/O while the worker is excluded. Bind proof and receipt atomically.
    with conn:
        conn.execute("BEGIN IMMEDIATE" if apply else "BEGIN")
        if _credentials(settings) != credentials or assets.get(asset_id) != row:
            raise Refused("account or receipt changed")
        if (
            assets.is_live_photo_motion(asset_id)
            or conn.execute(
                "SELECT 1 FROM asset WHERE immich_id != ? AND media_key = ?", (asset_id, media)
            ).fetchone()
        ):
            raise Refused("linked or shared destination")
        proof = (asset_id, row.revision, media, row.google_checksum, asset.size_bytes, digest)
        if synced:
            if (
                not row.verified_at
                or row.media_key != media
                or row.outcome != Outcome.ALREADY_PRESENT
                or not _has_proof(conn, proof)
            ):
                raise Refused("no matching Takeout receipt")
            return "existing Takeout receipt verified"
        if not apply:
            return "Takeout proof verified (dry run)"
        conn.execute(
            "CREATE TABLE IF NOT EXISTS takeout_video ("
            "immich_id TEXT, revision INTEGER, media_key TEXT NOT NULL, checksum TEXT NOT NULL, "
            "size_bytes INTEGER NOT NULL, sha256 TEXT NOT NULL, exported_proof_at TEXT NOT NULL, "
            "PRIMARY KEY (immich_id, revision))"
        )
        conn.execute(
            "INSERT INTO takeout_video VALUES (?,?,?,?,?,?,?) ON CONFLICT DO NOTHING",
            (*proof, SystemClock().now().isoformat()),
        )
        if not _has_proof(conn, proof):
            raise Refused("conflicting proof")
        if not assets.mark_synced(
            asset_id,
            media,
            Outcome.ALREADY_PRESENT,
            expected_revision=row.revision,
            content_checksum=row.google_checksum,
            verified=True,
        ):
            raise Refused("receipt changed")
    return "Takeout receipt recorded"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("asset_id")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--apply", action="store_true")
    group.add_argument("--check", action="store_true")
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    mode = "rw" if args.apply else "ro"
    uri = args.database.resolve().as_uri() + "?mode=" + mode
    try:
        with closing(sqlite3.connect(uri, uri=True, isolation_level=None, factory=LockingConnection)) as conn:
            conn.row_factory = sqlite3.Row
            if args.apply:
                if conn.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
                    raise Refused("expected WAL mode")
                conn.execute("PRAGMA synchronous=FULL")
            print(verify(conn, args.asset_id, sys.stdin.buffer, apply=args.apply, check=args.check))
    except Refused as exc:
        sys.exit(str(exc))
    except Exception as exc:
        sys.exit(f"Verification stopped ({type(exc).__name__})")


if __name__ == "__main__":
    main()
