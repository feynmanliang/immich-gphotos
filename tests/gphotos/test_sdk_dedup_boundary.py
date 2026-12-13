"""Run the real SDK protobuf lookup through the worker, with generated HTTP only."""

import base64
import hashlib
import io
import json
import os
import socket
import subprocess
import sys
import time
from dataclasses import replace
from datetime import timedelta
from http import HTTPStatus
from pathlib import Path

import gpmc
import pytest
import requests
from blackboxprotobuf import decode_message, encode_message
from gpmc.api import Api

import immich_gphotos
from immich_gphotos.clock import FakeClock
from immich_gphotos.config import Filters, RetryPolicy
from immich_gphotos.gphotos import live_photos
from immich_gphotos.gphotos.client import GpmcClient
from immich_gphotos.gphotos.fake import FakeGooglePhotosClient
from immich_gphotos.gphotos.protocol import GPhotosError
from immich_gphotos.immich.fake import FakeImmichClient
from immich_gphotos.models import Asset, AssetState, ErrorClass, Outcome, Priority
from immich_gphotos.store.assets import AssetRepo
from immich_gphotos.store.db import connect
from immich_gphotos.sync.bytes import ByteResolver
from immich_gphotos.sync.worker import Worker

LOOKUP_URL = "https://photosdata-pa.googleapis.com/6439526531001121323/5084965799730810217"
COMMIT_URL = "https://photosdata-pa.googleapis.com/6439526531001121323/16538846908252377752"
REAL_SESSION_SEND = requests.Session.send
CONTENT = b"generated original for SDK boundary verification"
CHECKSUM = base64.b64encode(hashlib.sha1(CONTENT).digest()).decode()
MOTION_CONTENT = b"generated separate motion original for SDK boundary verification"
MOTION_CHECKSUM = base64.b64encode(hashlib.sha1(MOTION_CONTENT).digest()).decode()
ASSET = Asset(
    immich_id="generated-sdk-boundary-asset",
    checksum=CHECKSUM,
    filename="generated-original.jpg",
    type="IMAGE",
    size_bytes=len(CONTENT),
    immich_updated_at="2026-12-12T00:00:00Z",
    original_path=None,
    visibility="timeline",
    is_offline=False,
    is_trashed=False,
)


def key_response(value, kind="bytes"):
    body = {"1": {"2": {"2": {"1": value}}}}
    schema = {"1": {"type": kind}}
    for field in ("2", "2", "1"):
        schema = {field: {"type": "message", "message_typedef": schema}}
    return bytes(encode_message(body, schema))


MISS_RESPONSE = bytes(encode_message({"1": {}}, {"1": {"type": "message", "message_typedef": {}}}))
MALFORMED_RESPONSES = [
    b"",
    b"\x0a\x7f\x01",
    key_response(0, "int"),
    key_response(b""),
    key_response("   "),
    key_response("generated key"),
    key_response("generated\x00key"),
    key_response(b"\xff"),
]
MALFORMED_IDS = [
    "empty-protobuf",
    "truncated-protobuf",
    "zero-key",
    "empty-key",
    "blank-key",
    "space-in-key",
    "control-in-key",
    "binary-key",
]


@pytest.fixture(autouse=True)
def deny_real_network(monkeypatch):
    attempts = []

    def deny(*args, **kwargs):
        attempts.append("network")
        raise AssertionError("Generated SDK test attempted real network access")

    monkeypatch.setattr(socket, "socket", deny)
    monkeypatch.setattr(socket, "create_connection", deny)
    monkeypatch.setattr(socket, "getaddrinfo", deny)
    monkeypatch.setattr(requests.sessions, "get_netrc_auth", lambda *_args, **_kwargs: None)
    yield
    assert attempts == []


def rig(
    tmp_path,
    monkeypatch,
    *,
    body,
    status=200,
    error=None,
    external=False,
    motion_body=None,
    sdk_recheck_body=None,
    recheck_failure=None,
    motion_recheck_body=None,
):
    asset = ASSET
    if external:
        path = "/generated/external/original.jpg"
        path_hash = base64.b64encode(hashlib.sha1(f"path:{path}".encode()).digest()).decode()
        asset = replace(asset, checksum=path_hash, original_path=path)
    clock = FakeClock()
    assets = AssetRepo(connect(tmp_path / "generated-ledger.db"), clock)
    source_assets = [asset]
    source_contents = {asset.immich_id: CONTENT}
    response_bodies = [body]
    if motion_body is not None:
        motion = replace(
            ASSET,
            immich_id="generated-sdk-motion",
            checksum=MOTION_CHECKSUM,
            filename="generated-motion.mov",
            type="VIDEO",
            size_bytes=len(MOTION_CONTENT),
            visibility="hidden",
        )
        asset = replace(asset, live_photo_video_id=motion.immich_id)
        source_assets = [asset, motion]
        source_contents[motion.immich_id] = MOTION_CONTENT
        response_bodies.append(motion_body)
        if motion_recheck_body is not None:
            response_bodies.append(motion_recheck_body)
    if sdk_recheck_body is not None:
        response_bodies.append(sdk_recheck_body)
    immich = FakeImmichClient(assets=source_assets, contents=source_contents)
    api = Api(auth_data="generated-unused-auth-data", timeout=1)
    api.auth_response_cache = {"Auth": "generated-token", "Expiry": str(int(time.time()) + 3600)}
    if sdk_recheck_body is None:
        sdk = gpmc.Client.__new__(gpmc.Client)
    else:
        sdk = gpmc.Client(auth_data="Email=generated-sdk@example.invalid", log_level="CRITICAL")
        sdk.cache_dir = tmp_path / "generated-sdk-cache"
        sdk.db_path = sdk.cache_dir / "storage.db"
        monkeypatch.setattr(sdk, "_log_failed_or_skipped", lambda *args: None)
    sdk.api = api
    client = GpmcClient(auth_data="generated-unused-auth-data")
    client._local.client = sdk
    lookups, transfers, verifications = [], [], []

    def send(session, request, **kwargs):
        assert request.method == "POST" and request.url == LOOKUP_URL
        assert request.headers["Authorization"] == "Bearer generated-token"
        lookups.append(bytes(request.body))
        response_status, response_error = status, error
        if len(lookups) == 2 and recheck_failure is not None:
            response_status, response_error = recheck_failure
        if response_error is not None:
            raise response_error
        response = requests.Response()
        response.status_code = response_status
        response.reason = HTTPStatus(response_status).phrase
        assert response_bodies, "Unexpected extra hash lookup"
        response._content = response_bodies.pop(0)
        response.url = LOOKUP_URL
        response.request = request
        return response

    def upload(path, *, checksum, filename, before_commit=None):
        assert path.read_bytes() == CONTENT and checksum == CHECKSUM
        transfers.append(filename)
        if before_commit is not None:
            before_commit()
        return "generated-upload-key"

    def verify(media_key, *, checksum, size):
        assert isinstance(media_key, str) and media_key.strip()
        assert checksum == CHECKSUM and size == len(CONTENT)
        verifications.append(media_key)

    def component_upload(api, path, checksum):
        transfers.append(path.name)
        raise GPhotosError("Generated test stops before component transfer", ErrorClass.UNKNOWN)

    def upload_token(*args, **kwargs):
        transfers.append("generated SDK upload-token attempt")
        raise GPhotosError("Generated test stops before upload-token request", ErrorClass.UNKNOWN)

    monkeypatch.setattr(requests.Session, "send", send)
    if sdk_recheck_body is None:
        monkeypatch.setattr(client, "upload", upload)
    else:
        monkeypatch.setattr(api, "get_upload_token", upload_token)
    monkeypatch.setattr(client, "verify_original", verify)
    if motion_body is not None:
        monkeypatch.setattr(live_photos, "_upload_component", component_upload)
    worker = Worker(
        assets,
        client,
        ByteResolver(immich, scratch=tmp_path / "scratch"),
        Filters(),
        RetryPolicy(jitter=0.0),
        clock,
        verify_originals=True,
    )
    assets.upsert_pending(asset, Priority.WEBHOOK)
    stored = assets.claim_next(limit=1)[0]
    return worker, assets, stored, lookups, transfers, verifications


@pytest.mark.parametrize("external", [False, True], ids=["managed", "external-path-hash"])
def test_real_sdk_existing_content_never_transfers(tmp_path, monkeypatch, external):
    worker, assets, stored, lookups, transfers, verifications = rig(
        tmp_path, monkeypatch, body=key_response("generated-existing-key"), external=external
    )
    result = worker.process(stored)
    assert result.state is AssetState.SYNCED and result.outcome is Outcome.ALREADY_PRESENT
    assert transfers == [] and verifications == ["generated-existing-key"]
    assert len(lookups) == 1 and hashlib.sha1(CONTENT).digest() in lookups[0]
    assert assets.get(stored.asset.immich_id).verified_at is not None


def test_real_sdk_definitive_miss_can_reach_generated_transfer(tmp_path, monkeypatch):
    worker, _, stored, lookups, transfers, _ = rig(tmp_path, monkeypatch, body=MISS_RESPONSE)
    result = worker.process(stored)
    assert result.state is AssetState.SYNCED and result.outcome is Outcome.UPLOADED
    assert len(lookups) == 1 and transfers == [ASSET.filename]


@pytest.mark.parametrize("status", [401, 403, 429, 500, 503])
def test_http_lookup_failure_never_transfers(tmp_path, monkeypatch, status):
    worker, assets, stored, lookups, transfers, verifications = rig(
        tmp_path, monkeypatch, body=b"generated error", status=status
    )
    result = worker.process(stored)
    assert result.state is not AssetState.SYNCED
    assert len(lookups) == 1 and transfers == verifications == []
    assert assets.get(stored.asset.immich_id).outcome is None


@pytest.mark.parametrize(
    "error", [requests.Timeout("generated timeout"), requests.ConnectionError("generated reset")]
)
def test_transport_lookup_failure_never_transfers(tmp_path, monkeypatch, error):
    worker, _, stored, lookups, transfers, verifications = rig(tmp_path, monkeypatch, body=b"", error=error)
    result = worker.process(stored)
    assert result.state is not AssetState.SYNCED
    assert len(lookups) == 1 and transfers == verifications == []


@pytest.mark.parametrize(
    "body",
    MALFORMED_RESPONSES,
    ids=MALFORMED_IDS,
)
def test_malformed_lookup_never_becomes_an_upload(tmp_path, monkeypatch, body):
    worker, assets, stored, lookups, transfers, verifications = rig(tmp_path, monkeypatch, body=body)
    result = worker.process(stored)
    assert result.state is not AssetState.SYNCED
    assert len(lookups) == 1 and transfers == verifications == []
    assert assets.get(stored.asset.immich_id).outcome is None


def test_lookup_failure_preserves_an_uncertain_commit(tmp_path, monkeypatch):
    worker, assets, stored, _, transfers, _ = rig(
        tmp_path, monkeypatch, body=b"generated unavailable", status=503
    )
    assets.mark_uploaded(stored, "generated-prior-commit-key")
    prior = assets.get(stored.asset.immich_id)
    result = worker.process(prior)
    after = assets.get(stored.asset.immich_id)
    assert result.state is not AssetState.SYNCED and transfers == []
    assert after.media_key == prior.media_key and after.commit_started_at == prior.commit_started_at


@pytest.mark.parametrize("motion_body", MALFORMED_RESPONSES, ids=MALFORMED_IDS)
def test_live_photo_malformed_motion_lookup_never_transfers(tmp_path, monkeypatch, motion_body):
    worker, assets, stored, lookups, transfers, _ = rig(
        tmp_path, monkeypatch, body=MISS_RESPONSE, motion_body=motion_body
    )
    result = worker.process(stored)
    assert result.state is not AssetState.SYNCED and result.error_class is ErrorClass.UNKNOWN
    assert transfers == [] and len(lookups) == 2
    assert hashlib.sha1(MOTION_CONTENT).digest() in lookups[1]
    assert assets.get(stored.asset.immich_id).commit_started_at is None


def test_live_photo_definitive_motion_miss_reaches_generated_transfer(tmp_path, monkeypatch):
    worker, _, stored, lookups, transfers, _ = rig(
        tmp_path,
        monkeypatch,
        body=MISS_RESPONSE,
        motion_body=MISS_RESPONSE,
        motion_recheck_body=MISS_RESPONSE,
    )
    result = worker.process(stored)
    assert result.state is not AssetState.SYNCED and len(lookups) == 3
    assert len(transfers) == 1  # The fixture stops before the first component transfer.


def test_live_photo_existing_standalone_motion_checkpoints_its_still_before_pairing(tmp_path, monkeypatch):
    worker, assets, stored, lookups, transfers, verified = rig(
        tmp_path, monkeypatch, body=MISS_RESPONSE, motion_body=key_response("generated-existing-motion")
    )
    result = worker.process(stored)
    assert result.error_class is ErrorClass.UNKNOWN
    assert len(lookups) == 2 and len(transfers) == 2
    assert transfers[0] == ASSET.filename and transfers[1].endswith("-generated-motion.mov")
    assert verified == ["generated-upload-key"]
    current = assets.get(stored.asset.immich_id)
    assert current.media_key == "generated-upload-key" and current.commit_started_at is None


@pytest.mark.parametrize("body", MALFORMED_RESPONSES, ids=MALFORMED_IDS)
def test_native_motion_recheck_malformed_response_cannot_transfer(tmp_path, monkeypatch, body):
    worker, assets, stored, lookups, transfers, _ = rig(
        tmp_path, monkeypatch, body=MISS_RESPONSE, motion_body=MISS_RESPONSE, motion_recheck_body=body
    )
    result = worker.process(stored)
    assert result.error_class is ErrorClass.UNKNOWN and len(lookups) == 3
    assert transfers == [] and assets.get(stored.asset.immich_id).commit_started_at is None


@pytest.mark.parametrize("sdk_recheck_body", MALFORMED_RESPONSES, ids=MALFORMED_IDS)
def test_sdk_internal_malformed_recheck_never_transfers(tmp_path, monkeypatch, sdk_recheck_body):
    worker, assets, stored, lookups, transfers, _ = rig(
        tmp_path, monkeypatch, body=MISS_RESPONSE, sdk_recheck_body=sdk_recheck_body
    )
    api = worker._gphotos._client.api
    assert "find_remote_media_by_hash" not in vars(api)
    result = worker.process(stored)
    assert result.state is not AssetState.SYNCED and transfers == [] and len(lookups) == 2
    assert "find_remote_media_by_hash" not in vars(api)
    assert assets.get(stored.asset.immich_id).outcome is None


def test_sdk_internal_recheck_keeps_existing_item_without_transfer(tmp_path, monkeypatch):
    worker, assets, stored, lookups, transfers, verifications = rig(
        tmp_path, monkeypatch, body=MISS_RESPONSE, sdk_recheck_body=key_response("generated-existing-key")
    )
    result = worker.process(stored)
    assert result.state is AssetState.SYNCED and len(lookups) == 2 and transfers == []
    assert result.outcome is Outcome.ALREADY_PRESENT
    assert assets.get(stored.asset.immich_id).outcome is Outcome.ALREADY_PRESENT
    assert assets.get(stored.asset.immich_id).commit_started_at is None
    assert verifications == ["generated-existing-key"]
    assert "find_remote_media_by_hash" not in vars(worker._gphotos._client.api)


def test_sdk_internal_definitive_miss_reaches_generated_transfer(tmp_path, monkeypatch):
    worker, _, stored, lookups, transfers, _ = rig(
        tmp_path, monkeypatch, body=MISS_RESPONSE, sdk_recheck_body=MISS_RESPONSE
    )
    result = worker.process(stored)
    assert result.state is not AssetState.SYNCED and len(lookups) == 2 and len(transfers) == 1
    assert "find_remote_media_by_hash" not in vars(worker._gphotos._client.api)


@pytest.mark.parametrize(
    "case",
    [
        (401, None, ErrorClass.AUTH_INVALID),
        (403, None, ErrorClass.AUTH_INVALID),
        (429, None, ErrorClass.RATE_LIMITED),
        (500, None, ErrorClass.TRANSIENT),
        (503, None, ErrorClass.TRANSIENT),
        (200, requests.Timeout("generated timeout"), ErrorClass.TRANSIENT),
        (200, requests.ConnectionError("generated reset"), ErrorClass.TRANSIENT),
    ],
    ids=["401", "403", "429", "500", "503", "timeout", "reset"],
)
def test_sdk_internal_lookup_errors_keep_their_classification(tmp_path, monkeypatch, case):
    status, error, expected = case
    worker, _, stored, lookups, transfers, _ = rig(
        tmp_path,
        monkeypatch,
        body=MISS_RESPONSE,
        sdk_recheck_body=MISS_RESPONSE,
        recheck_failure=(status, error),
    )
    result = worker.process(stored)
    assert result.state is not AssetState.SYNCED and result.error_class is expected
    assert len(lookups) == 2 and transfers == []
    assert "find_remote_media_by_hash" not in vars(worker._gphotos._client.api)


def test_sdk_internal_lookup_restores_an_existing_instance_override(tmp_path, monkeypatch):
    worker, _, stored, lookups, transfers, _ = rig(
        tmp_path, monkeypatch, body=MISS_RESPONSE, sdk_recheck_body=key_response("generated-existing-key")
    )
    api = worker._gphotos._client.api
    original = api.find_remote_media_by_hash
    api.find_remote_media_by_hash = original
    result = worker.process(stored)
    assert result.state is AssetState.SYNCED and len(lookups) == 2 and transfers == []
    assert api.find_remote_media_by_hash is original


def test_uncertain_ordinary_commit_is_not_repeated_after_ledger_reopen(tmp_path, monkeypatch):
    clock = FakeClock()
    ledger = tmp_path / "generated-uncertain-ledger.db"
    assets = AssetRepo(connect(ledger), clock)
    immich = FakeImmichClient(assets=[ASSET], contents={ASSET.immich_id: CONTENT})
    sdk = gpmc.Client(auth_data="Email=generated-sdk@example.invalid", log_level="CRITICAL")
    sdk.cache_dir = tmp_path / "generated-sdk-cache"
    sdk.db_path = sdk.cache_dir / "storage.db"
    monkeypatch.setattr(sdk, "_log_failed_or_skipped", lambda *args: None)
    api = sdk.api
    api.auth_response_cache = {"Auth": "generated-token", "Expiry": str(int(time.time()) + 3600)}
    transfers, commits, marker_at_commit = [], [], []
    monkeypatch.setattr(api, "find_remote_media_by_hash", lambda *_args: None)
    monkeypatch.setattr(api, "get_upload_token", lambda *_args: "generated-upload-token")

    def transfer(*, file, upload_token):
        assert file.read() == CONTENT and upload_token == "generated-upload-token"
        transfers.append(True)
        return {"1": 1, "2": b"generated-upload-reference"}

    def commit(_adapter, request, **_kwargs):
        assert request.method == "POST" and request.url == COMMIT_URL
        commits.append(True)
        marker_at_commit.append(assets.get(ASSET.immich_id).commit_started_at is not None)
        # Simulate Google's commit succeeding while its response is lost and
        # subsequent hash lookups remain temporarily negative.
        raise requests.Timeout("generated response lost after simulated commit")

    monkeypatch.setattr(api, "upload_file", transfer)
    monkeypatch.setattr(requests.Session, "send", REAL_SESSION_SEND)
    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", commit)

    def make_worker():
        client = GpmcClient(auth_data="generated-unused-auth-data")
        client._local.client = sdk
        monkeypatch.setattr(client, "verify_original", lambda *_args, **_kwargs: None)
        return Worker(
            assets,
            client,
            ByteResolver(immich, scratch=tmp_path / "scratch"),
            Filters(),
            RetryPolicy(jitter=0.0),
            clock,
            verify_originals=True,
        )

    assets.upsert_pending(ASSET, Priority.WEBHOOK)
    first = make_worker().process(assets.claim_next(limit=1)[0])
    assert first.state is not AssetState.SYNCED
    first_marker = assets.get(ASSET.immich_id).commit_started_at
    assets._conn.close()
    assets = AssetRepo(connect(ledger), clock)
    clock.advance(timedelta(hours=1))
    second = make_worker().process(assets.claim_next(limit=1)[0])
    after = assets.get(ASSET.immich_id)
    assert second.state is not AssetState.SYNCED
    assert (len(transfers), len(commits), marker_at_commit) == (1, 1, [True])
    assert first_marker is not None and after.commit_started_at == first_marker
    assert after.media_key is None and after.outcome is None


def test_existing_key_survives_failed_verification_and_later_lookup_miss(tmp_path, monkeypatch):
    worker, assets, stored, _, transfers, _ = rig(
        tmp_path, monkeypatch, body=key_response("generated-known-original")
    )
    answers = iter(["generated-known-original", None])
    monkeypatch.setattr(
        worker._gphotos._client.api, "find_remote_media_by_hash", lambda *_args: next(answers)
    )

    def unavailable(*_args, **_kwargs):
        raise GPhotosError("Generated original temporarily unavailable", ErrorClass.TRANSIENT)

    monkeypatch.setattr(worker._gphotos, "verify_original", unavailable)
    first = worker.process(stored)
    assert first.state is not AssetState.SYNCED
    clock = worker._clock
    assets._conn.close()
    assets = AssetRepo(connect(tmp_path / "generated-ledger.db"), clock)
    clock.advance(timedelta(hours=1))
    restarted = Worker(
        assets,
        worker._gphotos,
        worker._resolver,
        Filters(),
        RetryPolicy(jitter=0.0),
        clock,
        verify_originals=True,
    )
    second = restarted.process(assets.claim_next(limit=1)[0])
    after = assets.get(stored.asset.immich_id)
    assert second.state is not AssetState.SYNCED
    assert transfers == []
    assert after.media_key == "generated-known-original"
    assert after.commit_started_at is None and after.outcome is None


@pytest.mark.parametrize(
    "mode", ["success", "timeout", "reset", "503", "401", "403", "429", "quota", "empty", "invalid-key"]
)
def test_actual_sdk_commit_wire_path_has_a_prior_intent(tmp_path, monkeypatch, mode):
    worker, assets, stored, lookups, _, verifications = rig(
        tmp_path, monkeypatch, body=MISS_RESPONSE, sdk_recheck_body=MISS_RESPONSE
    )
    api = worker._gphotos._client.api
    lookup_send = requests.Session.send
    transfers, commits = [], []
    monkeypatch.setattr(api, "get_upload_token", lambda *_args: "generated-upload-token")

    def transfer(*, file, upload_token):
        assert file.read() == CONTENT and upload_token == "generated-upload-token"
        transfers.append(True)
        return {"1": 1, "2": b"generated-upload-reference"}

    def send(session, request, **kwargs):
        if request.url == LOOKUP_URL:
            return lookup_send(session, request, **kwargs)
        assert request.method == "POST" and request.url == COMMIT_URL
        assert assets.get(stored.asset.immich_id).commit_started_at is not None
        body, _ = decode_message(request.body)
        assert body["1"]["3"] == hashlib.sha1(CONTENT).digest()
        assert body["1"]["7"] == 3  # Original quality.
        assert body["2"]["3"] == "Pixel XL"
        commits.append(True)
        if mode == "timeout":
            raise requests.Timeout("generated lost commit response")
        if mode == "reset":
            raise requests.ConnectionError("generated reset after commit")
        response = requests.Response()
        response.status_code = int(mode) if mode.isdecimal() else 403 if mode == "quota" else 200
        response.reason = HTTPStatus(response.status_code).phrase
        response.url, response.request = COMMIT_URL, request
        key = 0 if mode == "invalid-key" else "generated-committed-key"
        schema = {"1": {"type": "int" if mode == "invalid-key" else "string"}}
        schema = {
            "1": {"type": "message", "message_typedef": {"3": {"type": "message", "message_typedef": schema}}}
        }
        response._content = (
            b"" if mode == "empty" else bytes(encode_message({"1": {"3": {"1": key}}}, schema))
        )
        if mode == "quota":
            response._content = b"generated quota rejection"
        return response

    monkeypatch.setattr(api, "upload_file", transfer)
    monkeypatch.setattr(requests.Session, "send", send)
    result = worker.process(stored)
    after = assets.get(stored.asset.immich_id)
    assert len(lookups) == 2 and transfers == commits == [True]
    assert "commit_upload" not in vars(api) and "find_remote_media_by_hash" not in vars(api)
    if mode == "success":
        assert result.state is AssetState.SYNCED and result.outcome is Outcome.UPLOADED
        assert after.commit_started_at is None and after.verified_at is not None
        assert after.media_key == "generated-committed-key"
        assert verifications == ["generated-committed-key"]
    else:
        assert result.state is not AssetState.SYNCED and after.outcome is None
        if mode in {"401", "403", "429", "quota"}:
            assert after.commit_started_at is None
            expected = (
                ErrorClass.QUOTA_EXHAUSTED
                if mode == "quota"
                else (ErrorClass.RATE_LIMITED if mode == "429" else ErrorClass.AUTH_INVALID)
            )
            assert result.error_class is expected
        else:
            assert after.commit_started_at is not None
        assert after.media_key is None
        assert verifications == []


@pytest.mark.parametrize("native", [False, True], ids=["ordinary", "native-live-photo"])
@pytest.mark.parametrize(
    "mode",
    [
        "301",
        "302",
        "303",
        "307",
        "308",
        "redirect-then-401",
        "foreign-401",
        "historied-401",
        "503",
        "401",
        "403",
        "429",
        "success",
        "auth-success",
        "auth-redirect",
        "auth-401",
    ],
)
def test_real_requests_commit_transport_never_replays_or_clears_indirect_receipt(
    tmp_path,
    monkeypatch,
    native,
    mode,
):
    worker, assets, stored, lookups, _, verifications = rig(
        tmp_path,
        monkeypatch,
        body=MISS_RESPONSE,
        sdk_recheck_body=None if native else MISS_RESPONSE,
        motion_body=MISS_RESPONSE if native else None,
        motion_recheck_body=MISS_RESPONSE if native else None,
    )
    api = worker._gphotos._client.api
    lookup_send = requests.Session.send
    commits, adapters, transfers, retry_policies, auth_calls = [], [], [], [], []
    endpoint = live_photos.COMMIT_URL if native else COMMIT_URL
    monkeypatch.setattr(requests.Session, "send", REAL_SESSION_SEND)
    monkeypatch.setattr(api, "get_upload_token", lambda *_args: "generated-upload-token")
    api.auth_data = "&".join(
        f"{name}=generated"
        for name in (
            "androidId",
            "client_sig",
            "callerSig",
            "device_country",
            "Email",
            "google_play_services_version",
            "lang",
            "oauth2_foreground",
            "sdk_version",
            "service",
            "Token",
        )
    )

    def expire_token():
        if mode.startswith("auth-"):
            api.auth_response_cache = {}

    def transfer(*, file, upload_token):
        assert file.read() == CONTENT
        transfers.append(True)
        expire_token()
        return {"1": 1, "2": b"generated-upload-reference"}

    def native_component(_api, path, checksum):
        assert path.read_bytes() in {CONTENT, MOTION_CONTENT}
        transfers.append(True)
        expire_token()
        return b"\x08\x01"

    monkeypatch.setattr(api, "upload_file", transfer)
    monkeypatch.setattr(live_photos, "_upload_component", native_component)
    monkeypatch.setattr(worker._gphotos, "verify_live_photo", lambda *_a, **_k: True)

    def send(adapter, request, **kwargs):
        if request.url == LOOKUP_URL:
            assert adapter.max_retries.total == 10  # Unrelated reads keep the SDK policy.
            return lookup_send(None, request, **kwargs)
        if request.url == "https://android.googleapis.com/auth":
            assert assets.get(stored.asset.immich_id).commit_started_at is None
            auth_calls.append(True)
            assert len(auth_calls) == 1
            assert adapter.max_retries.total == 0
            response = requests.Response()
            response.status_code = 307 if mode == "auth-redirect" else 401 if mode == "auth-401" else 200
            response.url, response.request = request.url, request
            response._content = f"Auth=generated-token\nExpiry={int(time.time()) + 3600}\n".encode()
            response._content_consumed = True
            response.raw = io.BytesIO(response._content)
            if response.status_code == 307:
                response.headers["Location"] = request.url
            return response
        assert request.url == endpoint and request.method in {"POST", "GET"}
        assert assets.get(stored.asset.immich_id).commit_started_at is not None
        retry_policies.append(
            {
                k: getattr(adapter.max_retries, k)
                for k in ("total", "connect", "read", "redirect", "status", "other")
            }
        )
        adapters.append(adapter)
        commits.append(request.body)
        assert len(commits) <= 2, "Generated adapter hard cap"
        response = requests.Response()
        status = (
            int(mode)
            if mode.isdecimal()
            else 307
            if mode == "redirect-then-401"
            else (401 if mode in {"foreign-401", "historied-401"} else 200)
        )
        if len(commits) == 2:
            status = 401 if mode == "redirect-then-401" else 200
        response.status_code = status
        response.url, response.request = endpoint, request
        schema = {
            "1": {
                "type": "message",
                "message_typedef": {"3": {"type": "message", "message_typedef": {"1": {"type": "string"}}}},
            }
        }
        response._content = (
            bytes(encode_message({"1": {"3": {"1": "generated-wire-key"}}}, schema)) if status == 200 else b""
        )
        response._content_consumed = True
        response.raw = io.BytesIO(response._content)
        if 300 <= status < 400:
            response.headers["Location"] = endpoint
        if mode == "foreign-401":
            response.url = "https://example.invalid/generated"
        if mode == "historied-401":
            previous = requests.Response()
            previous.status_code, previous.url = 307, endpoint
            response.history = [previous]
        return response

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", send)
    result = worker.process(stored)
    after = assets.get(stored.asset.immich_id)
    assert len(auth_calls) == int(mode.startswith("auth-"))
    assert "_new_session" not in vars(api) and "commit_upload" not in vars(api)
    if mode in {"auth-redirect", "auth-401"}:
        assert commits == [] and len(transfers) == (2 if native else 1)
        assert result.state is not AssetState.SYNCED and after.commit_started_at is None
        assert after.media_key is None and after.verified_at is None
        return
    assert len(commits) == 1 and len(transfers) == (2 if native else 1)
    assert all(value == 0 for policy in retry_policies for value in policy.values())
    assert all(adapter.max_retries.total == 10 for adapter in adapters)
    assert "_new_session" not in vars(api) and "commit_upload" not in vars(api)
    if mode in {"success", "auth-success"}:
        assert result.state is AssetState.SYNCED and result.outcome is Outcome.UPLOADED
        assert after.verified_at is not None and after.commit_started_at is None
        assert after.media_key == "generated-wire-key"
    else:
        assert result.state is not AssetState.SYNCED and after.verified_at is None
        assert after.media_key is None and after.outcome is None
        assert (after.commit_started_at is None) == (mode in {"401", "403", "429"})


@pytest.mark.parametrize("failure", ["changed-source", "receipt-write"])
def test_actual_sdk_does_not_commit_when_intent_cannot_be_saved(tmp_path, monkeypatch, failure):
    worker, assets, stored, _, _, _ = rig(
        tmp_path, monkeypatch, body=MISS_RESPONSE, sdk_recheck_body=MISS_RESPONSE
    )
    api = worker._gphotos._client.api
    commits = []
    lookup_send = requests.Session.send
    monkeypatch.setattr(requests.Session, "send", REAL_SESSION_SEND)
    monkeypatch.setattr(api, "get_upload_token", lambda *_args: "generated-upload-token")

    def transfer(*, file, upload_token):
        assert file.read() == CONTENT
        if failure == "changed-source":
            assets.upsert_pending(replace(ASSET, checksum="generated-new-content"), Priority.WEBHOOK)
        else:
            assets._conn.execute(
                "CREATE TRIGGER generated_fault BEFORE UPDATE OF commit_started_at ON asset "
                "BEGIN SELECT RAISE(ABORT, 'generated receipt write failure'); END"
            )
        return {"1": 1, "2": b"generated-upload-reference"}

    def forbidden_commit(_adapter, request, **kwargs):
        if request.url == LOOKUP_URL:
            return lookup_send(None, request, **kwargs)
        commits.append(True)
        raise AssertionError("SDK committed without a saved intent")

    monkeypatch.setattr(api, "upload_file", transfer)
    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", forbidden_commit)
    result = worker.process(stored)
    after = assets.get(stored.asset.immich_id)
    assert result.state is not AssetState.SYNCED and commits == []
    assert after.commit_started_at is None and after.media_key is None
    assert assets._conn.execute("PRAGMA synchronous").fetchone()[0] == 1
    assert "commit_upload" not in vars(api) and "_new_session" not in vars(api)


@pytest.mark.parametrize("callback", [False, True], ids=["standalone", "receipt-callback"])
def test_commit_boundary_blocks_a_second_post_across_sessions(monkeypatch, callback):
    from immich_gphotos.gphotos.commits import single_commit_transport

    api = Api(auth_data="generated-unused-auth-data", timeout=1)
    posts, intents = [], []

    def send(_adapter, request, **kwargs):
        assert request.method == "POST" and request.url == COMMIT_URL
        posts.append(True)
        response = requests.Response()
        response.url, response.status_code = COMMIT_URL, 200
        response._content = b"generated response"
        response._content_consumed = True
        return response

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", send)
    with (
        pytest.raises(GPhotosError, match="more than one commit POST"),
        single_commit_transport(api, COMMIT_URL, (lambda: intents.append(True)) if callback else None),
    ):
        for _ in range(2):
            with api._new_session() as session:
                session.post(COMMIT_URL, data=b"generated commit", timeout=1)
    assert posts == [True] and len(intents) == int(callback)
    assert "_new_session" not in vars(api)


@pytest.mark.parametrize("native", [False, True], ids=["ordinary", "native-live-photo"])
def test_real_commit_receipt_survives_process_exit_and_negative_recheck(tmp_path, native):
    child = r"""
import json, os, runpy, socket, sys
from pathlib import Path
import pytest, requests
ns = runpy.run_path(sys.argv[1])
import immich_gphotos
expected_source = Path(os.environ["PYTHONPATH"].split(os.pathsep)[0])
assert Path(immich_gphotos.__file__).resolve().parent.parent == expected_source
directory, native = Path(sys.argv[2]), sys.argv[3] == "1"
patch = pytest.MonkeyPatch()
def denied(*args, **kwargs):
    raise AssertionError("Generated crash test has no network authority")
patch.setattr(socket, "socket", denied)
patch.setattr(socket, "create_connection", denied)
patch.setattr(socket, "getaddrinfo", denied)
patch.setattr(requests.sessions, "get_netrc_auth", lambda *a, **k: None)
worker, assets, stored, *_ = ns["rig"](
    directory, patch, body=ns["MISS_RESPONSE"],
    sdk_recheck_body=None if native else ns["MISS_RESPONSE"],
    motion_body=ns["MISS_RESPONSE"] if native else None,
    motion_recheck_body=ns["MISS_RESPONSE"] if native else None)
api = worker._gphotos._client.api
lookup_send = requests.Session.send
patch.setattr(requests.Session, "send", ns["REAL_SESSION_SEND"])
patch.setattr(api, "get_upload_token", lambda *a: "generated-token")
def transfer(*, file, upload_token):
    assert file.read() == ns["CONTENT"]
    return {"1": 1, "2": b"generated-upload-reference"}
patch.setattr(api, "upload_file", transfer)
patch.setattr(ns["live_photos"], "_upload_component", lambda *a: b"\x08\x01")
def send(adapter, request, **kwargs):
    if request.url == ns["LOOKUP_URL"]:
        return lookup_send(None, request, **kwargs)
    assert request.method == "POST" and request.url == ns["COMMIT_URL"]
    witness = {"post_count": 1, "intent_before_post":
               assets.get(stored.asset.immich_id).commit_started_at is not None}
    with (directory / "generated-remote-witness.json").open("w") as output:
        json.dump(witness, output)
        output.flush()
        os.fsync(output.fileno())
    os._exit(42)
patch.setattr(requests.adapters.HTTPAdapter, "send", send)
worker.process(stored)
raise AssertionError("Generated commit did not reach the crash boundary")
"""
    source = Path(immich_gphotos.__file__).resolve().parent.parent
    dependencies = Path(pytest.__file__).resolve().parent.parent
    environment = {**os.environ, "PYTHONPATH": os.pathsep.join(map(str, (source, dependencies)))}
    completed = subprocess.run(  # noqa: S603 - this test's generated child and owned scratch only
        [sys.executable, "-B", "-c", child, str(Path(__file__).resolve()), str(tmp_path), str(int(native))],
        env=environment,
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert completed.returncode == 42, completed.stderr
    assert json.loads((tmp_path / "generated-remote-witness.json").read_text()) == {
        "post_count": 1,
        "intent_before_post": True,
    }
    ledger = tmp_path / "generated-ledger.db"
    assert ledger.with_name(ledger.name + "-wal").stat().st_size > 32
    clock = FakeClock()
    assets = AssetRepo(connect(ledger), clock)
    assert assets._conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    before = assets.get(ASSET.immich_id)
    assert before.state is AssetState.UPLOADING and before.commit_started_at is not None
    assert assets.requeue_stale_uploading(timedelta(0)) == 1
    source_assets, contents = [before.asset], {ASSET.immich_id: CONTENT}
    if native:
        motion = replace(
            ASSET,
            immich_id="generated-sdk-motion",
            checksum=MOTION_CHECKSUM,
            filename="generated-motion.mov",
            type="VIDEO",
            size_bytes=len(MOTION_CONTENT),
            visibility="hidden",
        )
        source_assets.append(motion)
        contents[motion.immich_id] = MOTION_CONTENT
    google = FakeGooglePhotosClient()
    worker = Worker(
        assets,
        google,
        ByteResolver(
            FakeImmichClient(assets=source_assets, contents=contents), scratch=tmp_path / "reopened-scratch"
        ),
        Filters(),
        RetryPolicy(jitter=0.0),
        clock,
        verify_originals=True,
    )
    result = worker.process(assets.claim_next(limit=1)[0])
    after = assets.get(ASSET.immich_id)
    assert result.state is not AssetState.SYNCED
    assert after.commit_started_at == before.commit_started_at
    assert getattr(after, "commit_phase", None) == getattr(before, "commit_phase", None)
    assert google.uploads == google.live_uploads == [] and google.present == {}
    assert after.media_key is None and after.verified_at is None
    assets._conn.close()
