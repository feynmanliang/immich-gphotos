import base64
import hashlib
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import requests
from gpmc.api import decode_message, encode_message

from immich_gphotos.gphotos import live_photos
from immich_gphotos.gphotos.protocol import GPhotosError
from immich_gphotos.models import ErrorClass


def checksum(data: bytes) -> str:
    return base64.b64encode(hashlib.sha1(data).digest()).decode()


def response(data: bytes = b"", status: int = 200) -> requests.Response:
    result = requests.Response()
    result.status_code = status
    result.url = live_photos.COMMIT_URL
    result._content = data
    result._content_consumed = True
    return result


@pytest.fixture
def api():
    session = Mock()
    session.__enter__ = Mock(return_value=session)
    session.__exit__ = Mock(return_value=False)
    session.adapters = {"https://": requests.adapters.HTTPAdapter()}
    session.post.return_value = response(
        encode_message(
            {"1": {"3": {"1": b"canonical-original"}}},
            {
                "1": {
                    "type": "message",
                    "message_typedef": {
                        "3": {"type": "message", "message_typedef": {"1": {"type": "bytes"}}}
                    },
                }
            },
        )
    )
    return SimpleNamespace(
        language="en_US",
        user_agent="fixture",
        bearer_token="private-bearer",
        make="Google",
        android_api_version=28,
        timeout=60,
        _new_session=Mock(return_value=session),
        get_upload_token=Mock(return_value="private-session"),
        find_remote_media_by_hash=Mock(return_value=None),
        get_download_urls=Mock(),
    )


def test_native_commit_preserves_tokens_and_links_the_originals(api, tmp_path, monkeypatch):
    still, motion = tmp_path / "image.heic", tmp_path / "motion.mov"
    still.write_bytes(b"still")
    motion.write_bytes(b"motion")
    tokens = [b"\x08\x01\x12\x03\xff\x00\x80\x98\x06\x07", b"\x08\x01\x12\x03\xfe\x00\x80"]
    uploader = Mock(side_effect=tokens)
    monkeypatch.setattr(live_photos, "_upload_component", uploader)
    order = []
    session = api._new_session.return_value
    session.post.side_effect = lambda *args, **kwargs: order.append("commit") or session.post.return_value
    key = live_photos.upload_live_photo(
        api,
        still,
        motion,
        checksum=checksum(b"still"),
        motion_checksum=checksum(b"motion"),
        filename="image.heic",
        motion_filename="motion.mov",
        quality="original",
        before_commit=lambda: order.append("persist intent"),
    )
    payload = session.post.call_args.kwargs["data"]
    decoded, _ = decode_message(payload, live_photos.COMMIT_TYPE)
    blueprint = decoded["1"]
    assert blueprint["1"] == tokens[0]
    assert blueprint["24"]["1"] == tokens[1]
    assert blueprint["24"]["2"] == hashlib.sha1(b"motion").digest()
    assert "9" not in blueprint
    assert "3" not in decoded
    assert blueprint["7"] == 3 and blueprint["10"] == 1
    assert decoded["2"]["3"] in ("Pixel XL", b"Pixel XL")
    assert key == "canonical-original"
    assert order == ["persist intent", "commit"]


@pytest.mark.parametrize("motion_key", [None, "existing-standalone-video"])
def test_existing_still_uses_video_led_reconciliation(api, tmp_path, monkeypatch, motion_key):
    api.find_remote_media_by_hash.return_value = motion_key
    still, motion = tmp_path / "image.jpg", tmp_path / "motion.mov"
    still.write_bytes(b"still")
    motion.write_bytes(b"motion")
    uploader = Mock(return_value=b"\x08\x01")
    monkeypatch.setattr(live_photos, "_upload_component", uploader)
    key = live_photos.upload_live_photo(
        api,
        still,
        motion,
        checksum=checksum(b"still"),
        motion_checksum=checksum(b"motion"),
        filename="image.jpg",
        motion_filename="motion.mov",
        quality="original",
        existing_key="old-photo",
    )
    assert key == "old-photo"
    decoded, _ = decode_message(
        api._new_session.return_value.post.call_args.kwargs["data"], live_photos.COMMIT_TYPE
    )
    assert decoded["1"]["9"] == {"2": 1, "3": hashlib.sha1(b"still").digest()}
    assert decoded["1"]["3"] == hashlib.sha1(b"motion").digest()
    assert "24" not in decoded["1"]
    uploader.assert_called_once_with(api, motion, checksum(b"motion"))
    api.find_remote_media_by_hash.assert_not_called()


def test_source_mismatch_blocks_every_remote_write(api, tmp_path):
    still, motion = tmp_path / "image.jpg", tmp_path / "motion.mov"
    still.write_bytes(b"changed since Immich indexed it")
    motion.write_bytes(b"motion")
    with pytest.raises(GPhotosError, match="differ from Immich"):
        live_photos.upload_live_photo(
            api,
            still,
            motion,
            checksum=checksum(b"still"),
            motion_checksum=checksum(b"motion"),
            filename="image.jpg",
            motion_filename="motion.mov",
            quality="original",
        )
    api.get_upload_token.assert_not_called()


def test_motion_only_match_is_not_silently_paired(api, tmp_path):
    still, motion = tmp_path / "image.jpg", tmp_path / "motion.mov"
    still.write_bytes(b"still")
    motion.write_bytes(b"motion")
    api.find_remote_media_by_hash.return_value = "existing-standalone-video"
    with pytest.raises(GPhotosError, match="separate motion") as error:
        live_photos.upload_live_photo(
            api,
            still,
            motion,
            checksum=checksum(b"still"),
            motion_checksum=checksum(b"motion"),
            filename="image.jpg",
            motion_filename="motion.mov",
            quality="original",
        )
    assert error.value.error_class is ErrorClass.UNSUPPORTED_MEDIA
    api.get_upload_token.assert_not_called()


def test_verification_downloads_both_originals_and_never_the_zip(api, monkeypatch):
    urls = ["https://lh3.googleusercontent.com/still", "https://video-downloads.googleusercontent.com/mov"]
    monkeypatch.setattr(
        live_photos,
        "_original_data",
        Mock(
            return_value={
                "2": {"6": urls[0]},
                "5": {"2": {"5": urls[1]}, "3": "unused ZIP"},
            }
        ),
    )
    getter = Mock(side_effect=[response(b"still"), response(b"motion")])
    monkeypatch.setattr(live_photos.requests, "get", getter)
    assert live_photos.verify_live_photo(
        api,
        "canonical-original",
        checksum=checksum(b"still"),
        motion_checksum=checksum(b"motion"),
        size=5,
        motion_size=6,
    )
    assert [call.args[0] for call in getter.call_args_list] == urls
    assert all(call.kwargs["allow_redirects"] is False for call in getter.call_args_list)


def test_still_hash_or_still_only_download_is_not_live_photo_proof(api, monkeypatch):
    monkeypatch.setattr(
        live_photos,
        "_original_data",
        Mock(
            return_value={
                "2": {"6": "https://lh3.googleusercontent.com/s"},
            }
        ),
    )
    monkeypatch.setattr(live_photos.requests, "get", Mock(return_value=response(b"still")))
    assert not live_photos.verify_live_photo(
        api,
        "still-only",
        checksum=checksum(b"still"),
        motion_checksum=checksum(b"motion"),
        size=5,
        motion_size=6,
    )


def test_changed_remote_bytes_fail_verification(api, monkeypatch):
    monkeypatch.setattr(
        live_photos,
        "_original_data",
        Mock(
            return_value={
                "2": {"6": "https://lh3.googleusercontent.com/s"},
            }
        ),
    )
    monkeypatch.setattr(live_photos.requests, "get", Mock(return_value=response(b"other")))
    with pytest.raises(GPhotosError, match="differs from Immich"):
        live_photos.verify_live_photo(
            api,
            "different",
            checksum=checksum(b"still"),
            motion_checksum=checksum(b"motion"),
            size=5,
            motion_size=6,
        )


def test_download_rejects_unexpected_hosts_without_leaking_signed_urls(monkeypatch):
    getter = Mock()
    monkeypatch.setattr(live_photos.requests, "get", getter)
    with pytest.raises(GPhotosError, match="unexpected"):
        live_photos._verify_download("https://example.org/?secret=token", checksum(b"x"), 1, 60)
    getter.assert_not_called()


def test_verification_uses_the_original_video_not_a_playback_rendition(api, monkeypatch):
    url = "https://video-downloads.googleusercontent.com/original"
    monkeypatch.setattr(live_photos, "_original_data", Mock(return_value={"3": {"5": url}}))
    getter = Mock(return_value=response(b"video"))
    monkeypatch.setattr(live_photos.requests, "get", getter)
    live_photos.verify_original(api, "video", checksum=checksum(b"video"), size=5)
    assert getter.call_args.args == (url,)


def test_trashed_item_is_never_counted_as_a_verified_backup(api):
    types = {
        "1": {
            "type": "message",
            "message_typedef": {
                "2": {
                    "type": "message",
                    "message_typedef": {
                        "16": {"type": "message", "message_typedef": {"3": {"type": "int"}}},
                    },
                },
            },
        }
    }
    api._new_session.return_value.post.return_value = response(
        encode_message({"1": {"2": {"16": {"3": 123}}}}, types)
    )
    with pytest.raises(GPhotosError, match="in trash") as error:
        live_photos._original_data(api, "trashed")
    assert error.value.error_class is ErrorClass.ASSET_UNAVAILABLE
    sent = decode_message(
        api._new_session.return_value.post.call_args.kwargs["data"], live_photos.ORIGINAL_TYPE
    )[0]
    assert sent["2"]["1"] == live_photos.CORE_MASK


def test_missing_or_trashed_original_is_an_explicit_coverage_gap(api):
    api._new_session.return_value.post.return_value = response(status=404)
    with pytest.raises(GPhotosError, match="unavailable") as error:
        live_photos._original_data(api, "missing-or-trashed")
    assert error.value.error_class is ErrorClass.ASSET_UNAVAILABLE


@pytest.mark.parametrize("status,redirect", [(404, False), (404, True), (410, False)])
def test_only_direct_prepare_404_can_use_export_evidence(api, status, redirect):
    unavailable = response(status=status)
    if redirect:
        unavailable.history = [response(status=302)]
    api._new_session.return_value.post.return_value = unavailable
    with pytest.raises(GPhotosError) as err:
        live_photos.verify_original(api, "key", checksum=checksum(b"original"), size=8)
    assert isinstance(err.value, live_photos.PrepareDownloadNotFound) == (status == 404 and not redirect)
