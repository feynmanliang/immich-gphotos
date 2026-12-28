"""Native Apple Live Photos using gpmc's existing authenticated API session.

The linked-original request follows gotohp v0.11.0 (MIT; see NOTICE).
"""

import base64
import hashlib
from collections.abc import Callable
from copy import deepcopy
from pathlib import Path
from urllib.parse import urlsplit

import requests
from gpmc import message_types
from gpmc.api import Api, decode_message, encode_message

from immich_gphotos.checksum import normalize_checksum
from immich_gphotos.config import Quality
from immich_gphotos.gphotos.commits import single_commit_transport
from immich_gphotos.gphotos.protocol import CommitRejectedError, GPhotosError, validate_lookup_result
from immich_gphotos.models import ErrorClass

COMMIT_URL = "https://photosdata-pa.googleapis.com/6439526531001121323/16538846908252377752"
RESULT_MASK = base64.b64decode(
    "CnsKAggBEAEaAggBIgIIASoQCgIIARICCAEaAggBIgIIATICCAGCAQIIAYoBAggBmgECCAGiAQIIAaoBCggBKgIgATICCAHKAQIIAfIB"
    "BggBEgIIAfoBAggBggICCAGKAgQKAggBkgIGCAESAggBogICCAGqAgC6AgDCAgAQASpiCAESKggBEhIIARoGCAESAggBIgQIASIAKAEi"
    "BggBEgIQASoGCAESAggBMAE4ARoWCAESDAgBGgIIASICCAEoARoCCAEwASIKCAESBggBEgIIASoOCgQIATABEgYIARICCAE6AggBQgII"
    "AUoKCAESAggBGgISAFoSEgIIARoCCAEiCAgBEgQIARACYgIIAXISEgIIARoCCAEiCAgBEgQIARACeggKAggBIgIIAYoBBAoCCAGSAQQI"
    "ARABqgECCgA="
)

COMMIT_TYPE = deepcopy(message_types.COMMIT_UPLOAD)
_blueprint = COMMIT_TYPE["1"]["message_typedef"]
# Scotty finalize tokens must remain opaque, including fields gpmc does not know.
_blueprint["1"] = {"type": "bytes"}
_blueprint["5"] = _blueprint["6"] = _blueprint["4"]
_blueprint["9"] = {"type": "message", "message_typedef": {"2": {"type": "int"}, "3": {"type": "bytes"}}}
_blueprint["24"] = {"type": "message", "message_typedef": {"1": {"type": "bytes"}, "2": {"type": "bytes"}}}
COMMIT_TYPE["5"] = {"type": "bytes"}
ORIGINAL_TYPE = deepcopy(message_types.GET_DOWNLOAD_URLS)
ORIGINAL_TYPE["2"]["message_typedef"]["1"] = {"type": "bytes"}
CORE_MASK = decode_message(RESULT_MASK, {"1": {"type": "bytes"}})[0]["1"]


def verify_source(path: Path, checksum: str) -> None:
    with path.open("rb") as source:
        actual = hashlib.file_digest(source, "sha1").digest()
    if normalize_checksum(actual) != normalize_checksum(checksum):
        raise GPhotosError(
            "Original bytes differ from Immich's checksum; refresh or repair the source before retrying",
            ErrorClass.ASSET_UNAVAILABLE,
        )


def _headers(api: Api) -> dict[str, str]:
    return {
        "Accept-Encoding": "gzip",
        "Accept-Language": api.language,
        "User-Agent": api.user_agent,
        "Authorization": f"Bearer {api.bearer_token}",
    }


def _upload_component(api: Api, path: Path, checksum: str) -> bytes:
    token = api.get_upload_token(checksum, path.stat().st_size)
    try:
        with api._new_session() as session, path.open("rb") as source:
            response = session.put(
                "https://photos.googleapis.com/data/upload/uploadmedia/interactive",
                params={"upload_id": token},
                headers=_headers(api),
                data=source,
                timeout=api.timeout,
            )
            response.raise_for_status()
    except requests.HTTPError as exc:
        status = exc.response.status_code
        error = ErrorClass.TRANSIENT
        if status in (401, 403):
            error = (
                ErrorClass.QUOTA_EXHAUSTED
                if "quota" in exc.response.text.lower()
                else ErrorClass.AUTH_INVALID
            )
        elif status == 429:
            error = ErrorClass.RATE_LIMITED
        raise GPhotosError(f"Live Photo component upload rejected (HTTP {status})", error) from None
    except requests.RequestException:
        # Signed upload/download URLs must never reach the dashboard or logs.
        raise GPhotosError("Live Photo component transfer failed", ErrorClass.TRANSIENT) from None
    if not response.content:
        raise GPhotosError("Google returned an empty component token", ErrorClass.TRANSIENT)
    decode_message(response.content)
    return response.content


def upload_live_photo(
    api: Api,
    still: Path,
    motion: Path,
    *,
    checksum: str,
    motion_checksum: str,
    filename: str,
    motion_filename: str,
    quality: Quality,
    existing_key: str | None = None,
    before_commit: Callable[[], None] | None = None,
) -> str:
    if quality == "saver":
        raise GPhotosError("Native Live Photo backup requires Original quality", ErrorClass.UNSUPPORTED_MEDIA)
    existing_key = validate_lookup_result(existing_key)
    verify_source(still, checksum)
    verify_source(motion, motion_checksum)
    # An existing still supports video-led reconciliation even if the MOV also exists.
    # The reverse VideoOriginal direction, with no existing still, is not supported.
    if existing_key is None:
        motion_key = validate_lookup_result(api.find_remote_media_by_hash(base64.b64decode(motion_checksum)))
        if motion_key is not None:
            raise GPhotosError(
                "A separate motion component exists in Google Photos; automatic pairing is not supported",
                ErrorClass.UNSUPPORTED_MEDIA,
            )
    photo_token = None if existing_key else _upload_component(api, still, checksum)
    video_token = _upload_component(api, motion, motion_checksum)
    source = motion if existing_key else still
    timestamp = {
        "1": source.stat().st_mtime_ns // 1_000_000_000,
        "2": source.stat().st_mtime_ns % 1_000_000_000,
    }
    blueprint = {
        "1": video_token if existing_key else photo_token,
        "2": motion_filename if existing_key else filename,
        "3": base64.b64decode(motion_checksum if existing_key else checksum),
        "5": timestamp,
        "6": timestamp,
        "7": 3,
        "10": 1,
    }
    if existing_key:
        blueprint["9"] = {"2": 1, "3": base64.b64decode(checksum)}
    else:
        blueprint["24"] = {"1": video_token, "2": base64.b64decode(motion_checksum)}
    payload = encode_message(
        {
            "1": blueprint,
            "2": {
                "3": "Pixel 8" if quality == "quota" else "Pixel XL",
                "4": api.make,
                "5": api.android_api_version,
            },
            "5": RESULT_MASK,
        },
        COMMIT_TYPE,
    )
    with single_commit_transport(api, COMMIT_URL, before_commit), api._new_session() as session:
        response = session.post(
            COMMIT_URL,
            data=payload,
            timeout=api.timeout,
            headers={
                **_headers(api),
                "Content-Type": "application/x-protobuf",
                "x-goog-ext-173412678-bin": "CgcIAhClARgC",
                "x-goog-ext-174067345-bin": "CgIIAg==",
            },
        )
    if response.status_code in (401, 403, 429):
        error = ErrorClass.RATE_LIMITED if response.status_code == 429 else ErrorClass.AUTH_INVALID
        if "quota" in response.text.lower():
            error = ErrorClass.QUOTA_EXHAUSTED
        raise CommitRejectedError(f"Live Photo commit rejected (HTTP {response.status_code})", error)
    response.raise_for_status()
    decoded, _ = decode_message(response.content)
    key = decoded.get("1", {}).get("3", {}).get("1")
    if isinstance(key, bytes):
        key = key.decode("utf-8")
    if not isinstance(key, str) or not key:
        raise GPhotosError(
            "Live Photo commit returned no media key; verification required", ErrorClass.TRANSIENT
        )
    return existing_key or key


def _verify_download(url: str, checksum: str, size: int, timeout: int) -> None:
    parsed = urlsplit(url)
    if parsed.scheme != "https" or not (parsed.hostname or "").endswith(".googleusercontent.com"):
        raise GPhotosError("Google returned an unexpected original download host")
    digest = hashlib.sha1()
    count = 0
    try:
        with requests.get(url, stream=True, timeout=timeout, allow_redirects=False) as response:
            if response.status_code != 200:
                raise GPhotosError("Original download is not ready", ErrorClass.TRANSIENT)
            for chunk in response.iter_content(1024 * 1024):
                count += len(chunk)
                if count > size:
                    raise GPhotosError("Google's original differs from Immich", ErrorClass.UNSUPPORTED_MEDIA)
                digest.update(chunk)
    except requests.RequestException:
        raise GPhotosError("Original download failed", ErrorClass.TRANSIENT) from None
    if count != size or normalize_checksum(digest.digest()) != normalize_checksum(checksum):
        raise GPhotosError("Google's original differs from Immich", ErrorClass.UNSUPPORTED_MEDIA)


class PrepareDownloadNotFound(GPhotosError):
    """Only the initial prepare-download RPC returned a direct HTTP 404."""


def _original_data(api: Api, media_key: str) -> dict:
    # Keep gpmc's original-download mask, adding trash metadata to the same request.
    body = {
        "1": {"1": {"1": media_key}},
        "2": {"1": CORE_MASK, "5": {"2": {}, "3": {}, "5": {"1": {}, "3": 0}}},
    }
    with api._new_session() as session:
        response = session.post(
            "https://photosdata-pa.googleapis.com/$rpc/social.frontend.photos.preparedownloaddata.v1."
            "PhotosPrepareDownloadDataService/PhotosPrepareDownload",
            data=encode_message(body, ORIGINAL_TYPE),
            headers={
                **_headers(api),
                "Content-Type": "application/x-protobuf",
                "x-goog-ext-173412678-bin": "CgcIAhClARgC",
                "x-goog-ext-174067345-bin": "CgIIAg==",
            },
            timeout=api.timeout,
        )
        if response.status_code in (404, 410):
            error = (
                PrepareDownloadNotFound
                if response.status_code == 404 and not response.history
                else GPhotosError
            )
            raise error(
                "Google original is unavailable (missing, processing or in trash)",
                ErrorClass.ASSET_UNAVAILABLE,
            )
        response.raise_for_status()
    item = decode_message(response.content)[0].get("1", {})
    if item.get("2", {}).get("16", {}).get("3"):
        raise GPhotosError(
            "Google item is in trash; restore it explicitly before retrying verification",
            ErrorClass.ASSET_UNAVAILABLE,
        )
    return item.get("5", {})


def verify_live_photo(
    api: Api,
    media_key: str,
    *,
    checksum: str,
    motion_checksum: str,
    size: int,
    motion_size: int,
) -> bool:
    data = _original_data(api, media_key)
    still_url = data.get("2", {}).get("6")
    if not still_url:
        raise GPhotosError("Original photo is not ready for verification", ErrorClass.TRANSIENT)
    _verify_download(still_url, checksum, size, api.timeout)
    # 5.5.3 is the ZIP; 5.5.2.5 is the original MOV, not a playback rendition.
    motion_url = data.get("5", {}).get("2", {}).get("5")
    if not motion_url:
        return False
    _verify_download(motion_url, motion_checksum, motion_size, api.timeout)
    return True


def verify_original(api: Api, media_key: str, *, checksum: str, size: int) -> None:
    data = _original_data(api, media_key)
    url = data.get("2", {}).get("6") or data.get("3", {}).get("5")
    if not url:
        raise GPhotosError("Original download is not ready for verification", ErrorClass.TRANSIENT)
    _verify_download(url, checksum, size, api.timeout)
