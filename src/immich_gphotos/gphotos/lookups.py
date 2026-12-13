"""Typed hash replies: an opaque media key must never be inferred as protobuf."""

from collections.abc import Mapping
from typing import Any

from gpmc import message_types
from gpmc.api import Api, decode_message, encode_message

from immich_gphotos.gphotos.protocol import GPhotosError, validate_lookup_result

LOOKUP_URL = "https://photosdata-pa.googleapis.com/6439526531001121323/5084965799730810217"
REPLY_TYPE = {
    "1": {
        "type": "message",
        "message_typedef": {
            "2": {
                "type": "message",
                "message_typedef": {
                    "1": {"type": "message", "message_typedef": {"1": {"type": "bytes"}}},
                    "2": {"type": "message", "message_typedef": {"1": {"type": "bytes"}}},
                },
            },
        },
    },
}


def parse_lookup_reply(content: bytes, checksum: bytes) -> str | None:
    """Require the requested hash echo and an explicit, well-shaped absence."""
    if not isinstance(checksum, bytes) or len(checksum) != 20:
        raise GPhotosError("hash lookup requires a SHA-1 checksum")
    try:
        decoded, _ = decode_message(content, REPLY_TYPE)
        if not isinstance(decoded, Mapping) or set(decoded) != {"1"}:
            raise ValueError
        root = decoded["1"]
        row = root["2"]
        echo = row["1"]
        if (
            not isinstance(root, Mapping)
            or set(root) != {"2"}
            or not isinstance(row, Mapping)
            or set(row) not in ({"1"}, {"1", "2"})
            or not isinstance(echo, Mapping)
            or set(echo) != {"1"}
            or echo["1"] != checksum
        ):
            raise ValueError
        if "2" not in row:
            return None
        match = row["2"]
        if not isinstance(match, Mapping) or not isinstance(match.get("1"), bytes):
            raise ValueError
        key = validate_lookup_result(match["1"].decode("utf-8"))
        if key is None:
            raise ValueError
        return key
    except GPhotosError:
        raise
    except Exception:
        raise GPhotosError("hash lookup returned an invalid response; upload skipped") from None


def find_remote_media_by_hash(api: Api, checksum: bytes) -> str | None:
    payload = encode_message({"1": {"1": {"1": checksum}, "2": {}}}, message_types.FIND_REMOTE_MEDIA_BY_HASH)
    with api._new_session() as session:
        response = session.post(
            LOOKUP_URL,
            data=payload,
            headers={
                "Accept-Encoding": "gzip",
                "Accept-Language": api.language,
                "Content-Type": "application/x-protobuf",
                "User-Agent": api.user_agent,
                "Authorization": f"Bearer {api.bearer_token}",
            },
            timeout=api.timeout,
        )
    response.raise_for_status()
    return parse_lookup_reply(response.content, checksum)


def install_typed_lookup(api: Any) -> None:  # noqa: ANN401 - private SDK instance boundary
    # Each facade worker owns this instance. The SDK's own pre-upload lookup
    # must use the same parser as the initial read, without a global SDK patch.
    api.find_remote_media_by_hash = lambda checksum: find_remote_media_by_hash(api, checksum)
