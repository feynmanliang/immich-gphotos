import hashlib

import pytest
from gpmc.api import decode_message, encode_message

from immich_gphotos.gphotos.lookups import REPLY_TYPE, install_typed_lookup, parse_lookup_reply
from immich_gphotos.gphotos.protocol import GPhotosError

CHECKSUM = hashlib.sha1(b"generated lookup fixture").digest()
# This generated identifier happens to be a valid protobuf message. The SDK's
# automatic inference returned a dictionary instead of an opaque identifier.
AMBIGUOUS_KEY = "AF1QipAAAH9-AAAAQAAAAAAAA"


def reply(key=None, *, checksum=CHECKSUM):
    row = {"1": {"1": checksum}}
    if key is not None:
        row["2"] = {"1": key.encode()}
    return bytes(encode_message({"1": {"2": row}}, REPLY_TYPE))


def test_wire_valid_media_identifier_is_preserved_as_text():
    payload = reply(AMBIGUOUS_KEY)
    assert isinstance(decode_message(payload)[0]["1"]["2"]["2"]["1"], dict)
    assert parse_lookup_reply(payload, CHECKSUM) == AMBIGUOUS_KEY


def test_explicit_missing_reply_must_echo_the_requested_checksum():
    assert parse_lookup_reply(reply(), CHECKSUM) is None
    with pytest.raises(GPhotosError, match="invalid response"):
        parse_lookup_reply(reply(checksum=b"x" * 20), CHECKSUM)


@pytest.mark.parametrize("payload", [b"", b"\x0a\x00", b"\x0a\x02\x12\x00", b"not protobuf"])
def test_missing_or_malformed_schema_never_means_absent(payload):
    with pytest.raises(GPhotosError):
        parse_lookup_reply(payload, CHECKSUM)


@pytest.mark.parametrize("key", ["", "bad key", "bad\nkey", "\x00"])
def test_invalid_identifier_never_means_absent(key):
    with pytest.raises(GPhotosError):
        parse_lookup_reply(reply(key), CHECKSUM)


def test_typed_lookup_is_private_to_one_api_instance(monkeypatch):
    from gpmc.api import Api

    from immich_gphotos.gphotos import lookups

    first, second = Api("generated"), Api("generated")
    old = second.find_remote_media_by_hash
    calls = []
    monkeypatch.setattr(
        lookups,
        "find_remote_media_by_hash",
        lambda api, digest: calls.append((api, digest)) or "key",
    )
    install_typed_lookup(first)
    assert first.find_remote_media_by_hash(CHECKSUM) == "key"
    assert calls == [(first, CHECKSUM)]
    assert second.find_remote_media_by_hash == old
