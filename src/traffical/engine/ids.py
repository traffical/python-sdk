"""ULID-based event id generation (stdlib only).

Event ids are prefixed ULIDs (e.g. "dec_01JHFK1WWMMG7M0XPEBTYXZEBW"):
lexicographically sortable, millisecond timestamp in the first 10 chars,
Crockford base32 alphabet.
"""

import base64
import hashlib
import os
import re
import time

_CROCKFORD_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
_RFC4648_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"
_TO_CROCKFORD = bytes.maketrans(_RFC4648_ALPHABET.encode(), _CROCKFORD_ALPHABET.encode())
_TIME_CHARS = 10
_RANDOM_CHARS = 16
_RANDOM_BYTES = 10
_ULID = re.compile(r"[0-7][0-9A-HJKMNP-TV-Z]{25}")


def _encode_base32(value: int, length: int) -> str:
    """The low ``5 * length`` bits of ``value`` in Crockford base32 (length <= 16)."""
    # 10 bytes are exactly 16 base32 characters, so no padding is produced
    # and the value sits right-aligned in the last ``length`` characters.
    raw = (value & ((1 << 80) - 1)).to_bytes(10, "big")
    return base64.b32encode(raw).translate(_TO_CROCKFORD)[-length:].decode("ascii")


def new_ulid(timestamp_ms: int | None = None) -> str:
    """26-char Crockford base32 ULID: 48-bit ms timestamp + 80 bits of os.urandom."""
    ts = int(time.time() * 1000) if timestamp_ms is None else timestamp_ms
    ts &= (1 << 48) - 1
    randomness = base64.b32encode(os.urandom(_RANDOM_BYTES)).translate(_TO_CROCKFORD)
    return _encode_base32(ts, _TIME_CHARS) + randomness.decode("ascii")


def new_event_id(prefix: str) -> str:
    """Prefixed ULID, e.g. new_event_id("dec") -> "dec_01J..."."""
    return f"{prefix}_{new_ulid()}"


def new_decision_id() -> str:
    return new_event_id("dec")


def new_exposure_id() -> str:
    return new_event_id("exp")


def new_track_event_id() -> str:
    return new_event_id("trk")


def new_assignment_id() -> str:
    return new_event_id("asn")


def stable_assignment_id(decision_id: str, layer_id: str, policy_id: str, entry_type: str) -> str:
    """An ``asn_`` id that is the same every time it is derived for the same row.

    A row is identified by its decision, layer, policy and type. Deriving the
    id lets a receiver recognize a row it has already seen, whichever way the
    row reached it. The id keeps the ULID shape: the time part is the
    decision's, the rest is a hash of the row's identity.
    """
    identity = "\x1f".join((decision_id, layer_id, policy_id, entry_type))
    digest = hashlib.sha256(identity.encode("utf-8", "surrogatepass")).digest()
    tail = base64.b32encode(digest[:_RANDOM_BYTES]).translate(_TO_CROCKFORD).decode("ascii")
    body = decision_id.partition("_")[2]
    if _ULID.fullmatch(body):
        head = body[:_TIME_CHARS]
    else:
        head = _encode_base32(int.from_bytes(digest[10:16], "big"), _TIME_CHARS)
    return f"asn_{head}{tail}"
