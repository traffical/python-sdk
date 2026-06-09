"""ULID-based event id generation (stdlib only).

Event ids are prefixed ULIDs (e.g. "dec_01JHFK1WWMMG7M0XPEBTYXZEBW"):
lexicographically sortable, millisecond timestamp in the first 10 chars,
Crockford base32 alphabet.
"""

import os
import time

_CROCKFORD_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
_TIME_CHARS = 10
_RANDOM_CHARS = 16
_RANDOM_BYTES = 10


def _encode_base32(value: int, length: int) -> str:
    chars = [""] * length
    for i in range(length - 1, -1, -1):
        chars[i] = _CROCKFORD_ALPHABET[value & 0x1F]
        value >>= 5
    return "".join(chars)


def new_ulid(timestamp_ms: int | None = None) -> str:
    """26-char Crockford base32 ULID: 48-bit ms timestamp + 80 bits of os.urandom."""
    ts = int(time.time() * 1000) if timestamp_ms is None else timestamp_ms
    ts &= (1 << 48) - 1
    randomness = int.from_bytes(os.urandom(_RANDOM_BYTES), "big")
    return _encode_base32(ts, _TIME_CHARS) + _encode_base32(randomness, _RANDOM_CHARS)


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
