"""SHA-256 v2 assignment hash (cross-SDK contract).

Canonical input ``traffical:assignment:v2|u:<utf8Len>:<unitKeyValue>|l:<utf8Len>:<layerId>``
hashed with SHA-256 over UTF-8 bytes; the first 8 digest bytes read as an
unsigned big-endian integer give the hash int; ``bucket = hash_int % bucket_count``.
Known vector: unit "user-abc", layer "layer_ui", bucketCount 1000 -> bucket 177.

Length-framing uses UTF-8 byte lengths (not code points / UTF-16 code units)
so field values containing ``:`` or ``|`` cannot create ambiguous inputs and
every SDK hashes identical bytes.
"""

import hashlib

ASSIGNMENT_HASH_VERSION = "v2"


def utf8_byte_length(value: str) -> int:
    """Number of UTF-8 bytes in ``value`` (length-framing; NOT code points)."""
    return len(value.encode("utf-8"))


def assignment_input(unit_key_value: str, layer_id: str) -> str:
    """Builds the canonical length-framed, domain-separated assignment input string."""
    unit_len = utf8_byte_length(unit_key_value)
    layer_len = utf8_byte_length(layer_id)
    return (
        f"traffical:assignment:{ASSIGNMENT_HASH_VERSION}"
        f"|u:{unit_len}:{unit_key_value}|l:{layer_len}:{layer_id}"
    )


def hash_int64(input_string: str) -> int:
    """Unsigned big-endian 64-bit int from the first 8 bytes of SHA-256 over UTF-8 bytes.

    Shared primitive for bucket assignment (via assignment_hash_v2) and
    weighted selection (raw seed strings).
    """
    digest = hashlib.sha256(input_string.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big", signed=False)


def assignment_hash_v2(unit_key_value: str, layer_id: str) -> int:
    """First 8 bytes of SHA-256(assignment_input(...)) as an unsigned big-endian int."""
    return hash_int64(assignment_input(unit_key_value, layer_id))


def compute_bucket(unit_key_value: str, layer_id: str, bucket_count: int) -> int:
    """Deterministic bucket in [0, bucket_count - 1]: assignment_hash_v2(...) % bucket_count."""
    return assignment_hash_v2(unit_key_value, layer_id) % bucket_count


def is_in_bucket_range(bucket: int, bucket_range: tuple[int, int]) -> bool:
    """True when bucket falls within [start, end] inclusive."""
    return bucket_range[0] <= bucket <= bucket_range[1]
