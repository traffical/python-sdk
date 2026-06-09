"""Deterministic weighted selection via the SHA-256 v2 hash.

The seed string is hashed with hashing.hash_int64; the 64-bit int is reduced
to a uniform float in [0, 1) via ``(hash_int % 2**53) / 2**53`` (full IEEE-754
double precision, matching the JS/PHP/Swift implementations), then walked
against the cumulative weight distribution.
"""

from collections.abc import Sequence

from traffical.engine.hashing import hash_int64

UNIFORM_MODULUS = 1 << 53


def uniform_from_seed(seed: str) -> float:
    """Uniform float in [0, 1): (hash_int64(seed) % 2**53) / 2**53."""
    return (hash_int64(seed) % UNIFORM_MODULUS) / UNIFORM_MODULUS


def weighted_selection(weights: Sequence[float], seed: str) -> int:
    """Index of the selected entry given weights (should sum to 1.0) and a seed.

    Mirrors js weighted.ts: returns 0 for 0- or 1-element weights; otherwise
    walks the cumulative distribution against uniform_from_seed(seed) and
    returns the first index where random < cumulative, falling back to the
    last index.
    """
    if len(weights) <= 1:
        return 0

    random = uniform_from_seed(seed)

    cumulative = 0.0
    for i, weight in enumerate(weights):
        cumulative += weight
        if random < cumulative:
            return i

    return len(weights) - 1
