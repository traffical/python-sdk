"""Locks the SHA-256 v2 assignment-hash contract against the JS reference and spec vectors."""

import hashlib
from collections.abc import Callable
from typing import Any

import pytest

from traffical.engine.hashing import (
    ASSIGNMENT_HASH_VERSION,
    assignment_hash_v2,
    assignment_input,
    compute_bucket,
    hash_int64,
    is_in_bucket_range,
    utf8_byte_length,
)

FixtureLoader = Callable[[str], Any]


def _spec_hashing_vectors(
    fixture_loader: FixtureLoader, expected_fixture: str
) -> list[tuple[str, str, int]]:
    data: dict[str, Any] = fixture_loader(expected_fixture)
    vectors: list[tuple[str, str, int]] = []
    for case in data["testCases"]:
        unit = case["context"]["userId"]
        for layer_id, expected in case.get("expectedHashing", {}).items():
            vectors.append((unit, layer_id, expected["bucket"]))
    return vectors


class TestUtf8ByteLength:
    def test_ascii(self) -> None:
        assert utf8_byte_length("user-abc") == 8

    def test_empty(self) -> None:
        assert utf8_byte_length("") == 0

    def test_emoji_counts_utf8_bytes_not_code_units(self) -> None:
        assert utf8_byte_length("user-\U0001f680-42") == 12

    def test_cjk(self) -> None:
        assert utf8_byte_length("ユーザー") == 12


class TestAssignmentInput:
    def test_canonical_framed_string(self) -> None:
        assert ASSIGNMENT_HASH_VERSION == "v2"
        assert (
            assignment_input("user-abc", "layer_ui")
            == "traffical:assignment:v2|u:8:user-abc|l:8:layer_ui"
        )

    def test_frames_with_utf8_byte_lengths(self) -> None:
        assert (
            assignment_input("user-\U0001f680-42", "layer_ui")
            == "traffical:assignment:v2|u:12:user-\U0001f680-42|l:8:layer_ui"
        )

    def test_separator_characters_cannot_create_ambiguity(self) -> None:
        assert assignment_input("a|l:1:b", "c") != assignment_input("a", "1:b|l:1:c")


class TestHashInt64:
    def test_first_8_bytes_of_sha256_abc_big_endian(self) -> None:
        assert hash_int64("abc") == 13436514500253700074

    def test_hashes_utf8_bytes(self) -> None:
        unit = "ユーザー"
        expected = int.from_bytes(
            hashlib.sha256(unit.encode("utf-8")).digest()[:8], "big", signed=False
        )
        assert hash_int64(unit) == expected

    def test_known_assignment_hash_int(self) -> None:
        assert assignment_hash_v2("user-abc", "layer_ui") == 3044655943265667177


class TestComputeBucket:
    def test_known_vector_user_abc_layer_ui(self) -> None:
        assert compute_bucket("user-abc", "layer_ui", 1000) == 177

    @pytest.mark.parametrize(
        ("unit", "layer", "expected"),
        [
            ("user-abc", "layer_pricing", 902),
            ("user-xyz", "layer_ui", 443),
            ("user-xyz", "layer_pricing", 141),
            ("user-123", "layer_ui", 480),
            ("user-123", "layer_pricing", 738),
            ("ユーザー", "layer_ui", 693),
            ("user-\U0001f680-42", "layer_ui", 771),
        ],
    )
    def test_js_reference_vectors(self, unit: str, layer: str, expected: int) -> None:
        assert compute_bucket(unit, layer, 1000) == expected

    @pytest.mark.parametrize("expected_fixture", ["expected_basic.json", "expected_unicode.json"])
    def test_spec_expected_hashing_vectors(
        self, fixture_loader: FixtureLoader, expected_fixture: str
    ) -> None:
        vectors = _spec_hashing_vectors(fixture_loader, expected_fixture)
        assert vectors, f"no expectedHashing vectors found in {expected_fixture}"
        for unit, layer, expected in vectors:
            assert compute_bucket(unit, layer, 1000) == expected, (
                f"{expected_fixture}: unit={unit!r} layer={layer!r}"
            )

    def test_bucket_always_in_range(self) -> None:
        for unit in ["user-1", "user-2", "user-abc", "test-user-with-long-id-12345"]:
            bucket = compute_bucket(unit, "test_layer", 1000)
            assert 0 <= bucket < 1000

    def test_deterministic(self) -> None:
        assert compute_bucket("user-abc", "layer_1", 1000) == compute_bucket(
            "user-abc", "layer_1", 1000
        )

    def test_layers_are_orthogonal(self) -> None:
        assert assignment_hash_v2("user-abc", "layer_1") != assignment_hash_v2(
            "user-abc", "layer_2"
        )


class TestIsInBucketRange:
    def test_inclusive_bounds(self) -> None:
        assert is_in_bucket_range(0, (0, 499))
        assert is_in_bucket_range(499, (0, 499))
        assert not is_in_bucket_range(500, (0, 499))
        assert not is_in_bucket_range(-1, (0, 499))
        assert is_in_bucket_range(500, (500, 500))
