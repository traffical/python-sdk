"""Locks weighted-selection quantization to exact parity with js weighted.ts."""

import hashlib

import pytest

from traffical.engine.weighted import UNIFORM_MODULUS, uniform_from_seed, weighted_selection


def _expected_uniform(seed: str) -> float:
    hash_int = int.from_bytes(
        hashlib.sha256(seed.encode("utf-8")).digest()[:8], "big", signed=False
    )
    return (hash_int % UNIFORM_MODULUS) / 9007199254740992


class TestUniformFromSeed:
    def test_modulus_is_2_pow_53(self) -> None:
        assert UNIFORM_MODULUS == 9007199254740992 == 1 << 53

    @pytest.mark.parametrize(
        ("seed", "expected"),
        [
            ("seed-a", 0.2931881042121708),
            ("seed-b", 0.6817516571403236),
            ("entity_1:user-abc", 0.5216348303932017),
            ("user-\U0001f680-42:layer_ui", 0.47070830073883063),
        ],
    )
    def test_pinned_values(self, seed: str, expected: float) -> None:
        assert uniform_from_seed(seed) == expected

    @pytest.mark.parametrize(
        "seed",
        ["", "abc", "user-abc:layer_ui", "ユーザー", "seed-with-:|-separators"],
    )
    def test_exact_quantization_mod_2_53_over_2_53(self, seed: str) -> None:
        assert uniform_from_seed(seed) == _expected_uniform(seed)

    def test_in_unit_interval(self) -> None:
        for i in range(50):
            value = uniform_from_seed(f"seed-{i}")
            assert 0.0 <= value < 1.0


class TestWeightedSelection:
    def test_empty_weights_returns_0(self) -> None:
        assert weighted_selection([], "any-seed") == 0

    def test_single_weight_returns_0(self) -> None:
        assert weighted_selection([1.0], "any-seed") == 0

    def test_strict_less_than_cumulative(self) -> None:
        seed = "seed-a"
        random = uniform_from_seed(seed)
        assert weighted_selection([random, 1.0 - random], seed) == 1
        assert weighted_selection([random + 1e-9, 1.0 - random], seed) == 0

    def test_zero_weight_head_is_never_selected(self) -> None:
        for i in range(20):
            assert weighted_selection([0.0, 1.0], f"seed-{i}") == 1

    def test_full_weight_head_always_selected(self) -> None:
        for i in range(20):
            assert weighted_selection([1.0, 0.0], f"seed-{i}") == 0

    @pytest.mark.parametrize(
        ("seed", "expected"),
        [
            ("seed-a", 0),
            ("seed-b", 1),
            ("entity_1:user-abc", 1),
            ("user-\U0001f680-42:layer_ui", 1),
        ],
    )
    def test_pinned_three_way_split(self, seed: str, expected: int) -> None:
        assert weighted_selection([0.3, 0.4, 0.3], seed) == expected

    def test_fallback_to_last_index_when_weights_undersum(self) -> None:
        assert weighted_selection([0.1, 0.1], "seed-b") == 1

    def test_cumulative_walk_matches_js_float_accumulation(self) -> None:
        weights = [0.1] * 10
        for i in range(50):
            seed = f"seed-{i}"
            random = uniform_from_seed(seed)
            cumulative = 0.0
            expected = len(weights) - 1
            for j, w in enumerate(weights):
                cumulative += w
                if random < cumulative:
                    expected = j
                    break
            assert weighted_selection(weights, seed) == expected

    def test_deterministic(self) -> None:
        weights = [0.5, 0.3, 0.2]
        assert weighted_selection(weights, "stable-seed") == weighted_selection(
            weights, "stable-seed"
        )
