"""DecisionDeduplicator: TTL + size bounds, JS-compatible key helpers, thread safety."""

import threading

from traffical.events import (
    DecisionDeduplicator,
    decision_dedup_key,
    exposure_dedup_key,
    hash_assignments,
)


def test_check_and_mark_is_thread_safe_under_contention() -> None:
    dedup = DecisionDeduplicator(ttl_seconds=0.0001, max_entries=64)
    errors: list[BaseException] = []
    barrier = threading.Barrier(8)

    def hammer(worker: int) -> None:
        try:
            barrier.wait(timeout=5.0)
            for i in range(3000):
                dedup.check_and_mark(f"k{worker}:{i % 100}")
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=hammer, args=(n,)) for n in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30.0)
    assert errors == []


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def test_hash_assignments_is_sorted_and_stable() -> None:
    a = hash_assignments({"b": 2, "a": "x"})
    b = hash_assignments({"a": "x", "b": 2})
    assert a == b == "a=x|b=2"


def test_hash_assignments_js_style_scalars_and_json_objects() -> None:
    value = hash_assignments({"flag": True, "off": False, "none": None, "obj": {"k": [1, 2]}})
    assert value == 'flag=true|none=null|obj={"k":[1,2]}|off=false'


def test_key_helpers_match_js_format() -> None:
    assert decision_dedup_key("user-1", "a=1") == "user-1:a=1"
    assert exposure_dedup_key("user-1", "policy_a", "variant_b") == "user-1:policy_a:variant_b"


def test_check_and_mark_dedupes_within_ttl() -> None:
    clock = FakeClock()
    dedup = DecisionDeduplicator(ttl_seconds=60.0, clock=clock)
    key = decision_dedup_key("user-1", hash_assignments({"p": 1}))
    assert dedup.check_and_mark(key) is True
    assert dedup.check_and_mark(key) is False
    assert dedup.check_and_mark(decision_dedup_key("user-2", "p=1")) is True


def test_ttl_expiry_allows_re_tracking() -> None:
    clock = FakeClock()
    dedup = DecisionDeduplicator(ttl_seconds=60.0, clock=clock)
    assert dedup.check_and_mark("k") is True
    clock.advance(59.0)
    assert dedup.check_and_mark("k") is False
    clock.advance(2.0)
    assert dedup.check_and_mark("k") is True


def test_would_be_new_does_not_mark() -> None:
    clock = FakeClock()
    dedup = DecisionDeduplicator(ttl_seconds=60.0, clock=clock)
    assert dedup.would_be_new("k") is True
    assert dedup.would_be_new("k") is True
    dedup.check_and_mark("k")
    assert dedup.would_be_new("k") is False
    clock.advance(61.0)
    assert dedup.would_be_new("k") is True


def test_max_entries_evicts_oldest() -> None:
    clock = FakeClock()
    dedup = DecisionDeduplicator(ttl_seconds=3600.0, max_entries=3, clock=clock)
    for i in range(4):
        clock.advance(1.0)
        assert dedup.check_and_mark(f"k{i}") is True
    assert dedup.size == 3
    assert dedup.check_and_mark("k0") is True
    assert dedup.check_and_mark("k3") is False


def test_expired_entries_are_cleaned_up() -> None:
    clock = FakeClock()
    dedup = DecisionDeduplicator(ttl_seconds=10.0, clock=clock)
    dedup.check_and_mark("old")
    clock.advance(11.0)
    dedup.check_and_mark("new")
    assert dedup.size == 1


def test_clear_resets_state() -> None:
    dedup = DecisionDeduplicator()
    dedup.check_and_mark("k")
    dedup.clear()
    assert dedup.size == 0
    assert dedup.check_and_mark("k") is True
