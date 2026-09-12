"""Unit tests for condition evaluation, mirroring the JS reference semantics.

Cases include the targeting scenarios from sdk-spec fixtures
bundle_conditions.json / expected_conditions.json (gte cartValue,
eq deviceType) exercised directly at the operator level.
"""

from typing import Any

import pytest

from traffical.engine.conditions import (
    UNDEFINED,
    evaluate_condition,
    evaluate_conditions,
    get_nested_value,
    lookup_field,
)
from traffical.engine.types import Condition


def cond(
    field: str,
    op: str,
    value: Any = None,
    values: list[Any] | None = None,
) -> Condition:
    data: dict[str, Any] = {"field": field, "op": op}
    if value is not None:
        data["value"] = value
    if values is not None:
        data["values"] = values
    return Condition.from_dict(data)


class TestGetNestedValue:
    def test_flat_field(self) -> None:
        assert get_nested_value({"name": "Alice"}, "name") == "Alice"

    def test_nested_field(self) -> None:
        assert get_nested_value({"user": {"name": "Alice"}}, "user.name") == "Alice"

    def test_deeply_nested_field(self) -> None:
        assert get_nested_value({"a": {"b": {"c": 7}}}, "a.b.c") == 7

    def test_array_index(self) -> None:
        assert get_nested_value({"tags": ["a", "b"]}, "tags.0") == "a"
        assert get_nested_value({"tags": ["a", "b"]}, "tags.1") == "b"

    def test_array_index_out_of_range(self) -> None:
        assert get_nested_value({"tags": ["a"]}, "tags.5") is None

    def test_array_index_non_canonical(self) -> None:
        assert get_nested_value({"tags": ["a", "b"]}, "tags.01") is None
        assert get_nested_value({"tags": ["a", "b"]}, "tags.-1") is None

    def test_missing_field(self) -> None:
        assert get_nested_value({"name": "Alice"}, "age") is None

    def test_missing_nested_field(self) -> None:
        assert get_nested_value({"user": {"name": "Alice"}}, "user.age") is None

    def test_traversal_through_scalar(self) -> None:
        assert get_nested_value({"name": "Alice"}, "name.length") is None
        assert get_nested_value({"count": 5}, "count.value") is None

    def test_traversal_through_null(self) -> None:
        assert get_nested_value({"user": None}, "user.name") is None

    def test_explicit_null_value(self) -> None:
        assert get_nested_value({"user": {"name": None}}, "user.name") is None


class TestEq:
    def test_string_equal(self) -> None:
        assert evaluate_condition(cond("deviceType", "eq", "mobile"), {"deviceType": "mobile"})

    def test_string_not_equal(self) -> None:
        assert not evaluate_condition(cond("deviceType", "eq", "mobile"), {"deviceType": "desktop"})

    def test_number_int_vs_float(self) -> None:
        assert evaluate_condition(cond("n", "eq", 1), {"n": 1.0})

    def test_bool_is_not_number(self) -> None:
        assert not evaluate_condition(cond("n", "eq", 1), {"n": True})
        assert not evaluate_condition(cond("n", "eq", True), {"n": 1})

    def test_bool_equal(self) -> None:
        assert evaluate_condition(cond("flag", "eq", True), {"flag": True})
        assert not evaluate_condition(cond("flag", "eq", True), {"flag": False})

    def test_string_never_equals_number(self) -> None:
        assert not evaluate_condition(cond("n", "eq", 1), {"n": "1"})
        assert not evaluate_condition(cond("n", "eq", "1"), {"n": 1})

    def test_null_matches_null_field(self) -> None:
        assert evaluate_condition(Condition(field="f", op="eq", value=None), {"f": None})

    def test_null_does_not_match_missing_field(self) -> None:
        assert not evaluate_condition(Condition(field="f", op="eq", value=None), {})

    def test_missing_field_not_equal_to_value(self) -> None:
        assert not evaluate_condition(cond("f", "eq", "x"), {})

    def test_lists_compare_by_reference(self) -> None:
        assert not evaluate_condition(cond("tags", "eq", ["a"]), {"tags": ["a"]})


class TestNeq:
    def test_not_equal(self) -> None:
        assert evaluate_condition(cond("deviceType", "neq", "mobile"), {"deviceType": "desktop"})

    def test_equal(self) -> None:
        assert not evaluate_condition(cond("deviceType", "neq", "mobile"), {"deviceType": "mobile"})

    def test_missing_field_is_not_equal(self) -> None:
        assert evaluate_condition(cond("f", "neq", "x"), {})

    def test_missing_field_vs_null_value(self) -> None:
        assert evaluate_condition(Condition(field="f", op="neq", value=None), {})


class TestInNin:
    def test_in_hit(self) -> None:
        assert evaluate_condition(cond("country", "in", values=["DE", "AT"]), {"country": "DE"})

    def test_in_miss(self) -> None:
        assert not evaluate_condition(cond("country", "in", values=["DE", "AT"]), {"country": "US"})

    def test_in_without_values_is_false(self) -> None:
        assert not evaluate_condition(Condition(field="country", op="in"), {"country": "DE"})

    def test_in_number_value_semantics(self) -> None:
        assert evaluate_condition(cond("n", "in", values=[1.0, 2.0]), {"n": 1})
        assert not evaluate_condition(cond("n", "in", values=[1, 2]), {"n": True})

    def test_in_null_element(self) -> None:
        assert evaluate_condition(cond("f", "in", values=[None]), {"f": None})
        assert not evaluate_condition(cond("f", "in", values=[None]), {})

    def test_nin_hit(self) -> None:
        condition = cond("country", "nin", values=["DE", "AT"])
        assert not evaluate_condition(condition, {"country": "DE"})

    def test_nin_miss(self) -> None:
        assert evaluate_condition(cond("country", "nin", values=["DE", "AT"]), {"country": "US"})

    def test_nin_without_values_is_true(self) -> None:
        assert evaluate_condition(Condition(field="country", op="nin"), {"country": "DE"})

    def test_nin_missing_field(self) -> None:
        assert evaluate_condition(cond("country", "nin", values=["DE"]), {})


class TestNumericComparisons:
    @pytest.mark.parametrize(
        ("cart_value", "expected"),
        [(150, True), (100, True), (50, False)],
    )
    def test_gte_fixture_cases(self, cart_value: int, expected: bool) -> None:
        condition = cond("cartValue", "gte", 100)
        assert evaluate_condition(condition, {"cartValue": cart_value}) is expected

    def test_gt(self) -> None:
        assert evaluate_condition(cond("n", "gt", 5), {"n": 6})
        assert not evaluate_condition(cond("n", "gt", 5), {"n": 5})

    def test_lt(self) -> None:
        assert evaluate_condition(cond("n", "lt", 5), {"n": 4})
        assert not evaluate_condition(cond("n", "lt", 5), {"n": 5})

    def test_lte(self) -> None:
        assert evaluate_condition(cond("n", "lte", 5), {"n": 5})
        assert not evaluate_condition(cond("n", "lte", 5), {"n": 6})

    def test_float_context(self) -> None:
        assert evaluate_condition(cond("n", "gt", 0.5), {"n": 0.6})

    def test_string_context_never_matches(self) -> None:
        assert not evaluate_condition(cond("n", "gt", 100), {"n": "150"})

    def test_bool_context_never_matches(self) -> None:
        assert not evaluate_condition(cond("n", "gt", 0), {"n": True})

    def test_missing_field(self) -> None:
        assert not evaluate_condition(cond("n", "gt", 0), {})

    def test_null_context(self) -> None:
        assert not evaluate_condition(cond("n", "gte", 0), {"n": None})

    def test_string_threshold_never_matches(self) -> None:
        # S3 strict typing: a string threshold is NOT coerced to a number.
        assert not evaluate_condition(cond("n", "gt", "100"), {"n": 150})
        assert not evaluate_condition(cond("n", "gt", "100"), {"n": 50})

    def test_omitted_value_never_matches(self) -> None:
        # S5: an omitted `value` (parsed as None) never matches — no coercion to 0.
        assert not evaluate_condition(Condition(field="n", op="gt", value=None), {"n": 5})
        assert not evaluate_condition(Condition(field="n", op="gt", value=None), {"n": -5})
        assert not evaluate_condition(Condition(field="n", op="gte", value=None), {"n": 0})

    def test_non_numeric_string_value_never_matches(self) -> None:
        assert not evaluate_condition(cond("n", "gt", "abc"), {"n": 150})
        assert not evaluate_condition(cond("n", "lt", "abc"), {"n": 150})


class TestStringOperators:
    def test_contains(self) -> None:
        assert evaluate_condition(cond("email", "contains", "@corp."), {"email": "a@corp.io"})
        assert not evaluate_condition(cond("email", "contains", "@corp."), {"email": "a@x.io"})

    def test_contains_empty_needle(self) -> None:
        assert evaluate_condition(cond("s", "contains", ""), {"s": "anything"})

    def test_contains_requires_strings(self) -> None:
        assert not evaluate_condition(cond("n", "contains", "1"), {"n": 123})
        assert not evaluate_condition(cond("s", "contains", 1), {"s": "123"})

    def test_starts_with(self) -> None:
        assert evaluate_condition(cond("plan", "startsWith", "pro"), {"plan": "pro-annual"})
        assert not evaluate_condition(cond("plan", "startsWith", "pro"), {"plan": "free"})

    def test_starts_with_requires_strings(self) -> None:
        assert not evaluate_condition(cond("n", "startsWith", "1"), {"n": 123})

    def test_ends_with(self) -> None:
        assert evaluate_condition(cond("host", "endsWith", ".io"), {"host": "traffical.io"})
        assert not evaluate_condition(cond("host", "endsWith", ".io"), {"host": "traffical.com"})

    def test_ends_with_requires_strings(self) -> None:
        assert not evaluate_condition(cond("host", "endsWith", ".io"), {"host": None})


class TestRegex:
    def test_anchored_match(self) -> None:
        assert evaluate_condition(cond("id", "regex", "^user-"), {"id": "user-42"})
        assert not evaluate_condition(cond("id", "regex", "^user-"), {"id": "anon-42"})

    def test_search_semantics(self) -> None:
        assert evaluate_condition(cond("s", "regex", "bc"), {"s": "abcd"})

    def test_invalid_pattern(self) -> None:
        assert not evaluate_condition(cond("s", "regex", "("), {"s": "abc"})

    def test_non_string_context(self) -> None:
        assert not evaluate_condition(cond("n", "regex", r"\d+"), {"n": 123})

    def test_non_string_pattern(self) -> None:
        assert not evaluate_condition(Condition(field="s", op="regex", value=None), {"s": "abc"})


class TestExists:
    def test_present_value(self) -> None:
        assert evaluate_condition(cond("f", "exists"), {"f": "x"})

    def test_falsy_values_exist(self) -> None:
        assert evaluate_condition(cond("f", "exists"), {"f": 0})
        assert evaluate_condition(cond("f", "exists"), {"f": ""})
        assert evaluate_condition(cond("f", "exists"), {"f": False})

    def test_null_does_not_exist(self) -> None:
        assert not evaluate_condition(cond("f", "exists"), {"f": None})

    def test_missing_does_not_exist(self) -> None:
        assert not evaluate_condition(cond("f", "exists"), {})

    def test_nested_path(self) -> None:
        assert evaluate_condition(cond("user.plan", "exists"), {"user": {"plan": "pro"}})
        assert not evaluate_condition(cond("user.plan", "exists"), {"user": {}})


class TestFlatKeyFirstLookup:
    """Spec "Field lookup": literal flat key first, then dot-path traversal."""

    def test_flat_dotted_key_resolves_without_traversal(self) -> None:
        assert get_nested_value({"url.pathname": "/pricing"}, "url.pathname") == "/pricing"

    def test_nested_still_resolves_when_flat_key_absent(self) -> None:
        assert get_nested_value({"url": {"pathname": "/pricing"}}, "url.pathname") == "/pricing"

    def test_flat_key_wins_when_both_present(self) -> None:
        ctx = {"a.b": 1, "a": {"b": 2}}
        assert get_nested_value(ctx, "a.b") == 1

    def test_flat_none_stops_lookup_and_is_absent(self) -> None:
        ctx = {"a.b": None, "a": {"b": 2}}
        assert lookup_field(ctx, "a.b") is None
        assert not evaluate_condition(cond("a.b", "exists"), ctx)
        assert evaluate_condition(cond("a.b", "notExists"), ctx)

    def test_missing_under_both_steps_is_undefined(self) -> None:
        assert lookup_field({}, "url.pathname") is UNDEFINED
        assert lookup_field({"url": None}, "url.pathname") is UNDEFINED
        assert lookup_field({"url": "str"}, "url.pathname") is UNDEFINED
        assert lookup_field({"referrer": "x"}, "url.pathname") is UNDEFINED

    def test_undotted_field_identical_under_both_steps(self) -> None:
        assert lookup_field({"plan": "pro"}, "plan") == "pro"
        assert lookup_field({}, "plan") is UNDEFINED

    def test_condition_matches_redirect_plugin_flat_shape(self) -> None:
        c = cond("url.pathname", "eq", "/pricing")
        assert evaluate_condition(c, {"url.pathname": "/pricing"})
        assert evaluate_condition(c, {"url": {"pathname": "/pricing"}})

    def test_precedence_in_both_directions(self) -> None:
        c = cond("url.pathname", "eq", "/pricing")
        assert evaluate_condition(c, {"url.pathname": "/pricing", "url": {"pathname": "/checkout"}})
        assert not evaluate_condition(
            c, {"url.pathname": "/checkout", "url": {"pathname": "/pricing"}}
        )

    def test_strict_typing_preserved_after_flat_lookup(self) -> None:
        assert not evaluate_condition(cond("a.b", "gt", 1), {"a.b": "2"})
        assert evaluate_condition(cond("a.b", "gt", 1), {"a.b": 2})

    def test_non_mapping_context_never_raises(self) -> None:
        assert lookup_field(None, "a.b") is UNDEFINED  # type: ignore[arg-type]


class TestNotExists:
    def test_missing(self) -> None:
        assert evaluate_condition(cond("f", "notExists"), {})

    def test_null(self) -> None:
        assert evaluate_condition(cond("f", "notExists"), {"f": None})

    def test_present(self) -> None:
        assert not evaluate_condition(cond("f", "notExists"), {"f": 0})


class TestUnknownOperator:
    def test_fails_safe(self) -> None:
        condition = Condition.from_dict({"field": "f", "op": "matches", "value": "x"})
        assert not evaluate_condition(condition, {"f": "x"})


class TestEvaluateConditions:
    def test_empty_always_matches(self) -> None:
        assert evaluate_conditions([], {})
        assert evaluate_conditions([], {"any": "thing"})

    def test_all_match(self) -> None:
        conditions = [cond("cartValue", "gte", 100), cond("deviceType", "eq", "mobile")]
        assert evaluate_conditions(conditions, {"cartValue": 200, "deviceType": "mobile"})

    def test_one_fails(self) -> None:
        conditions = [cond("cartValue", "gte", 100), cond("deviceType", "eq", "mobile")]
        assert not evaluate_conditions(conditions, {"cartValue": 200, "deviceType": "desktop"})
        assert not evaluate_conditions(conditions, {"cartValue": 50, "deviceType": "mobile"})

    def test_fixture_policy_conditions(self) -> None:
        high_value = [cond("cartValue", "gte", 100)]
        mobile = [cond("deviceType", "eq", "mobile")]
        ctx_high = {"userId": "user-high-value", "cartValue": 150, "deviceType": "desktop"}
        ctx_mobile = {"userId": "user-mobile", "cartValue": 50, "deviceType": "mobile"}
        ctx_neither = {"userId": "user-desktop", "cartValue": 50, "deviceType": "desktop"}
        assert evaluate_conditions(high_value, ctx_high)
        assert not evaluate_conditions(mobile, ctx_high)
        assert not evaluate_conditions(high_value, ctx_mobile)
        assert evaluate_conditions(mobile, ctx_mobile)
        assert not evaluate_conditions(high_value, ctx_neither)
        assert not evaluate_conditions(mobile, ctx_neither)
