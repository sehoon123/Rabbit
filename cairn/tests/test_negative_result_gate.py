from __future__ import annotations

import logging

from cairn.dispatcher.contracts import validate_execute_payload


def _valid_test() -> dict:
    return {
        "key": "bounded-check",
        "question": "Was the bounded behavior present?",
        "method": "Send the probe; baseline showed the expected detectable signal.",
        "condition_fact_ids": ["origin", " f001 ", "origin"],
    }


def _payload(test_result="not_observed", test=None, **extra):
    data = {
        "description": "Observed the tested surface; keep this raw observation.",
        "test_result": test_result,
    }
    if test is not None:
        data["test"] = test
    data.update(extra)
    return {"accepted": True, "data": data}


def _downgraded(result: dict) -> None:
    assert result["test_result"] == "inconclusive"
    assert "test" not in result
    assert result["description"] == "Observed the tested surface; keep this raw observation."


def test_naked_not_observed_is_downgraded_to_inconclusive(caplog) -> None:
    with caplog.at_level(logging.WARNING, logger="cairn.dispatcher.contracts"):
        kind, result = validate_execute_payload({
            "accepted": True,
            "data": {
                "description": "Observed the tested surface; keep this raw observation.",
                "test_result": "not_observed",
                "findings": [{"title": "Finding", "description": "Proof", "severity": "medium"}],
                "acquired": [{"type": "token", "scope": "target:web"}],
            },
        })
    assert kind == "fact"
    _downgraded(result)
    assert result["findings"][0]["title"] == "Finding"
    assert result["acquired"] == [{"type": "token", "scope": "target:web"}]
    assert "test" in caplog.text


def test_not_observed_missing_each_required_field_is_downgraded() -> None:
    for field in ("key", "question", "method", "condition_fact_ids"):
        test = _valid_test()
        test.pop(field)
        _, result = validate_execute_payload(_payload(test=test))
        _downgraded(result)
    # Raw question may never be replaced by the normalizer's description auto-fill.
    test = _valid_test()
    del test["question"]
    _, result = validate_execute_payload(_payload(test=test))
    _downgraded(result)


def test_not_observed_malformed_or_blank_required_metadata_is_downgraded() -> None:
    cases = [
        None,
        "not-an-object",
        {**_valid_test(), "key": "  "},
        {**_valid_test(), "question": 42},
        {**_valid_test(), "method": " "},
        {**_valid_test(), "condition_fact_ids": []},
        {**_valid_test(), "condition_fact_ids": "  "},
        {**_valid_test(), "condition_fact_ids": ["origin", " "]},
        {**_valid_test(), "condition_fact_ids": ["origin", 7]},
        {**_valid_test(), "condition_fact_ids": ["origin", None]},
    ]
    for test in cases:
        payload = _payload(test=test)
        if test is None:
            payload["data"].pop("test", None)
        _, result = validate_execute_payload(payload)
        _downgraded(result)


def test_not_observed_accepts_complete_test_and_normalizes_ids(monkeypatch=None) -> None:
    test = _valid_test()
    test["extra_ignored"] = "do not treat as validity"
    kind, result = validate_execute_payload(_payload(test=test))
    assert kind == "fact"
    assert result["test_result"] == "not_observed"
    assert result["test"] == {
        "key": "bounded-check",
        "question": "Was the bounded behavior present?",
        "method": "Send the probe; baseline showed the expected detectable signal.",
        "condition_fact_ids": ["origin", "f001"],
    }


def test_not_observed_accepts_single_condition_id_string_via_existing_normalization() -> None:
    test = _valid_test()
    test["condition_fact_ids"] = " origin "
    _, result = validate_execute_payload(_payload(test=test))
    assert result["test_result"] == "not_observed"
    assert result["test"]["condition_fact_ids"] == ["origin"]


def test_case_variant_not_observed_uses_the_same_gate() -> None:
    _, result = validate_execute_payload(_payload(test_result="NOT_OBSERVED"))
    _downgraded(result)
    _, result_valid = validate_execute_payload(_payload(test_result=" Not_Observed ", test=_valid_test()))
    assert result_valid["test_result"] == "not_observed"


def test_other_test_results_keep_existing_behavior() -> None:
    _, inconclusive = validate_execute_payload(_payload(test_result="inconclusive"))
    assert inconclusive == {
        "description": "Observed the tested surface; keep this raw observation.",
        "test_result": "inconclusive",
    }
    _, supported = validate_execute_payload({
        "description": "Supported observation",
        "test_result": "supported",
        "test": {"key": "k", "condition_fact_ids": []},
    })
    assert supported["test_result"] == "supported"
    assert supported["test"]["question"] == "Supported observation"
    assert supported["test"]["condition_fact_ids"] == []
    _, error = validate_execute_payload({"description": "Error", "test_result": "execution_error"})
    assert error == {"description": "Error", "test_result": "execution_error"}


def test_wrapped_unwrapped_payloads_use_same_gate() -> None:
    _, result = validate_execute_payload({
        "description": "Unwrapped observation",
        "test_result": "not_observed",
    })
    assert result == {"description": "Unwrapped observation", "test_result": "inconclusive"}
