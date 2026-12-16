"""Public measurements of already committed detector outcomes."""

from decimal import Decimal, InvalidOperation

from .execution import REASONS, safe_reason


def _number(value):
    if not isinstance(value, str) or len(value) > 1024:
        return None
    try:
        return value if Decimal(value).is_finite() else None
    except InvalidOperation:
        return None


def _probability(value):
    value = _number(value)
    score = float(value) if value is not None else None
    return score if score is not None and 0 <= score <= 1 else None


def activity_window(row, feature, *, include_finding_ids=False):
    removed = row.get("compacted") or row.get("cleared")
    interrupted = row.get("quality") == "interrupted"
    empty = (not removed and (row.get("quality") == "complete" or interrupted)
             and row.get("membership_count") == "0")
    result = {"original": _number(row.get("original")), "index": row["index"], "start_utc": row["start_utc"], "end_utc": row["end_utc"],
              "kind": row["kind"], "actual": None, "expected": None, "expected_origin": None,
              "confidence": None, "anomalous": False, "zeroed": False, "reason": None,
              "empty_window": False,
              "finding_id": row["finding_id"] if include_finding_ids else None}
    if row["reason"] == "entity_absent":
        # These rows are projected only from consumed, calculated closures.
        result.update(empty_window=True, reason=(
            "Обработка прервана. Точки выбранной сущности нет." if interrupted else
            "В полном окне выбранная сущность отсутствовала."))
        return result
    if row["kind"] == "skipped":
        result["reason"] = row["error_message"] or REASONS[safe_reason(row["reason"])]
        result["empty_window"] = row["reason"] == "empty_history_tail" or empty and (
            row["reason"] == "empty_window_excluded" or
            interrupted and row["reason"] == "coverage:interrupted")
        if result["empty_window"] and interrupted:
            result["reason"] = "Обработка прервана. В снимке нет событий."
        return result

    actual = _number(row["finding_actual"])
    if actual is None and not removed:
        actual = "0" if row["feature_reason"] == "no_values" and row["raw"] is None else _number(row["raw"])
    grade = _probability(row["grade"])
    anomalous = grade is not None and grade > 0
    expected = _number(row["expected"]) if anomalous else actual if grade == 0 else None
    expected_origin = (row["expected_origin"] if anomalous and row["expected_origin"] in
                       {"aws_rcf", "preceding_median"} else "actual" if grade == 0 else None)
    reason = None
    if actual is None:
        reason = "Сохранённые значения оценки очищены." if removed else "Значение признака недоступно."
    elif expected is None:
        reason = "Ожидаемое значение не сохранено."
    source_key = (feature.split(":", 2)[2] if feature.startswith(
        ("entity:current:", "entity:initial:")) else feature)
    result.update(empty_window=actual is not None and empty,
                  kind="unavailable" if actual is None else "evaluated", actual=actual,
                  expected=expected, expected_origin=expected_origin if expected is not None else None,
                  confidence=_probability(row["confidence"]), anomalous=anomalous, reason=reason,
                  zeroed=actual is not None and (
                      source_key in (row["zeroed_features"] or row["finding_zeroed"] or [])
                      or row["raw"] is None and row["feature_reason"] == "no_values"))
    return result
