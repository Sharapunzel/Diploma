"""Typed, lossless identities for scalar ECS values used by entity aggregates."""

import hashlib
import json
from decimal import Decimal, InvalidOperation
from uuid import UUID

ENTITY_TYPES = frozenset({"string", "number", "boolean"})


def canonical_entity_value(value_type: str, value_json: str) -> str:
    if value_type == "number":
        try:
            value = Decimal(value_json)
        except InvalidOperation as error:
            raise ValueError("invalid_entity_number") from error
        if not value.is_finite():
            raise ValueError("invalid_entity_number")
        if not value:
            return "0"
        sign, digits, exponent = value.as_tuple()
        digits = list(digits)
        while len(digits) > 1 and digits[-1] == 0:
            digits.pop()
            exponent += 1
        return ("-" if sign else "") + "".join(map(str, digits)) + f"e{exponent}"
    if value_type == "string":
        value = json.loads(value_json)
        if not isinstance(value, str):
            raise ValueError("invalid_entity_string")
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    if value_type == "boolean":
        if value_json not in {"true", "false"}:
            raise ValueError("invalid_entity_boolean")
        return value_json
    raise ValueError("unsupported_entity_type")


def entity_key(source_id: UUID, field_path: str, value_type: str, value_json: str) -> str:
    value = canonical_entity_value(value_type, value_json)
    document = json.dumps([str(source_id), field_path, value_type, value],
                          ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(document.encode("utf-8")).hexdigest()
