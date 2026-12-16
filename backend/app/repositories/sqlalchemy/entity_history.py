"""Shared predicates for the two views of a canonical entity window."""

from sqlalchemy import String, and_, cast, literal
from sqlalchemy.dialects.postgresql import ARRAY, JSONB

from ...models import AggregateClosure, AggregateEntity, EntityAggregatePoint, WorkingWindowPoint


def unobserved_entity():
    return and_(
        AggregateClosure.calculation_status == "computed",
        AggregateClosure.payload_state == "present",
        # A stopped source can leave a calculated window with no observed
        # point. Do not equate that with evidence of a complete delivery.
        WorkingWindowPoint.id.is_not(None),
        WorkingWindowPoint.completeness.in_(("complete", "interrupted")),
        EntityAggregatePoint.id.is_(None),
    )


def visible_value():
    return cast(AggregateEntity.value_json, JSONB).op("#>>", return_type=String())(
        literal([], type_=ARRAY(String)))
