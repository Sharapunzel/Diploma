"""Personal entity normalization against the pinned real AWS RCF runtime."""

from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from statistics import mean

from app.detection.aws_rcf import AwsModelFactory
from app.detection.checkpoint import validate_checkpoint
from app.detection.contracts import AdaptedModelConfig, digest
from app.detection.entity import EntityConfig, EntityPoint, EntityState, advance_entity, time_of_day

ANCHOR = datetime(2026, 12, 12, tzinfo=UTC)
K = 8
TRAINING_WINDOWS = 64
DRIFT_WINDOWS = 64
INITIAL_ALICE = Decimal("0.001")
ALICE_NOISE = Decimal("0.00001")
DRIFT_PER_WINDOW = Decimal("0.000003")
FEATURE_KEYS = ("x",)
MODEL_KEYS = ("entity:current:x", "entity:initial:x")
RULE_HASH = digest({"entity_gradual_drift": 1})
OPTIONS = AdaptedModelConfig(dimensions=2, trees=32, sample_size=16, output_after=16,
                             seed=42, adaptation_mode="adaptive")
FIXED_OPTIONS = AdaptedModelConfig(dimensions=2, trees=32, sample_size=16, output_after=16,
                                   seed=42, adaptation_mode="fixed")
ENTITY_CONFIG = EntityConfig(k=K, feature_keys=FEATURE_KEYS, model_config=OPTIONS,
                             allow_gaps=False, include_time_of_day=False,
                             timezone_name="UTC", window_seconds=60)


def _point(entity: str, index: int, value: Decimal) -> EntityPoint:
    start = ANCHOR + timedelta(minutes=index)
    return EntityPoint(entity, index, index, start, start + timedelta(minutes=1),
                       [{"key": "x", "value": value}], "complete", 1,
                       f"{entity}-{index}")


def _ordinary(entity: str, index: int) -> Decimal:
    if entity == "alice":
        return INITIAL_ALICE + ALICE_NOISE * ((index % 7) - 3)
    return Decimal(1000 + 2 * ((index * 3) % 7 - 3))


def _training() -> tuple[list[list[Decimal]], dict[str, EntityState]]:
    rows = []
    states: dict[str, EntityState] = {}
    for index in range(TRAINING_WINDOWS):
        for entity in ("alice", "bob"):
            step = advance_entity(states.get(entity),
                                  _point(entity, index, _ordinary(entity, index)), ENTITY_CONFIG)
            states[entity] = step.state
            if step.prepared is not None:
                rows.append(list(step.prepared))
    return rows, states


def _gradual(states: dict[str, EntityState]):
    alice = states["alice"]
    for turn in range(DRIFT_WINDOWS):
        index = TRAINING_WINDOWS + turn
        value = _ordinary("alice", index) + DRIFT_PER_WINDOW * turn
        step = advance_entity(alice, _point("alice", index, value), ENTITY_CONFIG)
        alice = step.state
        yield turn, value, step


def test_entity_normalizer_preserves_small_mad_and_prior_only_gradual_input():
    rows, states = _training()
    assert len(rows) == 2 * (TRAINING_WINDOWS - K)
    alice, bob = states["alice"], states["bob"]
    assert alice.initial is not None and bob.initial is not None
    assert Decimal(0) < alice.initial.mad[0] < Decimal("0.001")
    assert alice.initial.scale[0] == alice.initial.mad[0]
    assert bob.initial.scale[0] > alice.initial.scale[0]
    assert alice.initial.sample_refs[-1][0] == K - 1
    initial = alice.initial
    for turn, value, step in _gradual(states):
        assert step.current_before is not None and step.prepared is not None
        assert step.state.initial == initial
        assert step.current_before.window_end <= step.state.recent[-1].window_start
        assert step.current_before.scale[0] >= initial.scale[0]
        assert step.prepared == (
            (value - step.current_before.median[0]) / step.current_before.scale[0],
            (value - initial.median[0]) / initial.scale[0],
        )
        if turn == DRIFT_WINDOWS - 1:
            assert step.prepared[1] > rows[-2][1]


def test_entity_time_coordinates_use_local_midpoint_and_second_level_symmetry():
    before = time_of_day(datetime(2026, 12, 12, 5, 59, 59, tzinfo=UTC), "UTC")
    after = time_of_day(datetime(2026, 12, 12, 6, 0, 1, tzinfo=UTC), "UTC")
    assert before == (after[0], -after[1])
    assert time_of_day(datetime(2026, 12, 12, 9, tzinfo=UTC), "UTC") != time_of_day(
        datetime(2026, 12, 12, 23, tzinfo=UTC), "UTC")
    clock = EntityConfig(k=1, feature_keys=FEATURE_KEYS,
                         model_config=AdaptedModelConfig(dimensions=4, trees=10,
                                                         sample_size=16, output_after=16),
                         allow_gaps=False, include_time_of_day=True,
                         timezone_name="Asia/Yekaterinburg", window_seconds=60)
    first = advance_entity(None, _point("alice", 0, Decimal(1)), clock)
    current = advance_entity(first.state, _point("alice", 1, Decimal(2)), clock)
    assert current.prepared[-2:] == time_of_day(
        ANCHOR + timedelta(minutes=1, seconds=30), "Asia/Yekaterinburg")


def test_real_aws_rcf_fixed_and_adaptive_on_gradual_personal_drift():
    rows, states = _training()
    adaptive_config, fixed_config = asdict(OPTIONS), asdict(FIXED_OPTIONS)
    factory = AwsModelFactory()
    adaptive_checkpoint = factory.warmup(adaptive_config, list(MODEL_KEYS), RULE_HASH, rows)
    fixed_checkpoint = factory.warmup(fixed_config, list(MODEL_KEYS), RULE_HASH, rows)
    validate_checkpoint(adaptive_checkpoint, adaptive_config, list(MODEL_KEYS), RULE_HASH)
    validate_checkpoint(fixed_checkpoint, fixed_config, list(MODEL_KEYS), RULE_HASH)
    original_hash = fixed_checkpoint["sha256"]
    adaptive = factory.restore(adaptive_checkpoint, adaptive_config, list(MODEL_KEYS), RULE_HASH)
    fixed_results = {}
    adaptive_results = {}
    final_state = states["alice"]
    probes = {0, 7, 15, 23, 31, 39, 47, 55, 63}
    for turn, _value, step in _gradual(states):
        final_state = step.state
        if turn in probes:
            # Fixed mode scores against the same saved forest on every turn.
            fixed_results[turn] = factory.restore(
                fixed_checkpoint, fixed_config, list(MODEL_KEYS), RULE_HASH).process(step.prepared)
        adaptive_results[turn] = adaptive.process(step.prepared)
    assert fixed_checkpoint["sha256"] == original_hash
    assert all(result["score"] >= 0 and 0 <= result["grade"] <= 1
               for result in (*fixed_results.values(), *adaptive_results.values()))
    assert fixed_results[0]["grade"] == adaptive_results[0]["grade"] == 0
    late = [turn for turn in probes if turn >= 31]
    assert any(fixed_results[turn]["grade"] > 0 for turn in late), fixed_results
    assert any(adaptive_results[turn]["grade"] == 0 for turn in late), adaptive_results
    assert mean(adaptive_results[turn]["score"] for turn in late) < mean(
        fixed_results[turn]["score"] for turn in late)
    pulse = advance_entity(final_state, _point("alice", TRAINING_WINDOWS + DRIFT_WINDOWS,
                                               Decimal("0.005")), ENTITY_CONFIG)
    pulse_result = adaptive.process(pulse.prepared)
    assert pulse_result["grade"] > 0, pulse_result
    assert adaptive.checkpoint("after-gradual-drift")["body"]["updates"] == (
        adaptive_checkpoint["body"]["updates"] + DRIFT_WINDOWS + 1)
