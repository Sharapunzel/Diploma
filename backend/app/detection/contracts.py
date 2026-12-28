"""Neutral detector contracts; no storage or HTTP dependencies."""

import hashlib
import json
from dataclasses import dataclass
from decimal import Decimal
from typing import Literal, Protocol


class DetectionError(ValueError):
    pass


class StaleCandidate(DetectionError):
    pass


AdaptationMode = Literal["adaptive", "fixed"]
AdaptationSpeed = Literal["slow", "standard", "fast"]
ADAPTATION_WEIGHTS = {"slow": 0.5, "standard": 1, "fast": 2}


def _normalized(item, check_budget):
    # PostgreSQL JSONB expands exponents and may decode integral numerals as int.
    # Hash the JSON numeric value, independent of that incidental Python type.
    if check_budget:
        check_budget()
    if isinstance(item, float) and item.is_integer():
        return int(Decimal(str(item)))
    if isinstance(item, dict):
        return {key: _normalized(child, check_budget) for key, child in item.items()}
    if isinstance(item, (tuple, list)):
        return [_normalized(child, check_budget) for child in item]
    return item


def canonical(value, *, check_budget=None):
    result = json.dumps(_normalized(value, check_budget), sort_keys=True,
                        separators=(",", ":"), allow_nan=False)
    if check_budget:
        check_budget()
    return result


def _canonical_chunks(value, check_budget):
    encoder = json.JSONEncoder(sort_keys=True, separators=(",", ":"), allow_nan=False)
    for chunk in encoder.iterencode(_normalized(value, check_budget)):
        # The encoder may yield a whole large string. Do not retain a second
        # full encoded byte copy or do an uninterruptible whole-document join.
        for offset in range(0, len(chunk), 65536):
            if check_budget:
                check_budget()
            yield chunk[offset:offset + 65536].encode()
    if check_budget:
        check_budget()


def canonical_size(value, *, check_budget=None):
    return sum(len(chunk) for chunk in _canonical_chunks(value, check_budget))


def canonical_size_and_digest(value, *, check_budget):
    size = 0
    hashed = hashlib.sha256()
    for chunk in _canonical_chunks(value, check_budget):
        size += len(chunk)
        hashed.update(chunk)
    result = hashed.hexdigest()
    check_budget()
    return size, result


def digest(value, *, check_budget=None):
    if check_budget is None:
        return hashlib.sha256(canonical(value).encode()).hexdigest()
    hashed = hashlib.sha256()
    for chunk in _canonical_chunks(value, check_budget):
        hashed.update(chunk)
    result = hashed.hexdigest()
    if check_budget:
        check_budget()
    return result


@dataclass(frozen=True)
class ModelConfig:
    dimensions: int
    trees: int = 100
    sample_size: int = 256
    output_after: int = 256
    seed: int = 42

    def __post_init__(self):
        if any(type(getattr(self, field)) is not int for field in ModelConfig.__dataclass_fields__):
            raise DetectionError("invalid_model_config")
        if min(self.dimensions, self.trees) <= 0 or self.sample_size < 2:
            raise DetectionError("invalid_model_config")
        if self.output_after < self.sample_size or not -(2**63) <= self.seed < 2**63:
            raise DetectionError("invalid_model_config")
        if self.minimum_inputs > 4096:
            raise DetectionError("resource_budget:warmup_windows")
        # Conservative allowance for trees, Java objects, point store and JSON.
        if self.dimensions * self.trees * self.sample_size * 256 > 256 * 1024**2:
            raise DetectionError("resource_budget:model_memory")

    @property
    def minimum_inputs(self):
        return max(2 * self.sample_size, self.output_after + 1)

    @property
    def sampling_decay(self):
        return 1 / self.sample_size

    @property
    def adaptive(self):
        return True

    @property
    def settings(self):
        return {"version": 1, "forestMode": "STANDARD", "transformMethod": "NONE",
            "shingleSize": 1, "precision": "FLOAT_32", "parallelExecutionEnabled": False,
            "internalShinglingEnabled": True, "storeSequenceIndexesEnabled": False,
            "centerOfMassEnabled": False, "boundingBoxCacheFraction": 1.0,
            "initialAcceptFraction": 1.0, "anomalyRate": .01, "autoAdjust": False,
            "zFactor": 3.0, "scoreDifferencing": .5, "alertOnce": False,
            "absoluteThreshold": .8, "initialThreshold": 1.5,
            "startNormalization": min(10, max(1, self.output_after - 1)),
            "stopNormalization": 2147483647, "transformDecay": 1 / self.sample_size,
            "timeDecay": self.sampling_decay, "scoringStrategy": "EXPECTED_INVERSE_DEPTH",
            "weights": [1.] * self.dimensions, "nearExpectedIgnore": "release_defaults"}


@dataclass(frozen=True)
class AdaptedModelConfig(ModelConfig):
    adaptation_mode: AdaptationMode = "adaptive"
    adaptation_speed: AdaptationSpeed = "standard"
    time_decay: float | None = None

    def __post_init__(self):
        super().__post_init__()
        if (self.adaptation_mode not in ("adaptive", "fixed")
                or not isinstance(self.adaptation_speed, str) or self.adaptation_speed not in ADAPTATION_WEIGHTS
                or (not self.adaptive and self.adaptation_speed != "standard")):
            raise DetectionError("invalid_model_config")
        expected = ADAPTATION_WEIGHTS[self.adaptation_speed] / self.sample_size
        if self.time_decay is None:
            object.__setattr__(self, "time_decay", expected)
        elif type(self.time_decay) not in (int, float) or self.time_decay != expected:
            raise DetectionError("checkpoint_config_mismatch")

    @property
    def sampling_decay(self):
        return self.time_decay

    @property
    def adaptive(self):
        return self.adaptation_mode == "adaptive"


def model_config_from_options(options) -> ModelConfig:
    if options.keys() & {"adaptation_mode", "adaptation_speed", "time_decay"}:
        return AdaptedModelConfig(**options)
    return ModelConfig(**options)


def validate_persisted_config(value):
    """Keep the original configuration shape and hash valid for old checkpoints."""
    if isinstance(value, dict):
        if value.keys() == ModelConfig.__dataclass_fields__.keys():
            return ModelConfig(**value)
        if value.keys() == AdaptedModelConfig.__dataclass_fields__.keys() and value["time_decay"] is not None:
            return AdaptedModelConfig(**value)
    raise DetectionError("checkpoint_config_mismatch")


def no_values_default(feature):
    return "value" in feature and feature["value"] is None and feature.get("reason") == "no_values"


def feature_vector(features, keys, completeness, evidence=None, *,
                   include_empty_windows=True, allow_empty_incomplete=False):
    """Apply admission before building the model input from saved features."""
    from .numeric import exact

    observed = evidence.get("membership_count") if isinstance(evidence, dict) else None
    known_count = type(observed) is int and observed >= 0
    empty = known_count and observed == 0
    if empty and not include_empty_windows:
        raise DetectionError("empty_window_excluded")
    if completeness != "complete" and not (
            completeness in ("unknown", "interrupted") and known_count
            and (observed > 0 or allow_empty_incomplete)):
        raise DetectionError(f"coverage:{completeness}")
    if (not isinstance(features, list) or not all(isinstance(f, dict) for f in features)
            or [f.get("key") for f in features] != list(keys)):
        raise DetectionError("feature_order_or_payload")
    if len(set(keys)) != len(keys):
        raise DetectionError("duplicate_feature")
    values = []
    for i, feature in enumerate(features):
        value = feature.get("value")
        if no_values_default(feature):
            value = 0
        elif feature.get("reason") or feature.get("invalid_count", 0):
            raise DetectionError(f"feature_quality:{keys[i]}")
        exact(value, i)
        values.append(value)
    return values


class DetectionModel(Protocol):
    def process(self, exact_values: list) -> dict: ...
    def checkpoint(self, boundary: str) -> dict: ...


class ModelFactory(Protocol):
    def recover(self, detector, plan) -> dict: ...
    def warmup(self, config: dict, keys: list, rule_hash: str, rows: list) -> dict: ...
    def restore(self, checkpoint: dict, config: dict, keys: list, rule_hash: str) -> DetectionModel: ...
