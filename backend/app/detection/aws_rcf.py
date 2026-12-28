"""Lazy, version-checked JPype adapter for the official AWS thresholded mapper."""

import hashlib
import json
import math
import os
import statistics
import threading
from dataclasses import asdict
from decimal import Decimal
from pathlib import Path

from .checkpoint import seal_checkpoint, validate_execution_checkpoint
from .contracts import DetectionError, canonical, digest, validate_persisted_config
from .numeric import Affine, variable_history
from .runtime_identity import validate_runtime

_lock = threading.Lock()
_pid = None
_codecs = threading.local()
_ATTRIBUTION_COMPONENT_LIMIT = 1e-12


def _finite(value, reason):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise DetectionError(reason)
    try:
        value = float(value)
    except OverflowError as error:
        raise DetectionError(reason) from error
    if not math.isfinite(value):
        raise DetectionError(reason)
    return value


def _attribution(vector, keys):
    high, low = getattr(vector, "high", None), getattr(vector, "low", None)
    if high is None or low is None:
        raise DetectionError("attribution_missing")
    try:
        if len(high) != len(keys) or len(low) != len(keys):
            raise DetectionError("invalid_explanation")
    except TypeError as error:
        raise DetectionError("invalid_explanation") from error
    weights, unavailable = [], []
    for key, hi, lo in zip(keys, high, low, strict=True):
        hi = _finite(hi, "invalid_explanation")
        lo = _finite(lo, "invalid_explanation")
        total = _finite(hi + lo, "invalid_explanation")
        if total >= 0:
            weights.append(total)
            continue
        # A small residual after cancelling large components is not admissible.
        if abs(hi) > _ATTRIBUTION_COMPONENT_LIMIT or abs(lo) > _ATTRIBUTION_COMPONENT_LIMIT:
            raise DetectionError("invalid_explanation")
        weights.append(None)
        unavailable.append({"key": key, "high": hi, "low": lo, "reason": "rcf_small_negative_sum"})
    return weights, unavailable


def _codec(jpype):
    # Jackson's configured type metadata is scoped to the current thread.
    if not hasattr(_codecs, "json"):
        _codecs.json = jpype.JClass("com.fasterxml.jackson.databind.ObjectMapper")()
    return _codecs.json


def runtime():
    global _pid
    import jpype

    with _lock:
        if _pid is not None and _pid != os.getpid():
            raise DetectionError("inherited_jvm_forbidden")
        path = Path(os.environ.get("RCF_CLASSPATH", "/opt/rcf"))
        manifest = json.loads((path / "manifest.json").read_text())
        jars = []
        for item in manifest["artifacts"]:
            artifact = path / item["filename"]
            if hashlib.sha256(artifact.read_bytes()).hexdigest() != item["sha256"]:
                raise DetectionError("runtime_artifact_checksum")
            if artifact.suffix == ".jar":
                jars.append(str(artifact))
        if not jpype.isJVMStarted():
            if _pid is not None:
                raise DetectionError("jvm_restart_forbidden")
            jpype.startJVM("-Xms32m", "-Xmx512m", classpath=jars)
        _pid = os.getpid()
        cls = jpype.JClass
        version = str(cls("java.lang.System").getProperty("java.runtime.version"))
        if version != "17.0.17+10" or jpype.__version__ != "1.6.0":
            raise DetectionError("runtime_version_mismatch")
        identity = {"manifest": digest(manifest), "jre": version, "jpype": jpype.__version__,
                    "aws": "4.4.0", "format": 1}
        validate_runtime(identity)
        return jpype, identity


class AwsModel:
    def __init__(self, config, keys, rule_hash, affine, history, model, identity):
        self.config, self.keys, self.rule_hash = config, keys, rule_hash
        self.affine, self.history, self.model, self.identity = affine, history, model, identity

    def process(self, exact_values):
        import jpype

        prior = [([Decimal(x) for x in row["exact"]], row["ml"]) for row in self.history]
        ml = self.affine.convert(exact_values, prior)
        descriptor = self.model.process(jpype.JArray(jpype.JDouble)(ml),
                                       jpype.JLong(self.model.getForest().getTotalUpdates()))
        return self._result(descriptor, exact_values, ml)

    def _result(self, descriptor, exact_values, ml):
        """Validate the entire AWS response before updating explanation history."""
        score, grade, confidence = (_finite(v, "invalid_model_output") for v in (
            descriptor.getRCFScore(), descriptor.getAnomalyGrade(), descriptor.getDataConfidence()))
        if score < 0 or not 0 <= grade <= 1 or not 0 <= confidence <= 1:
            raise DetectionError("invalid_model_output")
        expected, attribution, origin = None, None, None
        unavailable = []
        if grade > 0:
            aws_expected = descriptor.getExpectedValuesList()
            if (aws_expected is not None and len(aws_expected) and aws_expected[0] is not None
                    and len(aws_expected[0]) == len(self.keys)):
                try:
                    expected = [str(x) for x in self.affine.inverse(list(aws_expected[0]))]
                except ValueError as error:
                    # Java has already processed this point: an invalid explanation
                    # is a failed transition, never an input-quality skip.
                    raise DetectionError("invalid_explanation") from error
                origin = "aws_rcf"
            else:
                if not self.history:
                    raise DetectionError("explanation_history_missing")
                expected = [str(statistics.median([Decimal(row["exact"][i])
                    for row in self.history])) for i in range(len(self.keys))]
                origin = "preceding_median"
            if not all(Decimal(x).is_finite() for x in expected):
                raise DetectionError("invalid_explanation")
            attribution, unavailable = _attribution(descriptor.getAttribution(), self.keys)
        self.history = [*self.history, {"exact": [str(x) for x in exact_values], "ml": list(ml)}][
            -self.config.sample_size:]
        return {"score": score, "grade": grade, "confidence": confidence,
                "ml_input": list(ml), "expected": expected, "expected_origin": origin,
                "attribution": attribution, "attribution_origin": "aws_rcf",
                "explanation_version": 1,
                **({"attribution_unavailable": unavailable} if unavailable else {})}

    def checkpoint(self, boundary, *, continue_in_memory=False):
        import jpype

        mapper = jpype.JClass(
            "com.amazon.randomcutforest.parkservices.state.ThresholdedRandomCutForestMapper")()
        codec = _codec(jpype)
        state = mapper.toState(self.model)
        body = {"runtime": self.identity, "config": asdict(self.config),
            "settings": self.config.settings, "keys": self.keys,
            "rule_hash": self.rule_hash, "affine": {
                "algorithm": "min_range_decimal_float32_v1",
                "center": [str(x) for x in self.affine.center],
                "scale": [str(x) for x in self.affine.scale]}, "history": self.history,
            "updates": int(self.model.getForest().getTotalUpdates()), "boundary": boundary,
            "mapper": json.loads(str(codec.writeValueAsString(state)))}
        if continue_in_memory:
            self.normalize(mapper, state)
        return seal_checkpoint(body)

    def reusable_state(self):
        """Freeze this result before it can be proposed for persistence."""
        import jpype

        mapper = jpype.JClass(
            "com.amazon.randomcutforest.parkservices.state.ThresholdedRandomCutForestMapper")()
        state = mapper.toState(self.model)
        if state.getForestState().getTotalUpdates() != self.model.getForest().getTotalUpdates():
            raise DetectionError("checkpoint_updates")
        return mapper, state

    def normalize(self, mapper=None, state=None):
        """Retain the exact AWS restore semantics, including point-store ordering.

        A continuously mutated Java forest can diverge from the saved one.
        Keep the mapper boundary even for a resident model, without JSON or RPC.
        """
        import jpype

        if mapper is None:
            mapper, state = self.reusable_state()
        updates = self.model.getForest().getTotalUpdates()
        self.model = mapper.toModel(state, jpype.JLong(self.config.seed))
        if self.model.getForest().getTotalUpdates() != updates:
            raise DetectionError("checkpoint_updates")


class AwsModelFactory:
    def warmup(self, config, keys, rule_hash, rows):
        jpype, identity = runtime()
        config = validate_persisted_config(config)
        affine = Affine.fit(rows)
        if not variable_history(rows):
            raise DetectionError("constant_history")
        builder = jpype.JClass("com.amazon.randomcutforest.parkservices.ThresholdedRandomCutForest").builder()
        cls = jpype.JClass
        model = (builder.dimensions(config.dimensions).shingleSize(1)
            .forestMode(cls("com.amazon.randomcutforest.config.ForestMode").STANDARD)
            .transformMethod(cls("com.amazon.randomcutforest.config.TransformMethod").NONE)
            .numberOfTrees(config.trees).sampleSize(config.sample_size).outputAfter(config.output_after)
            .randomSeed(config.seed).timeDecay(config.sampling_decay)
            .transformDecay(1 / config.sample_size).parallelExecutionEnabled(False)
            .internalShinglingEnabled(True).storeSequenceIndexesEnabled(False)
            .centerOfMassEnabled(False).boundingBoxCacheFraction(1.0).initialAcceptFraction(1.0)
            .anomalyRate(.01).autoAdjust(False).zFactor(3.).scoreDifferencing(.5).alertOnce(False)
            .startNormalization(config.settings["startNormalization"]).stopNormalization(2147483647)
            .weights(jpype.JArray(jpype.JDouble)([1.] * config.dimensions))
            .scoringStrategy(cls("com.amazon.randomcutforest.parkservices.config.ScoringStrategy").EXPECTED_INVERSE_DEPTH)
            .build())
        model.setLowerThreshold(.8)
        model.setInitialThreshold(1.5)
        adapted = AwsModel(config, keys, rule_hash, affine, [], model, identity)
        try:
            for row in rows:
                adapted.process(row)
        except cls("java.lang.IllegalStateException") as error:
            if str(error.getMessage()) != "out of space":
                raise
            raise DetectionError("rcf_warmup_capacity") from error
        if model.getForest().getTotalUpdates() < config.minimum_inputs or not model.getForest().isOutputReady():
            raise DetectionError("model_not_ready")
        return adapted.checkpoint("warmup")

    def restore(self, checkpoint, config, keys, rule_hash):
        # Validate envelope and identity before feeding anything into Java.
        body, transform = validate_execution_checkpoint(checkpoint, config, keys, rule_hash)
        try:
            jpype, identity = runtime()
            if identity != body["runtime"]:
                raise DetectionError("checkpoint_runtime_mismatch")
            state_cls = jpype.JClass(
                "com.amazon.randomcutforest.parkservices.state.ThresholdedRandomCutForestState")
            codec = _codec(jpype)
            mapper = jpype.JClass(
                "com.amazon.randomcutforest.parkservices.state.ThresholdedRandomCutForestMapper")()
            model = mapper.toModel(codec.readValue(canonical(body["mapper"]), state_cls.class_),
                                   jpype.JLong(config["seed"]))
            if int(model.getForest().getTotalUpdates()) != body["updates"]:
                raise DetectionError("checkpoint_updates")
            return AwsModel(validate_persisted_config(config), keys, rule_hash, transform,
                            body["history"], model, identity)
        except DetectionError:
            raise
        except Exception as error:
            raise DetectionError("checkpoint_corrupt") from error
