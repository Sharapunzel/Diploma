"""Exact AWS response boundaries, including the nearest external binary64 value."""

import math
from decimal import Decimal
from types import SimpleNamespace

import pytest

from app.detection.aws_rcf import AwsModel
from app.detection.contracts import AdaptedModelConfig, DetectionError
from app.detection.numeric import Affine


def descriptor(vector, *, score=1.5, grade=1, confidence=.9, forecast=None):
    return SimpleNamespace(
        getRCFScore=lambda: score, getAnomalyGrade=lambda: grade, getDataConfidence=lambda: confidence,
        getAttribution=lambda: vector, getExpectedValuesList=lambda: [forecast or [0.] * 4])


@pytest.fixture(params=["adaptive", "fixed"])
def mode(request):
    return request.param


@pytest.fixture(params=["general", "entity"])
def model(request, mode):
    keys = (["a", "b", "c", "d"] if request.param == "general" else
            [f"entity:{role}:{key}" for role in ("current", "initial") for key in ("a", "b")])
    config = AdaptedModelConfig(dimensions=4, adaptation_mode=mode)
    affine = Affine((Decimal(0),) * 4, (Decimal(1),) * 4)
    return AwsModel(config, keys, "test", affine, [], None, {})


def read(model, vector, **options):
    return model._result(descriptor(vector, **options), [1] * 4, [1.] * 4)


@pytest.mark.parametrize("side", ["high", "low"])
@pytest.mark.parametrize("amount", [math.nextafter(-1e-12, 0), -1e-12, math.nextafter(-1e-12, -math.inf)])
def test_components(model, side, amount):
    v = SimpleNamespace(high=[-1e-12, 1, -2, 0], low=[-1e-12, -1, 3, 0])
    getattr(v, side)[3] = amount
    if amount < -1e-12:
        with pytest.raises(DetectionError, match="invalid_explanation"):
            read(model, v)
        assert not model.history
        return
    result = read(model, v)
    assert result["attribution"] == [None, 0, 1, None]
    assert result["attribution_unavailable"] == [
        {"key": model.keys[i], "high": v.high[i], "low": v.low[i], "reason": "rcf_small_negative_sum"}
        for i in [0, 3]]
    assert result["expected_origin"] == "aws_rcf" and len(result["expected"]) == 4


def test_legacy_digest_shape(model):
    v = SimpleNamespace(high=[-2, 0, 1, -1], low=[2, 0, 0, 3])
    assert read(model, v) == {
        "score": 1.5, "grade": 1., "confidence": .9, "ml_input": [1.] * 4,
        "expected": ["0.0"] * 4, "expected_origin": "aws_rcf", "explanation_version": 1,
        "attribution": [0., 0., 1., 2.], "attribution_origin": "aws_rcf"}
    assert read(model, None, grade=0)["attribution"] is None


@pytest.mark.parametrize("vector", [
    None, SimpleNamespace(high=[1]*4), SimpleNamespace(low=[1]*4),
    SimpleNamespace(high=[1]*3, low=[1]*4), SimpleNamespace(high=[1]*4, low=[1]*5),
    *(SimpleNamespace(high=[-1e-12, 0, 0, hi], low=[0, 0, 0, lo]) for hi, lo in (
        (-1, math.nextafter(1., 0)), (1e308, 1e308), ("1", 0), (1, None), (True, 1),
        (math.inf, 0), (math.nan, 0), (0, math.nan), (0, -math.inf))),
])
def test_bad_vector(model, vector):
    with pytest.raises(DetectionError, match="attribution_missing|invalid_explanation"):
        read(model, vector)
    assert not model.history


@pytest.mark.parametrize("invalid", [
    {"score": -1e-16}, {"score": math.inf}, {"grade": 1.01}, {"grade": math.nan},
    {"confidence": -1}, {"confidence": math.inf}, {"confidence": "1"},
    {"forecast": [0, 0, 0, math.nan]}, {"forecast": [0, 1, "bad", 0]},
])
def test_other_checks(model, invalid):
    with pytest.raises(DetectionError, match="invalid_model_output|invalid_explanation"):
        read(model, SimpleNamespace(high=[-1e-12]*4, low=[0]*4), **invalid)
    assert not model.history
