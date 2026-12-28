"""Persist, replay and reject AWS-shaped explanations through real detector transactions."""

import math
from types import SimpleNamespace

import pytest
from rcf_cycles import (
    Reference,
    build_detector_service,
    catalog,
    coordinator,
    corpus,
    database,
    inspect_step,
    point,
    setup,
    start,
)
from sqlalchemy import select

from app.detection import replay
from app.detection.active_models import ActiveModels
from app.detection.aws_rcf import AwsModel
from app.detection.contracts import DetectionError, digest
from app.detection.model_process import calculate
from app.models import (
    Detector,
    DetectorEntityState,
    DetectorFullState,
    DetectorOutcome,
    DetectorReplay,
    DetectorTransition,
    Finding,
)

__all__ = ["catalog", "coordinator", "database", "setup"]


class LocalRuntime:
    """Use the same child implementation in-process to inject only the AWS descriptor."""

    pid = 1
    last_timings = None

    def __init__(self):
        self.active = ActiveModels()
        self.requests = []

    def invoke(self, request, cancel=None):
        self.requests.append(request["action"])
        response, self.last_timings = calculate(request, self.active)
        self.active.prepare_reuse()
        return response


def persisted(db, identity, *, failed=False):
    with db.session_factory() as session:
        detector = session.get(Detector, identity)
        if failed:
            assert detector.state == "error" and detector.execution_state == "failed"
            assert detector.failure_code == "invalid_explanation"
        current = (detector.checkpoint, detector.consumed_index, detector.evaluated_index,
                   detector.consumed_entity_key, detector.last_consumed_projection,
                   detector.last_evaluated_projection)
        tables = {}
        for model in (DetectorReplay, DetectorFullState, DetectorTransition, DetectorEntityState,
                      DetectorOutcome, Finding):
            table = model.__table__
            tables[model] = list(session.execute(select(table).where(
                model.detector_id == identity).order_by(*table.primary_key.columns)).mappings())
        head, = tables[DetectorReplay]
        assert head["sequence"] == head["evaluations"] == 2 and head["snapshot_sequence"] == 0
        assert len(tables[DetectorFullState]) == 1
        for model in (DetectorTransition, DetectorOutcome, Finding):
            assert len(tables[model]) == 2
        for entry in tables[DetectorOutcome]:
            assert entry["kind"] == "evaluated"
            result = entry["data"]["result"]
            step, = (r for r in tables[DetectorTransition] if r["revision"] == entry["revision"])
            assert step["payload"]["result"] == digest(result)
            finding, = (r["data"] for r in tables[Finding]
                        if r["working_point_id"] == entry["working_point_id"]
                        and r["entity_point_id"] == entry["entity_point_id"])
            assert finding["attribution_unavailable"] == result["attribution_unavailable"]
            assert finding["grade"] == result["grade"] == 1
            if detector.kind == "entity":
                assert [v["value"] for v in finding["coordinate_attribution"]] == [None, 0, 3, None]
            else:
                assert finding["attribution"] == [None]
        return current, tables


@pytest.mark.parametrize("entity", [False, True])
@pytest.mark.parametrize("mode", ["adaptive", "fixed"])
def test_attribution_transaction(setup, entity, mode, monkeypatch):
    request = corpus(setup, entity)
    db = setup.database
    with db.session_factory() as session, db.session_factory() as other:
        service = build_detector_service(session, setup.catalog)
        ref = build_detector_service(other, setup.catalog)
        identity = start(service, setup, request, mode)
        twin = start(ref, setup, request, mode)
        if not entity:
            for index in range(480, 483):
                point(setup, index, 1000 + index)
        ref.models = Reference()
        runtime = LocalRuntime()
        service.models.transport = runtime
        validate = AwsModel._result
        limit = -1e-12

        def inject(model, descriptor, exact_values, ml):
            size = len(model.keys)
            vector = SimpleNamespace(high=[-1e-12, 1, 2, -1e-12][:size], low=[-1e-12, -1, 1, 0][:size])
            vector.high[-1] = limit
            stub = SimpleNamespace(getRCFScore=lambda: 1.5, getAnomalyGrade=lambda: 1.,
                                   getDataConfidence=lambda: .8, getAttribution=lambda: vector,
                                   getExpectedValuesList=lambda: [[0.] * size])
            return validate(model, stub, exact_values, ml)

        monkeypatch.setattr(AwsModel, "_result", inject)
        for i in range(2):
            actual = inspect_step(service, identity, session)
            with monkeypatch.context() as patch:
                patch.setattr(replay, "SNAPSHOT_INTERVAL", 1)
                expected = inspect_step(ref, twin, other)
            assert actual == expected
            finding = actual[0]["finding"]
            assert finding["attribution_unavailable"][0] == {
                "key": finding["feature_keys"][0], "high": -1e-12, "low": -1e-12,
                "reason": "rcf_small_negative_sum"}
            if not i:
                runtime.active = ActiveModels()
        if mode == "adaptive":
            assert runtime.requests.count("load") == 2
            assert runtime.requests.count("confirm") == 2

        before = persisted(db, identity)
        limit = math.nextafter(-1e-12, -math.inf)
        with pytest.raises(DetectionError, match="invalid_explanation"):
            service.advance_one(identity)
        assert not runtime.active.ready and runtime.active.pending is None
        assert persisted(db, identity, failed=True) == before
