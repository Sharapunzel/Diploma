"""One-use candidates with an explicit post-commit acknowledgement."""

import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal, InvalidOperation
from uuid import uuid4

from .active_models import ActiveModels
from .checkpoint import seal_checkpoint, validate_execution_checkpoint
from .contracts import DetectionError, canonical, digest
from .model_rpc import ModelTransport
from .numeric import NumericQualityError, exact
from .replay import CheckpointRef, checksum_of


def _wire_values(keys, values):
    """Restore exact entity coordinates after the JSON RPC boundary."""
    if (len(keys) < 2 or not keys[0].startswith("entity:current:")
            or not keys[1].startswith("entity:initial:")):
        return values
    result = []
    for index, value in enumerate(values):
        if isinstance(value, str):
            try:
                value = Decimal(value)
            except InvalidOperation as error:
                raise NumericQualityError("non_numeric", index) from error
        result.append(exact(value, index))
    return result


def checked_response(response):
    if "numeric_error" in response:
        raise NumericQualityError(response["numeric_error"], response["coordinate"])
    if "error" in response:
        raise DetectionError(response["error"])
    return response


def identity(detector, owner, schedule_generation):
    return {
        "detector": str(detector["id"]), "owner": str(owner.owner_id),
        "owner_generation": owner.generation, "generation": detector["execution_generation"],
        "schedule_generation": schedule_generation, "rule_hash": detector["rule_hash"],
        "keys": detector["feature_keys"], "config": detector["config"],
        "config_hash": detector["config_hash"], "revision": detector["revision"],
        "checksum": checksum_of(detector["checkpoint"]), "index": detector["consumed_index"],
        "entity": detector.get("consumed_entity_key"), "evaluated": detector["evaluated_index"]}


class CandidateModel:
    def __init__(self, checkpoint, config, keys, rule_hash, cancel=None, transport=None):
        try:
            if not isinstance(checkpoint, CheckpointRef):
                validate_execution_checkpoint(checkpoint, config, keys, rule_hash)
        except DetectionError as error:
            if str(error) in {"checkpoint_checksum", "checkpoint_config_mismatch",
                    "checkpoint_settings_mismatch", "checkpoint_runtime_mismatch"}:
                raise DetectionError("checkpoint_envelope_mismatch") from error
            raise
        action = "score" if config.get("adaptation_mode") == "fixed" else "advance"
        self.request = {"action": action, "checkpoint": checkpoint, "config": config,
                        "keys": keys, "rule_hash": rule_hash}
        self.candidate = None
        self.cancel = cancel
        self.transport = transport
        self.tracked = None
        self.load = None
        self.processed = False

    def track(self, detector, owner, schedule_generation, point, entity_key):
        if self.request["action"] != "advance":
            return
        self.tracked = {
            "token": str(uuid4()), "boundary": str(point["id"]),
            "expected": identity(detector, owner, schedule_generation),
            "target": {"revision": detector["revision"] + 1, "index": point["window_index"],
                       "entity": entity_key, "evaluated": point["window_index"]}}

    def process(self, values):
        request = {**self.request, "values": values}
        if isinstance(request["checkpoint"], CheckpointRef) and not (self.tracked and self.load):
            raise DetectionError("checkpoint_replay_unavailable")
        if self.tracked:
            request.update(self.tracked)
            checkpoint = request.pop("checkpoint")
            response = self.transport.invoke(request, self.cancel)
            if response.get("miss"):
                lookup = self.transport.last_timings
                recovery = None
                if self.load is None:
                    request["checkpoint"] = checkpoint
                else:
                    self.load(request["expected"])
                    recovery = self.transport.last_timings
                response = self.transport.invoke(request, self.cancel)
                if response.get("miss"):
                    raise DetectionError("model_process_failed")
                timings = self.transport.last_timings
                if timings is not None:
                    # The calculation after a separate load is still a cold
                    # step. Account for each non-overlapping exchange once.
                    timings.pop("reuse", None)
                    for phase in (lookup, recovery):
                        if phase:
                            for name, value in phase.items():
                                if name.endswith("_seconds"):
                                    timings[name] = timings.get(name, 0) + value
        else:
            response = self.transport.invoke(request, self.cancel)
        checked_response(response)
        self.candidate = response.get("checkpoint")
        self.processed = True
        return response["result"]

    def finish(self, committed):
        if not self.tracked:
            return
        info, self.tracked = self.tracked, None
        request = {"action": "discard", "token": info["token"]}
        if committed and self.processed:
            request.update(action="confirm", confirmed={**info["expected"], **info["target"],
                           "checksum": self.candidate["sha256"] if self.candidate else info["expected"]["checksum"]})
        # A failed acknowledgement cannot reverse a durable database commit.
        # The runtime drops broken pipes. A replacement child has no candidate.
        try:
            timings = self.transport.last_timings
            self.transport.invoke(request, self.cancel)
            if timings is not None and self.transport.last_timings is not None:
                reply = self.transport.last_timings
                timings["ack_seconds"] = reply.get("rpc_seconds", 0)
        except (DetectionError, OSError, EOFError):
            pass

    def checkpoint(self, boundary):
        if self.processed and self.tracked and not self.tracked.get("full", True):
            return None
        if self.candidate is None:
            raise DetectionError("process_required")
        if self.tracked:
            if self.candidate["body"]["boundary"] != boundary:
                raise DetectionError("checkpoint_boundary")
            if seal_checkpoint(self.candidate["body"])["sha256"] != self.candidate["sha256"]:
                raise DetectionError("checkpoint_checksum")
            return self.candidate
        self.candidate = seal_checkpoint({**self.candidate["body"], "boundary": boundary})
        return self.candidate


class BoundedModelFactory:
    resident = True

    def __init__(self, cancel=None, transport: ModelTransport | None = None):
        self.cancel = cancel
        self.transport = transport

    def warmup(self, config, keys, rule_hash, rows):
        if self.transport is None:
            raise DetectionError("managed_worker_required")
        return checked_response(self.transport.invoke({"action": "warmup", "config": config, "keys": keys,
                       "rule_hash": rule_hash, "rows": rows}, self.cancel))["checkpoint"]

    def restore(self, checkpoint, config, keys, rule_hash):
        if self.transport is None:
            raise DetectionError("managed_worker_required")
        return CandidateModel(checkpoint, config, keys, rule_hash, self.cancel, self.transport)

    def skip(self, context, index, entity):
        detector = context["detector"]
        if (not getattr(self.transport, "pid", None)
                or detector["config"].get("adaptation_mode") == "fixed"):
            return
        expected = identity(detector, context["ownership"], context["schedule"]["execution_generation"])
        try:
            self.transport.invoke({"action": "skip", "expected": expected,
                                   "index": index, "entity": entity}, self.cancel)
        except (DetectionError, OSError, EOFError):
            pass

    def recover(self, detector, plan, *, expected=None):
        if self.transport is None:
            raise DetectionError("managed_worker_required")
        checkpoint, steps = plan
        request = {"action": "recover",
            "checkpoint": checkpoint, "steps": steps, "config": detector["config"],
            "keys": detector["feature_keys"], "rule_hash": detector["rule_hash"]}
        if expected is not None:
            request.update(action="load", expected=expected)
        response = checked_response(self.transport.invoke(request, self.cancel))
        if expected is not None:
            if not response.get("accepted"):
                raise DetectionError("checkpoint_replay_unavailable")
            return
        restored = response["checkpoint"]
        validate_execution_checkpoint(restored, detector["config"], detector["feature_keys"], detector["rule_hash"])
        return restored


def _recover(factory, request):
    """Reconstruct only the forest. Never publish outcomes or update personal norms."""
    config, keys = request["config"], request["keys"]
    snapshot = request["checkpoint"]
    fixed = config.get("adaptation_mode") == "fixed"
    model = factory.restore(snapshot, config, keys, request["rule_hash"])
    steps = request["steps"]
    for i, step in enumerate(steps):
        result = model.process(_wire_values(keys, step["values"]))
        if digest(result) != step["result"]:
            raise DetectionError("checkpoint_replay_result")
        if fixed:
            model = factory.restore(snapshot, config, keys, request["rule_hash"])
        elif step["checksum"] or i == len(steps) - 1:
            snapshot = model.checkpoint(step["boundary"], continue_in_memory=True)
        else:
            model.normalize()
        if step["checksum"] and snapshot["sha256"] != step["checksum"]:
            raise DetectionError("checkpoint_replay_checksum")
    return model, snapshot


def calculate(request, active=None):
    """The managed child alone may borrow a confirmed model."""
    from .aws_rcf import AwsModelFactory, runtime
    timings = {}
    started = time.monotonic()
    factory = AwsModelFactory()
    try:
        if active is not None and request["action"] in {"confirm", "discard"}:
            return active.finish(request), timings
        if active is not None and request["action"] == "skip":
            return active.skip(request), timings
        model = active.begin(request) if active is not None else None
        runtime()
        initialized = time.monotonic()
        timings["init_seconds"] = initialized - started
        if request["action"] in {"recover", "load"}:
            model, snapshot = _recover(factory, request)
            if request["action"] == "load":
                active.remember(request["expected"], model)
                response = {"accepted": True}
            else:
                response = {"checkpoint": snapshot}
            timings["restore_seconds"] = time.monotonic() - initialized
        elif request["action"] == "warmup":
            checkpoint = factory.warmup(request["config"], request["keys"],
                                        request["rule_hash"],
                                        [_wire_values(request["keys"], row)
                                         for row in request["rows"]])
            timings["warmup_seconds"] = time.monotonic() - initialized
            response = {"checkpoint": checkpoint}
        elif request["action"] in {"advance", "score"}:
            if model is None:
                if "checkpoint" not in request:
                    return {"miss": True}, timings
                model = factory.restore(request["checkpoint"], request["config"],
                                        request["keys"], request["rule_hash"])
            else:
                timings["reuse"] = 1
            restored = time.monotonic()
            result = model.process(_wire_values(request["keys"], request["values"]))
            processed = time.monotonic()
            timings.update(restore_seconds=restored - initialized, process_seconds=processed - restored)
            response = {"result": result}
            if request["action"] == "advance":
                state = None
                if request.get("full", True):
                    response["checkpoint"] = model.checkpoint(request.get("boundary", "candidate"),
                                                               continue_in_memory="expected" in request)
                    checksum = response["checkpoint"]["sha256"]
                else:
                    state = model.reusable_state()
                    response["checkpoint"] = None
                    checksum = request["expected"]["checksum"]
                if active is not None and "expected" in request:
                    active.stage(request, model, checksum, state)
                timings["checkpoint_seconds"] = time.monotonic() - processed
        else:
            raise DetectionError("model_process_failed")
    except NumericQualityError as error:
        response = {"numeric_error": error.reason, "coordinate": error.coordinate}
    except DetectionError as error:
        response = {"error": str(error)}
    return response, timings


def main():
    if sys.argv[1:] != ["--serve"]:
        # Independent fresh-process reference, never used by the worker.
        response, timings = calculate(json.load(sys.stdin))
        print(canonical({"response": response, "timings": timings}))
        return
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix="rcf-mapper") as mapper:
        _serve(mapper)


def _serve(mapper):
    from .model_rpc import read_frame, write_frame
    active = ActiveModels()
    previous = None
    while True:
        envelope = read_frame(sys.stdin.buffer)
        request = envelope["request"]
        if (not isinstance(envelope.get("id"), str) or len(envelope["id"]) != 36
                or envelope.get("action") != request.get("action")):
            raise DetectionError("model_process_failed")
        response, timings = calculate(request, active)
        if previous is not None:
            timings["previous_prepare_seconds"] = previous
            previous = None
        write_frame(sys.stdout.buffer, {"id": envelope["id"], "action": envelope["action"],
                    "response": response, "timings": timings})
        # A receipt is metadata only. After replying, join the single native
        # operation before reading another frame. No queue of model requests.
        if request["action"] in {"confirm", "discard"}:
            previous = active.settle()
        else:
            active.prepare_reuse(mapper)
        # Do not keep the last request/checkpoint/result alive while idle.
        del envelope, request, response, timings


if __name__ == "__main__":
    main()
