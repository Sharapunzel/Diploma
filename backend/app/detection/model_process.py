"""Fresh candidate models over an injected runtime; no mutable forest cache."""

import json
import sys
import time
from decimal import Decimal, InvalidOperation

from .checkpoint import validate_execution_checkpoint
from .contracts import DetectionError, canonical, digest
from .model_rpc import ModelTransport
from .numeric import NumericQualityError, exact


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


class CandidateModel:
    def __init__(self, checkpoint, config, keys, rule_hash, cancel=None, transport=None):
        try:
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

    def process(self, values):
        response = checked_response(self.transport.invoke({**self.request, "values": values}, self.cancel))
        self.candidate = response.get("checkpoint")
        return response["result"]

    def checkpoint(self, boundary):
        if self.candidate is None:
            raise DetectionError("process_required")
        self.candidate["body"]["boundary"] = boundary
        self.candidate["sha256"] = digest(self.candidate["body"])
        if len(canonical(self.candidate).encode()) > 64 * 1024**2:
            raise DetectionError("resource_budget:checkpoint_bytes")
        return self.candidate


class BoundedModelFactory:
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


def calculate(request):
    """Shared calculation for cold references and managed RPC; no retained model."""
    from .aws_rcf import AwsModelFactory, runtime
    timings = {}
    started = time.monotonic()
    factory = AwsModelFactory()
    try:
        runtime()
        initialized = time.monotonic()
        timings["init_seconds"] = initialized - started
        if request["action"] == "warmup":
            checkpoint = factory.warmup(request["config"], request["keys"],
                                        request["rule_hash"],
                                        [_wire_values(request["keys"], row)
                                         for row in request["rows"]])
            timings["warmup_seconds"] = time.monotonic() - initialized
            response = {"checkpoint": checkpoint}
        elif request["action"] in {"advance", "score"}:
            model = factory.restore(request["checkpoint"], request["config"],
                                    request["keys"], request["rule_hash"])
            restored = time.monotonic()
            result = model.process(_wire_values(request["keys"], request["values"]))
            processed = time.monotonic()
            timings.update(restore_seconds=restored - initialized, process_seconds=processed - restored)
            response = {"result": result}
            if request["action"] == "advance":
                response["checkpoint"] = model.checkpoint("candidate")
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
    from .model_rpc import read_frame, write_frame
    while True:
        envelope = read_frame(sys.stdin.buffer)
        request = envelope["request"]
        if (not isinstance(envelope.get("id"), str) or len(envelope["id"]) != 36
                or envelope.get("action") != request.get("action")):
            raise DetectionError("model_process_failed")
        response, timings = calculate(request)
        write_frame(sys.stdout.buffer, {"id": envelope["id"], "action": envelope["action"],
                    "response": response, "timings": timings})
        # Do not keep the last request/checkpoint/result alive while idle.
        del envelope, request, response, timings


if __name__ == "__main__":
    main()
