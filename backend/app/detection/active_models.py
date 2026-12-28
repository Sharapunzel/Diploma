"""Child-local ownership of forests. A loan is consumed even when processing fails."""

from collections import OrderedDict
from time import monotonic

from .contracts import DetectionError, validate_persisted_config


def _normalize(model, state):
    started = monotonic()
    model.normalize(*state)
    return monotonic() - started


class ActiveModels:
    def __init__(self):
        self.ready = OrderedDict()
        self.pending = None
        self.preparation = None
        self.confirmed = None

    def begin(self, request):
        # A later calculation always abandons any orphaned candidate.
        self.settle()
        self.pending = None
        config = validate_persisted_config(request["config"])
        weight = config.dimensions * config.trees * config.sample_size * 256
        if "expected" not in request:
            while self.ready and weight + sum(entry[2] for entry in self.ready.values()) > 256 * 1024**2:
                self.ready.popitem(last=False)
            return None
        expected = request["expected"]
        if (any(expected[k] != request[k] for k in ("config", "keys", "rule_hash"))
                or request.get("action") != "load" and request["target"]["revision"] != expected["revision"] + 1
                or request.get("action") != "load" and "checkpoint" in request
                and request["checkpoint"]["sha256"] != expected["checksum"]):
            raise DetectionError("stale_detector_candidate")
        saved = self.ready.pop(expected["detector"], None)
        while self.ready and (len(self.ready) >= 8 or
                weight + sum(entry[2] for entry in self.ready.values()) > 256 * 1024**2):
            self.ready.popitem(last=False)
        if saved is not None and saved[0] == expected:
            return saved[1]
        return None

    def remember(self, identity, model):
        config = model.config
        weight = config.dimensions * config.trees * config.sample_size * 256
        self.ready[identity["detector"]] = (identity, model, weight)

    def skip(self, request):
        self.settle()
        self.pending = None
        expected = request["expected"]
        saved = self.ready.get(expected["detector"])
        if saved is None or saved[0] != expected:
            return {"accepted": False}
        self.remember({**expected, "revision": expected["revision"] + 1,
                      "index": request["index"], "entity": request["entity"]}, saved[1])
        return {"accepted": True}

    def stage(self, request, model, checksum, state=None):
        config = model.config
        weight = config.dimensions * config.trees * config.sample_size * 256
        identity = {**request["expected"], **request["target"], "checksum": checksum}
        self.pending = (request["token"], identity, model, weight, state)

    def prepare_reuse(self, executor=None):
        """Only the native mapper may run while the child accepts a DB receipt."""
        if self.pending is None or self.pending[-1] is None:
            return None
        token, identity, model, weight, state = self.pending
        self.pending = None
        if executor is None:
            model.normalize(*state)
        else:
            if self.preparation is not None:
                raise DetectionError("model_request_in_flight")
            self.preparation = executor.submit(_normalize, model, state)
        self.pending = (token, identity, model, weight, None)
        return token

    def settle(self):
        """Join before *any* other calculation, even one for a different detector."""
        if self.preparation is None:
            return None
        future, candidate = self.preparation, self.confirmed
        self.preparation = self.confirmed = self.pending = None
        try:
            duration = future.result()
        except Exception:  # noqa: BLE001 - discard the loan, require durable replay on the next miss
            return None
        if candidate is not None:
            self.ready[candidate[0]["detector"]] = candidate
        return duration

    def finish(self, request):
        pending = self.pending
        if pending is None or pending[0] != request["token"]:
            return {"accepted": False}
        self.pending = None
        _, identity, model, weight, state = pending
        if request["action"] == "discard":
            return {"accepted": True}
        if state is not None or identity != request["confirmed"]:
            raise DetectionError("stale_detector_candidate")
        if self.preparation is None:
            self.ready[identity["detector"]] = (identity, model, weight)
        else:
            # Acknowledging a matching receipt does not lend out the model.
            self.confirmed = (identity, model, weight)
        return {"accepted": True}
