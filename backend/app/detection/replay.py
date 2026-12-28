"""Versioned, self-contained forest inputs. No storage or JVM dependency."""

from dataclasses import dataclass

from .checkpoint import validate_checkpoint
from .contracts import DetectionError, canonical_size, digest
from .model_rpc import MAX_PAYLOAD

FORMAT = 1
SNAPSHOT_INTERVAL = 128


@dataclass(frozen=True)
class CheckpointRef:
    """Only for resident candidates. A cold read must verify the entire snapshot."""
    checksum: str
    runtime: dict
    affine: dict


def checksum_of(checkpoint):
    if isinstance(checkpoint, CheckpointRef):
        return checkpoint.checksum
    return (checkpoint or {}).get("sha256")


def position(detector, link, reference=None):
    return {"index": detector.consumed_index, "entity": detector.consumed_entity_key,
            "evaluated": detector.evaluated_index, "start": detector.evaluation_start_index,
            "config": detector.config_hash, "keys": detector.feature_keys, "rule": detector.rule_hash,
            "checkpoint": checksum_of(reference if reference is not None else detector.checkpoint), "link": link}


def seal(detector_id, sequence, snapshot, revision, evaluations, cursor):
    return digest([FORMAT, str(detector_id), sequence, snapshot, revision, evaluations, cursor])


def verify_head(head, detector):
    if (head is None or not isinstance(head.position, dict) or head.revision > detector["revision"]
            or head.checksum != seal(head.detector_id, head.sequence, head.snapshot_sequence,
                                     head.revision, head.evaluations, head.position)):
        raise DetectionError("checkpoint_replay_invalid")
    expected = {"index": detector["consumed_index"], "entity": detector["consumed_entity_key"],
                "evaluated": detector["evaluated_index"], "start": detector["evaluation_start_index"],
                "config": detector["config_hash"], "keys": detector["feature_keys"],
                "rule": detector["rule_hash"]}
    if any(head.position.get(k) != v for k, v in expected.items()):
        raise DetectionError("checkpoint_replay_position")
    if (not isinstance(detector["checkpoint"], (dict, CheckpointRef))
            or "checkpoint" not in head.position or head.position["checkpoint"] != checksum_of(detector["checkpoint"])):
        raise DetectionError("checkpoint_envelope_mismatch")


def transition_checksum(row):
    return digest([row.format_version, str(row.detector_id), row.sequence, row.snapshot_sequence,
                   row.previous_revision, row.revision, row.payload])


def recovery_plan(detector, head, base, rows):
    """Verify all links, retaining only effective model inputs, never long skip ranges."""
    verify_head(head, detector)
    checkpoint = base.checkpoint
    # A replay plan can authorize progression without a subsequent JVM
    # restore. Check the mapper buffers as well as the envelope.
    body, _ = validate_checkpoint(checkpoint, detector["config"], detector["feature_keys"], detector["rule_hash"])
    if not isinstance(detector["checkpoint"], CheckpointRef) and detector["checkpoint"] != checkpoint:
        # A previous copy is allowed, but the live detector must still carry
        # a valid checkpoint corresponding to the head, also for fixed scores.
        validate_checkpoint(detector["checkpoint"], detector["config"], detector["feature_keys"], detector["rule_hash"])
    identity = detector["id"]
    snapshot = sequence = base.sequence
    cursor, revision, count = base.position, base.revision, base.evaluations
    checksum = seal(identity, sequence, snapshot, revision, count, cursor)
    if (base.detector_id != identity or checksum != base.checksum
            or checkpoint["sha256"] != cursor["checkpoint"]):
        raise DetectionError("checkpoint_replay_base")
    mode = detector["config"].get("adaptation_mode", "adaptive")
    steps = []
    size = 0
    for row in rows:
        if (row.detector_id != identity or row.sequence != sequence + 1
                or row.snapshot_sequence != snapshot or row.format_version != FORMAT
                or row.previous_revision < revision or row.revision != row.previous_revision + 1
                or transition_checksum(row) != row.checksum):
            raise DetectionError("checkpoint_replay_order")
        data = row.payload
        evaluated = data["kind"] == "evaluated"
        count += int(evaluated)
        if (data["prior_revision"] != revision or data["before"] != checksum
                or data["from"] != cursor or data["mode"] != mode
                or data["runtime"] != body["runtime"] or data["affine"] != digest(body["affine"])
                or data["evaluations"] != count or data["last"] != data["to"]["index"]
                or data["first"] > data["last"] or data["kind"] not in {"evaluated", "skipped"}
                or evaluated != (data["values"] is not None)
                or not evaluated and (data["full"] or not data["reason"])):
            raise DetectionError("checkpoint_replay_chain")
        sequence, revision = row.sequence, row.revision
        if data["full"]:
            snapshot = sequence
        cursor = {**data["to"], "link": row.checksum}
        checksum = seal(identity, sequence, snapshot, revision, count, cursor)
        if evaluated:
            step = {key: data[key] for key in ("boundary", "values", "result")}
            step["checksum"] = cursor["checkpoint"] if data["full"] else None
            size += canonical_size(step)
            if size > MAX_PAYLOAD:
                raise DetectionError("resource_budget:model_frame_bytes")
            steps.append(step)
    if checksum != head.checksum or sequence != head.sequence:
        raise DetectionError("checkpoint_replay_gap")
    return checkpoint, steps
