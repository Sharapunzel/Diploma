"""Persist one ordered transition under the existing schedule and detector locks."""

from sqlalchemy import JSON, delete, select

from ...detection import replay
from ...detection.contracts import DetectionError, StaleCandidate, digest
from ...models import Detector, DetectorFullState, DetectorReplay, DetectorTransition


class SqlAlchemyDetectorReplay:
    def replay_targets(self):
        return list(self.session.scalars(select(Detector.id).outerjoin(DetectorReplay,
            DetectorReplay.detector_id == Detector.id).where(DetectorReplay.detector_id.is_not(None)
                | (Detector.checkpoint.is_not(None) & (Detector.checkpoint != JSON.NULL))).order_by(Detector.id)))

    def replay_copy(self, identity, sequence):
        return self.session.get(DetectorFullState, (identity, sequence), populate_existing=True)

    def prune_replay(self, identity, base, checkpoint):
        # Called under the detector lock after a separate native restore.
        head = self.replay_head(identity, lock=True)
        if head is None or head.snapshot_sequence != base:
            return 0
        current = self.replay_copy(identity, base)
        if current is None or current.checkpoint != checkpoint or current.checksum != replay.seal(
                identity, base, base, current.revision, current.evaluations, current.position):
            return 0
        for table, upper in ((DetectorTransition, base), (DetectorFullState, base - 1)):
            keys = select(table.sequence).where(table.detector_id == identity,
                table.sequence <= upper).order_by(table.sequence).limit(256)
            removed = self.session.execute(delete(table).where(table.detector_id == identity,
                table.sequence.in_(keys)).execution_options(synchronize_session=False)).rowcount
            if removed:
                return removed
        return 0

    def materialize_replay(self, current, expected, checkpoint):
        identity = current["id"]
        head = self.replay_head(identity, lock=True)
        replay.verify_head(head, current)
        if head.checksum != expected:
            raise StaleCandidate("stale_detector_candidate")
        detector = self._row(Detector, identity, True)
        if detector.checkpoint != checkpoint:
            detector.revision += 1
            detector.checkpoint = checkpoint
        head.snapshot_sequence = head.sequence
        head.revision = detector.revision
        head.position = {**replay.position(detector, head.position["link"]), "rollback": True}
        head.checksum = replay.seal(identity, head.sequence, head.sequence,
                                    head.revision, head.evaluations, head.position)
        base = self.replay_copy(identity, head.sequence)
        if base is None:
            self._snapshot(detector, head)
        else:
            base.revision, base.position = head.revision, head.position
            base.checkpoint, base.checksum = checkpoint, head.checksum
            base.evaluations = head.evaluations
        self.session.flush()
        if self._row(Detector, identity).checkpoint != checkpoint:
            raise DetectionError("checkpoint_replay_materialization")

    def replay_plan(self, detector, head):
        base, row = DetectorFullState, DetectorTransition
        before = head.snapshot_sequence + 1
        while before > 0:
            saved = self.session.scalar(select(base).where(base.detector_id == detector["id"],
                base.sequence < before).order_by(base.sequence.desc()).limit(1)
                .execution_options(populate_existing=True))
            if saved is None:
                break
            before = saved.sequence
            query = select(row).where(row.detector_id == detector["id"], row.sequence > saved.sequence,
                                       row.sequence <= head.sequence).order_by(row.sequence)
            with self.session.execute(query.execution_options(yield_per=32, populate_existing=True)) as rows:
                try:
                    return replay.recovery_plan(detector, head, saved, rows.scalars())
                except (KeyError, TypeError, ValueError, OverflowError):
                    # A prior copy is usable only with a complete verified chain.
                    continue
        raise DetectionError("checkpoint_replay_unavailable")

    def replay_head(self, detector_id, *, lock=False):
        statement = select(DetectorReplay).where(DetectorReplay.detector_id == detector_id)
        if lock:
            statement = statement.with_for_update()
        return self.session.scalar(statement.execution_options(populate_existing=True))

    def _snapshot(self, detector, head):
        self.session.add(DetectorFullState(detector_id=head.detector_id, sequence=head.sequence,
            revision=head.revision, evaluations=head.evaluations, position=head.position,
            checkpoint=detector.checkpoint, checksum=head.checksum))

    def _initialize_replay(self, detector):
        cursor = replay.position(detector, None)
        checksum = replay.seal(detector.id, 0, 0, detector.revision, 0, cursor)
        head = DetectorReplay(detector_id=detector.id, sequence=0, snapshot_sequence=0,
                              revision=detector.revision, evaluations=0, position=cursor, checksum=checksum)
        self.session.add(head)
        self._snapshot(detector, head)

    def _record_transition(self, detector, context, outcome, point_id=None, checkpoint=None, *, head=None):
        if head is None:
            head = self.replay_head(detector.id, lock=True)
        old = context["detector"]
        replay.verify_head(head, old)
        if head.checksum != context.get("replay_checksum") or detector.revision != old["revision"] + 1:
            raise StaleCandidate("stale_detector_candidate")
        data = outcome.get("data", {})
        evaluated = outcome["kind"] == "evaluated"
        values = context.get("replay_input") if evaluated else None
        if evaluated and (values is None or point_id is None or data.get("result") is None):
            raise DetectionError("checkpoint_replay_input")
        total = head.evaluations + int(evaluated)
        full = evaluated and total % replay.SNAPSHOT_INTERVAL == 0
        if not evaluated:
            context["skip_target"] = detector.consumed_index, detector.consumed_entity_key
        elif detector.config.get("adaptation_mode") != "fixed":
            changed = checkpoint is not None and replay.checksum_of(old["checkpoint"]) != replay.checksum_of(checkpoint)
            if changed != full:
                raise DetectionError("checkpoint_replay_interval")
        reference = old["checkpoint"]
        if isinstance(reference, replay.CheckpointRef):
            runtime, affine = reference.runtime, reference.affine
        else:
            runtime, affine = reference["body"].get("runtime"), reference["body"].get("affine")
        after = replay.position(detector, None, None if full else reference)
        payload = {"before": head.checksum, "from": head.position, "to": after,
            "prior_revision": head.revision, "generation": detector.execution_generation,
            "schedule_generation": context["schedule"]["execution_generation"],
            "owner": str(context["ownership"].owner_id), "owner_generation": context["ownership"].generation,
            "kind": outcome["kind"], "reason": outcome.get("reason"),
            "first": data.get("first_index", detector.consumed_index), "last": detector.consumed_index,
            "start": data.get("start"), "end": data.get("end"), "time": data.get("time_coordinates"),
            "boundary": str(point_id) if point_id else None, "values": values,
            "mode": detector.config.get("adaptation_mode", "adaptive"),
            "runtime": runtime, "affine": digest(affine),
            "result": digest(data["result"]) if evaluated else None, "full": full, "evaluations": total}
        row = DetectorTransition(detector_id=detector.id, sequence=head.sequence + 1,
            snapshot_sequence=head.snapshot_sequence, format_version=replay.FORMAT,
            previous_revision=old["revision"], revision=detector.revision, payload=payload)
        row.checksum = replay.transition_checksum(row)
        self.session.add(row)
        head.sequence, head.revision, head.evaluations = row.sequence, row.revision, total
        head.position = {**after, "link": row.checksum}
        if full:
            head.snapshot_sequence = row.sequence
        head.checksum = replay.seal(detector.id, head.sequence, head.snapshot_sequence,
                                    head.revision, total, head.position)
        if full:
            self._snapshot(detector, head)
