"""Offline verification, bounded compaction and rollback preparation under the worker fence."""

from ...detection.contracts import DetectionError, StaleCandidate
from ...detection.replay import verify_head
from ...repositories.protocols import UnitOfWork
from ...repositories.protocols.detectors import DetectorRepository


class DetectorReplayService:
    def __init__(self, repository: DetectorRepository, uow: UnitOfWork, models, owner):
        self.repository, self.uow = repository, uow
        self.models, self.owner = models, owner

    def _read(self, identity):
        with self.uow.read_snapshot():
            detector = self.repository.read_context(identity)["detector"]
            head = self.repository.replay_head(identity)
            verify_head(head, detector)
            checksum, sequence = head.checksum, head.snapshot_sequence
            plan = self.repository.replay_plan(detector, head)
        checkpoint = self.models.recover(detector, plan)
        # Re-open the exact serialized form which the previous version will consume.
        if self.models.recover(detector, (checkpoint, [])) != checkpoint:
            raise DetectionError("checkpoint_replay_materialization")
        return detector, checksum, sequence, checkpoint, plan[0]

    def _fence(self, detector, checksum):
        self.repository.check_owner(self.owner)
        current = self.repository.lock_context(detector["id"])["detector"]
        head = self.repository.replay_head(detector["id"], lock=True)
        verify_head(head, current)
        if current["revision"] != detector["revision"] or head.checksum != checksum:
            raise StaleCandidate("stale_detector_candidate")
        return current

    def run(self, action):
        if action not in {"verify", "prune", "rollback"}:
            raise ValueError("invalid_replay_action")
        with self.uow.read_snapshot():
            identities = self.repository.replay_targets()
        removed = 0
        # A failed preflight never starts destructive work. Re-read each
        # detector individually to bound resident memory during the second pass.
        for phase in (["verify"] if action == "verify" else ["verify", action]):
            for identity in identities:
                detector, checksum, sequence, checkpoint, base = self._read(identity)
                try:
                    while True:
                        current = self._fence(detector, checksum)
                        if phase == "verify":
                            self.uow.rollback()
                            break
                        batch = 0
                        if phase == "rollback":
                            self.repository.materialize_replay(current, checksum, checkpoint)
                        else:
                            batch = self.repository.prune_replay(identity, sequence, base)
                        self.repository.check_owner(self.owner)
                        self.uow.commit()
                        removed += batch
                        if not batch:
                            break
                except Exception:
                    self.uow.rollback()
                    raise
                if phase == "rollback":
                    reread, _, _, materialized, _ = self._read(identity)
                    if materialized != checkpoint or reread["checkpoint"] != checkpoint:
                        raise DetectionError("checkpoint_replay_materialization")
        return {"detectors": len(identities), "removed": removed}
