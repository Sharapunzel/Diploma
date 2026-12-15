"""Bounded transfer from the read-only snapshot to the publication transaction."""

from contextlib import ExitStack, contextmanager
from datetime import UTC, datetime, timedelta
from struct import Struct
from tempfile import SpooledTemporaryFile
from uuid import UUID

from ..aggregation.event_time import EventTimeBudgetError

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MEMBER = Struct("!16sq32s")
_ENTITY = Struct("!16s32s")
_DISK_BYTES = 2 * 1024**3


class MembershipBuffer:
    """Fixed-size records keep seek, memory and storage costs predictable."""

    def __init__(self, stream, record, charge):
        self.stream, self.record, self.charge = stream, record, charge
        self.count = 0

    def __len__(self):
        return self.count

    def extend(self, members):
        page = bytearray()
        for row in members:
            if self.record is _MEMBER:
                micros = (row["event_time"] - _EPOCH) // timedelta(microseconds=1)
                page.extend(_MEMBER.pack(row["event_id"].bytes, micros, bytes.fromhex(row["fingerprint"])))
            else:
                page.extend(_ENTITY.pack(row["event_id"].bytes, bytes.fromhex(row["entity_key"])))
        self.charge(len(page))
        if self.stream.write(page) != len(page):
            raise OSError("aggregate_membership_short_write")
        self.count += len(page) // self.record.size

    def __getitem__(self, page):
        first, end, step = page.indices(self.count)
        if step != 1 or end - first > 500:
            raise ValueError("invalid_membership_page")
        self.stream.seek(first * self.record.size)
        size = (end - first) * self.record.size
        data = self.stream.read(size)
        if len(data) != size:
            raise OSError("aggregate_membership_short_read")
        if self.record is _MEMBER:
            return [{"event_id": UUID(bytes=identity), "event_time": _EPOCH + timedelta(microseconds=micros),
                     "fingerprint": digest.hex()} for identity, micros, digest in _MEMBER.iter_unpack(data)]
        return [{"event_id": UUID(bytes=identity), "entity_key": key.hex()}
                for identity, key in _ENTITY.iter_unpack(data)]


@contextmanager
def membership_buffers():
    """Unlinked files are owned only by this turn, including on exceptions."""
    used = 0

    def charge(size):
        nonlocal used
        used += size
        if used > _DISK_BYTES:
            raise EventTimeBudgetError("membership_disk")

    with ExitStack() as stack:
        yield tuple(MembershipBuffer(stack.enter_context(SpooledTemporaryFile(max_size=2 * 1024**2)),
                                    record, charge) for record in (_MEMBER, _ENTITY))
