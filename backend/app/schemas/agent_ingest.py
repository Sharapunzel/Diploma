"""Wire contract for the managed HTTPS ingest endpoint."""

from __future__ import annotations

from uuid import UUID, uuid5

from pydantic import BaseModel, ConfigDict, Field, model_validator

MAX_BODY = 4 * 1024 * 1024
MAX_RECORDS = 128
MAX_LOG = 1024 * 1024


class IngestRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")
    delivery_id: UUID
    timestamp: str
    log: str | None = None
    payload_too_large: bool | None = None
    origin_path: str | None = Field(default=None, max_length=1024)
    origin_offset: int | None = Field(default=None, ge=0, le=2**63 - 1)
    ordinal: int | None = Field(default=None, ge=0, le=99)

    @model_validator(mode="after")
    def bounded(self):
        if not 1 <= len(self.timestamp) <= 64 or any(ord(char) < 32 for char in self.timestamp):
            raise ValueError("invalid timestamp")
        if self.payload_too_large is True:
            if self.log is not None:
                raise ValueError("marker cannot contain a log")
        elif self.payload_too_large is not None or self.log is None or len(self.log.encode("utf-8")) > MAX_LOG:
            raise ValueError("invalid log or marker")
        if (self.origin_path is None) != (self.origin_offset is None):
            raise ValueError("incomplete Tail coordinates")
        if self.origin_path is not None and (not self.origin_path or
                any(ord(char) < 32 for char in self.origin_path)):
            raise ValueError("invalid Tail path")
        return self


class IngestBatch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    protocol_version: str
    batch_id: UUID
    agent_id: UUID
    input_id: UUID
    source_id: UUID | None = None
    kind: str
    draft_id: UUID | None = None
    sample_run_id: UUID | None = None
    records: list[IngestRecord]

    @model_validator(mode="after")
    def valid(self):
        if self.protocol_version != "agent_ingest_v1" or self.kind not in {"work", "sample"}:
            raise ValueError("invalid ingest protocol")
        if not 1 <= len(self.records) <= MAX_RECORDS:
            raise ValueError("invalid record count")
        if len({record.delivery_id for record in self.records}) != len(self.records):
            raise ValueError("duplicate delivery ID")
        if self.kind == "work" and (self.source_id is None or self.draft_id is not None
                                    or self.sample_run_id is not None):
            raise ValueError("invalid work target")
        if self.kind == "sample":
            draft_id, sample_run_id = self.draft_id, self.sample_run_id
            if draft_id is None or sample_run_id is None:
                raise ValueError("invalid sample target")
            if (len(self.records) > 100 or
                    sum(len((record.log or "").encode("utf-8")) for record in self.records)
                    > MAX_LOG):
                raise ValueError("sample exceeds limit")
            if any(record.log is None for record in self.records):
                raise ValueError("sample requires readable records")
            for record in self.records:
                if record.ordinal is None:
                    record.ordinal = next((index for index in range(100)
                        if uuid5(sample_run_id,
                                 f"{draft_id}:{self.input_id}:{index}:{record.log}")
                        == record.delivery_id), None)
                    if record.ordinal is None:
                        raise ValueError("sample order cannot be verified")
            if len({record.ordinal for record in self.records}) != len(self.records):
                raise ValueError("sample requires distinct ordinals")
        if self.kind == "work" and any(record.ordinal is not None for record in self.records):
            raise ValueError("work cannot contain sample ordinals")
        return self
