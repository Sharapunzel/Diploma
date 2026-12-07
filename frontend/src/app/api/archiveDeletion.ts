import type { ApiClient } from "./client";

export type DeletionPreview = {
  source_identity: string;
  event_from: string;
  event_to: string;
  selection_sha256: string;
  event_count: number;
  hot_count: number;
  archive_only_count: number;
  duplicate_count: number;
  hot_bytes: number;
  archive_uncompressed_bytes: number;
  affected_parts: number;
  actual_first: string | null;
  actual_last: string | null;
  estimated_freed_file_bytes: number;
};

export type DeletionOperation = {
  operation_id: string;
  source_identity: string;
  status: "pending" | "cleanup_pending" | "failed" | "completed";
  selected_count: number;
  deleted_hot_count: number;
  freed_file_bytes: number;
  failure_code: string | null;
};

export class ArchiveDeletionApi {
  constructor(private api: ApiClient) {}
  preview(sourceId: string, event_from: string, event_to: string) {
    return this.api.request<DeletionPreview>(
      `/events/sources/${sourceId}/deletions/preview`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ event_from, event_to }),
      },
    );
  }
  confirm(sourceId: string, preview: DeletionPreview, key: string) {
    return this.api.request<DeletionOperation>(
      `/events/sources/${sourceId}/deletions`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json", "Idempotency-Key": key },
        body: JSON.stringify({
          event_from: preview.event_from,
          event_to: preview.event_to,
          selection_sha256: preview.selection_sha256,
        }),
      },
    );
  }
  status(sourceId: string, operationId: string) {
    return this.api.request<DeletionOperation>(
      `/events/sources/${sourceId}/deletions/${operationId}`,
    );
  }
}
