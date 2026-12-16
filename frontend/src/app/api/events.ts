import { ApiError, type ApiClient } from "./client";
import {
  jsonRequest,
  type ExternalSource,
  type KafkaSource,
  type Page,
} from "./resources";

export type EventSource = KafkaSource | ExternalSource;
export type EventField = {
  name: string;
  type: string;
  operators: string[];
  date_formats?: string[];
};
export type EventFilter = { field: string; operator: string; value?: unknown };
export type EventSearch = {
  finding_id?: string;
  timestamp_from: string;
  timestamp_to: string;
  sort: "asc" | "desc";
  filters: EventFilter[];
  limit: number;
  cursor?: string;
};
export type EventRow = {
  participation?: "participant" | "filtered" | "late" | "unconfirmed";
  id: string;
  source_id: string;
  source_type: "kafka" | "external";
  event_timestamp: string;
  fields: Record<string, unknown>;
  normalization_status?: "complete" | "partial" | null;
};
export type EventCard = Omit<EventRow, "event_timestamp"> & {
  event_timestamp: string | null;
  details?:
    | { raw: string; metadata: Record<string, unknown> }
    | Record<string, unknown>
    | null;
};
export type EventResults = {
  items: EventRow[];
  history_deleted?: boolean;
  has_more: boolean;
  next_cursor: string | null;
};
export type DeleteScope = {
  source_id?: string;
  timestamp_from?: string;
  timestamp_to?: string;
};
type ArchiveDeleteReceipt = {
  operation_id: string;
  source_identity: string;
  status: "pending" | "cleanup_pending" | "failed" | "completed";
  failure_code: string | null;
};

function isArchiveDeleteReceipt(value: unknown): value is ArchiveDeleteReceipt {
  return (
    !!value &&
    typeof value === "object" &&
    "operation_id" in value &&
    typeof value.operation_id === "string" &&
    "source_identity" in value &&
    typeof value.source_identity === "string" &&
    "status" in value &&
    ["pending", "cleanup_pending", "failed", "completed"].includes(
      String(value.status),
    )
  );
}

export class EventsApi {
  constructor(private api: ApiClient) {}

  sources(kind: "kafka" | "external", offset: number, signal?: AbortSignal) {
    return this.api.request<Page<EventSource>>(
      `${kind === "kafka" ? "/sources" : "/external-sources"}?limit=50&offset=${offset}`,
      { signal },
    );
  }

  localSource(id: string, signal?: AbortSignal) {
    return this.api.request<KafkaSource>(`/sources/${id}`, { signal });
  }

  externalSource(id: string, signal?: AbortSignal) {
    return this.api.request<ExternalSource>(`/external-sources/${id}`, {
      signal,
    });
  }

  fields(id: string, offset: number, q = "", signal?: AbortSignal) {
    return this.api.request<Page<EventField>>(
      `/events/sources/${id}/fields?limit=100&offset=${offset}&q=${encodeURIComponent(q)}`,
      { signal },
    );
  }

  search(id: string, request: EventSearch, signal?: AbortSignal) {
    return jsonRequest(
      this.api,
      "POST",
      `/events/sources/${id}/search`,
      request,
      signal,
    ) as Promise<EventResults>;
  }

  card(id: string, eventId: string, signal?: AbortSignal) {
    return this.api.request<EventCard>(
      `/events/sources/${id}/events/${encodeURIComponent(eventId)}`,
      { signal },
    );
  }

  async deleteOne(id: string, eventId: string) {
    const result = await this.api.request<unknown>(
      `/events/sources/${id}/events/${encodeURIComponent(eventId)}`,
      { method: "DELETE" },
    );
    if (result === undefined) return;
    if (!isArchiveDeleteReceipt(result) || result.source_identity !== id)
      throw new ApiError(200, "invalid_response");
    return this.waitForDeletion(id, result);
  }

  async checkDeletion(id: string, operationId: string) {
    return this.waitForDeletion(id, {
      operation_id: operationId,
      source_identity: id,
      status: "pending",
      failure_code: null,
    });
  }

  private async waitForDeletion(id: string, initial: ArchiveDeleteReceipt) {
    let receipt = initial;
    for (let attempt = 0; attempt < 30; attempt++) {
      if (receipt.status === "completed") return;
      if (receipt.status === "failed")
        throw new ApiError(503, "archive_deletion_failed", null, null, {
          operation_id: receipt.operation_id,
          failure_code: receipt.failure_code,
        });
      await new Promise((resolve) => setTimeout(resolve, 500));
      let next: unknown;
      try {
        next = await this.api.request<unknown>(
          `/events/sources/${id}/deletions/${encodeURIComponent(receipt.operation_id)}`,
        );
      } catch (error) {
        if (error instanceof ApiError)
          throw new ApiError(
            error.status,
            error.code,
            error.requestId,
            error.serverMessage,
            { operation_id: receipt.operation_id, cause: error.details },
          );
        throw new ApiError(0, "network_error", null, null, {
          operation_id: receipt.operation_id,
        });
      }
      if (
        !isArchiveDeleteReceipt(next) ||
        next.operation_id !== receipt.operation_id ||
        next.source_identity !== id
      )
        throw new ApiError(200, "invalid_response", null, null, {
          operation_id: receipt.operation_id,
        });
      receipt = next;
    }
    throw new ApiError(202, "archive_deletion_pending", null, null, {
      operation_id: receipt.operation_id,
    });
  }

  async deleteMany(scope: DeleteScope) {
    const result = (await jsonRequest(
      this.api,
      "POST",
      "/parsed-logs/actions/delete",
      scope,
    )) as unknown;
    if (
      !result ||
      typeof result !== "object" ||
      !("deleted_count" in result) ||
      typeof result.deleted_count !== "number" ||
      !Number.isSafeInteger(result.deleted_count) ||
      result.deleted_count < 0
    )
      throw new ApiError(200, "invalid_response");
    return result as { deleted_count: number };
  }
}
