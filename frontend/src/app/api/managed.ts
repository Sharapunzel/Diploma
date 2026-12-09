import type { ApiClient } from "./client";

export type ManagedAgent = {
  agent_id: string;
  name: string;
  host_name: string | null;
  os_kind: "linux" | "windows";
  registered: boolean;
  revoked: boolean;
  deleted: boolean;
  revoke_pending: boolean;
  desired_revision: number;
  applied_revision: number;
  terminal_revision: number;
  last_seen_at: string | null;
  observations: Record<string, unknown>;
  endpoint?: {
    desired: {
      server: string;
      trust: "system" | "custom_ca";
      ca_sha256: string | null;
    } | null;
    applied: {
      server: string;
      trust: "system" | "custom_ca";
      ca_sha256: string | null;
    } | null;
    command: {
      state: string;
      revision: number;
      transition_at: string | null;
      reason: string | null;
    } | null;
  };
  inputs?: ManagedInput[];
  access_rotation?: {
    operation_id: string;
    state: "pending" | "partial" | "failed" | "applied" | "revoked";
    ingest: string;
    control: string;
  } | null;
};

export type ManagedSourceLink = {
  source_id: string;
  agent: ManagedAgent;
  input: ManagedInput;
};

export type InputSettings = {
  kind: "file" | "glob" | "journald" | "winevtlog";
  selector: string;
  read_from_head: boolean;
  refresh_interval?: number;
  rotate_wait?: number;
  interval_sec?: number;
};

export type ManagedInput = {
  input_id: string;
  agent_id: string;
  source_id: string | null;
  draft_id: string;
  desired_revision: number;
  applied_revision: number;
  desired_settings: InputSettings;
  applied_settings: InputSettings | Record<string, never>;
  sample_run_id: string | null;
  sample_ready: boolean;
  frozen: boolean;
  state: string;
  command?: {
    state: string;
    kind: string;
    revision: number;
    transition_at: string | null;
    reason: string | null;
  } | null;
  warning: string | null;
  drain_warning: string | null;
  uncertain_delivery_risk_accepted_at: string | null;
  samples?: {
    timestamp: string;
    log: string;
    delivery_id: string;
    ordinal: number | null;
  }[];
  sample_result?: {
    draft_id: string;
    sample_run_id: string;
    state: string;
    reason: string | null;
    count: number | null;
    matches: string[];
    matches_truncated: boolean;
  } | null;
};

export type Evidence<T = unknown> = {
  state: "known" | "stale" | "unknown" | "error";
  value: T | null;
  observed_at: string | null;
  received_at: string | null;
  reason: string | null;
  action: string | null;
};

export type SourceTelemetry = {
  source_id: string;
  agent_id: string;
  normalizer_id: string | null;
  measured_at: string | null;
  agent: Evidence<Record<string, unknown>>;
  pending: Evidence<number>;
  processing: Evidence<Record<string, unknown>>;
  storage: Evidence<Record<string, unknown>>;
  history: {
    applicability: "applicable" | "not_applicable";
    code: "waiting" | "processing" | "complete" | "unconfirmed" | null;
    reason: string | null;
    initial_boundary: {
      state: string;
      reason: string | null;
      files: { path: string; size: number }[];
    } | null;
    files: {
      path: string;
      initial_size: number;
      read_offset: number | null;
      confirmed_delivery_offset: number | null;
      processed_offset: number | null;
    }[];
  };
  input_state: string;
  input_warning: string | null;
  drain_warning: string | null;
  desired_agent_revision: number;
  applied_agent_revision: number;
  desired_input_revision: number;
  applied_input_revision: number;
  agent_report_stale_after_seconds: number;
  last_read_progress_at: string | null;
  last_delivery_received_at: string | null;
  command: {
    state: string;
    kind: string;
    transition_at: string | null;
    reason: string | null;
  } | null;
};

export type TelemetrySeries = {
  source_id: string;
  granularity: "minute" | "hour";
  interval_seconds: number;
  points: Record<string, unknown>[];
  next_cursor: string | null;
};

export type SourceLiveUpdate = {
  telemetry: SourceTelemetry;
  minute_point: Record<string, unknown> | null;
  hour_point: Record<string, unknown> | null;
};

export type AgentTelemetry = {
  agent_id: string;
  name: string | null;
  host_name: string | null;
  os_kind: string | null;
  last_report_received_at: string | null;
  service: Evidence<string>;
  sources: SourceTelemetry[];
  total_inputs: number;
  limit: number;
  offset: number;
  desired_revision: number;
  applied_revision: number;
  command: SourceTelemetry["command"];
};

export type AgentSummary = {
  total: number;
  confirmed_running: number;
  confirmed_stopped_or_faulted: number;
  unknown: number;
  report_stale_after_seconds: number;
  measured_at: string;
};

export type NormalizerTelemetry = {
  normalizer_id: string;
  source_id: string;
  processing_state: Evidence["state"];
  totals: Record<string, number>;
  last_result_at: string | null;
  errors: Record<string, number>;
  interval_results: Record<string, number>;
  interval_seconds: number;
  measured_at: string | null;
};

export class ManagedApi {
  constructor(private api: ApiClient) {}

  private request<T>(
    path: string,
    method = "GET",
    body?: unknown,
    signal?: AbortSignal,
    extraHeaders?: Record<string, string>,
  ) {
    return this.api.request<T>(path, {
      method,
      headers: {
        ...(body === undefined ? {} : { "Content-Type": "application/json" }),
        ...extraHeaders,
      },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal,
      cache: "no-store",
    });
  }

  agents(signal?: AbortSignal) {
    return this.request<ManagedAgent[]>(
      "/managed-agents",
      "GET",
      undefined,
      signal,
    );
  }
  agent(id: string, signal?: AbortSignal) {
    return this.request<ManagedAgent>(
      `/managed-agents/${id}`,
      "GET",
      undefined,
      signal,
    );
  }
  sourceLinks(ids: string[], signal?: AbortSignal) {
    if (!ids.length) return Promise.resolve([] as ManagedSourceLink[]);
    const query = new URLSearchParams();
    ids.forEach((id) => query.append("source_id", id));
    return this.request<ManagedSourceLink[]>(
      `/managed-agents/source-links?${query}`,
      "GET",
      undefined,
      signal,
    );
  }
  createAgent(
    name: string,
    os_kind: "linux" | "windows",
    idempotencyKey: string,
  ) {
    return this.request<{
      agent_id: string;
      registration_code: string;
      expires_at: string;
    }>("/managed-agents", "POST", { name, os_kind }, undefined, {
      "Idempotency-Key": idempotencyKey,
    });
  }
  renameAgent(id: string, name: string) {
    return this.request<ManagedAgent>(`/managed-agents/${id}`, "PATCH", {
      name,
    });
  }
  endpoint(id: string, server: string, ca_pem: string | null) {
    return this.request<ManagedAgent>(
      `/managed-agents/${id}/endpoint`,
      "PATCH",
      { server, ca_pem },
    );
  }
  input(id: string, signal?: AbortSignal) {
    return this.request<ManagedInput>(
      `/managed-agents/inputs/${id}`,
      "GET",
      undefined,
      signal,
    );
  }
  createInput(agentId: string, settings: InputSettings) {
    return this.request<ManagedInput>(
      `/managed-agents/${agentId}/inputs`,
      "POST",
      settings,
    );
  }
  updateInput(id: string, settings: InputSettings) {
    return this.request<ManagedInput>(
      `/managed-agents/inputs/${id}`,
      "PATCH",
      settings,
    );
  }
  sample(id: string) {
    return this.request<{ sample_run_id: string; status: string }>(
      `/managed-agents/inputs/${id}/sample`,
      "POST",
    );
  }
  activate(
    id: string,
    name: string,
    description: string | null,
    normalizer_id: string,
  ) {
    return this.request<{ source_id: string; status: string }>(
      `/managed-agents/inputs/${id}/activate`,
      "POST",
      { name, description, normalizer_id },
    );
  }
  source(id: string, signal?: AbortSignal) {
    return this.request<{
      source_id: string;
      name: string;
      description: string | null;
      normalizer_id: string | null;
      state: string;
      warning: string | null;
    }>(`/managed-agents/inputs/${id}/source`, "GET", undefined, signal);
  }
  updateSource(
    id: string,
    data: { name?: string; description?: string | null },
  ) {
    return this.request(`/managed-agents/inputs/${id}/source`, "PATCH", data);
  }
  setNormalizer(id: string, normalizer_id: string | null) {
    return this.request(
      `/managed-agents/inputs/${id}/source/normalizer`,
      "PATCH",
      { normalizer_id },
    );
  }
  inputAction(id: string, action: "stop" | "resume" | "remove" | "cancel") {
    return this.request<ManagedInput>(
      `/managed-agents/inputs/${id}/${action}`,
      "POST",
    );
  }
  acceptUnconfirmedDelivery(id: string) {
    return this.request<ManagedInput>(
      `/managed-agents/inputs/${id}/accept-unconfirmed-delivery`,
      "POST",
    );
  }
  agentAction(id: string, action: "stop" | "revoke") {
    return this.request<{ source_ids: string[]; status: string }>(
      `/managed-agents/${id}/${action}`,
      "POST",
    );
  }
  deleteAgent(id: string) {
    return this.request<{ agent_id: string; status: string }>(
      `/managed-agents/${id}`,
      "DELETE",
    );
  }
  rotateAccess(id: string, operationId: string, retry = false) {
    return this.request<NonNullable<ManagedAgent["access_rotation"]>>(
      `/managed-agents/${id}/rotate-access`,
      "POST",
      { operation_id: operationId, retry },
    );
  }
  rotate(id: string, kind: "control_secret" | "ingest_secret") {
    return this.request<{ command_id: string; status: string }>(
      `/managed-agents/${id}/rotate/${kind}`,
      "POST",
    );
  }
  sourceTelemetry(id: string, signal?: AbortSignal) {
    return this.request<SourceTelemetry>(
      `/ingest-telemetry/sources/${id}`,
      "GET",
      undefined,
      signal,
    );
  }
  sourceStreamUrl(id: string) {
    return `/api/v1/ingest-telemetry/sources/${encodeURIComponent(id)}/stream`;
  }
  agentTelemetry(id: string, signal?: AbortSignal, offset = 0) {
    return this.request<AgentTelemetry>(
      `/ingest-telemetry/agents/${id}?limit=50&offset=${offset}`,
      "GET",
      undefined,
      signal,
    );
  }
  summary(signal?: AbortSignal) {
    return this.request<AgentSummary>(
      "/ingest-telemetry/agents/summary",
      "GET",
      undefined,
      signal,
    );
  }
  normalizerTelemetry(id: string, sourceId: string, signal?: AbortSignal) {
    return this.request<NormalizerTelemetry>(
      `/ingest-telemetry/normalizers/${id}?source_id=${sourceId}`,
      "GET",
      undefined,
      signal,
    );
  }
  series(
    id: string,
    start: string,
    end: string,
    granularity: "minute" | "hour",
    after?: string,
    signal?: AbortSignal,
  ) {
    const query = new URLSearchParams({
      start,
      end,
      granularity,
      limit: "500",
    });
    if (after) query.set("after", after);
    return this.request<TelemetrySeries>(
      `/ingest-telemetry/sources/${id}/series?${query}`,
      "GET",
      undefined,
      signal,
    );
  }
}
