import type { ApiClient } from "./client";

export type FindingKind = "general" | "entity";
export type FindingFilters = {
  kind?: FindingKind;
  timestamp_from: string;
  timestamp_to: string;
  detector_ids?: string[];
  grade_min?: string;
  grade_max?: string;
  confidence_min?: string;
  confidence_max?: string;
};

export type TimeBasis =
  | "event_time"
  | "availability_at"
  | "backend_processed_at_historical";
export type FindingDetector = {
  detector_id: string;
  detector_name: string | null;
};
export type FindingRow = FindingDetector & {
  kind?: FindingKind;
  entity_key?: string | null;
  entity_field?: string | null;
  entity_value_json?: string | null;
  entity_value_type?: string | null;
  id: string;
  source_name: string | null;
  window_start: string | null;
  window_end: string | null;
  time_basis: TimeBasis;
  grade: number | null;
  confidence: number | null;
  late: boolean;
  accelerated_used: boolean;
  top_contributions?: { key: string; name: string; share: number }[];
};
export type Track = FindingDetector & {
  kind: FindingKind;
  warmup_start: string | null;
  warmup_end: string | null;
  available: [string, string][];
  cleared: [string, string][];
};
export type FindingOverview = {
  windows: number;
  events: number | null;
  counts: number[];
  tracks: Track[];
};
export type FindingPage = {
  overview?: FindingOverview | null;
  items: FindingRow[];
  total: number;
  offset: number;
  limit: number;
};
export type FindingLocation = { offset: number; anchorId?: string };
export type FindingFeature = {
  key: string;
  name: string;
  model_input?: string | null;
  expected_origin?: string | null;
  actual: string | null;
  expected: string | null;
  attribution: number | null;
  attribution_reason?: "rcf_small_negative_sum" | null;
};
type Norm = {
  median: string[];
  mad: string[];
  scale: string[];
  period_start_utc: string;
  period_end_utc: string;
};
export type FindingStatistics = {
  status: "complete" | "partial" | "unavailable" | "empty";
  deleted: boolean;
  count: number | null;
  per_minute: number | null;
  counts: number[];
  frequent: { field: string; value: string; count: number }[];
};
export type FindingCard = FindingRow & {
  event_count?: number | null;
  completeness?: string | null;
  quality_reason?: string | null;
  original_features?: FindingFeature[];
  initial_norm?: Norm | null;
  current_norm_before?: Norm | null;
  timezone?: string | null;
  midpoint_utc?: string | null;
  zeroed_features?: string[];
  aggregate_name: string | null;
  source_id: string | null;
  event_range: Pick<FindingFilters, "timestamp_from" | "timestamp_to"> | null;
  event_range_reason: "empty_window" | "unavailable" | "unrepresentable" | null;
  aggregation_started_at: string | null;
  aggregation_completed_at: string | null;
  evaluation_started_at: string | null;
  evaluation_completed_at: string | null;
  expected_origin: "aws_rcf" | "preceding_median" | null;
  features: FindingFeature[];
};

export class FindingsApi {
  constructor(private api: ApiClient) {}

  page(
    filters: FindingFilters,
    limit: number,
    location: FindingLocation,
    signal: AbortSignal,
  ) {
    return this.readPage("/findings", filters, limit, location, signal);
  }

  timeline(
    filters: FindingFilters,
    limit: number,
    location: FindingLocation,
    signal: AbortSignal,
  ) {
    return this.readPage(
      "/findings/timeline",
      filters,
      limit,
      location,
      signal,
    );
  }

  private readPage(
    path: string,
    filters: FindingFilters,
    limit: number,
    { offset, anchorId }: FindingLocation,
    signal: AbortSignal,
  ) {
    const { detector_ids: detectorIds, ...scalars } = filters;
    const query = new URLSearchParams({
      ...scalars,
      limit: String(limit),
      offset: String(offset),
    });
    for (const id of detectorIds ?? []) query.append("detector_ids", id);
    if (anchorId) query.set("anchor_id", anchorId);
    return this.api.request<FindingPage>(`${path}?${query}`, { signal });
  }

  detectors(signal: AbortSignal) {
    return this.api.request<FindingDetector[]>("/findings/detectors", {
      signal,
    });
  }

  statistics(id: string, signal: AbortSignal) {
    return this.api.request<FindingStatistics>(`/findings/${id}/statistics`, {
      signal,
    });
  }

  card(id: string, signal: AbortSignal) {
    return this.api.request<FindingCard>(`/findings/${id}`, { signal });
  }
}
