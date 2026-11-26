import { ApiClient, ApiError } from "./client";
import {
  exact,
  isLosslessNumber,
  object,
  parseAggregate,
  printAggregate,
  safeInteger,
  type Json,
  type JsonObject,
} from "./aggregateJson";

export const executionStates = [
  "created",
  "requested",
  "starting",
  "running",
  "stopped",
  "failed",
  "terminated",
] as const;
export type ExecutionState = (typeof executionStates)[number];
export type ModelState = "waiting" | "warming" | "ready" | "error" | "stopped";
export const adaptationModes = ["adaptive", "fixed"] as const;
export const adaptationSpeeds = ["slow", "standard", "fast"] as const;
export type AdaptationMode = (typeof adaptationModes)[number];
export type AdaptationSpeed = (typeof adaptationSpeeds)[number];
export type Reason = { code: string; message: string; factor: string | null };
export type DetectorWindow = {
  index: Json;
  kind: "evaluated" | "skipped";
  reason: Reason | null;
  start_utc: string;
  end_utc: string;
  scheduled_at: string;
  aggregation_started_at: string | null;
  aggregation_completed_at: string | null;
  evaluation_started_at: string | null;
  evaluation_completed_at: string | null;
  late: boolean;
  time_basis:
    | "event_time"
    | "availability_at"
    | "backend_processed_at_historical";
  origin: "initial_history" | "online" | "legacy" | "intentional_archive";
  close_not_before_at: string | null;
  completeness_reason?: string | null;
  zeroed_features?: string[];
};
export type DetectorSummary = {
  id: string;
  name: string;
  aggregate_id: string;
  aggregate_name: string;
  aggregate_state: "active" | "archived" | "deleted";
  aggregate_semantic_basis: "event_time" | "availability_v1";
  aggregate_execution_mode: "current" | "retired";
  aggregate_paused: boolean;
  source_id: string;
  source_name: string;
  created_at: string;
  execution_state: ExecutionState;
  model_state: ModelState;
  accelerated: boolean;
  accelerated_used: boolean;
  reason: Reason | null;
  last_consumed: DetectorWindow | null;
  last_evaluated: DetectorWindow | null;
  backlog: Json;
  lag_seconds: Json;
};
export type Warmup = {
  warnings?: HistoryWarning[];
  zeroed_windows?: Json;
  cutoff: string;
  step_seconds: Json;
  required_windows: Json;
  planned_windows: Json;
  materialized_windows: Json;
  feature_valid_windows: Json;
  eligible_windows: Json;
  ineligible_windows: Json;
  materialized_coverage_seconds: Json;
  eligible_coverage_seconds: Json;
  readiness: ModelState;
  reason: Reason | null;
  status: "preparing" | "prepared" | "waiting" | "ready";
};
export type DetectorCard = DetectorSummary & {
  include_empty_windows?: boolean;
  allow_empty_incomplete?: boolean;
  allow_warmup_gaps?: boolean;
  history_mode?: HistoryMode;
  history_start_utc?: string | null;
  history_end_utc?: string | null;
  evaluation_mode?: EvaluationMode | "legacy";
  evaluation_start_utc?: string | null;
  first_evaluation_start_utc?: string | null;
  config: {
    dimensions: Json;
    trees: Json;
    sample_size: Json;
    output_after: Json;
    seed: Json;
    adaptation_mode?: AdaptationMode;
    adaptation_speed?: AdaptationSpeed;
    time_decay?: Json;
  };
  feature_keys: string[];
  feature_names: string[];
  anchor_utc: string;
  duration_seconds: Json;
  step_seconds: Json;
  revision: Json;
  execution_generation: Json;
  start_request_id: string | null;
  start_requested_at: string | null;
  execution_started_at: string | null;
  stopped_at: string | null;
  updated_at: string;
  last_failure: {
    reason: Reason;
    at: string;
    start_request_id: string | null;
  } | null;
  warmup: Warmup | null;
  recovery: {
    reason: "crash_recovery" | "manual_resume" | "aggregate_resume";
    first_index: Json;
    last_index: Json;
    started_at: string;
  } | null;
  next_scheduled_at: string | null;
  next_close_not_before_at: string | null;
  waiting_for_point: boolean | null;
};
export type Action = "create" | "start" | "stop";
export type Receipt = {
  operation_id: string;
  detector_id: string;
  action: Action;
  recorded_at: string;
  execution_generation: Json;
  start_request_id: string | null;
};
export type DetectorPage = {
  items: DetectorSummary[];
  total: number;
  limit: number;
  offset: number;
};
export type DetectorActivityPeriod = {
  timestamp_from: string;
  timestamp_to: string;
};
export type DetectorActivityWindow = {
  index: number;
  start_utc: string;
  end_utc: string;
  kind: "evaluated" | "skipped" | "unavailable";
  actual: string | null;
  expected: string | null;
  expected_origin: "actual" | "aws_rcf" | "preceding_median" | null;
  confidence: number | null;
  anomalous: boolean;
  zeroed: boolean;
  empty_window?: boolean;
  finding_id?: string | null;
  reason: string | null;
};
export type DetectorActivityPage = {
  feature: string;
  features: { key: string; name: string }[];
  items: DetectorActivityWindow[];
  next_before: string | null;
};
export type HistoryMode = "automatic" | "manual";
export type EvaluationMode = "after_warmup" | "now" | "custom";
export type HistoryInput = {
  aggregate_id: string;
  accelerated: boolean;
  include_empty_windows: boolean;
  allow_empty_incomplete: boolean;
  allow_warmup_gaps: boolean;
  step_seconds: Json;
  config: { trees: Json; sample_size: Json; output_after: Json; seed: Json };
  history_mode: HistoryMode;
  history_start_utc: string | null;
  history_end_utc: string | null;
  evaluation_mode: EvaluationMode;
  evaluation_start_utc: string | null;
};
export type DetectorInput = HistoryInput & {
  name: string;
  config: {
    adaptation_mode?: AdaptationMode;
    adaptation_speed?: AdaptationSpeed;
  };
};
export type HistoryRange = { start_utc: string; end_utc: string };
export type HistoryWarning = HistoryRange & { reasons: string[] };
export type HistoryExclusion = HistoryRange & {
  reason: Reason;
  feature: string | null;
};
export type HistoryCheck = {
  status: "suitable" | "unsuitable";
  reason: Reason | null;
  evaluation_reason: Reason | null;
  checked_at: string;
  anchor_utc: string;
  duration_seconds: number;
  step_seconds: number;
  required_windows: number;
  checked: HistoryRange | null;
  planned: HistoryRange | null;
  required: HistoryRange | null;
  available: HistoryRange[];
  available_truncated: boolean;
  coverage_ok: boolean;
  first_evaluation_start_utc: string | null;
  affected_window: HistoryRange | null;
  affected_feature: string | null;
  warnings?: HistoryWarning[];
  selected?: HistoryRange[];
  exclusions?: HistoryExclusion[];
  eligible_windows?: number;
  eligible_coverage_seconds?: number;
  required_coverage_seconds?: number;
  zeroed_windows?: number;
};

function invalid(): never {
  throw new ApiError(200, "invalid_response");
}
function record(v: unknown): JsonObject {
  if (!object(v)) invalid();
  return v;
}
function str(v: unknown) {
  if (typeof v !== "string") invalid();
}
function uuid(v: unknown) {
  if (
    typeof v !== "string" ||
    !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(v)
  )
    invalid();
}
function nullable(v: unknown, check: (v: unknown) => void) {
  if (v !== null) check(v);
}
function date(v: unknown) {
  if (
    typeof v !== "string" ||
    !/(Z|[+-]\d\d:\d\d)$/.test(v) ||
    !Number.isFinite(Date.parse(v))
  )
    invalid();
}
function bool(v: unknown) {
  if (typeof v !== "boolean") invalid();
}
function member(v: unknown, values: readonly string[]) {
  if (typeof v !== "string" || !values.includes(v)) invalid();
}
function integer(v: unknown, minimum?: bigint) {
  if (
    !(
      isLosslessNumber(v) ||
      (typeof v === "number" && Number.isSafeInteger(v))
    ) ||
    !/^-?\d+$/.test(exact(v))
  )
    invalid();
  if (minimum !== undefined && BigInt(exact(v)) < minimum) invalid();
}
function number(v: unknown) {
  if (
    !(isLosslessNumber(v) || typeof v === "number") ||
    !Number.isFinite(Number(exact(v))) ||
    Number(exact(v)) < 0
  )
    invalid();
}
function reason(v: unknown) {
  const r = record(v);
  str(r.code);
  str(r.message);
  nullable(r.factor, str);
}
const models = ["waiting", "warming", "ready", "error", "stopped"];
function windowDto(v: unknown) {
  const r = record(v);
  integer(r.index);
  member(r.kind, ["evaluated", "skipped"]);
  nullable(r.reason, reason);
  for (const k of ["start_utc", "end_utc", "scheduled_at"]) date(r[k]);
  for (const k of [
    "aggregation_started_at",
    "aggregation_completed_at",
    "evaluation_started_at",
    "evaluation_completed_at",
  ])
    nullable(r[k], date);
  bool(r.late);
  member(r.time_basis, [
    "event_time",
    "availability_at",
    "backend_processed_at_historical",
  ]);
  member(r.origin, [
    "initial_history",
    "online",
    "legacy",
    "intentional_archive",
  ]);
  nullable(r.close_not_before_at, date);
  if (r.completeness_reason !== undefined) nullable(r.completeness_reason, str);
  if (r.zeroed_features !== undefined) {
    if (!Array.isArray(r.zeroed_features)) invalid();
    r.zeroed_features.forEach(str);
  }
}
function warnings(v: unknown) {
  if (!Array.isArray(v) || v.length > 4096) invalid();
  for (const value of v) {
    const item = record(value);
    date(item.start_utc);
    date(item.end_utc);
    if (
      Date.parse(item.start_utc as string) >=
        Date.parse(item.end_utc as string) ||
      !Array.isArray(item.reasons) ||
      !item.reasons.length
    )
      invalid();
    item.reasons.forEach(str);
  }
}
function summary(v: unknown) {
  const r = record(v);
  for (const k of ["id", "aggregate_id", "source_id"]) uuid(r[k]);
  for (const k of ["name", "aggregate_name", "source_name"]) str(r[k]);
  date(r.created_at);
  member(r.execution_state, executionStates);
  member(r.model_state, models);
  member(r.aggregate_state, ["active", "archived", "deleted"]);
  member(r.aggregate_semantic_basis, ["event_time", "availability_v1"]);
  member(r.aggregate_execution_mode, ["current", "retired"]);
  bool(r.aggregate_paused);
  bool(r.accelerated);
  bool(r.accelerated_used);
  nullable(r.reason, reason);
  nullable(r.last_consumed, windowDto);
  nullable(r.last_evaluated, windowDto);
  nullable(r.backlog, (v) => integer(v, 0n));
  nullable(r.lag_seconds, number);
}
export function decodeCard(body: string, id: string): DetectorCard {
  const r = record(parseAggregate(body));
  summary(r);
  if ((r.id as string).toLowerCase() !== id.toLowerCase()) invalid();
  const c = record(r.config);
  for (const k of ["dimensions", "trees", "sample_size", "output_after"])
    integer(c[k], 1n);
  if (
    BigInt(exact(c.sample_size)) < 2n ||
    BigInt(exact(c.output_after)) < BigInt(exact(c.sample_size))
  )
    invalid();
  integer(c.seed);
  if (c.adaptation_mode !== undefined)
    member(c.adaptation_mode, adaptationModes);
  if (c.adaptation_speed !== undefined)
    member(c.adaptation_speed, adaptationSpeeds);
  if (c.time_decay !== undefined) {
    number(c.time_decay);
    if (Number(exact(c.time_decay)) === 0) invalid();
  }
  if (
    BigInt(exact(c.seed)) < -(2n ** 63n) ||
    BigInt(exact(c.seed)) > 2n ** 63n - 1n
  )
    invalid();
  for (const k of ["feature_keys", "feature_names"])
    if (
      !Array.isArray(r[k]) ||
      !(r[k] as Json[]).every((v) => typeof v === "string") ||
      BigInt((r[k] as Json[]).length) !== BigInt(exact(c.dimensions))
    )
      invalid();
  date(r.anchor_utc);
  date(r.updated_at);
  if (r.history_mode !== undefined)
    member(r.history_mode, ["automatic", "manual"]);
  for (const key of [
    "include_empty_windows",
    "allow_empty_incomplete",
    "allow_warmup_gaps",
  ])
    if (r[key] !== undefined) bool(r[key]);
  if (r.evaluation_mode !== undefined)
    member(r.evaluation_mode, ["legacy", "after_warmup", "now", "custom"]);
  for (const k of [
    "history_start_utc",
    "history_end_utc",
    "evaluation_start_utc",
    "first_evaluation_start_utc",
  ])
    if (r[k] !== undefined) nullable(r[k], date);
  for (const k of ["duration_seconds", "step_seconds"]) integer(r[k], 1n);
  if (
    BigInt(exact(r.duration_seconds)) > 604800n ||
    BigInt(exact(r.step_seconds)) > BigInt(exact(r.duration_seconds))
  )
    invalid();
  for (const k of ["revision", "execution_generation"]) integer(r[k], 0n);
  nullable(r.start_request_id, uuid);
  for (const k of [
    "start_requested_at",
    "execution_started_at",
    "stopped_at",
    "next_scheduled_at",
    "next_close_not_before_at",
  ])
    nullable(r[k], date);
  nullable(r.waiting_for_point, bool);
  nullable(r.last_failure, (v) => {
    const f = record(v);
    reason(f.reason);
    date(f.at);
    nullable(f.start_request_id, uuid);
  });
  nullable(r.recovery, (v) => {
    const f = record(v);
    member(f.reason, ["crash_recovery", "manual_resume", "aggregate_resume"]);
    integer(f.first_index);
    integer(f.last_index);
    date(f.started_at);
  });
  nullable(r.warmup, (v) => {
    const w = record(v);
    date(w.cutoff);
    for (const k of [
      "step_seconds",
      "required_windows",
      "planned_windows",
      "materialized_windows",
      "feature_valid_windows",
      "eligible_windows",
      "ineligible_windows",
    ])
      integer(w[k], 0n);
    for (const k of [
      "materialized_coverage_seconds",
      "eligible_coverage_seconds",
    ])
      number(w[k]);
    member(w.readiness, models);
    member(w.status, ["preparing", "prepared", "waiting", "ready"]);
    nullable(w.reason, reason);
    if (w.warnings !== undefined) warnings(w.warnings);
    if (w.zeroed_windows !== undefined && safeInteger(w.zeroed_windows) < 0)
      invalid();
  });
  return r as unknown as DetectorCard;
}
export function decodePage(body: string): DetectorPage {
  const r = record(parseAggregate(body));
  if (!Array.isArray(r.items)) invalid();
  r.items.forEach(summary);
  const total = safeInteger(r.total),
    limit = safeInteger(r.limit),
    offset = safeInteger(r.offset);
  if (
    total < 0 ||
    limit < 1 ||
    limit > 100 ||
    offset < 0 ||
    offset > 100000 ||
    r.items.length > limit
  )
    invalid();
  return {
    items: r.items as unknown as DetectorSummary[],
    total,
    limit,
    offset,
  };
}
export function decodeHistoryCheck(body: string): HistoryCheck {
  const result = record(parseAggregate(body));
  const range = (value: unknown) => {
    const r = record(value);
    date(r.start_utc);
    date(r.end_utc);
    if (Date.parse(r.start_utc as string) > Date.parse(r.end_utc as string))
      invalid();
  };
  member(result.status, ["suitable", "unsuitable"]);
  nullable(result.reason, reason);
  nullable(result.evaluation_reason, reason);
  if ((result.status === "suitable") !== (result.reason === null)) invalid();
  date(result.checked_at);
  date(result.anchor_utc);
  nullable(result.first_evaluation_start_utc, date);
  nullable(result.affected_feature, str);
  if (result.warnings !== undefined) warnings(result.warnings);
  for (const key of ["checked", "planned", "required", "affected_window"])
    nullable(result[key], range);
  bool(result.coverage_ok);
  bool(result.available_truncated);
  if (!Array.isArray(result.available)) invalid();
  result.available.forEach(range);
  if (result.selected !== undefined) {
    if (!Array.isArray(result.selected) || result.selected.length > 4096)
      invalid();
    result.selected.forEach(range);
  }
  if (result.exclusions !== undefined) {
    if (!Array.isArray(result.exclusions) || result.exclusions.length > 4097)
      invalid();
    result.exclusions.forEach((item) => {
      range(item);
      const exclusion = record(item);
      reason(exclusion.reason);
      nullable(exclusion.feature, str);
    });
  }
  const diagnostics: Partial<HistoryCheck> = {};
  for (const key of [
    "eligible_windows",
    "eligible_coverage_seconds",
    "required_coverage_seconds",
    "zeroed_windows",
  ] as const) {
    if (result[key] === undefined) continue;
    const value = safeInteger(result[key]);
    if (value < 0) invalid();
    diagnostics[key] = value;
  }
  const duration_seconds = safeInteger(result.duration_seconds);
  const step_seconds = safeInteger(result.step_seconds);
  const required_windows = safeInteger(result.required_windows);
  if (
    duration_seconds < 1 ||
    duration_seconds > 604800 ||
    step_seconds < 1 ||
    step_seconds > duration_seconds ||
    required_windows < 1
  )
    invalid();
  return {
    ...(result as unknown as HistoryCheck),
    ...diagnostics,
    duration_seconds,
    step_seconds,
    required_windows,
  };
}
export function decodeReceipt(
  body: string,
  action: Action,
  id?: string,
): Receipt {
  const r = record(parseAggregate(body));
  uuid(r.operation_id);
  uuid(r.detector_id);
  if (
    r.action !== action ||
    (id && (r.detector_id as string).toLowerCase() !== id.toLowerCase())
  )
    invalid();
  date(r.recorded_at);
  integer(r.execution_generation, 0n);
  nullable(r.start_request_id, uuid);
  return r as unknown as Receipt;
}

function decodeActivity(
  body: string,
  requested: string | null,
): DetectorActivityPage {
  const r = record(parseAggregate(body));
  str(r.feature);
  nullable(r.next_before, (cursor) => {
    if (typeof cursor !== "string" || !/^\d{1,18}$/.test(cursor)) invalid();
  });
  if (
    !Array.isArray(r.features) ||
    !Array.isArray(r.items) ||
    r.items.length > 250
  )
    invalid();
  const features = r.features.map((item) => {
    const option = record(item);
    str(option.key);
    str(option.name);
    return option as DetectorActivityPage["features"][number];
  });
  if (
    (requested !== null && requested !== r.feature) ||
    !features.some((option) => option.key === r.feature)
  )
    invalid();
  const items = r.items.map((item) => {
    const window = record(item);
    const index = safeInteger(window.index);
    date(window.start_utc);
    date(window.end_utc);
    member(window.kind, ["evaluated", "skipped", "unavailable"]);
    nullable(window.actual, str);
    nullable(window.expected, str);
    nullable(window.expected_origin, (value) =>
      member(value, ["actual", "aws_rcf", "preceding_median"]),
    );
    nullable(window.reason, str);
    bool(window.anomalous);
    bool(window.zeroed);
    if (window.empty_window !== undefined) bool(window.empty_window);
    if (window.finding_id !== undefined) nullable(window.finding_id, uuid);
    const confidence =
      window.confidence === null ? null : Number(exact(window.confidence));
    if (
      index < 0 ||
      (confidence !== null &&
        (!Number.isFinite(confidence) || confidence < 0 || confidence > 1))
    )
      invalid();
    return { ...window, index, confidence } as DetectorActivityWindow;
  });
  return {
    feature: r.feature,
    features,
    items,
    next_before: r.next_before,
  } as DetectorActivityPage;
}

export class DetectorsApi {
  constructor(private client: ApiClient) {}
  list(
    params: {
      limit: number;
      offset: number;
      aggregate_id?: string;
      execution_state?: string;
      name?: string;
    },
    signal?: AbortSignal,
  ) {
    return this.client.request<DetectorPage>(
      `/detectors?${new URLSearchParams(Object.entries(params).map(([k, v]) => [k, String(v)]))}`,
      {
        signal,
        decodeResponse: (body) => {
          const page = decodePage(body);
          if (page.limit !== params.limit || page.offset !== params.offset)
            invalid();
          return page;
        },
      },
    );
  }
  card(id: string, signal?: AbortSignal) {
    return this.client.request<DetectorCard>(
      `/detectors/${encodeURIComponent(id)}`,
      { signal, decodeResponse: (body) => decodeCard(body, id) },
    );
  }
  activity(
    id: string,
    period: DetectorActivityPeriod,
    feature: string | null,
    before: string | null,
    signal: AbortSignal,
    focusAt?: string,
  ) {
    const query = new URLSearchParams(period);
    if (feature !== null) query.set("feature", feature);
    if (before !== null) query.set("before", before);
    if (focusAt !== undefined) query.set("focus_at", focusAt);
    return this.client.request<DetectorActivityPage>(
      `/detectors/${encodeURIComponent(id)}/activity?${query}`,
      { signal, decodeResponse: (body) => decodeActivity(body, feature) },
    );
  }
  remove(id: string, signal?: AbortSignal) {
    return this.client.request<void>(`/detectors/${encodeURIComponent(id)}`, {
      method: "DELETE",
      signal,
      decodeResponse: (body) => {
        if (body !== "") invalid();
      },
    });
  }
  history(body: HistoryInput, signal?: AbortSignal) {
    return this.client.request<HistoryCheck>("/detectors/history-check", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: printAggregate(body),
      signal,
      decodeResponse: decodeHistoryCheck,
    });
  }
  command(
    action: Action,
    id: string | null,
    body: DetectorInput | Record<string, never>,
    key: string,
    signal?: AbortSignal,
  ) {
    return this.client.request<Receipt>(
      action === "create"
        ? "/detectors"
        : `/detectors/${encodeURIComponent(id!)}/${action}`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json", "Idempotency-Key": key },
        body: printAggregate(body),
        signal,
        decodeResponse: (text) => decodeReceipt(text, action, id ?? undefined),
      },
    );
  }
}
