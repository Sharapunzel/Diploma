import { expect, test } from "@playwright/test";
import { join } from "node:path";

const sourceId = "00000000-0000-4000-8000-000000000101";
const inputId = "00000000-0000-4000-8000-000000000102";
const agentId = "00000000-0000-4000-8000-000000000103";
const ruleId = "00000000-0000-4000-8000-000000000104";
const connectionId = "00000000-0000-4000-8000-000000000105";
const externalId = "00000000-0000-4000-8000-000000000106";
const oldDraftId = "00000000-0000-4000-8000-000000000108";
const newDraftId = "00000000-0000-4000-8000-000000000109";
const secondAgentId = "00000000-0000-4000-8000-000000000110";
const newRuleId = "00000000-0000-4000-8000-000000000111";
const newConnectionId = "00000000-0000-4000-8000-000000000112";
const now = "2026-12-01T10:00:00Z";
const sampleRule = {
  format_version: 1,
  variants: [
    {
      key: "event",
      priority: 10,
      when: { kind: "contains", value: "old sample" },
      blocks: [
        {
          key: "message",
          kind: "map_ecs",
          target: "message",
          source: { ref: "log" },
          required: true,
        },
      ],
    },
  ],
};
const userTemplate = {
  id: "00000000-0000-4000-8000-000000000116",
  name: "Пользовательская основа",
  description: "Проверочный шаблон",
  rule: sampleRule,
  created_by_user_id: null,
  created_at: now,
  updated_at: now,
};
const page = (items: unknown[]) => ({
  items,
  total: items.length,
  limit: 50,
  offset: 0,
});
const known = <T>(value: T) => ({
  state: "known",
  value,
  observed_at: now,
  received_at: now,
  reason: null,
  action: null,
});
const input = {
  input_id: inputId,
  agent_id: agentId,
  source_id: sourceId,
  draft_id: "00000000-0000-4000-8000-000000000107",
  sample_run_id: null,
  desired_revision: 2,
  applied_revision: 2,
  desired_settings: {
    kind: "file",
    selector: "/var/log/synthetic-very-long-source-name.log",
    read_from_head: true,
    refresh_interval: 1,
    rotate_wait: 5,
  },
  applied_settings: {
    kind: "file",
    selector: "/var/log/synthetic-very-long-source-name.log",
    read_from_head: true,
    refresh_interval: 1,
    rotate_wait: 5,
  },
  sample_ready: false,
  frozen: true,
  state: "active",
  warning: null,
  drain_warning: null,
};
const oldDraft = {
  ...input,
  input_id: oldDraftId,
  source_id: null,
  draft_id: "old-draft",
  state: "prepared",
  frozen: false,
  sample_run_id: "old-sample",
  sample_ready: true,
  samples: Array.from({ length: 60 }, (_, ordinal) => ({
    timestamp: now,
    log: `old sample ${ordinal + 1}`,
    ordinal,
    delivery_id: `old-delivery-${ordinal}`,
  })),
  sample_result: {
    draft_id: "old-draft",
    sample_run_id: "old-sample",
    state: "applied",
    reason: null,
    count: 60,
    matches: ["/var/log/old.log"],
    matches_truncated: false,
  },
  desired_settings: { ...input.desired_settings, selector: "/var/log/old.log" },
  applied_settings: { ...input.applied_settings, selector: "/var/log/old.log" },
};
const agent = {
  agent_id: agentId,
  name: "Синтетический агент с длинным именем для проверки переноса",
  host_name: "fixture-host",
  os_kind: "linux",
  registered: true,
  revoked: false,
  deleted: false,
  revoke_pending: false,
  desired_revision: 2,
  applied_revision: 1,
  terminal_revision: 2,
  last_seen_at: now,
  observations: {},
  inputs: [input],
  access_rotation: null,
  endpoint: {
    desired: {
      server: "https://next.example.test",
      trust: "custom_ca",
      ca_sha256: "a".repeat(64),
    },
    applied: {
      server: "https://old.example.test",
      trust: "system",
      ca_sha256: null,
    },
    command: {
      state: "failed",
      revision: 2,
      transition_at: now,
      reason: "endpoint_tls_failed",
    },
  },
};
const secondAgent = {
  ...agent,
  agent_id: secondAgentId,
  name: "Второй агент",
  inputs: [],
  endpoint: { desired: null, applied: null, command: null },
};
const source = {
  id: sourceId,
  source_type: "kafka",
  name: "Синтетический источник с очень длинным названием для проверки компоновки",
  connection_id: "00000000-0000-4000-8000-000000000100",
  topic_name: "internal",
  normalizer_id: ruleId,
  is_enabled: true,
  is_archived: false,
  removal_unknown_checked_at: null,
  removal_risk_accepted: false,
  removal_risk_accepted_by_user_id: null,
  removal_risk_accepted_at: null,
  removal_risk_reason: null,
  created_at: now,
  updated_at: now,
};
const external = {
  id: externalId,
  source_type: "external",
  name: "Внешний синтетический поток",
  external_connection_id: connectionId,
  target_type: "data_stream",
  index_name: null,
  index_pattern: null,
  data_stream_name: "fixture-stream",
  data_stream_pattern: null,
  is_enabled: true,
  created_at: now,
  updated_at: now,
};
const connection = {
  id: connectionId,
  name: "Тестовое внешнее подключение",
  base_url: "https://indexer.example.test",
  username: "reader",
  has_password: true,
  has_ca: true,
  ca_pending: false,
  created_at: now,
  updated_at: now,
};
const rule = {
  id: ruleId,
  name: "Синтетическое правило",
  description: "Тестовое правило",
  rule: sampleRule,
  version: 1,
  rule_status: "ready",
  created_by_user_id: null,
  updated_by_user_id: null,
  created_at: now,
  updated_at: now,
};
const agentValues = {
  process_uptime_seconds: known(120),
  queue_bytes: known(512),
  selector: known(input.desired_settings.selector),
  read_state: known({ status: "reading" }),
  read_boundary: known({
    status: "known",
    files: [{ path: input.desired_settings.selector, inode: 1, offset: 2048 }],
  }),
  uptime_seconds: known(200),
};
const sourceTelemetry = {
  source_id: sourceId,
  agent_id: agentId,
  normalizer_id: ruleId,
  measured_at: now,
  agent: known(agentValues),
  pending: known(3),
  processing: known({
    totals: { complete: 20, failed: 2 },
    reasons: { payload_too_large: 1, no_variant_matched: 1 },
  }),
  storage: known({
    unique_available_events: 20,
    hot_copies: 5,
    archived_copies: 15,
    archive_file_bytes: 4096,
    unarchived_events: 5,
    compression_ratio: 2,
    last_archive_progress_at: now,
  }),
  history: {
    applicability: "applicable",
    code: "complete",
    reason: null,
    initial_boundary: null,
    files: [
      {
        path: input.desired_settings.selector,
        initial_size: 100,
        read_offset: 100,
        confirmed_delivery_offset: 100,
        processed_offset: 100,
      },
    ],
  },
  input_state: "active",
  input_warning: "Строка длиннее буфера Tail, часть журнала пропущена",
  drain_warning: "drain_unconfirmed",
  desired_agent_revision: 2,
  applied_agent_revision: 1,
  desired_input_revision: 2,
  applied_input_revision: 2,
  agent_report_stale_after_seconds: 30,
  last_read_progress_at: now,
  last_delivery_received_at: now,
  command: {
    state: "applied",
    kind: "activate_source",
    transition_at: now,
    reason: null,
  },
};

test("new ingestion routes show real evidence, permissions and responsive layouts", async ({
  page: browser,
}) => {
  test.setTimeout(600_000);
  browser.setDefaultTimeout(10_000);
  const permissions = [
    "sources.read",
    "sources.write",
    "agents.read",
    "agents.write",
    "normalizers.read",
    "normalizers.write",
    "connections.read",
    "connections.write",
    "events.read",
    "events.delete",
  ];
  let longSeriesPages = 0;
  let telemetryFailure = false;
  let telemetryReasonsMissing = false;
  let cohortMode = false;
  let actionState = "active";
  let managedDrainWarning: string | null = null;
  let managedRiskAccepted = false;
  let tailWarning: string | null = sourceTelemetry.input_warning;
  const sourceActionCalls: string[] = [];
  let agentRevoked = false;
  let agentDeleted = false;
  let legacyMode: "assigned" | "none" | null = null;
  let legacyRemovalState: "revoking" | "draining" | "archived" | null = null;
  let legacyWarning: string | null = null;
  let legacyUnknownChecked = false;
  let legacyRiskMarker = now;
  let legacyRiskAccepted = false;
  let legacyRiskDropReply = false;
  let legacyRiskCalls = 0;
  const legacyRiskPostedMarkers: string[] = [];
  let legacyLinkFailure = false;
  const legacyDeleteCalls: string[] = [];
  const agentActionCalls: string[] = [];
  const cohort = Array.from({ length: 45 }, (_, index) => ({
    ...source,
    id: `00000000-0000-4000-8000-${String(1000 + index).padStart(12, "0")}`,
    name: `Источник когорты ${index + 1}`,
  }));
  const sourceRequests: string[] = [];
  const linkRequests: number[] = [];
  let agentDetailRequests = 0;
  let sourceTelemetryRequests = 0;
  let sourceSeriesRequests = 0;
  const sourceStreamRequests: string[] = [];
  const errorRequests: string[] = [];
  const previewLogs: string[] = [];
  let previewOutcome: "complete" | "partial" | "failed" = "complete";
  const previewGate: { hold: boolean; release?: () => void } = { hold: false };
  let livePush = false;
  let wizardMode = false;
  let newInput = {
    ...oldDraft,
    input_id: newDraftId,
    draft_id: "new-draft",
    sample_run_id: null as string | null,
    sample_ready: false,
    samples: [] as typeof oldDraft.samples,
    sample_result: null as typeof oldDraft.sample_result | null,
  };
  const cancelled: string[] = [];
  let activations = 0;
  const createdRules: (typeof rule)[] = [];
  let connectionCreates = 0;
  let connectionPatches = 0;
  let unlinkedConnectionPatches = 0;
  let caUploads = 0;
  let editCaUploads = 0;
  let caDeletes = 0;
  let existingCaDeletes = 0;
  let existingConnection = { ...connection };
  let externalState = { ...external };
  let createdConnection = {
    ...connection,
    id: newConnectionId,
    name: "Новое подключение",
    has_ca: false,
  };
  const processingErrors = Array.from({ length: 25 }, (_, index) => ({
    id: `00000000-0000-4000-8000-${String(2000 + index).padStart(12, "0")}`,
    source_id: sourceId,
    connection_id: source.connection_id,
    normalizer_id: ruleId,
    stage: "normalization",
    diagnostics: [{ code: "no_variant_matched" }],
    source_name: source.name,
    connection_name: "Внутреннее получение",
    normalizer_name: rule.name,
    normalizer_version: 1,
    kafka_topic: "internal",
    kafka_partition: 0,
    kafka_offset: index,
    fluent_bit_collected_at: now,
    backend_received_at: now,
    backend_processed_at: now,
  }));
  await browser.context().route("**/api/v1/**", async (route) => {
    const url = new URL(route.request().url());
    const path = url.pathname.replace("/api/v1", "");
    const method = route.request().method();
    let body: unknown = null;
    let status = 200;
    if (path === "/auth/session")
      body = {
        authenticated: true,
        user: {
          id: "00000000-0000-4000-8000-000000000001",
          username: "fixture",
          display_name: "Fixture",
          email: null,
        },
        role: "fixture",
        permissions,
        authentication_method: "local",
        csrf_token: "fixture",
      };
    else if (path === "/sources") {
      sourceRequests.push(url.search);
      if (cohortMode) {
        const offset = Number(url.searchParams.get("offset") || "0");
        const limit = Number(url.searchParams.get("limit") || "20");
        body = {
          items: cohort.slice(offset, offset + limit),
          total: cohort.length,
          offset,
          limit,
        };
      } else
        body = page(
          legacyRemovalState === "archived"
            ? []
            : [
                {
                  ...source,
                  removal_state: legacyRemovalState,
                  removal_warning: legacyWarning,
                  removal_unknown_checked_at: legacyUnknownChecked
                    ? legacyRiskMarker
                    : null,
                  removal_risk_accepted: legacyRiskAccepted,
                },
              ],
        );
    } else if (path === "/sources/legacy-links") {
      if (legacyLinkFailure) status = 503;
      else
        body = url.searchParams.getAll("source_id").map((id) => ({
          source_id: id,
          assigned: legacyMode === "assigned",
          managed: legacyMode === null && !cohortMode,
        }));
    } else if (path === `/sources/${sourceId}/normalizer` && method === "PUT") {
      legacyWarning = "topic_identity_unavailable";
      body = {
        ...source,
        removal_state: "draining",
        removal_warning: legacyWarning,
      };
    } else if (path === `/sources/${sourceId}/enable` && method === "POST") {
      legacyWarning = null;
      body = { ...source, removal_state: "draining", removal_warning: null };
    } else if (path === `/sources/${sourceId}` && method === "DELETE") {
      legacyDeleteCalls.push(legacyMode || "unexpected");
      legacyRemovalState = legacyMode === "assigned" ? "revoking" : "draining";
      status = 202;
      body = { ...source, removal_state: legacyRemovalState };
    } else if (
      path === `/sources/${sourceId}/accept-unproven-removal` &&
      method === "POST"
    ) {
      legacyRiskCalls++;
      const submitted = (
        route.request().postDataJSON() as {
          observed_removal_unknown_checked_at: string;
        }
      ).observed_removal_unknown_checked_at;
      legacyRiskPostedMarkers.push(submitted);
      if (
        legacyRemovalState !== "draining" ||
        legacyWarning !== "identity_history_unknown" ||
        !legacyUnknownChecked ||
        submitted !== legacyRiskMarker
      ) {
        status = 409;
        body = {
          code: "legacy_removal_risk_unavailable",
          message: "stale state",
          request_id: "fixture-risk-state",
          details: null,
        };
      } else {
        legacyRiskAccepted = true;
        legacyRemovalState = "archived";
        legacyWarning = "unproven_backlog_risk_accepted";
        body = {
          ...source,
          is_archived: true,
          is_enabled: false,
          normalizer_id: null,
          removal_state: legacyRemovalState,
          removal_warning: legacyWarning,
          removal_unknown_checked_at: legacyRiskMarker,
          removal_risk_accepted: true,
          removal_risk_accepted_by_user_id:
            "00000000-0000-4000-8000-000000000001",
          removal_risk_accepted_at: now,
          removal_risk_reason: "identity_history_unknown",
        };
        if (legacyRiskDropReply) {
          legacyRiskDropReply = false;
          await route.abort("failed");
          return;
        }
      }
    } else if (path === `/sources/${sourceId}`)
      body = {
        ...source,
        removal_state: legacyRemovalState,
        removal_warning: legacyWarning,
        removal_unknown_checked_at: legacyUnknownChecked
          ? legacyRiskMarker
          : null,
        removal_risk_accepted: legacyRiskAccepted,
        removal_risk_accepted_by_user_id: legacyRiskAccepted
          ? "00000000-0000-4000-8000-000000000001"
          : null,
        removal_risk_accepted_at: legacyRiskAccepted ? now : null,
        removal_risk_reason: legacyRiskAccepted
          ? "identity_history_unknown"
          : null,
        is_archived: legacyRemovalState === "archived",
        normalizer_id:
          legacyRemovalState === "archived" ? null : source.normalizer_id,
        origin_connection_name: "Старое подключение",
      };
    else if (
      cohortMode &&
      cohort.some((item) => path === `/sources/${item.id}`)
    )
      body = cohort.find((item) => path === `/sources/${item.id}`);
    else if (path === "/normalizers" && method === "POST") {
      const payload = JSON.parse(route.request().postData() || "{}");
      const saved = {
        ...rule,
        id:
          createdRules.length === 0
            ? newRuleId
            : `00000000-0000-4000-8000-${String(113 + createdRules.length).padStart(12, "0")}`,
        ...payload,
      };
      createdRules.push(saved);
      body = saved;
    } else if (path === "/normalizers/preview" && method === "POST") {
      const request = JSON.parse(route.request().postData() || "{}");
      previewLogs.push(request.sample?.log ?? request.log ?? "");
      if (previewGate.hold)
        await new Promise<void>((resolve) => {
          previewGate.release = resolve;
        });
      body = {
        status: previewOutcome,
        variant_key: previewOutcome === "failed" ? null : "event",
        ecs_data:
          previewOutcome === "failed"
            ? null
            : { message: request.sample?.log ?? "old sample" },
        fluent_bit_collected_at: now,
        diagnostics:
          previewOutcome === "complete"
            ? []
            : [
                {
                  code:
                    previewOutcome === "failed"
                      ? "no_variant_matched"
                      : "event_time_fallback",
                  variant: previewOutcome === "failed" ? null : "event",
                  block: null,
                  field: null,
                },
              ],
        trace: [],
      };
    } else if (path === "/normalizers") body = page([rule, ...createdRules]);
    else if (path === "/normalizer-templates") body = page([userTemplate]);
    else if (path === `/normalizer-templates/${userTemplate.id}`)
      body = userTemplate;
    else if (path === "/normalizers/block-types") body = [];
    else if (path === `/normalizers/${ruleId}`) body = rule;
    else if (path === "/diagnostics/processing-errors") {
      errorRequests.push(url.search);
      const offset = Number(url.searchParams.get("offset") || "0");
      body = {
        items: processingErrors.slice(offset, offset + 20),
        total: processingErrors.length,
        limit: 20,
        offset,
      };
    } else if (path === "/managed-agents")
      body = agentDeleted
        ? []
        : wizardMode
          ? [agent, secondAgent]
          : [{ ...agent, revoked: agentRevoked, registered: !agentRevoked }];
    else if (path === "/managed-agents/source-links") {
      linkRequests.push(url.searchParams.getAll("source_id").length);
      body =
        cohortMode || legacyMode
          ? []
          : [
              {
                source_id: sourceId,
                agent: {
                  ...agent,
                  revoked: agentRevoked,
                  deleted: agentDeleted,
                },
                input: {
                  ...input,
                  state: actionState,
                  warning: tailWarning,
                  drain_warning: managedDrainWarning,
                  uncertain_delivery_risk_accepted_at: managedRiskAccepted
                    ? now
                    : null,
                },
              },
            ];
    } else if (
      path === `/managed-agents/inputs/${inputId}/stop` &&
      method === "POST"
    ) {
      sourceActionCalls.push("stop");
      actionState = "stopping";
      body = { ...input, state: actionState };
    } else if (
      path === `/managed-agents/inputs/${inputId}/remove` &&
      method === "POST"
    ) {
      sourceActionCalls.push("remove");
      actionState = agentRevoked ? "draining" : "removing";
      body = { ...input, state: actionState };
    } else if (
      path ===
        `/managed-agents/inputs/${inputId}/accept-unconfirmed-delivery` &&
      method === "POST"
    ) {
      sourceActionCalls.push("accept-uncertain");
      managedRiskAccepted = true;
      body = {
        ...input,
        state: "draining",
        drain_warning: managedDrainWarning,
      };
    } else if (
      path === `/managed-agents/${agentId}/inputs` &&
      method === "POST"
    ) {
      newInput = {
        ...newInput,
        desired_settings: JSON.parse(route.request().postData() || "{}"),
      };
      body = newInput;
    } else if (
      path === `/managed-agents/${agentId}/revoke` &&
      method === "POST"
    ) {
      agentActionCalls.push("revoke");
      agentRevoked = true;
      body = { status: "revoked", source_ids: [sourceId] };
    } else if (path === `/managed-agents/${agentId}` && method === "DELETE") {
      agentActionCalls.push("delete");
      agentDeleted = true;
      body = { status: "deleted", agent_id: agentId };
    } else if (path === `/managed-agents/${agentId}`) {
      agentDetailRequests++;
      body = wizardMode
        ? { ...agent, inputs: [input, oldDraft] }
        : {
            ...agent,
            revoked: agentRevoked,
            deleted: agentDeleted,
            registered: !agentRevoked,
          };
    } else if (path === `/managed-agents/${secondAgentId}`) body = secondAgent;
    else if (path === `/managed-agents/inputs/${oldDraftId}`) body = oldDraft;
    else if (
      path === `/managed-agents/inputs/${newDraftId}/sample` &&
      method === "POST"
    ) {
      newInput = {
        ...newInput,
        sample_run_id: "new-sample",
        sample_ready: true,
        samples: [
          {
            timestamp: now,
            log: "new sample",
            ordinal: 0,
            delivery_id: "new-delivery",
          },
        ],
        sample_result: {
          draft_id: "new-draft",
          sample_run_id: "new-sample",
          state: "applied",
          reason: null,
          count: 1,
          matches: ["/var/log/new.log"],
          matches_truncated: false,
        },
      };
      body = { sample_run_id: "new-sample", status: "pending" };
    } else if (
      path === `/managed-agents/inputs/${newDraftId}/cancel` &&
      method === "POST"
    ) {
      cancelled.push(newDraftId);
      body = newInput;
    } else if (
      path === `/managed-agents/inputs/${oldDraftId}/cancel` &&
      method === "POST"
    ) {
      cancelled.push(oldDraftId);
      body = oldDraft;
    } else if (
      path === `/managed-agents/inputs/${newDraftId}/activate` &&
      method === "POST"
    ) {
      activations++;
      body = { source_id: sourceId, status: "accepted" };
    } else if (
      path === `/managed-agents/inputs/${oldDraftId}/activate` &&
      method === "POST"
    ) {
      activations++;
      body = { source_id: sourceId, status: "accepted" };
    } else if (path === `/managed-agents/inputs/${newDraftId}`) body = newInput;
    else if (path === `/managed-agents/inputs/${inputId}/source`)
      body = {
        source_id: sourceId,
        name: source.name,
        description: "fixture",
        normalizer_id: ruleId,
        state: "active",
        warning: null,
      };
    else if (path === `/ingest-telemetry/sources/${sourceId}/stream`) {
      sourceStreamRequests.push(url.search);
      const observedAt = new Date().toISOString();
      const currentPending = {
        ...known(7),
        observed_at: observedAt,
        received_at: observedAt,
      };
      const point = {
        at: observedAt,
        pending: currentPending,
        pending_end: currentPending,
        delta: { complete: 1 },
        processed: { complete: 1 },
        storage: sourceTelemetry.storage,
        storage_end: sourceTelemetry.storage,
      };
      await route.fulfill({
        status: 200,
        contentType: "text/event-stream",
        headers: { "cache-control": "no-cache" },
        body: livePush
          ? `retry: 1000\nevent: update\ndata: ${JSON.stringify({
              telemetry: {
                ...sourceTelemetry,
                measured_at: observedAt,
                pending: currentPending,
              },
              minute_point: point,
              hour_point: point,
            })}\n\n`
          : "retry: 30000\n: connected\n\n",
      });
      return;
    } else if (
      path === `/ingest-telemetry/sources/${sourceId}` ||
      (cohortMode &&
        cohort.some((item) => path === `/ingest-telemetry/sources/${item.id}`))
    ) {
      sourceTelemetryRequests++;
      if (telemetryFailure) {
        status = 503;
        body = { code: "fixture_telemetry_unavailable" };
      } else
        body = telemetryReasonsMissing
          ? {
              ...sourceTelemetry,
              input_warning: tailWarning,
              processing: known({
                totals: sourceTelemetry.processing.value.totals,
                reasons: null,
              }),
            }
          : { ...sourceTelemetry, input_warning: tailWarning };
    } else if (path === `/ingest-telemetry/sources/${sourceId}/series`) {
      sourceSeriesRequests++;
      const start = Date.parse(url.searchParams.get("start") || now);
      const end = Date.parse(url.searchParams.get("end") || now);
      const granularity = url.searchParams.get("granularity") || "minute";
      const interval = granularity === "hour" ? 3_600_000 : 60_000;
      const count =
        granularity === "hour" ? Math.ceil((end - start) / interval) : 4;
      const offset = Number(url.searchParams.get("after") || "0");
      const limit = Math.min(500, count - offset);
      if (count > 2000) longSeriesPages++;
      body = {
        source_id: sourceId,
        granularity,
        interval_seconds: interval / 1000,
        points: Array.from({ length: Math.max(0, limit) }, (_, index) => {
          const position = offset + index;
          const missingIndex = count > 2000 ? 1080 : 2;
          return {
            at: new Date(start + position * interval).toISOString(),
            pending:
              position === missingIndex
                ? { ...known(null), state: "unknown" }
                : known(position === 0 ? 0 : 3),
            pending_end:
              position === missingIndex
                ? { ...known(null), state: "unknown" }
                : known(position === 0 ? 0 : 3),
            delta: { complete: position === 0 ? 0 : 1 },
            processed: { complete: position === 0 ? 0 : 1 },
            storage: known({
              archive_file_bytes: 4096,
              unarchived_events: 5,
              archived_copies: 15,
              unique_available_events: 20,
            }),
            storage_end: known({
              archive_file_bytes: 4096,
              unarchived_events: 5,
              archived_copies: 15,
              unique_available_events: 20,
            }),
          };
        }),
        next_cursor: offset + limit < count ? String(offset + limit) : null,
      };
    } else if (path === "/ingest-telemetry/agents/summary")
      body = {
        total: agentDeleted ? 0 : 1,
        confirmed_running: agentDeleted || agentRevoked ? 0 : 1,
        confirmed_stopped_or_faulted: 0,
        unknown: 0,
        measured_at: now,
        report_stale_after_seconds: 30,
      };
    else if (path === `/ingest-telemetry/agents/${agentId}`)
      body = {
        agent_id: agentId,
        name: agent.name,
        host_name: agent.host_name,
        os_kind: "linux",
        last_report_received_at: now,
        service: agentRevoked
          ? { ...known("running"), state: "stale", reason: "agent_revoked" }
          : known("running"),
        sources: [
          agentRevoked
            ? {
                ...sourceTelemetry,
                agent: {
                  ...sourceTelemetry.agent,
                  state: "stale",
                  reason: "agent_revoked",
                },
              }
            : sourceTelemetry,
        ],
        total_inputs: 1,
        limit: 50,
        offset: 0,
        desired_revision: 2,
        applied_revision: 1,
        command: {
          state: "failed",
          kind: "update_endpoint",
          transition_at: now,
          reason: null,
        },
      };
    else if (path === `/ingest-telemetry/normalizers/${ruleId}`)
      body = {
        normalizer_id: ruleId,
        source_id: sourceId,
        processing_state: "known",
        totals: { complete: 20, failed: 1 },
        last_result_at: now,
        errors: {},
        interval_results: { complete: 1 },
        interval_seconds: 60,
        measured_at: now,
      };
    else if (
      path === `/external-connections/${connectionId}` &&
      method === "PATCH"
    ) {
      connectionPatches++;
      existingConnection = {
        ...existingConnection,
        ...JSON.parse(route.request().postData() || "{}"),
      };
      externalState = { ...externalState, is_enabled: false };
      body = existingConnection;
    } else if (
      path === `/external-connections/${connectionId}/ca` &&
      method === "PUT"
    ) {
      editCaUploads++;
      if (editCaUploads === 1) {
        status = 502;
        body = { code: "invalid_ca", message: "fixture failure" };
      } else {
        existingConnection = {
          ...existingConnection,
          has_ca: true,
          ca_pending: false,
        };
        body = null;
      }
    } else if (
      path === `/external-connections/${connectionId}/ca` &&
      method === "DELETE"
    ) {
      existingCaDeletes++;
      existingConnection = {
        ...existingConnection,
        has_ca: false,
        ca_pending: false,
      };
      externalState = { ...externalState, is_enabled: false };
      body = null;
    } else if (path === "/external-connections" && method === "POST") {
      connectionCreates++;
      createdConnection = {
        ...createdConnection,
        ca_pending: !!JSON.parse(route.request().postData() || "{}").ca_pending,
      };
      body = createdConnection;
    } else if (
      path === `/external-connections/${newConnectionId}` &&
      method === "PATCH"
    ) {
      unlinkedConnectionPatches++;
      createdConnection = {
        ...createdConnection,
        ...JSON.parse(route.request().postData() || "{}"),
      };
      body = createdConnection;
    } else if (
      path === `/external-connections/${newConnectionId}/ca` &&
      method === "PUT"
    ) {
      caUploads++;
      if (caUploads === 1) {
        status = 502;
        body = { code: "invalid_ca", message: "fixture failure" };
      } else {
        createdConnection = {
          ...createdConnection,
          has_ca: true,
          ca_pending: false,
        };
        body = null;
      }
    } else if (
      path === `/external-connections/${newConnectionId}/ca` &&
      method === "DELETE"
    ) {
      caDeletes++;
      createdConnection = {
        ...createdConnection,
        has_ca: false,
        ca_pending: false,
      };
      body = null;
    } else if (path === "/external-connections")
      body = page(
        connectionCreates
          ? [existingConnection, createdConnection]
          : [existingConnection],
      );
    else if (path === "/external-sources") body = page([externalState]);
    else if (path === `/external-connections/${connectionId}/indices`)
      body = page(["fixture-index"]);
    else if (path === `/external-connections/${connectionId}/data-streams`)
      body = page(["fixture-stream"]);
    else if (path === `/external-connections/${connectionId}/test`)
      body = { success: true };
    else {
      status = 404;
      body = { code: "fixture_not_found" };
    }
    await route.fulfill({
      status,
      contentType: "application/json",
      body: JSON.stringify(body),
    });
  });

  const review = process.env.INGEST_REVIEW_DIR;
  for (const [width, theme] of [
    [320, "light"],
    [320, "dark"],
    [360, "light"],
    [360, "dark"],
    [768, "light"],
    [768, "dark"],
    [1280, "light"],
    [1280, "dark"],
    [2560, "light"],
  ] as const) {
    await browser.setViewportSize({ width, height: 900 });
    const shot = async (name: string) => {
      expect(
        await browser.evaluate(
          () => document.documentElement.scrollWidth <= innerWidth,
        ),
      ).toBe(true);
      if (review)
        await browser.screenshot({
          path: join(review, `${name}-${width}-${theme}.png`),
          fullPage: true,
        });
    };
    await browser.goto("/sources");
    await browser.evaluate(
      (choice) => localStorage.setItem("theme", choice),
      theme,
    );
    const reloadResponse = await browser.reload();
    expect(reloadResponse?.ok()).toBe(true);
    await expect(browser).toHaveURL(/\/sources$/);
    await expect(
      browser.getByRole("heading", { name: "Собственные источники" }),
    ).toBeVisible({ timeout: 20_000 });
    await expect(
      browser.getByRole("navigation", { name: "Получение данных" }),
    ).toHaveCount(0);
    await expect(
      browser.getByRole("link", { name: source.name }),
    ).toBeVisible();
    await shot("sources-list");
    if (width <= 768) {
      const link = browser.getByRole("link", { name: source.name });
      await link.focus();
      await expect(link).toBeInViewport();
      await browser.keyboard.press("Enter");
      await expect(browser).toHaveURL(new RegExp(`/sources/${sourceId}$`));
    }
    await browser.goto(`/sources/${sourceId}`);
    await expect(browser.getByTestId("workspace-title")).toHaveText(
      "Карточка источника",
    );
    await expect(
      browser.getByRole("heading", { name: "История на момент запуска" }),
    ).toHaveCount(0);
    for (const section of ["Агент", "Система", "Хранилище"])
      await expect(
        browser.getByRole("heading", {
          name: new RegExp(`^${section}(?: Справка:|$)`),
          level: 3,
        }),
      ).toBeVisible();
    await expect(browser.getByText(/Позиция чтения/).first()).toBeVisible();
    await expect(
      browser.getByText("Часть журнала могла быть пропущена"),
    ).toBeVisible();
    await expect(
      browser.getByText("Дренирование не подтверждено"),
    ).toBeVisible();
    const errorsButton = browser.getByRole("button", {
      name: "Открыть ошибки обработки этого источника",
    });
    await expect(errorsButton.locator("strong")).toHaveText("2");
    await browser
      .getByRole("heading", { name: source.name, level: 2 })
      .evaluate((heading) => heading.scrollIntoView({ block: "start" }));
    await shot("source-card");
    if (width !== 360) {
      await browser
        .getByRole("button", { name: "Удалить", exact: true })
        .first()
        .click();
      const sourceAction = browser.getByRole("dialog", {
        name: "Удалить источник?",
      });
      await expect(sourceAction.getByText(source.name)).toBeVisible();
      await browser.waitForTimeout(350);
      await shot("source-delete-action");
      await sourceAction.getByRole("button", { name: "Отмена" }).click();
      await expect(sourceAction).toHaveCount(0);
      await browser
        .getByRole("heading", { name: "Хранилище" })
        .evaluate((heading) => heading.scrollIntoView({ block: "start" }));
      await shot("source-card-storage");
      if (review) {
        for (const [label, name] of [
          ["Остаток обработки", "source-pending-trend"],
          ["Динамика обработки", "source-processing-trend"],
        ] as const)
          await browser.getByRole("region", { name: label }).screenshot({
            path: join(review, `${name}-${width}-${theme}.png`),
          });
      }
    }
    if (width === 360 && theme === "dark" && review) {
      for (const [label, name] of [
        ["Остаток обработки", "source-pending-trend-360-dark.png"],
        ["Динамика обработки", "source-processing-trend-360-dark.png"],
        ["Объём архива", "source-archive-volume-360-dark.png"],
        ["Доля в архиве", "source-archive-share-360-dark.png"],
      ] as const)
        await browser
          .getByRole("region", { name: label })
          .screenshot({ path: join(review, name) });
      await browser
        .getByRole("heading", { name: /^Агент Справка:/, level: 3 })
        .scrollIntoViewIfNeeded();
      await browser.screenshot({
        path: join(review, "source-agent-360-dark.png"),
      });
    }
    if (width === 1280 && theme === "light") {
      await browser
        .getByRole("combobox", { name: "Период телеметрии" })
        .locator("xpath=../..")
        .click();
      await browser.getByText("90 суток", { exact: true }).click();
      await expect(
        browser.getByText("Пропусков измерений", { exact: false }).first(),
      ).toBeVisible();
      await expect(
        browser
          .getByRole("region", { name: "Остаток обработки" })
          .locator("[data-gap-marker]"),
      ).toHaveCount(1);
      expect(longSeriesPages).toBeGreaterThan(4);
      await browser.keyboard.press("Escape");
      await expect(
        browser.getByRole("combobox", { name: "Период телеметрии" }),
      ).toHaveAttribute("aria-expanded", "false");
      if (review) {
        for (const [label, name] of [
          ["Остаток обработки", "source-pending-trend-90d-1280-light.png"],
          ["Динамика обработки", "source-processing-trend-90d-1280-light.png"],
          ["Объём архива", "source-archive-volume-90d-1280-light.png"],
          ["Ещё не архивировано", "source-unarchived-trend-90d-1280-light.png"],
          ["Доля в архиве", "source-archive-share-90d-1280-light.png"],
        ] as const)
          await browser
            .getByRole("region", { name: label })
            .screenshot({ path: join(review, name) });
        await browser
          .getByRole("heading", { name: "Хранилище" })
          .scrollIntoViewIfNeeded();
        await browser.screenshot({
          path: join(review, "source-storage-90d-1280-light.png"),
        });
      }
      const point = browser.getByRole("slider", {
        name: "Точка графика «Остаток обработки»",
      });
      await browser
        .getByRole("combobox", { name: "Период телеметрии" })
        .locator("xpath=../..")
        .click();
      await browser.getByText("Час", { exact: true }).last().click();
      await expect(
        browser
          .getByRole("region", { name: "Остаток обработки" })
          .getByText(/Точка за минуту/),
      ).toBeVisible();
      await point.focus();
      await point.press("Home");
      await point.press("ArrowRight");
      await point.press("ArrowRight");
      await expect(
        browser.getByText(/измерение отсутствует/).first(),
      ).toBeVisible();
    }
    if (width === 360 && theme === "dark") {
      telemetryReasonsMissing = true;
      await browser.reload();
      await expect(
        browser
          .getByRole("button", {
            name: "Открыть ошибки обработки этого источника",
          })
          .locator("strong"),
      ).toHaveText("2");
      telemetryReasonsMissing = false;
      await browser
        .getByRole("button", {
          name: "Открыть ошибки обработки этого источника",
        })
        .click();
      const errorDialog = browser.getByRole("dialog", {
        name: `Ошибки обработки: ${source.name}`,
      });
      await expect(
        errorDialog.getByText("Есть пропуск до сохранения записи"),
      ).toBeVisible();
      await expect(
        errorDialog.getByText(/Найдено записей об ошибках: 25/),
      ).toBeVisible();
      await expect
        .poll(() =>
          errorRequests.some(
            (query) => new URLSearchParams(query).get("source_id") === sourceId,
          ),
        )
        .toBe(true);
      if (review) {
        await errorDialog
          .getByRole("searchbox", { name: "Поиск ошибок" })
          .scrollIntoViewIfNeeded();
        await browser.screenshot({
          path: join(review, "source-errors-filters-360-dark.png"),
        });
      }
      expect(
        await errorDialog
          .getByRole("button", { name: /Применение правила/ })
          .evaluateAll((buttons) =>
            buttons.every(
              (button) => button.scrollHeight <= button.clientHeight + 1,
            ),
          ),
      ).toBe(true);
      await errorDialog
        .getByRole("button", { name: /Применение правила/ })
        .first()
        .click();
      await expect(
        errorDialog.getByRole("region", { name: "Карточка ошибки" }),
      ).toBeVisible();
      await expect(
        errorDialog.getByText(
          "Исходное содержимое недоступно по вашим правам.",
        ),
      ).toBeVisible();
      if (review) {
        await errorDialog
          .getByRole("region", { name: "Карточка ошибки" })
          .scrollIntoViewIfNeeded();
        await browser.screenshot({
          path: join(review, "source-errors-detail-360-dark.png"),
        });
      }
      await errorDialog.locator(".ant-pagination-item-2").click();
      await expect
        .poll(() =>
          errorRequests.some(
            (query) => new URLSearchParams(query).get("offset") === "20",
          ),
        )
        .toBe(true);
      await errorDialog
        .getByRole("searchbox", { name: "Поиск ошибок" })
        .fill("no_variant_matched");
      await errorDialog.getByRole("button", { name: "Найти" }).click();
      await expect
        .poll(() =>
          errorRequests.some(
            (query) =>
              new URLSearchParams(query).get("q") === "no_variant_matched",
          ),
        )
        .toBe(true);
      await errorDialog
        .getByRole("combobox", { name: "Этап ошибки" })
        .locator("xpath=../..")
        .click();
      await browser
        .getByText("Применение правила", { exact: true })
        .last()
        .click();
      await expect
        .poll(() =>
          errorRequests.some(
            (query) =>
              new URLSearchParams(query).get("stage") === "normalization",
          ),
        )
        .toBe(true);
      await browser.keyboard.press("Escape");
      await expect(errorDialog).toHaveCount(0);

      livePush = true;
      await browser.reload();
      await expect(
        browser
          .getByRole("heading", { name: "Ожидают обработки, записей" })
          .locator("..")
          .locator("strong"),
      ).toHaveText("7");
      await expect(browser.getByText("Загрузка измерений…")).toHaveCount(0);
      const snapshotsBefore = sourceTelemetryRequests;
      const seriesBefore = sourceSeriesRequests;
      await browser.waitForTimeout(5500);
      expect(sourceTelemetryRequests).toBe(snapshotsBefore);
      expect(sourceSeriesRequests).toBe(seriesBefore);
    }
    await browser.goto("/agents");
    if (width === 360 && theme === "dark") {
      const streamsAfterExit = sourceStreamRequests.length;
      await browser.waitForTimeout(1400);
      expect(sourceStreamRequests).toHaveLength(streamsAfterExit);
      livePush = false;
    }
    await expect(browser.getByRole("link", { name: agent.name })).toBeVisible();
    await shot("agents-list");
    await browser.goto(`/agents/${agentId}`);
    await expect(
      browser.getByRole("heading", { name: "Статус работы агента" }),
    ).toBeVisible();
    await expect(
      browser.getByRole("heading", { name: "Входы и источники" }),
    ).toBeVisible();
    await expect(
      browser.getByRole("button", { name: "Отозвать доступ" }),
    ).toBeVisible();
    await shot("agent-card");
    if (width !== 360) {
      await browser
        .getByRole("heading", { name: "Входы и источники" })
        .evaluate((heading) => heading.scrollIntoView({ block: "start" }));
      await shot("agent-inputs");
      await browser.getByRole("button", { name: "Отозвать доступ" }).click();
      const revokeDialog = browser.getByRole("dialog", {
        name: "Отозвать доступ агента?",
      });
      await expect(revokeDialog.getByText(source.name)).toBeVisible();
      await browser.waitForTimeout(350);
      await shot("agent-revoke-action");
      await revokeDialog.getByRole("button", { name: "Отмена" }).click();
      await expect(revokeDialog).toHaveCount(0);
      await browser
        .getByRole("button", { name: "Обновить доступ к данным и управлению" })
        .click();
      const rotationDialog = browser.getByRole("dialog", {
        name: "Обновить доступ к данным и управлению?",
      });
      await expect(rotationDialog.getByText(source.name)).toBeVisible();
      await browser.waitForTimeout(350);
      await shot("agent-rotation-action");
      await rotationDialog.getByRole("button", { name: "Отмена" }).click();
      await expect(rotationDialog).toHaveCount(0);
    }
    await browser.goto("/external-connections");
    await expect(
      browser.getByRole("heading", { name: "Внешние подключения", level: 2 }),
    ).toBeVisible();
    await shot("external-connections");
    if (width !== 360) {
      await browser
        .getByRole("row", { name: new RegExp(connection.name) })
        .getByRole("button", { name: "Индексы и потоки" })
        .click();
      const targetsDialog = browser.getByRole("dialog", {
        name: /Доступные цели:/,
      });
      await expect(targetsDialog.getByText("fixture-index")).toBeVisible();
      await browser.waitForTimeout(350);
      await shot("external-targets");
      await targetsDialog.getByRole("button", { name: "Закрыть" }).click();
      await expect(targetsDialog).toHaveCount(0);
    }
    await browser.goto("/external-sources");
    await expect(
      browser.getByRole("heading", { name: "Внешние источники", level: 2 }),
    ).toBeVisible();
    await expect(
      browser.getByText("Внешний синтетический поток"),
    ).toBeVisible();
    await shot("external-sources");
    await browser.goto("/normalizers");
    await expect(
      browser.getByRole("heading", { name: "Пользовательские шаблоны" }),
    ).toBeVisible();
  }
  wizardMode = true;
  await browser.setViewportSize({ width: 360, height: 900 });
  await browser.goto("/agents");
  await browser.getByRole("button", { name: "Установить агента" }).click();
  const installDialog = browser.getByRole("dialog", {
    name: "Установка агента",
  });
  await expect(installDialog).toBeVisible();
  await installDialog.getByRole("button", { name: "Закрыть" }).click();
  await expect(installDialog).toHaveCount(0);
  await browser.goto("/sources");
  await browser.getByRole("button", { name: "Добавить источник" }).click();
  const wizard = browser.getByRole("dialog", {
    name: "Новый собственный источник",
  });
  await wizard
    .getByRole("textbox", { name: "Название" })
    .fill("Новый синтетический источник");
  await wizard.getByRole("button", { name: "Далее" }).click();
  await wizard
    .getByRole("button", { name: "Установить нового агента" })
    .click();
  await expect(installDialog).toBeVisible();
  await installDialog.getByRole("button", { name: "Закрыть" }).click();
  await expect(installDialog).toHaveCount(0);
  const agentSelect = wizard.getByRole("combobox", {
    name: "Агент",
    exact: true,
  });
  await agentSelect.locator("xpath=../..").click();
  await browser
    .getByText(/Синтетический агент с длинным именем.*fixture-host/)
    .last()
    .click();
  await wizard.getByText("Выбрать существующий", { exact: true }).click();
  await wizard
    .getByRole("combobox", { name: "Свободный вход агента" })
    .locator("xpath=../..")
    .click();
  await browser
    .getByText(/Файл — \/var\/log\/old\.log/)
    .last()
    .click();
  await expect(
    wizard.getByRole("heading", { name: "Записи текущей проверки" }),
  ).toBeVisible();
  await agentSelect.locator("xpath=../..").click();
  await browser.getByText("Второй агент", { exact: false }).last().click();
  await expect(
    wizard.getByRole("heading", { name: "Записи текущей проверки" }),
  ).toHaveCount(0);
  await wizard.getByRole("button", { name: "Закрыть", exact: true }).click();
  expect(cancelled).not.toContain(oldDraftId);

  await browser.getByRole("button", { name: "Добавить источник" }).click();
  await wizard
    .getByRole("textbox", { name: "Название" })
    .fill("Новый синтетический источник");
  await wizard.getByRole("button", { name: "Далее" }).click();
  await agentSelect.locator("xpath=../..").click();
  await browser
    .getByText(/Синтетический агент с длинным именем.*fixture-host/)
    .last()
    .click();
  await wizard.getByText("Создать новый вход", { exact: true }).click();
  await wizard
    .getByRole("textbox", { name: "Путь к файлу" })
    .fill("/var/log/new.log");
  await wizard
    .getByRole("button", { name: "Сохранить настройки входа" })
    .click();
  await expect(wizard.getByText(/Черновик входа сохранён/)).toBeVisible();
  expect(activations).toBe(0);
  await wizard.getByRole("button", { name: "Закрыть", exact: true }).click();
  expect(cancelled).toContain(newDraftId);

  await browser.getByRole("button", { name: "Добавить источник" }).click();
  await wizard
    .getByRole("textbox", { name: "Название" })
    .fill("Источник с новым правилом");
  await wizard.getByRole("button", { name: "Далее" }).click();
  await agentSelect.locator("xpath=../..").click();
  await browser
    .getByText(/Синтетический агент с длинным именем.*fixture-host/)
    .last()
    .click();
  await wizard.getByText("Выбрать существующий", { exact: true }).click();
  await wizard
    .getByRole("combobox", { name: "Свободный вход агента" })
    .locator("xpath=../..")
    .click();
  await browser
    .getByText(/Файл — \/var\/log\/old\.log/)
    .last()
    .click();
  await expect(
    wizard.getByText(/Доступно 50 из первых 50 записей/),
  ).toBeVisible();
  const sampleChooser = wizard.getByRole("combobox", {
    name: "Запись для проверки правила",
  });
  await sampleChooser.locator("xpath=../..").click();
  const firstSample = browser.getByRole("option", {
    name: "Запись 1: old sample 1",
    exact: true,
  });
  await expect(firstSample).toHaveAttribute("aria-selected", "true");
  // rc-select restores the selected row after opening. Let it settle before
  // navigating from the first row to the last via the virtual list itself.
  await sampleChooser.evaluate(
    () =>
      new Promise<void>((resolve) =>
        requestAnimationFrame(() => requestAnimationFrame(() => resolve())),
      ),
  );
  await sampleChooser.press("ArrowUp");
  await browser.getByText("Запись 50: old sample 50", { exact: true }).click();
  await expect(
    wizard.getByText("old sample 50", { exact: true }),
  ).toBeVisible();
  await wizard.getByRole("button", { name: "Далее" }).click();
  await wizard
    .getByRole("button", { name: "Создать нормализатор здесь" })
    .click();
  if (review)
    await browser.screenshot({
      path: join(review, "wizard-normalizer-360-dark.png"),
      fullPage: true,
    });
  if (review) {
    await wizard
      .getByRole("button", { name: "Создать", exact: true })
      .scrollIntoViewIfNeeded();
    await browser.screenshot({
      path: join(review, "wizard-normalizer-bottom-360-dark.png"),
    });
  }
  await wizard
    .getByRole("textbox", { name: "Имя" })
    .last()
    .fill("Правило в мастере");
  await expect(
    wizard.getByRole("button", { name: "Блоки", exact: true }),
  ).toBeVisible();
  await wizard.getByRole("button", { name: "Создать", exact: true }).click();
  await expect(
    wizard.getByText(/задайте непустое значение условия/),
  ).toBeVisible();
  if (review) {
    await browser.screenshot({
      path: join(review, "wizard-rule-error-360-dark.png"),
    });
  }
  await wizard
    .getByRole("button", { name: "Настройки варианта event" })
    .click();
  const variantDialog = browser.getByRole("dialog", {
    name: "Настройки варианта event",
  });
  await variantDialog
    .getByRole("textbox", { name: "Значение условия" })
    .fill("old sample");
  await variantDialog.getByRole("button", { name: "Применить" }).click();
  await wizard.getByRole("button", { name: "JSON", exact: true }).click();
  await expect(
    wizard.getByRole("textbox", { name: "Полный JSON RuleV1" }),
  ).toBeVisible();
  await wizard.getByRole("button", { name: "Блоки", exact: true }).click();
  await wizard.getByRole("button", { name: "Проверить черновик" }).click();
  await expect(
    wizard.getByText("Нормализация прошла успешно", { exact: false }).first(),
  ).toBeVisible();
  if (review) {
    await wizard
      .getByText("Нормализация прошла успешно", { exact: false })
      .first()
      .scrollIntoViewIfNeeded();
    await browser.screenshot({
      path: join(review, "wizard-preview-360-dark.png"),
    });
  }
  expect(activations).toBe(0);
  await wizard.getByRole("button", { name: "Создать", exact: true }).click();
  await expect(wizard.getByText(/Нормализатор сохранён/)).toBeVisible();
  expect(createdRules).toHaveLength(1);
  await wizard
    .getByRole("button", { name: "Создать нормализатор здесь" })
    .click();
  await wizard
    .getByRole("combobox", { name: "Основа правила" })
    .locator("xpath=../..")
    .click();
  await browser
    .getByText("Существующий нормализатор", { exact: true })
    .last()
    .click();
  await wizard
    .getByRole("combobox", { name: "Выбрать существующий нормализатор" })
    .locator("xpath=../..")
    .click();
  await browser
    .getByText("Синтетическое правило · v1", { exact: true })
    .last()
    .click();
  await browser
    .getByRole("dialog", { name: "Заменить черновик?" })
    .getByRole("button", { name: "Продолжить" })
    .click();
  await expect(wizard.getByRole("textbox", { name: "Имя" })).toHaveValue(
    "Синтетическое правило (копия)",
  );
  await wizard.getByRole("button", { name: "Создать", exact: true }).click();
  expect(createdRules).toHaveLength(2);
  expect(activations).toBe(0);
  await wizard
    .getByRole("button", { name: "Создать нормализатор здесь" })
    .click();
  await wizard
    .getByRole("combobox", { name: "Основа правила" })
    .locator("xpath=../..")
    .click();
  await browser
    .getByText("Мой шаблон: Пользовательская основа", { exact: true })
    .last()
    .click();
  await wizard.getByRole("button", { name: "Применить основу" }).click();
  await expect(wizard.getByRole("textbox", { name: "Имя" })).toHaveValue(
    "Пользовательская основа (копия)",
  );
  await wizard.getByRole("button", { name: "Создать", exact: true }).click();
  expect(createdRules).toHaveLength(3);
  await wizard.getByRole("button", { name: "Назад" }).click();
  await wizard.getByRole("button", { name: "Далее" }).click();
  expect(activations).toBe(0);
  const normalizerSample = wizard.getByRole("combobox", {
    name: "Запись для проверки нормализации",
  });
  await expect(normalizerSample).toBeVisible();
  await expect(
    wizard.getByText(/Выбрана запись №50 из 50 в текущей пробе/),
  ).toBeVisible();
  if (review)
    await browser.screenshot({
      path: join(review, "wizard-step-3-selected-360-dark.png"),
    });
  await normalizerSample.locator("xpath=../..").click();
  await browser.getByText("Запись 49 из 50: old sample 49").last().click();
  await expect(
    wizard.getByText(/Выбрана запись №49 из 50 в текущей пробе/),
  ).toBeVisible();
  previewOutcome = "partial";
  await wizard
    .getByRole("button", { name: "Проверить нормализацию записи" })
    .click();
  await expect(
    wizard.getByRole("heading", { name: "Нормализация сработала частично" }),
  ).toBeVisible();
  await expect(
    wizard.getByText(/Проверена запись №49 из текущей пробы/),
  ).toBeVisible();
  await expect(
    wizard.getByText(/использовано служебное время проверки/),
  ).toBeVisible();
  await normalizerSample.locator("xpath=../..").click();
  await browser.getByText("Запись 50 из 50: old sample 50").last().click();
  await expect(
    wizard.getByRole("heading", { name: "Нормализация сработала частично" }),
  ).toHaveCount(0);
  const activateSource = wizard.getByRole("button", {
    name: "Добавить и активировать источник",
  });
  await expect(activateSource).toBeDisabled();
  previewOutcome = "failed";
  previewGate.hold = true;
  const previewButton = wizard.getByRole("button", {
    name: "Проверить нормализацию записи",
  });
  await previewButton.click();
  await expect.poll(() => Boolean(previewGate.release)).toBe(true);
  await expect(previewButton).toHaveClass(/ant-btn-loading/);
  await expect(
    wizard
      .getByRole("status")
      .filter({ hasText: "Проверяем нормализацию записи №50" }),
  ).toBeVisible();
  previewGate.release?.();
  previewGate.hold = false;
  delete previewGate.release;
  expect(previewLogs).toContain("old sample 50");
  await expect(
    wizard.getByRole("heading", { name: "Нормализация не удалась" }),
  ).toBeVisible();
  await expect(
    wizard.getByText(/Проверена запись №50 из текущей пробы/),
  ).toBeVisible();
  await expect(
    wizard.getByText(/Ни одно условие варианта не подошло к этой записи/),
  ).toBeVisible();
  await expect(
    wizard.getByText("Для этой записи нормализованные поля не получены."),
  ).toBeVisible();
  await expect(wizard.getByText("null", { exact: true })).toHaveCount(0);
  await expect(
    wizard.getByText("Что произойдёт при добавлении источника"),
  ).toBeVisible();
  await expect(
    wizard.getByText(/Если нормализация других записей также не удастся/),
  ).toBeVisible();
  await expect(activateSource).toBeEnabled();
  if (review) {
    await activateSource.scrollIntoViewIfNeeded();
    await browser.screenshot({
      path: join(review, "wizard-failed-preview-360-dark.png"),
    });
  }
  expect(activations).toBe(0);
  await activateSource.click();
  await expect(wizard).toHaveCount(0);
  expect(activations).toBe(1);

  await browser.goto("/external-connections");
  await browser.getByRole("button", { name: "Добавить подключение" }).click();
  const connectionDialog = browser.getByRole("dialog").last();
  await connectionDialog
    .getByRole("textbox", { name: "Название" })
    .fill("Новое подключение");
  await connectionDialog
    .getByRole("textbox", { name: "HTTPS адрес" })
    .fill("https://indexer:9200");
  await connectionDialog
    .getByRole("textbox", { name: "Пользователь" })
    .fill("reader");
  await connectionDialog.getByLabel("Пароль").fill("synthetic-password");
  await connectionDialog.locator('input[type="file"]').setInputFiles({
    name: "test.pem",
    mimeType: "application/x-pem-file",
    buffer: Buffer.from("synthetic-public-ca"),
  });
  await connectionDialog.getByRole("button", { name: "Сохранить" }).click();
  await expect(
    connectionDialog.getByText(/Основные настройки уже сохранены/),
  ).toBeVisible();
  expect(connectionCreates).toBe(1);
  if (review)
    await browser.screenshot({
      path: join(review, "external-ca-partial-360-dark.png"),
      fullPage: true,
    });
  await connectionDialog.getByRole("button", { name: "Отмена" }).click();
  await browser.reload();
  const pendingRow = browser.getByRole("row", { name: /Новое подключение/ });
  await expect(pendingRow.getByText("CA не подтверждён")).toBeVisible();
  await expect(
    pendingRow.getByRole("button", { name: "Проверить" }),
  ).toBeDisabled();
  const secondTab = await browser.context().newPage();
  await secondTab.goto("/external-connections");
  await expect(
    secondTab
      .getByRole("row", { name: /Новое подключение/ })
      .getByText("CA не подтверждён"),
  ).toBeVisible();
  await secondTab.close();
  await pendingRow.getByRole("button", { name: "Изменить" }).click();
  const retryDialog = browser.getByRole("dialog", {
    name: "Изменить подключение",
  });
  await retryDialog.locator('input[type="file"]').setInputFiles({
    name: "test.pem",
    mimeType: "application/x-pem-file",
    buffer: Buffer.from("synthetic-public-ca"),
  });
  await retryDialog
    .getByRole("button", { name: "Повторить загрузку CA" })
    .click();
  await expect(retryDialog).toHaveCount(0);
  expect(connectionCreates).toBe(1);
  expect(caUploads).toBe(2);
  const createdRow = browser.getByRole("row", { name: /Новое подключение/ });
  await expect(createdRow.getByText("Свой CA")).toBeVisible();
  await createdRow.getByRole("button", { name: "Удалить CA" }).click();
  const caDialog = browser.getByRole("dialog", {
    name: "Удалить пользовательский CA?",
  });
  if (review)
    await browser.screenshot({
      path: join(review, "external-ca-delete-360-dark.png"),
      fullPage: true,
    });
  await caDialog.getByRole("button", { name: "Удалить CA" }).click();
  await expect(createdRow.getByText("Системный CA")).toBeVisible();
  expect(caDeletes).toBe(1);

  const existingRow = browser.getByRole("row", {
    name: /Тестовое внешнее подключение/,
  });
  await existingRow.getByRole("button", { name: "Изменить" }).click();
  const editDialog = browser.getByRole("dialog", {
    name: "Изменить подключение",
  });
  await editDialog
    .getByRole("textbox", { name: "HTTPS адрес" })
    .fill("https://changed.example.test");
  await editDialog.locator('input[type="file"]').setInputFiles({
    name: "test.pem",
    mimeType: "application/x-pem-file",
    buffer: Buffer.from("synthetic-public-ca"),
  });
  await editDialog.getByRole("button", { name: "Сохранить" }).click();
  const impactDialog = browser.getByRole("dialog", {
    name: "Изменить общее подключение?",
  });
  await expect(impactDialog.getByText(/1 источник/)).toBeVisible();
  if (review)
    await browser.screenshot({
      path: join(review, "external-ca-impact-360-dark.png"),
      fullPage: true,
    });
  await impactDialog.getByRole("button", { name: "Изменить" }).click();
  await expect(
    editDialog.getByText(/Основные настройки уже сохранены/),
  ).toBeVisible();
  await expect(impactDialog).toHaveCount(0);
  expect(connectionPatches).toBe(1);
  if (review)
    await browser.screenshot({
      path: join(review, "external-ca-edit-partial-360-dark.png"),
      fullPage: true,
    });
  await editDialog
    .getByRole("button", { name: "Повторить загрузку CA" })
    .click();
  await expect(editDialog).toHaveCount(0);
  expect(connectionPatches).toBe(1);
  expect(editCaUploads).toBe(2);
  await existingRow.getByRole("button", { name: "Удалить CA" }).click();
  const existingCaDialog = browser.getByRole("dialog", {
    name: "Удалить пользовательский CA?",
  });
  await expect(
    existingCaDialog.getByText("Внешний синтетический поток"),
  ).toBeVisible();
  await existingCaDialog.getByRole("button", { name: "Удалить CA" }).click();
  await expect(existingRow.getByText("Системный CA")).toBeVisible();
  expect(existingCaDeletes).toBe(1);
  externalState = { ...externalState, is_enabled: true };
  await existingRow.getByRole("button", { name: "Изменить" }).click();
  const renameDialog = browser.getByRole("dialog", {
    name: "Изменить подключение",
  });
  await renameDialog
    .getByRole("textbox", { name: "Название" })
    .fill("Переименованное подключение");
  await renameDialog.getByRole("button", { name: "Сохранить" }).click();
  const renameImpact = browser.getByRole("dialog", {
    name: "Изменить общее подключение?",
  });
  await expect(
    renameImpact.getByText("Внешний синтетический поток"),
  ).toBeVisible();
  expect(connectionPatches).toBe(1);
  await renameImpact.getByRole("button", { name: "Отмена" }).click();
  expect(connectionPatches).toBe(1);
  await renameDialog.getByRole("button", { name: "Сохранить" }).click();
  await renameImpact.getByRole("button", { name: "Изменить" }).click();
  await expect(renameDialog).toHaveCount(0);
  expect(connectionPatches).toBe(2);
  await expect(
    browser.getByRole("row", { name: /Переименованное подключение/ }),
  ).toBeVisible();
  const unlinkedRow = browser.getByRole("row", { name: /Новое подключение/ });
  await unlinkedRow.getByRole("button", { name: "Изменить" }).click();
  const unlinkedDialog = browser.getByRole("dialog", {
    name: "Изменить подключение",
  });
  await unlinkedDialog
    .getByRole("textbox", { name: "Название" })
    .fill("Подключение без источников");
  await unlinkedDialog.getByRole("button", { name: "Сохранить" }).click();
  await expect(unlinkedDialog).toHaveCount(0);
  await expect(renameImpact).toHaveCount(0);
  expect(unlinkedConnectionPatches).toBe(1);
  await browser.goto("/external-sources");
  await expect(
    browser
      .getByRole("row", { name: /Внешний синтетический поток/ })
      .getByText("Выключен"),
  ).toBeVisible();
  permissions.splice(permissions.indexOf("agents.read"), 1);
  await browser.goto("/sources");
  await expect(
    browser.getByText("Связь недоступна: нет права чтения агентов"),
  ).toBeVisible();
  const streamsBeforeLimitedRead = sourceStreamRequests.length;
  await browser.goto(`/sources/${sourceId}`);
  await expect(
    browser.getByRole("region", { name: "Показатели источника" }),
  ).toBeVisible();
  await expect
    .poll(() => sourceStreamRequests.length)
    .toBeGreaterThan(streamsBeforeLimitedRead);
  permissions.push("agents.read");
  telemetryFailure = true;
  await browser.goto("/sources");
  await expect(browser.getByText("Ошибка телеметрии.")).toBeVisible();
  telemetryFailure = false;
  await browser.getByRole("button", { name: "Повторить", exact: true }).click();
  await expect(browser.getByText("Ошибка телеметрии.")).toHaveCount(0);
  if (review) {
    for (const [width, theme] of [
      [320, "light"],
      [320, "dark"],
      [360, "light"],
      [360, "dark"],
      [768, "light"],
      [768, "dark"],
      [1280, "light"],
      [1280, "dark"],
      [2560, "light"],
    ] as const) {
      await browser.setViewportSize({ width, height: 900 });
      await browser.goto("/sources");
      await browser.evaluate((choice) => {
        localStorage.setItem("theme", choice);
        sessionStorage.removeItem("diploma:source-wizard");
      }, theme);
      await browser.reload();
      await browser.getByRole("button", { name: "Добавить источник" }).click();
      const captureWizard = browser.getByRole("dialog", {
        name: "Новый собственный источник",
      });
      const captureTask59Steps =
        (width === 320 && theme === "light") ||
        (width === 1280 && theme === "dark") ||
        (width === 2560 && theme === "light");
      await captureWizard
        .getByRole("textbox", { name: "Название" })
        .fill("Проверка редактора");
      if (captureTask59Steps)
        await captureWizard.screenshot({
          path: join(review, `wizard-step-1-${width}-${theme}.png`),
        });
      await captureWizard.getByRole("button", { name: "Далее" }).click();
      await captureWizard
        .getByRole("combobox", { name: "Агент", exact: true })
        .locator("xpath=../..")
        .click();
      await browser
        .getByText(/Синтетический агент с длинным именем.*fixture-host/)
        .last()
        .click();
      if (captureTask59Steps) {
        await captureWizard
          .getByRole("textbox", { name: "Путь к файлу" })
          .fill(
            "/var/log/synthetic-long-directory/host-security-events-with-a-very-long-name.log",
          );
        await captureWizard.screenshot({
          path: join(review, `wizard-step-2-new-${width}-${theme}.png`),
        });
        const pathHint = captureWizard.getByRole("button", {
          name: "Справка: Место чтения",
        });
        await pathHint.click();
        await expect(
          browser
            .getByRole("tooltip")
            .getByText(/Укажите полный путь к одному файлу без кавычек/),
        ).toBeVisible();
        await browser.waitForTimeout(350);
        await browser.screenshot({
          path: join(review, `wizard-step-2-path-help-${width}-${theme}.png`),
        });
        await pathHint.press("Escape");
        await expect(pathHint).toHaveAttribute("aria-expanded", "false");
        await browser.waitForTimeout(350);
        await captureWizard
          .getByText(/Укажите полный путь к одному файлу без кавычек, например/)
          .last()
          .scrollIntoViewIfNeeded();
        await browser.screenshot({
          path: join(review, `wizard-step-2-new-bottom-${width}-${theme}.png`),
        });
      }
      await captureWizard
        .getByText("Выбрать существующий", { exact: true })
        .click();
      await captureWizard
        .getByRole("combobox", { name: "Свободный вход агента" })
        .locator("xpath=../..")
        .click();
      await browser
        .getByText(/Файл — \/var\/log\/old\.log/)
        .last()
        .click();
      if (captureTask59Steps) {
        await expect(
          captureWizard.getByRole("combobox", {
            name: "Свободный вход агента",
          }),
        ).toHaveAttribute("aria-expanded", "false");
        await browser.waitForTimeout(350);
        await captureWizard.screenshot({
          path: join(review, `wizard-step-2-existing-${width}-${theme}.png`),
        });
        await captureWizard
          .getByRole("heading", { name: "Записи текущей проверки" })
          .locator("..")
          .screenshot({
            path: join(review, `wizard-step-2-samples-${width}-${theme}.png`),
          });
      }
      await captureWizard.getByRole("button", { name: "Далее" }).click();
      if (width === 1280 && theme === "light") {
        const captureSample = captureWizard.getByRole("combobox", {
          name: "Запись для проверки нормализации",
        });
        await captureSample.locator("xpath=../..").click();
        await browser.getByText("Запись 2 из 50: old sample 2").last().click();
        await expect(
          captureWizard.getByText(/Выбрана запись №2 из 50 в текущей пробе/),
        ).toBeVisible();
        await browser.screenshot({
          path: join(review, "wizard-step-3-selected-1280-light.png"),
        });
        await captureWizard
          .getByRole("combobox", { name: "Свободный нормализатор" })
          .locator("xpath=../..")
          .click();
        await browser
          .getByText("Правило в мастере", { exact: true })
          .last()
          .click();
        await captureWizard
          .getByRole("button", { name: "Проверить нормализацию записи" })
          .click();
        await expect(
          captureWizard.getByRole("heading", {
            name: "Нормализация не удалась",
          }),
        ).toBeVisible();
        const captureActivate = captureWizard.getByRole("button", {
          name: "Добавить и активировать источник",
        });
        await expect(captureActivate).toBeEnabled();
        await captureActivate.scrollIntoViewIfNeeded();
        await browser.screenshot({
          path: join(review, "wizard-failed-preview-1280-light.png"),
        });
      }
      await captureWizard
        .getByRole("button", { name: "Создать нормализатор здесь" })
        .click();
      await expect(
        captureWizard.getByRole("button", { name: "Блоки", exact: true }),
      ).toBeVisible();
      await browser.screenshot({
        path: join(review, `wizard-editor-${width}-${theme}.png`),
      });
      await captureWizard
        .getByRole("button", { name: "Создать", exact: true })
        .scrollIntoViewIfNeeded();
      await browser.screenshot({
        path: join(review, `wizard-editor-bottom-${width}-${theme}.png`),
      });
      await captureWizard
        .getByRole("button", { name: "Close", exact: true })
        .click();
      await browser
        .getByRole("dialog", { name: "Закрыть создание нормализатора?" })
        .getByRole("button", { name: "Закрыть мастер" })
        .click();
      await expect(captureWizard).toHaveCount(0);
    }
  }
  cohortMode = true;
  const beforeLists = sourceRequests.length;
  const beforeLinks = linkRequests.length;
  const beforeDetails = agentDetailRequests;
  const beforeTelemetry = sourceTelemetryRequests;
  await browser.goto("/sources");
  await expect(
    browser.getByRole("link", { name: "Источник когорты 1", exact: true }),
  ).toBeVisible();
  await expect(
    browser.getByRole("link", { name: "Источник когорты 21", exact: true }),
  ).toHaveCount(0);
  expect(sourceRequests.length - beforeLists).toBe(1);
  expect(new URLSearchParams(sourceRequests.at(-1)).get("limit")).toBe("20");
  expect(linkRequests.slice(beforeLinks)).toEqual([20]);
  expect(agentDetailRequests - beforeDetails).toBe(0);
  expect(sourceTelemetryRequests - beforeTelemetry).toBe(0);
  await browser.locator(".ant-pagination-item-2").first().click();
  await expect(
    browser.getByRole("link", { name: "Источник когорты 21", exact: true }),
  ).toBeVisible();
  expect(sourceRequests.length - beforeLists).toBe(2);
  expect(linkRequests.slice(beforeLinks)).toEqual([20, 20]);
  const beforeCardLists = sourceRequests.length;
  const beforeCardTelemetry = sourceTelemetryRequests;
  await browser.goto(`/sources/${cohort[44].id}`);
  await expect(
    browser.getByRole("heading", { name: cohort[44].name }),
  ).toBeVisible();
  expect(sourceRequests.length).toBe(beforeCardLists);
  expect(sourceTelemetryRequests - beforeCardTelemetry).toBe(0);
  cohortMode = false;
  await browser.goto("/sources");
  const sourceRow = browser.getByRole("row", { name: new RegExp(source.name) });
  await sourceRow.getByRole("button", { name: "Удалить", exact: true }).click();
  const sourceConfirm = browser.getByRole("dialog", {
    name: "Удалить источник?",
  });
  await expect(sourceConfirm.getByText(source.name)).toBeVisible();
  await sourceConfirm
    .getByRole("button", { name: "Удалить", exact: true })
    .click();
  await expect.poll(() => sourceActionCalls).toEqual(["stop"]);
  await expect(
    sourceRow.getByRole("button", { name: "Удалить", exact: true }),
  ).toHaveCount(0);
  const beforeMissingLists = sourceRequests.length;
  await browser.goto("/sources/00000000-0000-4000-8000-000000009999");
  await expect(
    browser.getByText("Источник не найден или удалён"),
  ).toBeVisible();
  expect(sourceRequests.length).toBe(beforeMissingLists);
  permissions.splice(permissions.indexOf("sources.write"), 1);
  actionState = "active";
  await browser.goto("/sources");
  await expect(sourceRow).toBeVisible();
  await expect(
    sourceRow.getByRole("button", { name: "Остановить" }),
  ).toHaveCount(0);
  await expect(
    sourceRow.getByRole("button", { name: "Удалить", exact: true }),
  ).toHaveCount(0);
  permissions.push("sources.write");
  wizardMode = false;
  await browser.goto(`/agents/${agentId}`);
  await browser.getByRole("button", { name: "Отозвать доступ" }).click();
  const revoke = browser.getByRole("dialog", {
    name: "Отозвать доступ агента?",
  });
  await expect(revoke.getByText(source.name)).toBeVisible();
  await revoke.getByRole("button", { name: "Отозвать доступ" }).click();
  await expect(
    browser.getByText("После отзыва новый сбор не подтверждается"),
  ).toBeVisible();
  await expect(browser.getByText("Серверный доступ отозван")).toBeVisible();
  await expect(revoke).toHaveCount(0);
  if (review)
    await browser.screenshot({
      path: join(review, "agent-revoked-1280-dark.png"),
    });
  expect(agentActionCalls).toEqual(["revoke"]);
  await browser.getByRole("button", { name: "Удалить", exact: true }).click();
  const deletion = browser.getByRole("dialog", {
    name: "Удалить агента из активного списка?",
  });
  await expect(deletion.getByText(source.name)).toBeVisible();
  await deletion.getByRole("button", { name: "Удалить", exact: true }).click();
  await expect(browser).toHaveURL(/\/agents$/);
  await expect(browser.getByRole("link", { name: agent.name })).toHaveCount(0);
  expect(agentActionCalls).toEqual(["revoke", "delete"]);
  await browser.goto(`/agents/${agentId}`);
  await expect(browser.getByText("Историческая карточка агента")).toBeVisible();
  await expect(browser.getByText("Удалён из активного списка")).toBeVisible();
  if (review)
    await browser.screenshot({
      path: join(review, "agent-historical-1280-dark.png"),
    });
  await browser.goto("/sources");
  await expect(
    browser.getByText("Серверный доступ агента отозван"),
  ).toBeVisible();
  await expect(
    browser.getByText(/Остановка хоста и локальная очередь не подтверждены/),
  ).toBeVisible();
  await browser.goto(`/sources/${sourceId}`);
  await expect(
    browser.getByText("Серверный доступ агента отозван"),
  ).toBeVisible();
  await expect(
    browser.getByText(/Агент удалён из активного списка/),
  ).toBeVisible();
  if (review)
    await browser.screenshot({
      path: join(review, "source-revoked-agent-card-1280-dark.png"),
    });
  actionState = "active";
  await browser.getByRole("button", { name: "Удалить", exact: true }).click();
  const revokedRemoval = browser.getByRole("dialog", {
    name: "Удалить источник?",
  });
  await expect(
    revokedRemoval.getByText(/локальной очереди неизвестно/),
  ).toBeVisible();
  await revokedRemoval.getByRole("button", { name: "Удалить" }).click();
  await expect.poll(() => sourceActionCalls).toEqual(["stop", "remove"]);
  await expect(
    browser.getByText(/Обработка остатка: Ожидается обработка остатка/),
  ).toBeVisible();
  managedDrainWarning = "delivery_outcome_unknown";
  await browser.goto(`/sources/${sourceId}`);
  await expect(
    browser.getByText("Результат доставки не подтверждён", { exact: true }),
  ).toBeVisible();
  if (review)
    await browser.screenshot({
      path: join(review, "source-uncertain-delivery-1280-dark.png"),
    });
  if (review)
    await browser
      .getByRole("button", { name: "Принять риск неизвестной доставки" })
      .locator("..")
      .screenshot({
        path: join(review, "source-uncertain-action-1280-dark.png"),
      });
  permissions.splice(permissions.indexOf("sources.write"), 1);
  await browser.goto(`/sources/${sourceId}`);
  await expect(
    browser.getByRole("button", { name: "Принять риск неизвестной доставки" }),
  ).toHaveCount(0);
  permissions.push("sources.write");
  await browser.goto(`/sources/${sourceId}`);
  await browser
    .getByRole("button", { name: "Принять риск неизвестной доставки" })
    .click();
  const uncertainDialog = browser.getByRole("dialog", {
    name: "Принять риск неизвестной доставки?",
  });
  await expect(
    uncertainDialog.getByText(
      /только после обработки остальных принятых записей/,
    ),
  ).toBeVisible();
  await uncertainDialog.getByRole("button", { name: "Принять риск" }).click();
  await expect
    .poll(() => sourceActionCalls)
    .toEqual(["stop", "remove", "accept-uncertain"]);
  await expect(
    browser.getByText(/Риск неполной истории принят/).first(),
  ).toBeVisible();
  await expect(
    browser.getByText("Часть журнала могла быть пропущена"),
  ).toBeVisible();
  await expect(
    browser.getByRole("button", { name: "Принять риск неизвестной доставки" }),
  ).toHaveCount(0);
  tailWarning = null;
  await browser.goto(`/sources/${sourceId}`);
  await expect(
    browser.getByText("Часть журнала могла быть пропущена"),
  ).toHaveCount(0);
  await expect(
    browser.getByText(/Риск неполной истории принят/).first(),
  ).toBeVisible();
  managedDrainWarning = null;
  managedRiskAccepted = false;
  tailWarning = sourceTelemetry.input_warning;

  // The pre-managed source removal path is outside clean-install acceptance.
  // Keep the historical scenario available for targeted compatibility work.
  if (process.env.INGEST_LEGACY_BROWSER !== "1") return;

  agentRevoked = false;
  agentDeleted = false;
  legacyMode = "none";
  await browser.goto("/sources");
  await expect(browser.getByText("Связь не найдена")).toBeVisible();
  const legacyRow = browser.getByRole("row", { name: new RegExp(source.name) });
  permissions.splice(permissions.indexOf("agents.read"), 1);
  await browser.goto("/sources");
  await expect(
    legacyRow.getByRole("button", { name: "Удалить" }),
  ).toBeVisible();
  permissions.push("agents.read");
  await browser.goto("/sources");
  await legacyRow.getByRole("button", { name: "Удалить" }).click();
  const legacyDialog = browser.getByRole("dialog", {
    name: "Удалить источник?",
  });
  await expect(
    legacyDialog.getByText(/Приложение не управляет Fluent Bit/),
  ).toBeVisible();
  await legacyDialog.getByRole("button", { name: "Отмена" }).click();
  expect(legacyDeleteCalls).toEqual([]);
  await legacyRow.getByRole("button", { name: "Удалить" }).click();
  await legacyDialog.getByRole("button", { name: "Удалить" }).click();
  await expect.poll(() => legacyDeleteCalls).toEqual(["none"]);
  await expect(
    browser.getByText("Обрабатывается принятый остаток", { exact: true }),
  ).toBeVisible();
  if (review)
    await browser.screenshot({
      path: join(review, "source-legacy-draining-1280-dark.png"),
    });
  legacyRemovalState = "archived";
  await browser.goto("/sources");
  await expect(browser.getByRole("link", { name: source.name })).toHaveCount(0);
  await browser.goto(`/sources/${sourceId}`);
  await expect(
    browser.getByText("Источник удалён после обработки остатка"),
  ).toBeVisible();
  await expect(
    browser.getByRole("link", { name: "Открыть события" }),
  ).toBeVisible();
  legacyWarning = "retention_gap_confirmed";
  await browser.goto(`/sources/${sourceId}`);
  await expect(
    browser.getByText("Источник удалён с подтверждённым разрывом истории"),
  ).toBeVisible();
  await expect(
    browser.getByText(
      /Часть записей утрачена из-за срока хранения в системе приёма/,
    ),
  ).toBeVisible();
  legacyWarning = null;
  if (review)
    await browser.screenshot({
      path: join(review, "source-legacy-historical-1280-dark.png"),
    });

  legacyMode = "assigned";
  legacyRemovalState = null;
  await browser.setViewportSize({ width: 360, height: 900 });
  await browser.goto("/sources");
  await expect(
    browser.getByText("Прежнее назначение Fluent Bit"),
  ).toBeVisible();
  await browser
    .getByRole("row", { name: new RegExp(source.name) })
    .getByRole("button", { name: "Удалить" })
    .click();
  await expect(
    legacyDialog.getByText(/отзовёт право записи агента в канал/),
  ).toBeVisible();
  if (review)
    await legacyDialog.screenshot({
      path: join(review, "source-legacy-assigned-confirm-360-dark.png"),
    });
  await legacyDialog.getByRole("button", { name: "Удалить" }).click();
  await expect.poll(() => legacyDeleteCalls).toEqual(["none", "assigned"]);
  legacyWarning = "acl_revocation_failed";
  await browser.goto(`/sources/${sourceId}`);
  await expect(
    browser.getByText("Отзыв права записи не завершён", { exact: true }),
  ).toBeVisible();
  await browser.getByRole("button", { name: "Удалить", exact: true }).click();
  await legacyDialog.getByRole("button", { name: "Удалить" }).click();
  await expect
    .poll(() => legacyDeleteCalls)
    .toEqual(["none", "assigned", "assigned"]);
  legacyLinkFailure = true;
  legacyRemovalState = null;
  await browser.goto("/sources");
  await expect(
    browser.getByText(/Старое назначение не проверено/),
  ).toBeVisible();
  await expect(
    browser.getByRole("button", { name: "Удалить", exact: true }),
  ).toHaveCount(0);
  legacyLinkFailure = false;
  legacyMode = "none";
  legacyRemovalState = "draining";
  legacyWarning = "normalizer_unavailable";
  await browser.goto(`/sources/${sourceId}`);
  await expect(
    browser.getByText("Удаление ожидает рабочего нормализатора", {
      exact: true,
    }),
  ).toBeVisible();
  await browser
    .getByRole("combobox", { name: "Нормализатор для остатка" })
    .click();
  await browser.getByText(rule.name, { exact: true }).last().click();
  await browser.getByRole("button", { name: "Назначить для остатка" }).click();
  await expect(
    browser.getByText("Удаление ожидает проверки прежнего канала", {
      exact: true,
    }),
  ).toBeVisible();
  if (review)
    await browser
      .getByRole("heading", { name: "Продолжить удаление: прежний канал" })
      .locator("..")
      .screenshot({
        path: join(review, "source-legacy-channel-repair-360-dark.png"),
      });
  await browser
    .getByRole("button", { name: "Проверить прежний канал" })
    .click();
  await expect(
    browser.getByText("Обрабатывается принятый остаток", { exact: true }),
  ).toBeVisible();
  legacyWarning = "identity_history_unknown";
  legacyUnknownChecked = false;
  await browser.goto(`/sources/${sourceId}`);
  await expect(
    browser.getByText("Удаление остановлено: прежний канал не установлен", {
      exact: true,
    }),
  ).toBeVisible();
  await expect(
    browser.getByRole("button", { name: "Проверить прежний канал" }),
  ).toHaveCount(0);
  permissions.splice(permissions.indexOf("sources.write"), 1);
  await browser.goto(`/sources/${sourceId}`);
  await expect(
    browser.getByRole("heading", { name: "Полнота остатка не доказана" }),
  ).toBeVisible();
  await expect(
    browser.getByRole("button", { name: "Принять риск и удалить источник" }),
  ).toHaveCount(0);
  permissions.push("sources.write");
  await browser.goto(`/sources/${sourceId}`);
  await expect(
    browser.getByText(/Принятые системой записи могут ожидать обработки/),
  ).toBeVisible();
  await expect(
    browser.getByRole("button", { name: "Принять риск и удалить источник" }),
  ).toHaveCount(0);
  legacyUnknownChecked = true;
  permissions.splice(permissions.indexOf("sources.write"), 1);
  await browser.goto(`/sources/${sourceId}`);
  await expect(
    browser.getByRole("button", { name: "Принять риск и удалить источник" }),
  ).toHaveCount(0);
  permissions.push("sources.write");
  await browser.goto(`/sources/${sourceId}`);
  const legacyRiskButton = browser.getByRole("button", {
    name: "Принять риск и удалить источник",
  });
  await expect(legacyRiskButton).toBeVisible();
  if (review)
    await browser
      .getByRole("heading", { name: "Полнота остатка не доказана" })
      .locator("..")
      .screenshot({
        path: join(review, "source-legacy-risk-action-360-dark.png"),
      });
  await legacyRiskButton.click();
  const legacyRiskDialog = browser.getByRole("dialog", {
    name: "Удалить источник с недоказанным остатком?",
  });
  await expect(
    legacyRiskDialog.getByText(/полнота принятого остатка не доказана/),
  ).toBeVisible();
  await expect(
    legacyRiskDialog.getByText(/могут не стать событиями/),
  ).toBeVisible();
  await expect(
    legacyRiskDialog.getByText(/Остановите прежний Fluent Bit на хосте/),
  ).toBeVisible();
  if (review)
    await legacyRiskDialog.screenshot({
      path: join(review, "source-legacy-risk-confirm-360-dark.png"),
    });
  await legacyRiskDialog.getByRole("button", { name: "Отмена" }).click();
  expect(legacyRiskCalls).toBe(0);
  await legacyRiskButton.click();
  legacyWarning = "kafka_metadata_unavailable";
  legacyRiskMarker = "2026-12-01T10:00:01Z";
  legacyWarning = "identity_history_unknown";
  await legacyRiskDialog
    .getByRole("button", { name: "Принять риск и удалить" })
    .click();
  await expect.poll(() => legacyRiskCalls).toBe(1);
  await expect(legacyRiskDialog).toHaveCount(0);
  await expect(
    browser.getByText(
      "Состояние источника изменилось. Обновите карточку и подтвердите удаление заново.",
    ),
  ).toBeVisible();
  expect(legacyRiskAccepted).toBe(false);
  expect(legacyRiskPostedMarkers).toEqual([now]);
  if (review) {
    await browser
      .getByText(
        "Состояние источника изменилось. Обновите карточку и подтвердите удаление заново.",
      )
      .evaluate((element) => element.scrollIntoView({ block: "start" }));
    await browser.screenshot({
      path: join(review, "source-legacy-risk-stale-360-dark.png"),
    });
  }
  await legacyRiskButton.click();
  await expect(legacyRiskDialog).toBeVisible();
  expect(legacyRiskCalls).toBe(1);
  legacyRiskDropReply = true;
  await legacyRiskDialog
    .getByRole("button", { name: "Принять риск и удалить" })
    .click();
  await expect.poll(() => legacyRiskCalls).toBe(2);
  await expect(browser.getByText("Результат команды неизвестен")).toBeVisible();
  await legacyRiskDialog
    .getByRole("button", { name: "Обновить состояние" })
    .click();
  await expect(legacyRiskDialog).toHaveCount(0);
  await expect(
    browser.getByText("Источник удалён с недоказанным остатком", {
      exact: true,
    }),
  ).toBeVisible();
  await expect(
    browser.getByText(
      /принятые, но не обработанные записи могли не стать событиями/i,
    ),
  ).toBeVisible();
  await expect(
    browser.getByText("Источник удалён после обработки остатка"),
  ).toHaveCount(0);
  expect(legacyRiskCalls).toBe(2);
  expect(legacyRiskPostedMarkers).toEqual([now, legacyRiskMarker]);
  if (review) {
    await browser
      .getByText("Источник удалён с недоказанным остатком", { exact: true })
      .evaluate((element) => element.scrollIntoView({ block: "start" }));
    await browser.screenshot({
      path: join(review, "source-legacy-risk-history-360-dark.png"),
    });
  }
  permissions.splice(permissions.indexOf("sources.write"), 1);
  await browser.goto("/sources");
  await expect(
    browser.getByRole("button", { name: "Удалить", exact: true }),
  ).toHaveCount(0);
});
