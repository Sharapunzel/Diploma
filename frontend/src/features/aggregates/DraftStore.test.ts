import { expect, it, vi } from "vitest";
import { ApiError } from "../../app/api/client";
import type {
  Aggregate,
  AggregatesApi,
  Operator,
  Preview,
  Validation,
} from "../../app/api/aggregates";
import {
  parseAggregate,
  printAggregate,
  type JsonObject,
} from "../../app/api/aggregateJson";
import { DraftStore } from "./DraftStore";
import {
  aggregateFixture,
  executionFixture,
  executionPolicyFixture,
  previewFixture,
} from "../../app/api/aggregateTestData";
import {
  clone,
  definitionOrder,
  moveDefinition,
  referenceErrors,
} from "./rule";

const boundary = "1900-01-01T00:00:00.123456+05:21:10";
it.each(["count", "derive"])(
  "preserves remembered coordinates through cloned visual edits with %s",
  (op) => {
    const store = new DraftStore({} as AggregatesApi);
    store.setOperators([
      { name: "count", kind: "feature", parameters: [] },
      { name: "derive", kind: "feature", parameters: ["expr"] },
      { name: "add", kind: "expression", parameters: ["args"] },
    ] as unknown as Operator[]);
    const initial = parseAggregate(
      `{"features":[{"key":"a","name":"A","op":"count"},{"key":"b","name":"B","op":"${op}"${op === "derive" ? ',"expr":{"op":"add","args":[{"ref":"a"},{"op":"add","args":[{"value":9007199254740993},{"value":1.0}]}]}' : ""}}]}`,
    ) as JsonObject;
    store.setRule(initial);
    expect(store.localError).toBe("");
    store.setRule(moveDefinition(store.rule, "a", false));
    const edited = clone(store.rule);
    (edited.features as JsonObject[])[0].name = "B2";
    store.setRule(edited);
    store.switchMode("json");
    store.switchMode("visual");
    expect(definitionOrder(store.rule)).toEqual(["a", "b"]);
    store.setRule(moveDefinition(store.rule, "a", true));
    const expected = clone(initial);
    (expected.features as JsonObject[])[1].name = "B2";
    expect(printAggregate(store.rule)).toBe(printAggregate(expected));
    expect(referenceErrors(store.rule)).toEqual([]);
    store.importText(printAggregate(edited));
    expect(definitionOrder(store.rule)).toEqual(["b", "a"]);
    store.dispose();
  },
);
it("preserves legacy output coordinates through visual/JSON transitions and adopts imported order", () => {
  const store = new DraftStore({} as AggregatesApi);
  store.setOperators([
    { name: "count", kind: "feature", parameters: [] },
    { name: "derive", kind: "feature", parameters: ["expr"] },
  ] as unknown as Operator[]);
  const original: JsonObject = {
    features: [
      { key: "a", name: "A", op: "count" },
      { key: "b", name: "B", op: "derive", expr: { ref: "a" } },
    ],
  };
  store.setRule(original);
  store.setRule(moveDefinition(store.rule, "a", false));
  expect(referenceErrors(store.rule)).toEqual([]);
  store.switchMode("json");
  store.switchMode("visual");
  store.setRule(moveDefinition(store.rule, "a", true));
  expect(printAggregate(store.rule)).toBe(printAggregate(original));
  expect(referenceErrors(store.rule)).toEqual([]);
  store.importText(
    '{"features":[{"key":"b","name":"B","op":"count"},{"key":"a","name":"A","op":"count"}]}',
  );
  store.switchMode("visual");
  expect(definitionOrder(store.rule)).toEqual(["b", "a"]);
  store.dispose();
});
it("reuses one validation across adjacent completed trials and invalidates the previous result", async () => {
  const preview = vi.fn().mockResolvedValue(previewFixture());
  const api = measuredApi(preview);
  const store = draft(api);
  await store.validate();
  await store.runPreview();
  await Promise.all([store.nextWindow(), store.nextWindow()]);
  await store.nextWindow();
  expect(api.validate).toHaveBeenCalledTimes(1);
  expect(preview.mock.calls.map(([body]) => body.window_start_utc)).toEqual([
    "1899-12-31T18:38:50.123456Z",
    "1899-12-31T18:43:50.123456Z",
    "1899-12-31T18:48:50.123456Z",
  ]);
  store.setField("window", boundary);
  expect(store.validation).toBeTruthy();
  expect(store.canCreate).toBe(false);
  store.setField("duration", "60");
  expect(store.validation).toBeNull();
  await store.validate();
  expect(api.validate).toHaveBeenCalledTimes(2);
  store.dispose();
});
const validProcess = {
  name: "Число событий",
  source: "source",
  duration: "300",
  timezone: "Asia/Yekaterinburg",
  boundary,
};
function draft(api: AggregatesApi) {
  const store = new DraftStore(api);
  store.setOperators([
    { name: "count", kind: "feature", parameters: [] },
  ] as unknown as Operator[]);
  for (const [key, value] of Object.entries(validProcess))
    store.setField(key as keyof typeof validProcess, value);
  return store;
}

function measuredApi(preview: ReturnType<typeof vi.fn>) {
  return {
    validate: vi.fn().mockResolvedValue({
      rule_hash: "a".repeat(64),
      anchor_utc: boundary,
      duration_seconds: 300,
      feature_keys: ["events"],
      budget: { execution_policy: executionPolicyFixture() },
    }),
    preview,
    startPreview: async (body: unknown, signal: AbortSignal) => ({
      id: "trial",
      state: "complete",
      result: await preview(body, signal, 50, 0),
    }),
    previewStatus: async (
      id: string,
      offset: number,
      key: string,
      signal: AbortSignal,
    ) => ({
      id,
      state: "complete",
      result: await preview({ entity_key: key }, signal, 50, offset),
    }),
    previewAction: vi.fn().mockResolvedValue({ state: "discard" }),
  } as unknown as AggregatesApi;
}
it.each([false, true])(
  "accepts the confirmed result of an unchanged draft with auto cleanup set to %s",
  async (enabled) => {
    const result = aggregateFixture();
    const create = vi.fn().mockResolvedValue(result);
    const api = {
      ...measuredApi(vi.fn().mockResolvedValue(previewFixture())),
      create,
    } as unknown as AggregatesApi;
    const store = draft(api);
    await store.validate();
    await store.runPreview();
    store.setAutoCleanup(enabled);

    expect(await store.create()).toBe(result);
    expect(create).toHaveBeenCalledWith(
      expect.objectContaining({ auto_cleanup_enabled: enabled }),
      expect.any(String),
      expect.any(AbortSignal),
    );
    expect(store.dirty).toBe(false);
    store.dispose();
  },
);
it("keeps preview measurements scoped to the current draft and disposes them", async () => {
  const api = measuredApi(vi.fn().mockResolvedValue(previewFixture()));
  const store = draft(api);
  await store.validate();
  await store.runPreview();
  expect(store.lastExecution?.calculation_status).toBe("computed");
  store.setField("duration", "5");
  expect(store.lastExecution).toBeNull();
  expect(store.preview).toBeNull();
  store.dispose();
  expect(store.lastExecution).toBeNull();
});
it("keeps entity preview selection, pagination and source changes in one draft", async () => {
  const key = "a".repeat(64);
  const preview = vi
    .fn()
    .mockImplementation(async (body: { entity_key?: string }) => ({
      ...previewFixture(),
      kind: "entity",
      entity_field: "user.name",
      entity_total: 60,
      entity_limit: 50,
      entity_offset: 0,
      entities: [
        {
          entity_key: key,
          value_type: "string",
          value_json: '"alice"',
          event_count: 2,
        },
      ],
      excluded_values: {},
      selected_entity: body.entity_key
        ? {
            entity_key: key,
            value_type: "string",
            value_json: '"alice"',
            event_count: 2,
            event_time_min: null,
            event_time_max: null,
            features: [],
          }
        : null,
    }));
  const api = measuredApi(preview);
  const store = new DraftStore(api, "", "entity");
  store.setOperators([
    { name: "count", kind: "feature", parameters: [] },
  ] as unknown as Operator[]);
  for (const [field, value] of Object.entries(validProcess))
    store.setField(field as keyof typeof validProcess, value);
  store.setField("entityField", "user.name");
  await store.validate();
  await store.runPreview();
  expect(preview).toHaveBeenLastCalledWith(
    expect.objectContaining({ kind: "entity", entity_field: "user.name" }),
    expect.any(AbortSignal),
    50,
    0,
  );
  store.selectEntity(key);
  await vi.waitFor(() => expect(preview).toHaveBeenCalledTimes(2));
  await vi.waitFor(() => expect(store.busy).toBe(false));
  expect(preview).toHaveBeenLastCalledWith(
    expect.objectContaining({ entity_key: key }),
    expect.any(AbortSignal),
    50,
    0,
  );
  store.selectEntityPage(50);
  await vi.waitFor(() => expect(preview).toHaveBeenCalledTimes(3));
  expect(preview).toHaveBeenLastCalledWith(
    expect.objectContaining({ entity_key: key }),
    expect.any(AbortSignal),
    50,
    50,
  );
  store.setField("source", "other-source");
  expect(store.entityField).toBe("");
  expect(store.selectedEntityKey).toBe("");
  expect(store.preview).toBeNull();
  store.dispose();
});
it("retains safe server timeout diagnostics without enabling creation or automatic preview retry", async () => {
  const measurement = executionFixture({
    calculation_status: "uncomputed",
    calculation_reason: "execution_budget_exceeded",
    measured_through: "finalization",
  });
  const api = measuredApi(
    vi.fn().mockRejectedValue(
      new ApiError(422, "execution_budget_exceeded", "request", null, {
        execution: measurement,
      }),
    ),
  );
  const store = draft(api);
  await store.validate();
  await store.runPreview();
  expect(store.lastExecution).toEqual(measurement);
  expect(store.preview).toBeNull();
  expect(store.canCreate).toBe(false);
  expect(api.preview).toHaveBeenCalledTimes(1);
  store.setField("source", "other-source");
  expect(store.lastExecution).toBeNull();
  store.dispose();
});
it("does not attach a late timeout fact to a changed preview window", async () => {
  let reject!: (error: unknown) => void;
  const api = measuredApi(
    vi.fn().mockImplementation(
      () =>
        new Promise((_resolve, fail) => {
          reject = fail;
        }),
    ),
  );
  const store = draft(api);
  await store.validate();
  const pending = store.runPreview();
  store.setField("window", "1900-01-02T00:00:00Z");
  reject(
    new ApiError(422, "execution_budget_exceeded", null, null, {
      execution: executionFixture({
        calculation_status: "uncomputed",
        calculation_reason: "execution_budget_exceeded",
      }),
    }),
  );
  await pending;
  expect(store.lastExecution).toBeNull();
  expect(store.error).toBeNull();
  store.dispose();
});
it("does not interpret an expired client wait as server terminal computation", async () => {
  const api = measuredApi(
    vi.fn().mockRejectedValue(new ApiError(0, "preview_wait_timeout")),
  );
  const store = draft(api);
  await store.validate();
  await store.runPreview();
  expect(store.lastExecution).toBeNull();
  expect(store.preview).toBeNull();
  expect(api.preview).toHaveBeenCalledTimes(1);
  store.dispose();
});

it.each([
  ["name", ""],
  ["name", "   "],
  ["name", "a".repeat(201)],
  ["source", ""],
  ["duration", "0"],
  ["duration", "604801"],
  ["duration", "1.5"],
  ["timezone", ""],
  ["timezone", "Missing/Zone"],
  ["boundary", ""],
  ["boundary", "2026-02-30T00:00:00Z"],
  ["boundary", "2026-01-01T00:00:00"],
] as const)(
  "requires a valid process %s before checking the rule (%s)",
  async (field, value) => {
    const api = { validate: vi.fn() } as unknown as AggregatesApi;
    const store = draft(api);
    const text = store.text;
    expect(store.processValid).toBe(true);
    store.setField(field, value);
    expect(store.processValid).toBe(false);
    expect(store.processErrors[field]).toBeTruthy();
    await store.validate();
    expect(api.validate).not.toHaveBeenCalled();
    expect(store.localError).toBeTruthy();
    store.setField(field, validProcess[field]);
    expect(store.processValid).toBe(true);
    expect(store.text).toBe(text);
    expect(store.localError).toBe("");
    store.dispose();
  },
);

it("offers the first completed window while preserving the exact original boundary", async () => {
  const api = {
    validate: vi.fn().mockResolvedValue({ rule_hash: "hash" } as Validation),
    preview: vi.fn(),
  } as unknown as AggregatesApi;
  const store = draft(api);
  expect(store.window).toBe("1899-12-31T18:38:50.123456Z");
  await store.validate();
  expect(api.validate).toHaveBeenCalledWith(
    expect.objectContaining({
      schedule: {
        boundary,
        timezone: "Asia/Yekaterinburg",
        duration_seconds: 300,
      },
    }),
    expect.any(AbortSignal),
  );
  expect(store.validation).toBeTruthy();
  store.setField("window", "1900-01-01T00:00:01.123456+05:21:10");
  await store.validate();
  await store.runPreview();
  expect(api.preview).not.toHaveBeenCalled();
  expect(store.localError).toContain("выровнено");
  expect(store.canCreate).toBe(false);
  store.dispose();
});

it.each(["confirm", "cancel", "uncertain resume", "uncertain cancel"])(
  "keeps the edited trial independent of creation A on %s",
  async (action) => {
    vi.useFakeTimers();
    const a = previewFixture(),
      b = previewFixture({ rule_hash: "b".repeat(64) });
    const api = {
      ...measuredApi(vi.fn()),
      validate: vi
        .fn()
        .mockResolvedValueOnce({ rule_hash: a.rule_hash })
        .mockResolvedValueOnce({ rule_hash: b.rule_hash }),
      startPreview: vi
        .fn()
        .mockResolvedValueOnce({ id: "A", state: "complete", result: a })
        .mockResolvedValueOnce({ id: "B", state: "queued", result: null }),
      previewStatus: vi
        .fn()
        .mockResolvedValue({ id: "B", state: "complete", result: b }),
      create: vi
        .fn()
        .mockRejectedValueOnce(new ApiError(503, "unknown"))
        .mockResolvedValue(aggregateFixture()),
    } as unknown as AggregatesApi;
    const store = draft(api);
    try {
      await store.validate();
      await store.runPreview();
      await store.create();
      expect(store.unknownCreate).toBe(true);
      store.setField("duration", "600");
      await store.validate();
      await store.runPreview();
      expect(store.trial?.id).toBe("B");
      expect(api.previewAction).not.toHaveBeenCalled();
      const command =
        action === "uncertain resume"
          ? "resume"
          : action === "uncertain cancel"
            ? "cancel"
            : null;
      const paused = {
        id: "B",
        state: "paused" as const,
        processed_events: 1,
        total_events: 2,
        result: b,
        error: null,
      };
      if (command) {
        vi.mocked(api.previewAction)
          .mockResolvedValueOnce(paused)
          .mockRejectedValueOnce(new ApiError(503, "preview_command_unknown"));
        vi.mocked(api.previewStatus).mockResolvedValue(paused);
        await store.controlTrial("pause");
        expect(store.trial?.state).toBe("paused");
        await store.controlTrial(command);
        expect(store.checkingCommand).toBe(true);
        expect(api.previewStatus).not.toHaveBeenCalled();
      }
      if (action === "cancel") {
        store.setField("duration", "900");
        expect(api.previewAction).toHaveBeenCalledExactlyOnceWith(
          "B",
          "cancel",
        );
      }
      expect(await store.create()).toBeUndefined();
      const calls = vi.mocked(api.create).mock.calls;
      expect(calls[0][0].preview_id).toBe("A");
      expect(calls[1].slice(0, 2)).toEqual(calls[0].slice(0, 2));
      expect(store.dirty).toBe(true);
      expect(store.unknownCreate).toBe(false);
      await vi.advanceTimersByTimeAsync(command ? 30000 : 1500);
      expect(api.startPreview).toHaveBeenCalledTimes(2);
      if (command) {
        expect(api.previewStatus).toHaveBeenCalledExactlyOnceWith(
          "B",
          0,
          "",
          expect.any(AbortSignal),
        );
        expect(store.trial?.state).toBe("paused");
        expect(store.checkingCommand).toBe(false);
        expect(store.stopping).toBe(false);
        expect(store.busy).toBe(false);
        expect(store.commandError?.code).toBe("preview_command_unknown");
        expect(store.creationNotice).toContain(aggregateFixture().id);
        expect(store.preview).toBe(b);
        expect(
          vi
            .mocked(api.previewAction)
            .mock.calls.map(([id, action]) => [id, action]),
        ).toEqual([
          ["B", "pause"],
          ["B", command],
        ]);
        expect(api.create).toHaveBeenCalledTimes(2);
      } else if (action === "confirm") {
        expect(store.creationNotice).toContain(aggregateFixture().id);
        expect(store.success).toContain("Предварительный расчёт завершён");
        expect(store.duration).toBe("600");
        expect(api.previewStatus).toHaveBeenCalledExactlyOnceWith(
          "B",
          0,
          "",
          expect.any(AbortSignal),
        );
        expect(store.preview).toBe(b);
        expect(store.canCreate).toBe(true);
      } else {
        expect(api.previewStatus).not.toHaveBeenCalled();
        expect(store.trial).toBeNull();
      }
    } finally {
      store.dispose();
      vi.useRealTimers();
    }
  },
);

it.each(["pause", "cancel"] as const)(
  "retains a rejected %s through polling until a manual retry",
  async (action) => {
    vi.useFakeTimers();
    const result = previewFixture();
    const queued = { id: "A", state: "queued", result };
    const api = {
      ...measuredApi(vi.fn()),
      startPreview: vi.fn().mockResolvedValue(queued),
      previewStatus: vi.fn().mockResolvedValue(queued),
      previewAction: vi
        .fn()
        .mockRejectedValueOnce(new ApiError(409, "preview_command_not_saved"))
        .mockResolvedValue({
          ...queued,
          state: action === "pause" ? "paused" : "discard",
        }),
    } as unknown as AggregatesApi;
    const store = draft(api);
    try {
      await store.validate();
      await store.runPreview();
      await store.controlTrial(action);
      expect(store.stopping).toBe(false);
      expect(store.checkingCommand).toBe(false);
      await vi.advanceTimersByTimeAsync(2000);
      expect(api.previewStatus).toHaveBeenCalledTimes(2);
      expect(store.trial?.state).toBe("queued");
      expect(store.commandError?.code).toBe("preview_command_not_saved");
      expect(api.previewAction).toHaveBeenCalledTimes(1);
      await store.controlTrial(action);
      expect(api.previewAction).toHaveBeenCalledTimes(2);
      expect(store.commandError).toBeNull();
      if (action === "pause") expect(store.trial?.state).toBe("paused");
      else expect(store.trial).toBeNull();
    } finally {
      store.dispose();
      vi.useRealTimers();
    }
  },
);

it.each(["pause", "cancel"] as const)(
  "resolves an uncertain %s only by reading its status",
  async (action) => {
    vi.useFakeTimers();
    const queued = { id: "A", state: "queued", result: previewFixture() };
    const api = {
      ...measuredApi(vi.fn()),
      startPreview: vi.fn().mockResolvedValue(queued),
      previewAction: vi
        .fn()
        .mockRejectedValue(new ApiError(503, "preview_command_unknown")),
      previewStatus: vi
        .fn()
        .mockResolvedValueOnce(queued)
        .mockResolvedValue({
          ...queued,
          state: action === "pause" ? "paused" : "discard",
        }),
    } as unknown as AggregatesApi;
    const store = draft(api);
    try {
      await store.validate();
      await store.runPreview();
      await store.controlTrial(action);
      expect(store.checkingCommand).toBe(true);
      await store.controlTrial(action);
      await vi.advanceTimersByTimeAsync(1000);
      expect(store.checkingCommand).toBe(false);
      expect(store.commandError?.code).toBe("preview_command_unknown");
      await vi.advanceTimersByTimeAsync(600);
      expect(store.commandError).toBeNull();
      expect(api.previewStatus).toHaveBeenCalledTimes(2);
      expect(api.previewAction).toHaveBeenCalledTimes(1);
    } finally {
      store.dispose();
      vi.useRealTimers();
    }
  },
);

it("awaits the actual pause and resumes polling after preview_stopping", async () => {
  vi.useFakeTimers();
  const result = previewFixture();
  const api = {
    ...measuredApi(vi.fn()),
    startPreview: vi
      .fn()
      .mockResolvedValue({ id: "A", state: "running", result }),
    previewAction: vi
      .fn()
      .mockRejectedValueOnce(new ApiError(409, "preview_stopping"))
      .mockResolvedValue({ state: "discard" }),
    previewStatus: vi
      .fn()
      .mockResolvedValueOnce({
        id: "A",
        state: "running",
        error: "preview_stopping",
        result: null,
      })
      .mockResolvedValueOnce({ id: "A", state: "paused", result }),
  } as unknown as AggregatesApi;
  const store = draft(api);
  try {
    await store.validate();
    await store.runPreview();
    await store.controlTrial("pause");
    expect(store.stopping).toBe(true);
    await vi.advanceTimersByTimeAsync(1000);
    expect(store.canCreate).toBe(false);
    expect(store.stopping).toBe(true);
    await vi.advanceTimersByTimeAsync(600);
    expect(store.trial?.state).toBe("paused");
    expect(store.canCreate).toBe(true);
    expect(api.previewAction).toHaveBeenCalledTimes(1);
  } finally {
    store.dispose();
    vi.useRealTimers();
  }
});

it("replays an unknown request with its exact body/key while the edited process is invalid", async () => {
  const api = {
    validate: vi.fn().mockResolvedValue({ rule_hash: "hash" } as Validation),
    startPreview: vi.fn().mockResolvedValue({
      id: "trial",
      state: "complete",
      result: { rule_hash: "hash" } as Preview,
    }),
    previewAction: vi.fn().mockResolvedValue({ state: "discard" }),
    create: vi
      .fn()
      .mockRejectedValueOnce(new ApiError(503, "http_error"))
      .mockResolvedValue({ id: "confirmed-old" } as Aggregate),
  } as unknown as AggregatesApi;
  const store = draft(api);
  store.setField("window", "1900-01-01T00:00:00.123456+05:21:10");
  await store.validate();
  await store.runPreview();
  await store.create();
  expect(store.unknownCreate).toBe(true);
  store.setField("name", "");
  store.setField("duration", "bad");
  const text =
    '{"features":[{"key":"new_events","name":"Новый признак","op":"count"}]}';
  store.setText(text);
  expect(store.processValid).toBe(false);
  expect(store.canCreate).toBe(true);
  expect(await store.create()).toBeUndefined();
  const calls = vi.mocked(api.create).mock.calls;
  expect(calls).toHaveLength(2);
  expect(printAggregate(calls[1][0])).toBe(printAggregate(calls[0][0]));
  expect(calls[1][1]).toBe(calls[0][1]);
  expect(calls[1][0].schedule.boundary).toBe(boundary);
  expect(store.unknownCreate).toBe(false);
  expect(store.dirty).toBe(true);
  expect(store.name).toBe("");
  expect(store.duration).toBe("bad");
  expect(store.text).toBe(text);
  store.setField("name", "Новый агрегат");
  store.setField("duration", "600");
  expect(store.processValid).toBe(true);
  expect(store.text).toBe(text);
  expect(store.canCreate).toBe(false);
  store.dispose();
});

it.each([false, true])(
  "restores only the unresolved create intent after navigation, edited=%s",
  async (edited) => {
    const api = {
      validate: vi.fn().mockResolvedValue({ rule_hash: "hash" } as Validation),
      startPreview: vi.fn().mockResolvedValue({
        id: "trial",
        state: "complete",
        result: { rule_hash: "hash" } as Preview,
      }),
      previewAction: vi.fn().mockResolvedValue({ state: "discard" }),
      create: vi
        .fn()
        .mockRejectedValueOnce(new ApiError(503, "http_error"))
        .mockResolvedValue({ id: "saved" } as Aggregate),
    } as unknown as AggregatesApi;
    const owner = {};
    const first = draft(api);
    first.bindScope(owner, "actor-one");
    await first.validate();
    await first.runPreview();
    await first.create();
    const [body, key] = vi.mocked(api.create).mock.calls[0];
    first.dispose();
    const returned = new DraftStore(api);
    returned.bindScope(owner, "actor-one");
    expect(returned.unknownCreate).toBe(true);
    expect(returned.canCreate).toBe(true);
    expect(returned.trial).toBeNull();
    if (edited) returned.setField("name", "Исправленное имя");
    const saved = await returned.create();
    expect(returned.dirty).toBe(edited);
    expect(saved?.id).toBe(edited ? undefined : "saved");
    if (edited) expect(returned.name).toBe("Исправленное имя");
    else expect(returned.success).toBe("");
    expect(returned.trial).toBeNull();
    expect(api.startPreview).toHaveBeenCalledTimes(1);
    expect(api.previewAction).not.toHaveBeenCalled();
    expect(body.preview_id).toBe("trial");
    expect(printAggregate(vi.mocked(api.create).mock.calls[1][0])).toBe(
      printAggregate(body),
    );
    expect(vi.mocked(api.create).mock.calls[1][1]).toBe(key);
    returned.dispose();
    const actor = new DraftStore(api);
    actor.bindScope(owner, "actor-two");
    expect(actor.unknownCreate).toBe(false);
    actor.dispose();
  },
);

it("does not bypass unknown creation from copy A by opening new or copy B", async () => {
  const api = {
    copy: vi.fn().mockResolvedValue({
      source_id: "source-A",
      schedule: {
        boundary: "2026-01-01T00:00:00Z",
        timezone: "UTC",
        duration_seconds: 300,
      },
      aggregate_rule: {
        features: [{ key: "events", name: "Events", op: "count" }],
      },
    }),
    create: vi.fn().mockRejectedValue(new ApiError(0, "network_error")),
  } as unknown as AggregatesApi;
  const owner = {};
  const first = new DraftStore(api, "copy-A");
  first.bindScope(owner, "actor-one");
  first.setOperators([
    { name: "count", kind: "feature", parameters: [] },
  ] as unknown as Operator[]);
  await first.loadCopy();
  first.setField("name", "Копия А");
  first.validation = { rule_hash: "hash" } as Validation;
  first.preview = {} as Preview;
  await first.create();
  const [original, key] = vi.mocked(api.create).mock.calls[0];
  first.dispose();
  for (const copyId of ["", "copy-B"]) {
    const next = new DraftStore(api, copyId);
    next.bindScope(owner, "actor-one");
    expect(next.unknownCreate).toBe(true);
    expect(next.source).toBe("source-A");
    await next.loadCopy();
    await next.create();
    const [body, replayKey] = vi.mocked(api.create).mock.calls.at(-1)!;
    expect(printAggregate(body)).toBe(printAggregate(original));
    expect(replayKey).toBe(key);
    next.dispose();
  }
  expect(api.copy).toHaveBeenCalledTimes(1);
  const changed = new DraftStore(api, "copy-B");
  changed.bindScope(owner, "actor-two");
  expect(changed.unknownCreate).toBe(false);
  changed.dispose();
});

it("keeps creation available while a partial preview refreshes and ignores late replies", async () => {
  const result = previewFixture();
  const partial = {
    id: "owned",
    state: "running",
    processed_events: 2,
    total_events: 3,
    result,
  };
  let reply!: (status: typeof partial) => void;
  const api = {
    ...measuredApi(vi.fn()),
    startPreview: vi
      .fn()
      .mockResolvedValue({ ...partial, result: null, processed_events: 0 }),
    previewStatus: vi
      .fn()
      .mockResolvedValueOnce(partial)
      .mockImplementation(
        () =>
          new Promise((resolve) => {
            reply = resolve;
          }),
      ),
    previewAction: vi.fn().mockResolvedValue({ ...partial, state: "paused" }),
    create: vi.fn().mockResolvedValue(aggregateFixture()),
  } as unknown as AggregatesApi;
  const store = draft(api);
  await store.validate();
  await store.runPreview();
  expect(store.canCreate).toBe(false);
  await store.readTrial();
  expect(store.partial).toBe(true);
  const pending = store.readTrial();
  expect(store.canCreate).toBe(true);
  await store.controlTrial("pause");
  reply({ ...partial, state: "complete" });
  await pending;
  expect(store.trial?.state).toBe("paused");
  expect(store.canCreate).toBe(true);
  await store.create();
  expect(api.create).toHaveBeenCalledWith(
    expect.objectContaining({ preview_id: "owned" }),
    expect.any(String),
    expect.any(AbortSignal),
  );
  expect(api.startPreview).toHaveBeenCalledTimes(1);
  expect(store.canCreate).toBe(false);
  store.dispose();
});

it("cancels the owned trial on changed settings and cannot restore a stale result", async () => {
  const api = {
    ...measuredApi(vi.fn()),
    startPreview: vi.fn().mockResolvedValue({
      id: "old",
      state: "queued",
      result: previewFixture(),
    }),
  } as unknown as AggregatesApi;
  const store = draft(api);
  await store.validate();
  await store.runPreview();
  expect(store.canCreate).toBe(true);
  store.setField("duration", "240");
  expect(api.previewAction).toHaveBeenCalledWith("old", "cancel");
  expect(store.canCreate).toBe(false);
  store.dispose();
});
