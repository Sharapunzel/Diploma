import { describe, expect, it, vi } from "vitest";
import { ApiClient, ApiError } from "../../app/api/client";
import { SessionStore } from "../../app/stores/SessionStore";
import type { DetectorsApi, HistoryCheck } from "../../app/api/detectors";
import type { AggregatesApi } from "../../app/api/aggregates";
import {
  CommandStore,
  DetectorWorkspace,
  DraftStore,
  ListStore,
  strictInteger,
} from "./Workspace";
import { exact } from "../../app/api/aggregateJson";
import { fixture, id, receipt } from "./testData";
function service() {
  return {
    command: vi.fn().mockResolvedValue(receipt()),
    card: vi.fn().mockResolvedValue(fixture()),
    list: vi
      .fn()
      .mockResolvedValue({ items: [], total: 0, limit: 25, offset: 0 }),
  };
}
function deferred<T>() {
  let resolve!: (v: T) => void;
  const promise = new Promise<T>((r) => {
    resolve = r;
  });
  return { promise, resolve };
}
describe("detector command intents", () => {
  it("locks duplicate sends, freezes unknown body/key, and retries only explicitly", async () => {
    const api = service();
    const pending = deferred<never>();
    api.command.mockReturnValueOnce(pending.promise);
    const s = new CommandStore(api as unknown as DetectorsApi, null);
    const first = s.send("create", {});
    await s.send("create", {});
    expect(api.command).toHaveBeenCalledTimes(1);
    pending.resolve(Promise.reject(new ApiError(0, "network_error")) as never);
    await first;
    const old = api.command.mock.calls[0];
    expect(s.outcome).toBe("unknown");
    await s.send("stop");
    expect(api.command).toHaveBeenCalledTimes(1);
    await s.retry();
    expect(api.command.mock.calls[1].slice(0, 4)).toEqual(old.slice(0, 4));
    expect(s.card?.id).toBe(id);
    s.dispose();
  });
  it("receipt confirms command even when following GET fails; later read needs no POST", async () => {
    const api = service();
    api.card.mockRejectedValueOnce(new ApiError(503, "http_error"));
    const s = new CommandStore(api as unknown as DetectorsApi, id);
    await s.send("start");
    expect(s.outcome).toBe("confirmed");
    expect(s.receipt).not.toBeNull();
    expect(s.readError).not.toBeNull();
    await s.send("stop");
    expect(api.command).toHaveBeenCalledTimes(1);
    await s.load();
    expect(api.command).toHaveBeenCalledTimes(1);
    expect(s.card).not.toBeNull();
    s.dispose();
  });
  it("invalid/5xx stays unknown, valid GET resolves it; failed-start gets a new intent", async () => {
    const api = service();
    api.command.mockRejectedValueOnce(new ApiError(200, "invalid_response"));
    const s = new CommandStore(api as unknown as DetectorsApi, id);
    await s.send("start");
    const old = s.intent?.key;
    await s.load();
    expect(s.outcome).toBeNull();
    await s.send("start");
    expect(api.command.mock.calls[1][3]).not.toBe(old);
    s.dispose();
  });
  it("late GET cannot overwrite a command or disposed context", async () => {
    const api = service(),
      d = deferred<ReturnType<typeof fixture>>();
    api.card.mockReturnValueOnce(d.promise);
    const s = new CommandStore(api as unknown as DetectorsApi, id);
    const load = s.load();
    await s.send("stop");
    d.resolve({ ...fixture(), name: "stale" });
    await load;
    expect(s.card?.name).toBe("RCF");
    const next = deferred<ReturnType<typeof fixture>>();
    api.card.mockReturnValueOnce(next.promise);
    const read = s.load();
    s.dispose();
    next.resolve(fixture());
    await read;
    expect(s.card).toBeNull();
    expect(s.lifecycle.pending.size).toBe(0);
  });
  it("definitive refusal permits a corrected command", async () => {
    const api = service();
    api.command.mockRejectedValueOnce(
      new ApiError(409, "idempotency_conflict"),
    );
    const s = new CommandStore(api as unknown as DetectorsApi, id);
    await s.send("start");
    expect(s.outcome).toBeNull();
    expect(s.intent).toBeNull();
    s.dispose();
  });
  it("retired create key requires a new explicit submission with a fresh key", async () => {
    const api = service();
    api.command.mockRejectedValueOnce(
      new ApiError(409, "detector_create_key_retired"),
    );
    const s = new CommandStore(api as unknown as DetectorsApi, null);
    await s.send("create", {});
    expect(s.outcome).toBeNull();
    expect(s.intent).toBeNull();
    await s.retry();
    expect(api.command).toHaveBeenCalledTimes(1);
    await s.send("create", {});
    expect(api.command).toHaveBeenCalledTimes(2);
    expect(api.command.mock.calls[1][3]).not.toBe(api.command.mock.calls[0][3]);
    s.dispose();
  });
});
describe("draft and list", () => {
  it.each(["general", "entity"] as const)(
    "allows %s creation before first start and gates history until refresh",
    async (kind) => {
      const api = { ...service(), history: vi.fn() };
      const aggregate = {
        id,
        kind,
        state: "active",
        execution_mode: "current",
        duration_seconds: 60,
        paused: false,
        started: false,
      };
      const list = vi.fn().mockResolvedValue({ items: [aggregate], total: 1 });
      const draft = new DraftStore(
        api as unknown as DetectorsApi,
        { list } as unknown as AggregatesApi,
      );
      try {
        draft.setKind(kind);
        await draft.catalog();
        draft.change("aggregateId", id);
        draft.change("name", "Без запуска");
        if (kind === "entity") draft.change("historyK", "3");
        expect(draft.payload()).toMatchObject({ kind, aggregate_id: id });
        expect(draft.historyKey).toBeNull();
        await draft.checkHistory();
        expect(api.history).not.toHaveBeenCalled();
        list.mockResolvedValue({
          items: [{ ...aggregate, started: true }],
          total: 1,
        });
        await draft.catalog();
        expect(draft.historyKey).toBeTruthy();
        await draft.checkHistory();
        expect(api.history).toHaveBeenCalledOnce();
        expect(api.command).not.toHaveBeenCalled();
      } finally {
        draft.dispose();
      }
    },
  );
  it("keeps entity K and time options in create requests while paging history candidates", async () => {
    const api = {
      ...service(),
      history: vi.fn().mockResolvedValue({
        status: "suitable",
        entity_history: {
          page: { total: 0, limit: 20, offset: 0, items: [] },
        },
      }),
    };
    const aggregate = {
      id,
      kind: "entity",
      state: "active",
      execution_mode: "current",
      duration_seconds: 60,
      paused: false,
      active_cleanup_id: null,
    };
    const aggregates = {
      list: vi.fn().mockResolvedValue({ items: [aggregate], total: 1 }),
    };
    const draft = new DraftStore(
      api as unknown as DetectorsApi,
      aggregates as unknown as AggregatesApi,
    );
    draft.setKind("entity");
    await draft.catalog();
    expect(aggregates.list.mock.calls[0][2].kind).toBe("entity");
    draft.change("aggregateId", id);
    draft.change("name", "По сотрудникам");
    expect(draft.payload()).toBeNull();
    expect(draft.errors.historyK).toBeTruthy();
    draft.change("historyK", "3");
    draft.setTimeOfDay(true);
    draft.setHistoryOption("includeEmptyWindows", true);
    draft.setHistoryOption("allowEmptyIncomplete", true);
    draft.searchEntity("alice");
    draft.entityPage(40);
    await draft.checkHistory();
    expect(api.history.mock.calls[0][0]).toMatchObject({
      kind: "entity",
      include_time_of_day: true,
      entity_search: "alice",
      entity_offset: 40,
      include_empty_windows: false,
      allow_empty_incomplete: false,
    });
    expect(exact(api.history.mock.calls[0][0].history_k)).toBe("3");
    const body = draft.payload();
    expect(body).toMatchObject({
      kind: "entity",
      include_time_of_day: true,
      include_empty_windows: false,
    });
    expect(body).not.toHaveProperty("entity_search");
    expect(body).not.toHaveProperty("entity_offset");
    draft.dispose();
  });
  it("changes detector kind before pagination and clears filters from the other list", async () => {
    const api = service();
    const list = new ListStore(api as unknown as DetectorsApi);
    list.aggregate = id;
    list.execution = "running";
    await list.selectKind("entity");
    expect(api.list.mock.calls[0][0]).toMatchObject({
      kind: "entity",
      offset: 0,
      limit: 25,
    });
    expect(api.list.mock.calls[0][0]).not.toHaveProperty("aggregate_id");
    expect(api.list.mock.calls[0][0]).not.toHaveProperty("execution_state");
    list.dispose();
  });
  it("reloads the same kind with its page and filters even when the cached page becomes empty", async () => {
    const api = service();
    api.list
      .mockResolvedValueOnce({
        items: [fixture()],
        total: 26,
        limit: 25,
        offset: 25,
      })
      .mockResolvedValueOnce({ items: [], total: 0, limit: 25, offset: 25 })
      .mockResolvedValueOnce({ items: [], total: 0, limit: 25, offset: 25 });
    const list = new ListStore(api as unknown as DetectorsApi);
    const filters = {
      aggregate: id,
      execution: "running",
      kind: "general" as const,
    };
    await list.load(25, filters);
    expect(list.items).toHaveLength(1);
    await list.selectKind("general");
    expect(list.items).toHaveLength(0);
    await list.selectKind("general");
    expect(api.list).toHaveBeenCalledTimes(3);
    for (const [params] of api.list.mock.calls)
      expect(params).toMatchObject({
        kind: "general",
        offset: 25,
        aggregate_id: id,
        execution_state: "running",
      });
    list.dispose();
  });
  it("selects the new kind before pagination and ignores the late old-kind page", async () => {
    const api = service();
    const old = deferred<{
      items: ReturnType<typeof fixture>[];
      total: number;
      limit: number;
      offset: number;
    }>();
    api.list.mockReturnValueOnce(old.promise).mockResolvedValueOnce({
      items: [{ ...fixture(), kind: "entity", name: "Новый вид" }],
      total: 1,
      limit: 25,
      offset: 0,
    });
    const list = new ListStore(api as unknown as DetectorsApi);
    const previous = list.load(25, {
      aggregate: id,
      execution: "running",
      kind: "general",
    });
    const oldSignal = api.list.mock.calls[0][1] as AbortSignal;
    await list.selectKind("entity");
    expect(oldSignal.aborted).toBe(true);
    expect(api.list).toHaveBeenCalledTimes(2);
    expect(api.list.mock.calls[1][0]).toMatchObject({
      kind: "entity",
      offset: 0,
      limit: 25,
    });
    expect(api.list.mock.calls[1][0]).not.toHaveProperty("aggregate_id");
    expect(api.list.mock.calls[1][0]).not.toHaveProperty("execution_state");
    old.resolve({ items: [fixture()], total: 26, limit: 25, offset: 25 });
    await previous;
    expect(list.kind).toBe("entity");
    expect(list.offset).toBe(0);
    expect(list.items.map((row) => row.name)).toEqual(["Новый вид"]);
    list.dispose();
  });
  it("keeps only matching history diagnostics and saves a valid draft after a failed check", async () => {
    const api = { ...service(), history: vi.fn() };
    const aggregate = {
      id,
      kind: "general",
      state: "active",
      execution_mode: "current",
      duration_seconds: 2,
      paused: false,
      active_cleanup_id: null,
    };
    const aggregates = {
      list: vi.fn().mockResolvedValue({ items: [aggregate], total: 1 }),
    };
    const draft = new DraftStore(
      api as unknown as DetectorsApi,
      aggregates as unknown as AggregatesApi,
    );
    await draft.catalog();
    draft.change("aggregateId", id);
    draft.change("name", "Архив");
    expect(draft.payload()).toMatchObject({
      history_mode: "automatic",
      evaluation_mode: "after_warmup",
    });
    const old = deferred<HistoryCheck>();
    api.history
      .mockReturnValueOnce(old.promise)
      .mockRejectedValueOnce(new ApiError(503, "temporary_unavailable"));
    const outdated = draft.checkHistory();
    const signal = api.history.mock.calls[0][1] as AbortSignal;
    draft.selectHistory("manual");
    draft.change("historyStart", "2026-07-02T00:00:00Z");
    draft.change("historyEnd", "2026-07-02T00:00:12Z");
    draft.selectEvaluation("custom");
    draft.change("evaluationStart", "2026-07-02T00:00:13Z");
    draft.change("seed", "9223372036854775807");
    draft.cancelHistory();
    expect(signal.aborted).toBe(true);
    await draft.checkHistory();
    expect(api.history.mock.calls[1][0]).toMatchObject({
      history_mode: "manual",
      history_start_utc: "2026-07-02T00:00:00Z",
      history_end_utc: "2026-07-02T00:00:12Z",
      evaluation_mode: "custom",
      evaluation_start_utc: "2026-07-02T00:00:13Z",
    });
    expect(exact(api.history.mock.calls[1][0].config.seed)).toBe(
      "9223372036854775807",
    );
    expect(draft.currentHistoryError).toMatchObject({ status: 503 });
    old.resolve({ status: "suitable" } as HistoryCheck);
    await outdated;
    expect(draft.currentHistory).toBeNull();
    await draft.submit();
    expect(api.command).toHaveBeenCalledTimes(1);
    draft.dispose();
  });
  it("destroys actor intents and draft when session identity changes", () => {
    const client = new ApiClient(),
      session = new SessionStore(client),
      workspace = new DetectorWorkspace(client, session);
    const old = workspace.draft;
    old.change("name", "Чужой черновик");
    old.command.intent = {
      action: "create",
      target: null,
      body: {},
      key: "actor-key",
    };
    session.accept(
      {
        authenticated: true,
        user: { id, username: "admin", email: null, display_name: "Admin" },
        role: "admin",
        permissions: ["detectors.read", "detectors.write"],
        authentication_method: "local",
        csrf_token: "synthetic",
      },
      session.version,
    );
    expect(old.command.intent).toBeNull();
    expect(workspace.draft).not.toBe(old);
    expect(workspace.draft.name).toBe("");
    workspace.dispose();
    session.dispose();
  });
  it("validates strict int64, defaults, accelerated step and output before POST", async () => {
    expect(
      exact(strictInteger("9223372036854775807", undefined, 2n ** 63n - 1n)),
    ).toBe("9223372036854775807");
    for (const bad of ["1.5", "1e2", "true", " 1"])
      expect(() => strictInteger(bad)).toThrow();
    const api = service();
    const aggregates = {
      list: vi.fn().mockResolvedValue({
        items: [
          {
            id,
            kind: "general",
            state: "active",
            duration_seconds: 2,
            semantic_basis: "event_time",
            execution_mode: "current",
            paused: false,
            active_cleanup_id: null,
          },
        ],
        total: 101,
      }),
    };
    const s = new DraftStore(
      api as unknown as DetectorsApi,
      aggregates as unknown as AggregatesApi,
    );
    await s.catalog();
    expect(aggregates.list.mock.calls[0][0]).toBe(0);
    expect(aggregates.list.mock.calls[0][2]).toEqual({
      limit: 10,
      state: "active",
      kind: "general",
    });
    s.change("aggregateId", id);
    s.change("name", " RCF ");
    expect(s.payload()?.name).toBe("RCF");
    expect(s.payload()?.step_seconds).toBeNull();
    const historyKey = s.historyKey;
    expect(s.payload()?.config).toMatchObject({
      adaptation_mode: "adaptive",
      adaptation_speed: "standard",
    });
    s.selectAdaptationSpeed("slow");
    expect(s.payload()?.config.adaptation_speed).toBe("slow");
    s.selectAdaptationMode("fixed");
    expect(s.payload()?.config.adaptation_mode).toBe("fixed");
    expect(s.payload()?.config).not.toHaveProperty("adaptation_speed");
    expect(s.historyKey).toBe(historyKey);
    s.mode(true);
    s.change("step", "3");
    expect(s.payload()).toBeNull();
    s.change("step", "1");
    s.change("seed", "9223372036854775808");
    expect(s.payload()).toBeNull();
    s.change("seed", "-9223372036854775808");
    s.change("output", "2");
    expect(s.payload()).toBeNull();
    s.change("sample", "2");
    expect(s.payload()).not.toBeNull();
    s.change("name", "🚀".repeat(200));
    expect(s.payload()).not.toBeNull();
    s.change("name", "🚀".repeat(201));
    expect(s.payload()).toBeNull();
    s.change("name", "RCF");
    await s.submit();
    expect(api.command).toHaveBeenCalledTimes(1);
    expect(api.command.mock.calls[0][0]).toBe("create");
    s.dispose();
  });
  it("filter resets pagination and ignores obsolete response", async () => {
    const api = service(),
      d = deferred<{ items: never[]; total: number }>();
    api.list.mockReturnValueOnce(d.promise);
    const s = new ListStore(api as unknown as DetectorsApi);
    const old = s.load(50);
    await s.filter(id, "running");
    d.resolve({ items: [], total: 99 });
    await old;
    expect(s.offset).toBe(0);
    expect(s.total).toBe(0);
    s.dispose();
  });
  it("searches the whole active catalog, ignores late q, and retains the selected snapshot", async () => {
    const api = service(),
      old = deferred<{ items: never[]; total: number }>();
    const selected = {
      id,
      kind: "general",
      state: "active",
      name: "Выбранный агрегат",
      source_name: "Источник A",
      duration_seconds: 2,
      semantic_basis: "event_time",
      execution_mode: "current",
      paused: false,
      active_cleanup_id: null,
    };
    const aggregates = {
      list: vi
        .fn()
        .mockResolvedValueOnce({ items: [selected], total: 60 })
        .mockReturnValueOnce(old.promise)
        .mockResolvedValueOnce({ items: [], total: 0 })
        .mockRejectedValueOnce(new ApiError(503, "http_error"))
        .mockResolvedValueOnce({ items: [selected], total: 1 }),
    };
    const s = new DraftStore(
      api as unknown as DetectorsApi,
      aggregates as unknown as AggregatesApi,
    );
    await s.catalog();
    s.change("aggregateId", id);
    s.change("name", "RCF");
    s.search("старый");
    const first = s.catalog();
    s.search("новый");
    await s.catalog();
    old.resolve({ items: [], total: 99 });
    await first;
    expect(s.total).toBe(0);
    expect(s.selected).toEqual(selected);
    expect(s.payload()?.aggregate_id).toBe(id);
    s.search("ошибка");
    await s.catalog();
    expect(s.catalogError).toBeInstanceOf(ApiError);
    expect(s.selected).toEqual(selected);
    await s.catalog();
    expect(s.catalogError).toBeNull();
    expect(aggregates.list.mock.calls[4][2]).toEqual({
      limit: 10,
      state: "active",
      kind: "general",
      q: "ошибка",
    });
    s.command.outcome = "unknown";
    const count = aggregates.list.mock.calls.length;
    s.search("обход");
    await s.catalog();
    s.change("aggregateId", "other");
    expect(s.query).toBe("ошибка");
    expect(s.aggregateId).toBe(id);
    expect(aggregates.list).toHaveBeenCalledTimes(count);
    s.dispose();
  });
  it.each([
    { execution_mode: "retired" },
    { paused: true },
    { active_cleanup_id: id },
  ])(
    "preserves an unavailable aggregate selection without creating a model: %o",
    async (change) => {
      const api = service();
      const selected = {
        id,
        kind: "general",
        state: "active",
        duration_seconds: 2,
        semantic_basis: "event_time",
        execution_mode: "current",
        paused: false,
        active_cleanup_id: null,
        ...change,
      };
      const s = new DraftStore(
        api as unknown as DetectorsApi,
        {
          list: vi.fn().mockResolvedValue({ items: [selected], total: 1 }),
        } as unknown as AggregatesApi,
      );
      try {
        await s.catalog();
        s.change("aggregateId", id);
        s.change("name", "Модель");
        await s.submit();
        expect(s.selected?.id).toBe(id);
        expect(s.errors.aggregateId).toContain("без паузы");
        expect(api.command).not.toHaveBeenCalled();
      } finally {
        s.dispose();
      }
    },
  );
});
