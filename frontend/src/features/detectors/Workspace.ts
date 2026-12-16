import { makeAutoObservable, observable, reaction, runInAction } from "mobx";
import { AggregatesApi, type Aggregate } from "../../app/api/aggregates";
import { ApiClient, ApiError } from "../../app/api/client";
import {
  exact,
  LosslessNumber,
  printAggregate,
  type Json,
} from "../../app/api/aggregateJson";
import {
  DetectorsApi,
  type Action,
  type AdaptationMode,
  type AdaptationSpeed,
  type DetectorCard,
  type DetectorInput,
  type DetectorKind,
  type DetectorSummary,
  type EntityPage,
  type EvaluationMode,
  type HistoryCheck,
  type HistoryInput,
  type HistoryMode,
  type Receipt,
} from "../../app/api/detectors";
import type { SessionStore } from "../../app/stores/SessionStore";
import { RequestLifecycle } from "../resources/RequestLifecycle";
import { maxWarmupWindows, minimumAcceleratedWindows } from "./settings";

export type Intent =
  | {
      action: Action;
      target: string | null;
      body: DetectorInput | Record<string, never>;
      key: string;
    }
  | {
      action: "delete";
      target: string;
      body: Record<string, never>;
      key: null;
    };
export function unknownOutcome(e: unknown) {
  return (
    !(e instanceof ApiError) ||
    e.status === 0 ||
    e.status >= 500 ||
    e.code === "invalid_response" ||
    e.code === "detector_command_unconfirmed"
  );
}
export function strictInteger(text: string, min?: bigint, max?: bigint): Json {
  if (!/^-?\d+$/.test(text))
    throw new Error("Введите целое число без дроби или экспоненты.");
  const n = BigInt(text);
  if ((min !== undefined && n < min) || (max !== undefined && n > max))
    throw new Error("Число вне допустимого диапазона.");
  return new LosslessNumber(n.toString());
}
export class CommandStore {
  lifecycle = new RequestLifecycle();
  intent: Intent | null = null;
  receipt: Receipt | null = null;
  outcome: "unknown" | "confirmed" | null = null;
  error: unknown = null;
  readError: unknown = null;
  card: DetectorCard | null = null;
  success = "";
  deleted = false;
  needsRead = false;
  readVersion = 0;
  constructor(
    private api: DetectorsApi,
    public id: string | null,
  ) {
    makeAutoObservable(
      this,
      {
        api: false,
        intent: observable.ref,
        receipt: observable.ref,
        card: observable.ref,
      } as never,
      { autoBind: true },
    );
  }
  get busy() {
    return this.lifecycle.isPending("command");
  }
  async load() {
    if (!this.id || this.busy || this.deleted) return;
    return this.lifecycle.once("load", async () => {
      const r = this.lifecycle.begin("read");
      try {
        const card = await this.api.card(this.id!, r.signal);
        if (r.current())
          runInAction(() => {
            this.card = card;
            this.readError = null;
            this.needsRead = false;
            this.readVersion++;
            if (
              this.outcome === "unknown" &&
              this.intent?.action !== "delete"
            ) {
              this.outcome = null;
              this.intent = null;
            }
          });
      } catch (e) {
        if (r.current())
          runInAction(() => {
            this.readError = e;
          });
      }
    });
  }
  async send(
    action: Intent["action"],
    body: Intent["body"] = {},
    retry = false,
  ) {
    if (
      this.busy ||
      this.deleted ||
      (action === "delete" && !this.id) ||
      (!retry && (this.outcome === "unknown" || this.needsRead)) ||
      (retry && !this.intent)
    )
      return;
    this.lifecycle.cancel("read");
    this.lifecycle.cancel("load");
    if (!retry) {
      this.intent =
        action === "delete"
          ? { action, target: this.id!, body: {}, key: null }
          : { action, target: this.id, body, key: crypto.randomUUID() };
      this.receipt = null;
      this.outcome = null;
    }
    const intent = this.intent!;
    await this.lifecycle.once("command", async () => {
      const r = this.lifecycle.begin("mutation");
      this.error = null;
      this.readError = null;
      this.success = "";
      try {
        if (intent.action === "delete") {
          await this.api.remove(intent.target, r.signal);
          if (r.current())
            runInAction(() => {
              this.deleted = true;
              this.card = null;
              this.outcome = "confirmed";
              this.intent = null;
              this.success = "Детектор удалён. Его находки сохранены.";
            });
          return;
        }
        const receipt = await this.api.command(
          intent.action,
          intent.target,
          intent.body,
          intent.key,
          r.signal,
        );
        if (r.current())
          runInAction(() => {
            this.receipt = receipt;
            this.id = receipt.detector_id;
            this.outcome = "confirmed";
            this.needsRead = true;
            this.intent = null;
            this.success =
              intent.action === "create"
                ? "Детектор создан без запуска."
                : intent.action === "start"
                  ? "Команда запуска подтверждена. Готовность модели покажет блок прогрева."
                  : "Команда остановки подтверждена. Текущее состояние читается отдельно.";
          });
      } catch (e) {
        if (r.current())
          runInAction(() => {
            this.error = e;
            this.outcome = unknownOutcome(e) ? "unknown" : null;
            if (!this.outcome) this.intent = null;
          });
      }
    });
    if (this.receipt && this.outcome === "confirmed") await this.load();
  }
  retry() {
    return this.intent
      ? this.send(this.intent.action, this.intent.body, true)
      : Promise.resolve();
  }
  pause() {
    this.lifecycle.cancel("read");
    this.lifecycle.cancel("load");
  }
  dispose() {
    this.lifecycle.dispose();
    this.intent = null;
    this.receipt = null;
    this.card = null;
    this.error = null;
    this.readError = null;
    this.id = null;
    this.outcome = null;
    this.needsRead = false;
    this.success = "";
    this.deleted = false;
  }
}
export class DraftStore {
  kind: DetectorKind = "general";
  name = "";
  aggregateId = "";
  accelerated = false;
  includeEmptyWindows = false;
  allowEmptyIncomplete = false;
  allowWarmupGaps = false;
  step = "1";
  trees = "100";
  sample = "256";
  output = "256";
  seed = "42";
  historyK = "";
  includeTimeOfDay = false;
  entitySearch = "";
  entityOffset = 0;
  entityLimit = 20;
  selectedEntityKey: string | null = null;
  adaptationMode: AdaptationMode = "adaptive";
  adaptationSpeed: AdaptationSpeed = "standard";
  historyMode: HistoryMode = "automatic";
  historyStart = "";
  historyEnd = "";
  evaluationMode: EvaluationMode = "after_warmup";
  evaluationStart = "";
  historyResult: {
    key: string;
    aggregateId: string;
    data: HistoryCheck;
  } | null = null;
  historyError: { key: string; error: unknown } | null = null;
  dirty = false;
  errors: Record<string, string> = {};
  aggregates: Aggregate[] = [];
  selectedAggregate: Aggregate | null = null;
  query = "";
  catalogQuery: string | null = null;
  total = 0;
  offset = 0;
  catalogError: unknown = null;
  lifecycle = new RequestLifecycle();
  command: CommandStore;
  constructor(
    private api: DetectorsApi,
    private aggregatesApi: AggregatesApi,
  ) {
    this.command = new CommandStore(api, null);
    makeAutoObservable(
      this,
      {
        api: false,
        aggregatesApi: false,
        aggregates: observable.ref,
        selectedAggregate: observable.ref,
        historyResult: observable.ref,
        historyError: observable.ref,
      } as never,
      { autoBind: true },
    );
  }
  get selected() {
    return this.selectedAggregate?.id === this.aggregateId
      ? this.selectedAggregate
      : this.aggregates.find((a) => a.id === this.aggregateId);
  }
  setKind(value: DetectorKind) {
    if (this.frozen || this.kind === value) return;
    this.lifecycle.cancel("catalog-read");
    this.lifecycle.cancel("catalog");
    this.cancelHistory();
    this.kind = value;
    this.aggregateId = "";
    this.selectedAggregate = null;
    this.aggregates = [];
    this.total = 0;
    this.query = "";
    this.catalogQuery = null;
    this.historyResult = null;
    this.historyError = null;
    this.selectedEntityKey = null;
    this.entitySearch = "";
    this.entityOffset = 0;
    this.dirty = true;
    this.errors = {};
  }
  selectEntity(key: string | null) {
    this.selectedEntityKey = key;
  }
  searchEntity(value: string) {
    if (this.frozen || value === this.entitySearch) return;
    this.entitySearch = value;
    this.entityOffset = 0;
    this.selectedEntityKey = null;
  }
  entityPage(offset: number) {
    if (this.frozen || offset < 0 || !Number.isInteger(offset)) return;
    this.entityOffset = offset;
    this.selectedEntityKey = null;
  }
  get frozen() {
    return (
      this.command.busy ||
      this.command.outcome === "unknown" ||
      !!this.command.receipt
    );
  }
  change(
    key:
      | "name"
      | "aggregateId"
      | "step"
      | "trees"
      | "sample"
      | "output"
      | "seed"
      | "historyK"
      | "historyStart"
      | "historyEnd"
      | "evaluationStart",
    value: string,
  ) {
    if (!this.frozen) {
      this[key] = value;
      if (key === "aggregateId" && this.selectedAggregate?.id !== value)
        this.selectedAggregate =
          this.aggregates.find((a) => a.id === value) ?? null;
      this.dirty = true;
      this.errors = {};
    }
  }
  mode(value: boolean) {
    if (!this.frozen) {
      this.accelerated = value;
      this.dirty = true;
      this.errors = {};
    }
  }
  setTimeOfDay(value: boolean) {
    if (this.frozen || this.includeTimeOfDay === value) return;
    this.includeTimeOfDay = value;
    this.dirty = true;
    this.errors = {};
  }
  setHistoryOption(
    field: "includeEmptyWindows" | "allowEmptyIncomplete" | "allowWarmupGaps",
    value: boolean,
  ) {
    if (this.frozen || this[field] === value) return;
    this[field] = value;
    this.dirty = true;
    this.errors = {};
  }
  selectHistory(value: HistoryMode) {
    if (!this.frozen) {
      this.historyMode = value;
      this.dirty = true;
      this.errors = {};
    }
  }
  selectAdaptationMode(value: AdaptationMode) {
    if (this.frozen || this.adaptationMode === value) return;
    this.adaptationMode = value;
    this.dirty = true;
  }
  selectAdaptationSpeed(value: AdaptationSpeed) {
    if (this.frozen || this.adaptationSpeed === value) return;
    this.adaptationSpeed = value;
    this.dirty = true;
  }
  selectEvaluation(value: EvaluationMode) {
    if (!this.frozen) {
      this.evaluationMode = value;
      this.dirty = true;
      this.errors = {};
    }
  }
  search(value: string) {
    if (this.frozen || value === this.query) return;
    this.query = value;
    this.lifecycle.cancel("catalog-read");
    this.lifecycle.cancel("catalog");
    this.aggregates = [];
    this.total = 0;
    this.catalogError = null;
    this.catalogQuery = null;
  }
  async catalog(query = this.query) {
    if (this.frozen) return;
    this.lifecycle.cancel("catalog-read");
    this.lifecycle.cancel("catalog");
    return this.lifecycle.once("catalog", async () => {
      const r = this.lifecycle.begin("catalog-read");
      try {
        const page = await this.aggregatesApi.list(0, r.signal, {
          limit: 10,
          state: "active",
          kind: this.kind,
          ...(query.trim() ? { q: query.trim() } : {}),
        });
        if (r.current())
          runInAction(() => {
            this.aggregates = page.items;
            const selected = page.items.find(
              (item) => item.id === this.aggregateId,
            );
            if (selected) this.selectedAggregate = selected;
            this.total = page.total;
            this.offset = 0;
            this.catalogError = null;
            this.catalogQuery = query;
          });
      } catch (e) {
        if (r.current())
          runInAction(() => {
            this.catalogError = e;
            this.catalogQuery = query;
            this.aggregates = [];
            this.total = 0;
          });
      }
    });
  }
  historyPayload(errors: Record<string, string>): HistoryInput | null {
    if (
      !this.selected ||
      this.selected.state !== "active" ||
      this.selected.execution_mode !== "current" ||
      this.selected.paused ||
      this.selected.active_cleanup_id
    )
      errors.aggregateId =
        "Выберите активный событийный агрегат без паузы и незавершённой очистки. Для прежнего расчёта нужна новая копия.";
    if (this.selected && this.selected.kind !== this.kind)
      errors.aggregateId = "Вид агрегата должен совпадать с видом детектора.";
    const read = (key: string, value: string, min?: bigint, max?: bigint) => {
      try {
        return strictInteger(value, min, max);
      } catch (e) {
        errors[key] = (e as Error).message;
        return null;
      }
    };
    const trees = read("trees", this.trees, 1n),
      sample_size = read(
        "sample",
        this.sample,
        2n,
        BigInt(maxWarmupWindows / 2),
      ),
      output_after = read(
        "output",
        this.output,
        2n,
        BigInt(maxWarmupWindows - 1),
      ),
      seed = read("seed", this.seed, -(2n ** 63n), 2n ** 63n - 1n);
    const history_k =
      this.kind === "entity"
        ? read("historyK", this.historyK, 1n, BigInt(maxWarmupWindows - 1))
        : null;
    if (
      this.kind === "entity" &&
      this.includeTimeOfDay &&
      (this.selected?.duration_seconds ?? 21600) >= 21600
    )
      errors.includeTimeOfDay =
        "Время суток доступно для окон короче шести часов.";
    if (
      sample_size &&
      output_after &&
      BigInt(exact(output_after)) < BigInt(exact(sample_size))
    )
      errors.output =
        "Порог начала оценки должен быть не меньше размера выборки.";
    const step_seconds = this.accelerated
      ? read(
          "step",
          this.step,
          1n,
          BigInt(this.selected?.duration_seconds ?? 1),
        )
      : null;
    if (
      step_seconds &&
      this.selected &&
      minimumAcceleratedWindows(
        0,
        this.selected.duration_seconds,
        Number(exact(step_seconds)),
      ) > maxWarmupWindows
    )
      errors.step =
        "Для такого шага понадобится больше 4096 окон. Увеличьте шаг или выберите обычный прогрев.";
    const history_start_utc =
      this.historyMode === "manual" ? this.historyStart : null;
    const history_end_utc =
      this.historyMode === "manual" ? this.historyEnd : null;
    if (this.historyMode === "manual") {
      if (!history_start_utc)
        errors.historyStart = "Укажите начало периода прогрева.";
      if (!history_end_utc)
        errors.historyEnd = "Укажите конец периода прогрева.";
      if (
        history_start_utc &&
        history_end_utc &&
        Date.parse(history_end_utc) <= Date.parse(history_start_utc)
      )
        errors.historyEnd = "Конец должен быть позже начала периода.";
    }
    const evaluation_start_utc =
      this.evaluationMode === "custom" ? this.evaluationStart : null;
    if (this.evaluationMode === "custom" && !evaluation_start_utc)
      errors.evaluationStart = "Укажите дату и время начала оценок.";
    return Object.keys(errors).length
      ? null
      : {
          aggregate_id: this.aggregateId,
          kind: this.kind,
          ...(this.kind === "entity"
            ? {
                history_k,
                include_time_of_day: this.includeTimeOfDay,
                entity_search: this.entitySearch.trim(),
                entity_limit: this.entityLimit,
                entity_offset: this.entityOffset,
              }
            : {}),
          accelerated: this.accelerated,
          include_empty_windows:
            this.kind === "general" && this.includeEmptyWindows,
          allow_empty_incomplete:
            this.kind === "general" &&
            this.includeEmptyWindows &&
            this.allowEmptyIncomplete,
          allow_warmup_gaps: this.allowWarmupGaps,
          step_seconds,
          config: { trees, sample_size, output_after, seed },
          history_mode: this.historyMode,
          history_start_utc,
          history_end_utc,
          evaluation_mode: this.evaluationMode,
          evaluation_start_utc,
        };
  }
  get historyKey() {
    if (this.selected?.started === false) return null;
    const body = this.historyPayload({});
    return body ? printAggregate(body) : null;
  }
  get currentHistory() {
    return this.historyResult?.key === this.historyKey
      ? this.historyResult.data
      : null;
  }
  get currentHistoryError() {
    return this.historyError?.key === this.historyKey
      ? this.historyError.error
      : null;
  }
  get historyPending() {
    return this.lifecycle.isPending("history");
  }
  cancelHistory() {
    this.lifecycle.cancel("history");
  }
  async checkHistory() {
    const body = this.historyPayload({});
    if (
      !body ||
      this.selected?.started === false ||
      this.frozen ||
      this.historyPending
    )
      return;
    const key = printAggregate(body);
    this.historyError = null;
    await this.lifecycle.once("history", async () => {
      const request = this.lifecycle.begin("history:read");
      try {
        const data = await this.api.history(
          body,
          AbortSignal.any([request.signal, AbortSignal.timeout(15000)]),
        );
        if (request.current() && this.historyKey === key)
          runInAction(() => {
            this.historyResult = { key, aggregateId: body.aggregate_id, data };
          });
      } catch (error) {
        if (request.current() && this.historyKey === key)
          runInAction(() => {
            this.historyError = { key, error };
          });
      }
    });
  }
  payload(): DetectorInput | null {
    const errors: Record<string, string> = {};
    const body = this.historyPayload(errors);
    const name = this.name.trim();
    if (!name || [...name].length > 200)
      errors.name = "Имя: от 1 до 200 символов после удаления пробелов.";
    if (this.evaluationMode === "custom") {
      if (Date.parse(this.evaluationStart) > Date.now())
        errors.evaluationStart = "Выберите момент, который уже наступил.";
      if (
        this.currentHistory?.evaluation_reason?.code ===
        "evaluation_before_warmup"
      )
        errors.evaluationStart =
          "Начало оценок должно совпадать с концом прогрева или быть позже.";
    }
    this.errors = errors;
    if (!body || Object.keys(errors).length) return null;
    const creation = { ...body };
    delete creation.entity_search;
    delete creation.entity_limit;
    delete creation.entity_offset;
    return {
      ...creation,
      name,
      config: {
        ...body.config,
        adaptation_mode: this.adaptationMode,
        ...(this.adaptationMode === "adaptive" && {
          adaptation_speed: this.adaptationSpeed,
        }),
      },
    };
  }
  async submit() {
    const body = this.payload();
    if (!body || this.frozen) return;
    await this.command.send("create", body);
    if (this.command.receipt)
      runInAction(() => {
        this.dirty = false;
      });
  }
  dispose() {
    this.lifecycle.dispose();
    this.command.dispose();
    this.name = "";
    this.seed = "42";
    this.historyK = "";
    this.includeTimeOfDay = false;
    this.entitySearch = "";
    this.entityOffset = 0;
    this.selectedEntityKey = null;
    this.aggregateId = "";
    this.aggregates = [];
    this.selectedAggregate = null;
    this.query = "";
    this.historyStart = "";
    this.historyEnd = "";
    this.evaluationStart = "";
    this.historyResult = null;
    this.historyError = null;
    this.dirty = false;
  }
}
export class ListStore {
  lifecycle = new RequestLifecycle();
  items: DetectorSummary[] = [];
  total = 0;
  offset = 0;
  limit = 25;
  kind: DetectorKind | "" = "";
  aggregate = "";
  execution = "";
  error: unknown = null;
  notice = "";
  private reading: Promise<boolean | undefined> | null = null;
  constructor(private api: DetectorsApi) {
    makeAutoObservable(
      this,
      { api: false, items: observable.ref, reading: false } as never,
      { autoBind: true },
    );
  }
  load(
    offset = this.offset,
    filters = {
      aggregate: this.aggregate,
      execution: this.execution,
      kind: this.kind,
    },
  ) {
    this.lifecycle.cancel("read");
    this.lifecycle.cancel("load");
    this.error = null;
    const reading = this.lifecycle.once("load", async () => {
      const r = this.lifecycle.begin("read");
      try {
        const p = await this.api.list(
          {
            limit: this.limit,
            offset,
            ...(filters.kind ? { kind: filters.kind } : {}),
            ...(filters.aggregate ? { aggregate_id: filters.aggregate } : {}),
            ...(filters.execution
              ? { execution_state: filters.execution }
              : {}),
          },
          r.signal,
        );
        if (r.current())
          runInAction(() => {
            this.items = p.items;
            this.total = p.total;
            this.offset = offset;
            this.aggregate = filters.aggregate;
            this.execution = filters.execution;
            this.kind = filters.kind;
            this.error = null;
          });
        return r.current();
      } catch (e) {
        if (r.current())
          runInAction(() => {
            this.error = e;
          });
        return false;
      }
    });
    this.reading = reading;
    void reading.finally(() => {
      if (this.reading === reading) this.reading = null;
    });
    return reading;
  }
  async refreshAfterCommand(store: CommandStore, target: DetectorSummary) {
    if (store.outcome !== "confirmed" || !store.success) return;
    await this.reading;
    runInAction(() => {
      this.notice = `«${target.name}». ${store.success}`;
      if (store.deleted && this.items.some(({ id }) => id === target.id)) {
        this.items = this.items.filter(({ id }) => id !== target.id);
        this.total = Math.max(0, this.total - 1);
      }
    });
    if (this.reading) return;
    const lastOffset =
      Math.floor(Math.max(0, this.total - 1) / this.limit) * this.limit;
    await this.load(Math.min(this.offset, lastOffset));
  }
  clearNotice() {
    this.notice = "";
  }
  showNotice(message: string) {
    this.notice = message;
  }
  filter(aggregate: string, execution: string, kind = this.kind) {
    this.items = [];
    this.total = 0;
    return this.load(0, { aggregate, execution, kind });
  }
  selectKind(kind: DetectorKind | "") {
    if (this.kind === kind) return this.load();
    this.aggregate = "";
    this.execution = "";
    this.kind = kind;
    this.items = [];
    this.total = 0;
    this.offset = 0;
    return this.load(0, {
      aggregate: this.aggregate,
      execution: this.execution,
      kind,
    });
  }
  dispose() {
    this.lifecycle.dispose();
    this.items = [];
  }
}
export class DetectorWorkspace {
  draft: DraftStore;
  list: ListStore;
  cards = new Map<string, CommandStore>();
  private api: DetectorsApi;
  private aggregates: AggregatesApi;
  private stop: () => void;
  constructor(client: ApiClient, session: SessionStore) {
    this.api = new DetectorsApi(client);
    this.aggregates = new AggregatesApi(client);
    this.draft = new DraftStore(this.api, this.aggregates);
    this.list = new ListStore(this.api);
    makeAutoObservable(
      this,
      {
        api: false,
        aggregates: false,
        stop: false,
        cards: false,
      } as never,
      { autoBind: true },
    );
    this.stop = reaction(
      () => `${session.version}|${session.data?.permissions.join("|")}`,
      () => this.reset(),
    );
  }
  card(id: string) {
    if (this.draft.command.id === id) return this.draft.command;
    let c = this.cards.get(id);
    if (!c) {
      c = new CommandStore(this.api, id);
      this.cards.set(id, c);
    }
    return c;
  }
  entities(
    id: string,
    params: {
      search?: string;
      limit: number;
      offset: number;
      sort?: string;
      direction?: "asc" | "desc";
    },
    signal?: AbortSignal,
  ): Promise<EntityPage> {
    return this.api.entities(id, params, signal);
  }
  newDraft() {
    if (this.draft.command.receipt || this.draft.command.deleted) {
      if (this.draft.command.id && !this.draft.command.deleted)
        this.cards.set(this.draft.command.id, this.draft.command);
      this.draft.lifecycle.dispose();
      this.draft = new DraftStore(this.api, this.aggregates);
    }
  }
  reset() {
    this.draft.dispose();
    this.list.dispose();
    this.cards.forEach((c) => c.dispose());
    this.cards.clear();
    this.draft = new DraftStore(this.api, this.aggregates);
    this.list = new ListStore(this.api);
  }
  dispose() {
    this.stop();
    this.reset();
  }
}
