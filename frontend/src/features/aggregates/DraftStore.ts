import { makeAutoObservable, observable, runInAction } from "mobx";
import { ApiError } from "../../app/api/client";
import {
  AggregatesApi,
  type AggregateInput,
  type Aggregate,
  type CreateInput,
  type Operator,
  type Preview,
  type PreviewStatus,
  type Validation,
  type ExecutionDiagnostics,
  previewExecutionFailure,
} from "../../app/api/aggregates";
import { printAggregate, type JsonObject } from "../../app/api/aggregateJson";
import { RequestLifecycle } from "../resources/RequestLifecycle";
import {
  clone,
  initialRule,
  referenceErrors,
  ruleDocument,
  retainDefinitionOrder,
  assertVisualReferences,
  resetDefinitionOrder,
} from "./rule";
import { processIssues, validInstant } from "./processValidation";
import { selectedWindow, suggestPreviewWindow } from "./time";

type CreateIntent = {
  body: CreateInput;
  key: string;
  signature: string;
  context: string;
};
const createScopes = new WeakMap<
  object,
  { actor: string; intents: Map<string, CreateIntent> }
>();

export class DraftStore {
  name = "";
  source = "";
  kind: "general" | "entity";
  entityField = "";
  selectedEntityKey = "";
  entityOffset = 0;
  boundary = "";
  timezone = "UTC";
  duration = "300";
  window = "";
  timeBasis = "event_time";
  text = printAggregate(initialRule(), true);
  mode: "visual" | "json" = "visual";
  rule: JsonObject = initialRule();
  operators: Operator[] = [];
  validation: Validation | null = null;
  preview: Preview | null = null;
  trial: PreviewStatus | null = null;
  private refreshTimer: ReturnType<typeof setTimeout> | null = null;
  lastExecution: ExecutionDiagnostics | null = null;
  error: unknown = null;
  localError = "";
  success = "";
  creationNotice = "";
  private commandIssue: { action: string; error: ApiError } | null = null;
  checkingCommand = false;
  dirty = false;
  autoCleanupEnabled = false;
  unknownCreate = false;
  invalidNodes = new Set<string>();
  lifecycle = new RequestLifecycle();
  copyState: "none" | "loading" | "error" | "ready";
  copyError: unknown = null;
  private retry: CreateIntent | null = null;
  private createIntents: Map<string, CreateIntent> | null = null;
  constructor(
    private api: AggregatesApi,
    private copyId = "",
    kind: "general" | "entity" = "general",
  ) {
    this.kind = kind;
    this.copyState = copyId ? "loading" : "none";
    makeAutoObservable(
      this,
      {
        api: false,
        rule: observable.ref,
        validation: observable.ref,
        preview: observable.ref,
        trial: observable.ref,
        refreshTimer: false,
        lastExecution: observable.ref,
        retry: false,
        createIntents: false,
      } as never,
      { autoBind: true },
    );
  }
  bindScope(owner: object, actor: string) {
    let scope = createScopes.get(owner);
    if (!scope || scope.actor !== actor) {
      scope = { actor, intents: new Map() };
      createScopes.set(owner, scope);
    }
    this.createIntents = scope.intents;
    const intent = scope.intents.get("create");
    if (!intent) return;
    this.unknownCreate = true;
    this.copyState = this.copyId ? "ready" : "none";
    this.name = intent.body.name;
    this.autoCleanupEnabled = intent.body.auto_cleanup_enabled ?? false;
    this.source = intent.body.source_id;
    this.kind = intent.body.kind === "entity" ? "entity" : "general";
    this.entityField = intent.body.entity_field ?? "";
    this.boundary = intent.body.schedule.boundary;
    this.timezone = intent.body.schedule.timezone;
    this.duration = String(intent.body.schedule.duration_seconds);
    this.window = intent.body.window_start_utc;
    this.rule = clone(intent.body.aggregate_rule);
    this.text = printAggregate(this.rule, true);
    // Compare the restored editable fields even before operator metadata
    // loads. The consumed preview ID belongs only to the original request.
    this.retry = { ...intent, context: this.context };
    this.dirty = true;
  }
  private saveCreateIntent(inFlight = false) {
    if (this.retry && (this.unknownCreate || inFlight))
      this.createIntents?.set("create", this.retry);
    else this.createIntents?.delete("create");
  }
  get busy() {
    return this.lifecycle.pending.size > 0;
  }
  get editable() {
    return this.copyState === "none" || this.copyState === "ready";
  }
  async loadCopy() {
    if (!this.copyId || this.copyState === "ready") return;
    return this.lifecycle.once("copy-load", async () => {
      const request = this.lifecycle.begin("copy-request");
      this.copyState = "loading";
      this.copyError = null;
      try {
        const input = await this.api.copy(this.copyId, request.signal);
        if (request.current())
          runInAction(() => {
            this.copyState = "ready";
            this.applyCopy(input);
          });
      } catch (error) {
        if (request.current())
          runInAction(() => {
            this.copyError = error;
            this.copyState = "error";
          });
      }
    });
  }
  get context() {
    return printAggregate([
      this.source,
      this.text,
      this.boundary,
      this.timezone,
      this.duration,
      this.window,
      this.timeBasis,
      this.kind,
      this.entityField,
    ]);
  }
  get errors() {
    return referenceErrors(this.rule);
  }
  get processErrors() {
    return processIssues(this);
  }
  get processValid() {
    return !Object.keys(this.processErrors).length;
  }
  get canCreate() {
    if (this.unknownCreate) return !!this.retry && this.editable && !this.busy;
    return (
      !!this.validation &&
      this.editable &&
      this.processValid &&
      !!this.preview &&
      !this.unknownCreate &&
      !this.localError &&
      !this.invalidNodes.size &&
      !this.errors.length &&
      !this.busy
    );
  }
  get commandError() {
    return this.commandIssue?.error ?? null;
  }
  get stopping() {
    return this.trial?.error === "preview_stopping";
  }
  get partial() {
    return !!this.preview && this.trial?.state !== "complete";
  }
  get activeTrial() {
    return (
      !!this.trial && ["running", "queued", "paused"].includes(this.trial.state)
    );
  }
  private stopPolling() {
    if (this.refreshTimer !== null) clearTimeout(this.refreshTimer);
    this.refreshTimer = null;
    this.lifecycle.cancel("trial-read");
  }
  private forgetTrial(cancel = true) {
    this.stopPolling();
    const id = this.trial?.id;
    const cancelRequested =
      this.commandIssue?.action === "cancel" || this.stopping;
    this.commandIssue = null;
    this.checkingCommand = false;
    this.trial = null;
    this.preview = null;
    this.lastExecution = null;
    this.entityOffset = 0;
    this.selectedEntityKey = "";
    if (
      id &&
      cancel &&
      !cancelRequested &&
      (id !== this.retry?.body.preview_id ||
        (!this.unknownCreate && !this.lifecycle.isPending("create")))
    )
      void this.api.previewAction(id, "cancel").catch(() => undefined);
  }
  private acceptTrial(status: PreviewStatus) {
    if (status.result && status.result.rule_hash !== this.validation?.rule_hash)
      throw new ApiError(0, "invalid_response");
    if (status.state === "discard") {
      this.forgetTrial(false);
      this.error = null;
      this.success = "Проба отменена.";
      return;
    }
    this.trial = status;
    this.checkingCommand = false;
    if (
      this.stopping ||
      status.state === "failed" ||
      status.state === "complete" ||
      (this.commandIssue?.action === "pause" && status.state === "paused") ||
      (this.commandIssue?.action === "resume" && status.state !== "paused")
    )
      this.commandIssue = null;
    this.preview = this.stopping ? null : status.result;
    this.lastExecution = status.result?.execution ?? null;
    this.success =
      status.state === "complete" ? "Предварительный расчёт завершён." : "";
    this.error =
      status.state === "failed"
        ? new ApiError(422, status.error ?? "preview_failed")
        : null;
    if (status.state === "queued" || status.state === "running")
      this.refreshTimer = setTimeout(() => void this.readTrial(), 600);
  }
  async readTrial() {
    this.stopPolling();
    if (!this.trial || this.lifecycle.isPending("create")) return;
    const id = this.trial.id;
    const r = this.lifecycle.begin("trial-read");
    try {
      const status = await this.api.previewStatus(
        id,
        this.entityOffset,
        this.selectedEntityKey,
        r.signal,
      );
      if (r.current() && this.trial?.id === id) this.acceptTrial(status);
    } catch (e) {
      if (r.current())
        runInAction(() => {
          this.error = e;
          this.preview = null;
          this.lastExecution = null;
          if (e instanceof ApiError && e.status === 404) {
            if (this.stopping || this.commandIssue?.action === "cancel") {
              this.error = null;
              this.success = "Проба недоступна или отменена.";
            }
            this.forgetTrial(false);
          } else
            this.refreshTimer = setTimeout(() => void this.readTrial(), 3000);
        });
    }
  }
  async controlTrial(action: "pause" | "resume" | "cancel") {
    if (!this.trial || this.busy || this.stopping || this.checkingCommand)
      return;
    this.stopPolling();
    this.commandIssue = null;
    this.error = null;
    const id = this.trial.id;
    return this.lifecycle.once("trial-command", async () => {
      const r = this.lifecycle.begin("check");
      try {
        const state = await this.api.previewAction(id, action, r.signal);
        if (!r.current() || this.trial?.id !== id) return;
        if (action === "cancel")
          runInAction(() => {
            this.forgetTrial(false);
            this.success = "Проба отменена.";
          });
        else if (this.entityOffset || this.selectedEntityKey)
          await this.readTrial();
        else this.acceptTrial(state);
      } catch (e) {
        if (r.current())
          runInAction(() => {
            if (
              e instanceof ApiError &&
              e.code === "preview_stopping" &&
              this.trial
            ) {
              this.trial = {
                ...this.trial,
                state: "running",
                result: null,
                error: e.code,
              };
              this.error = null;
            } else if (
              e instanceof ApiError &&
              e.code === "preview_command_not_saved"
            ) {
              this.commandIssue = { action, error: e };
            } else if (
              !(e instanceof ApiError) ||
              !e.status ||
              e.status >= 500 ||
              e.code === "invalid_response"
            ) {
              this.checkingCommand = true;
              this.commandIssue = {
                action,
                error: new ApiError(503, "preview_command_unknown"),
              };
            } else this.error = e;
            this.preview = null;
            this.refreshTimer = setTimeout(() => void this.readTrial(), 1000);
          });
      }
    });
  }
  invalidate(keepValidation = false) {
    this.forgetTrial();
    this.dirty = true;
    if (!keepValidation) this.validation = null;
    this.preview = null;
    this.lastExecution = null;
    this.error = null;
    this.success = "";
    this.creationNotice = "";
    this.lifecycle.cancel("check");
  }
  setField(
    key:
      | "name"
      | "source"
      | "entityField"
      | "boundary"
      | "timezone"
      | "duration"
      | "window"
      | "timeBasis",
    value: string,
  ) {
    if (!this.editable || this.lifecycle.isPending("create")) return;
    if (this[key] === value) return;
    if (key === "timeBasis" && value !== "event_time") return;
    if (key !== "name") this.invalidate(key === "window");
    else this.dirty = true;
    this[key] = value;
    if (key === "source") this.entityField = "";
    if (key === "source" || key === "entityField") {
      this.selectedEntityKey = "";
      this.entityOffset = 0;
    }
    if (key === "boundary" || key === "duration")
      this.window = validInstant(this.boundary)
        ? suggestPreviewWindow(this.boundary, Number(this.duration))
        : "";
    try {
      ruleDocument(this.text, this.operators);
      this.localError = "";
    } catch {
      /* Keep a JSON syntax error until the document is corrected. */
    }
  }
  setAutoCleanup(enabled: boolean) {
    if (
      !this.editable ||
      this.unknownCreate ||
      this.lifecycle.isPending("create")
    )
      return;
    this.autoCleanupEnabled = enabled;
    this.dirty = true;
  }
  setInvalid(id: string, invalid: boolean) {
    if (invalid) {
      this.invalidNodes.add(id);
      this.invalidate();
    } else {
      this.invalidNodes.delete(id);
      if (!this.invalidNodes.size) {
        try {
          ruleDocument(this.text, this.operators);
          this.localError = "";
        } catch {
          /* Keep invalid JSON available for correction. */
        }
      }
    }
  }
  setText(text: string) {
    if (!this.editable || this.lifecycle.isPending("create")) return;
    const previous = this.rule;
    this.invalidate();
    this.text = text;
    this.localError = "";
    try {
      this.rule = ruleDocument(text, this.operators);
      retainDefinitionOrder(previous, this.rule);
    } catch (e) {
      this.localError = e instanceof Error ? e.message : "Некорректный JSON";
    }
  }
  setOperators(operators: Operator[]) {
    this.operators = operators;
    try {
      const previous = this.rule;
      this.rule = ruleDocument(this.text, operators);
      retainDefinitionOrder(previous, this.rule);
      this.localError = "";
    } catch (e) {
      this.localError = e instanceof Error ? e.message : "Проверьте JSON";
    }
  }
  setRule(rule: JsonObject) {
    assertVisualReferences(this.rule, rule);
    retainDefinitionOrder(this.rule, rule, true);
    this.setText(printAggregate(rule, true));
    retainDefinitionOrder(rule, this.rule);
  }
  importText(text: string) {
    if (!this.editable || this.lifecycle.isPending("create")) return;
    this.invalidNodes.clear();
    this.mode = "json";
    this.setText(text);
    if (!this.localError) resetDefinitionOrder(this.rule);
  }
  switchMode(mode: "visual" | "json") {
    if (!this.editable) return;
    if (this.invalidNodes.size) {
      this.localError =
        "Исправьте незавершённые значения перед переключением режима.";
      return;
    }
    if (mode === "visual") {
      try {
        const previous = this.rule;
        this.rule = ruleDocument(this.text, this.operators);
        retainDefinitionOrder(previous, this.rule);
        this.localError = "";
      } catch (e) {
        this.localError = e instanceof Error ? e.message : "Некорректный JSON";
        return;
      }
    }
    this.mode = mode;
  }
  private applyCopy(input: AggregateInput) {
    this.invalidate();
    this.source = input.source_id;
    this.kind = input.kind === "entity" ? "entity" : "general";
    this.entityField = input.entity_field ?? "";
    this.boundary = input.schedule.boundary;
    this.timezone = input.schedule.timezone;
    this.duration = String(input.schedule.duration_seconds);
    this.timeBasis = "event_time";
    this.window = suggestPreviewWindow(
      this.boundary,
      input.schedule.duration_seconds,
    );
    this.rule = clone(input.aggregate_rule);
    this.setRule(clone(input.aggregate_rule));
  }
  input(): AggregateInput {
    const processError = Object.values(this.processErrors)[0];
    if (processError) throw new Error(processError);
    if (this.invalidNodes.size)
      throw new Error(
        "Исправьте незавершённые значения в визуальном редакторе.",
      );
    if (this.localError || this.errors.length)
      throw new Error(this.localError || this.errors.join("; "));
    return {
      source_id: this.source,
      ...(this.kind === "entity"
        ? { kind: "entity" as const, entity_field: this.entityField }
        : {}),
      schedule: {
        boundary: this.boundary,
        timezone: this.timezone,
        duration_seconds: Number(this.duration),
      },
      aggregate_rule: ruleDocument(this.text, this.operators),
    };
  }
  async validate() {
    if (!this.editable || this.busy || this.invalidNodes.size) return;
    this.forgetTrial();
    this.validation = null;
    this.error = null;
    let body: AggregateInput;
    try {
      body = this.input();
    } catch (e) {
      this.localError = e instanceof Error ? e.message : "Проверьте поля";
      return;
    }
    const context = this.context;
    return this.lifecycle.once("validate", async () => {
      const r = this.lifecycle.begin("check");
      try {
        const result = await this.api.validate(body, r.signal);
        if (r.current() && this.context === context)
          runInAction(() => {
            this.validation = result;
            this.success = "Правило и расписание проверены сервером.";
          });
      } catch (e) {
        if (r.current())
          runInAction(() => {
            this.error = e;
          });
      }
    });
  }
  async nextWindow() {
    if (!this.validation || this.busy || this.activeTrial || !this.editable)
      return;
    try {
      const anchor = this.validation.anchor_utc || this.boundary;
      const next = selectedWindow(
        this.window,
        anchor,
        Number(this.duration),
      ).end;
      if (!selectedWindow(next, anchor, Number(this.duration)).completed) {
        this.localError =
          "Следующее окно ещё не завершено. Дождитесь его окончания.";
        return;
      }
      this.setField("window", next);
    } catch (error) {
      this.localError =
        error instanceof Error ? error.message : "Проверьте начало окна.";
      return;
    }
    return this.runPreview();
  }
  async runPreview() {
    if (!this.validation || this.busy || this.activeTrial) return;
    this.forgetTrial();
    if (!validInstant(this.window)) {
      this.localError =
        "Выберите начало завершённого окна для предварительного расчёта.";
      return;
    }
    try {
      const window = selectedWindow(
        this.window,
        this.validation.anchor_utc || this.boundary,
        Number(this.duration),
      );
      if (!window.completed)
        throw new Error(
          "Выбранное окно ещё не завершено. Выберите завершённый интервал сетки.",
        );
    } catch (error) {
      this.localError =
        error instanceof Error ? error.message : "Проверьте выбранное окно.";
      return;
    }
    this.localError = "";
    const context = this.context;
    const body = {
      ...this.input(),
      window_start_utc: this.window,
      time_basis: "event_time",
      ...(this.kind === "entity" && this.selectedEntityKey
        ? { entity_key: this.selectedEntityKey }
        : {}),
    };
    this.error = null;
    this.preview = null;
    this.lastExecution = null;
    return this.lifecycle.once("preview", async () => {
      const r = this.lifecycle.begin("check");
      try {
        const result = await this.api.startPreview(body, r.signal);
        if (r.current() && this.context === context) this.acceptTrial(result);
        else
          void this.api
            .previewAction(result.id, "cancel")
            .catch(() => undefined);
      } catch (e) {
        if (r.current() && this.context === context)
          runInAction(() => {
            this.error = e;
            this.lastExecution = previewExecutionFailure(e);
          });
      }
    });
  }
  selectEntity(key: string) {
    if (this.kind !== "entity" || this.busy) return;
    this.selectedEntityKey = key;
    if (this.preview) this.preview = { ...this.preview, selected_entity: null };
    void this.readTrial();
  }
  selectEntityPage(offset: number) {
    if (this.kind !== "entity" || this.busy) return;
    this.entityOffset = offset;
    void this.readTrial();
  }
  private createBody(ruleHash: string): CreateInput {
    return {
      ...this.input(),
      name: this.name,
      window_start_utc: this.window,
      time_basis: "event_time",
      rule_hash: ruleHash,
      ...(this.trial ? { preview_id: this.trial.id } : {}),
      auto_cleanup_enabled: this.autoCleanupEnabled,
    };
  }
  async create(): Promise<Aggregate | undefined> {
    if (this.busy || !this.editable || (!this.unknownCreate && !this.canCreate))
      return;
    const body =
      this.unknownCreate && this.retry
        ? this.retry.body
        : this.createBody(this.validation!.rule_hash);
    this.stopPolling();
    const signature = printAggregate(body);
    if (!this.unknownCreate && this.retry?.signature !== signature)
      this.retry = {
        body: clone(body),
        signature,
        context: this.context,
        key: crypto.randomUUID(),
      };
    const retry = this.retry!;
    const submittedContext = this.context;
    const submittedName = this.name;
    this.creationNotice = "";
    this.error = null;
    return this.lifecycle.once("create", async () => {
      const r = this.lifecycle.begin("mutation");
      this.saveCreateIntent(true);
      try {
        const result = await this.api.create(retry.body, retry.key, r.signal);
        if (!r.current()) return;
        runInAction(() => {
          // A replay can confirm an older intent after the user edited the draft.
          this.dirty =
            this.context !== retry.context ||
            this.name !== retry.body.name ||
            this.autoCleanupEnabled !==
              (retry.body.auto_cleanup_enabled ?? false) ||
            this.invalidNodes.size > 0;
          this.unknownCreate = false;
          if (!this.dirty || this.trial?.id === retry.body.preview_id)
            this.forgetTrial(this.trial?.id !== retry.body.preview_id);
          else if (
            this.trial &&
            (this.checkingCommand ||
              ["running", "queued"].includes(this.trial.state))
          )
            this.refreshTimer = setTimeout(() => void this.readTrial(), 600);
          this.retry = null;
          this.saveCreateIntent();
          if (this.dirty)
            this.creationNotice = `Прежний запрос подтверждён: ${result.id}. Изменённый черновик сохранён на экране.`;
        });
        if (
          this.dirty ||
          submittedContext !== this.context ||
          submittedName !== this.name
        )
          return;
        return result;
      } catch (e) {
        if (r.current())
          runInAction(() => {
            this.error = e;
            this.unknownCreate =
              !(e instanceof ApiError) ||
              e.status === 0 ||
              e.status >= 500 ||
              e.code === "invalid_response";
            this.saveCreateIntent();
            if (
              this.trial &&
              (!this.unknownCreate || this.trial.id !== retry.body.preview_id)
            )
              this.refreshTimer = setTimeout(() => void this.readTrial(), 600);
          });
      }
    });
  }
  dispose() {
    this.saveCreateIntent(this.lifecycle.isPending("create"));
    this.forgetTrial();
    this.lifecycle.dispose();
    this.copyError = null;
    this.copyState = "none";
    this.name = "";
    this.source = "";
    this.boundary = "";
    this.window = "";
    this.error = null;
    this.success = "";
    this.creationNotice = "";
    this.localError = "";
    this.unknownCreate = false;
    this.invalidNodes.clear();
    this.operators = [];
    this.text = "";
    this.rule = initialRule();
    this.retry = null;
    this.createIntents = null;
    this.validation = null;
    this.preview = null;
    this.lastExecution = null;
  }
}
