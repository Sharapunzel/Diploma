import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Alert, Button, Pagination, Select, Spin, Tag } from "antd";
import { ApiError } from "../../app/api/client";
import { NormalizersApi, type RuleV1 } from "../../app/api/normalizers";
import {
  ManagedApi,
  type ManagedAgent,
  type ManagedInput,
} from "../../app/api/managed";
import { useStores } from "../../app/providers/StoresProvider";
import { AppRequestError } from "../../app/ui/AppRequestError";
import {
  inputNeedsObservation,
  sampleProgress,
} from "../../features/agents/managedProgress";
import { ConfirmationDialog } from "../../shared/ui/ConfirmationDialog";
import { SampleLogView } from "../../shared/ui/SampleLogView";
import { previewReasons, previewStatusLabel } from "./normalizerFeedback";
import { safeDebugReport, type DebugOutcome } from "./debugReport";
import styles from "./SourceDebugPanel.module.css";

const inputKinds: Record<ManagedInput["desired_settings"]["kind"], string> = {
  file: "Файл",
  glob: "Группа файлов",
  journald: "Служба",
  winevtlog: "Журнал Windows",
};

const inputStates: Record<string, string> = {
  draft: "настройка применяется",
  prepared: "готов к проверке",
  active: "работает",
  paused: "приостановлен",
  paused_with_gap: "приостановлен с пропуском",
  cancelled: "отменён",
  removing: "удаляется",
  removed: "удалён",
};

const sampleReasons: Record<string, string> = {
  no_matching_files:
    "Файлы не найдены. Проверьте путь или шаблон на хосте агента.",
  end_of_available_history:
    "Доступная история закончилась. Если ожидались записи, проверьте содержимое входа.",
  content_limit:
    "Достигнут предел объёма пробы. Для проверки других записей запустите новую пробу.",
  record_limit: "Достигнут предел в 100 записей.",
  time_limit:
    "Истекло время пробы. Доступные записи можно проверить сейчас или запустить новую пробу.",
  "sample delivery unconfirmed":
    "Передача пробы не подтверждена. Проверьте состояние агента перед новой попыткой.",
  "sample delivery incomplete":
    "Проба получена не полностью. Проверьте состояние агента перед новой попыткой.",
};

function unavailableReason(
  input: ManagedInput,
  agent: ManagedAgent | null,
): string | null {
  if (!agent || agent.deleted || agent.revoked || !agent.registered)
    return "Агент недоступен. Проверьте его регистрацию и доступ.";
  if (input.state === "prepared") {
    if (input.desired_revision !== input.applied_revision)
      return "Настройка ещё применяется агентом. Дождитесь подтверждения.";
    return null;
  }
  if (["active", "paused"].includes(input.state)) return null;
  if (input.state === "paused_with_gap")
    return "Вход приостановлен с пропуском. Возобновите его в карточке агента перед пробой.";
  if (["cancelled", "removing", "removed"].includes(input.state))
    return "Вход уже удаляется или удалён. Выберите другой вход.";
  if (input.command?.state === "failed")
    return "Настройки входа не применены. Проверьте путь и права чтения на хосте агента.";
  if (
    input.state === "draft" ||
    input.desired_revision > input.applied_revision
  )
    return "Настройка ещё применяется агентом. Дождитесь подтверждения.";
  return "Вход пока не готов к пробе. Проверьте его состояние в карточке агента.";
}

function mayHaveCommitted(issue: unknown): boolean {
  return (
    !(issue instanceof ApiError) ||
    issue.code === "invalid_response" ||
    issue.status === 0 ||
    issue.status === 408 ||
    issue.status === 429 ||
    issue.status >= 500
  );
}

type UnknownSample = {
  inputId: string;
  draftId: string;
  priorRunId: string | null;
};

type Props = {
  service: NormalizersApi;
  currentRule: () => RuleV1 | null;
  ruleText: string;
  onSessionChange: (value: boolean) => void;
};

export function SourceDebugPanel({
  service,
  currentRule,
  ruleText,
  onSessionChange,
}: Props) {
  const { api, session } = useStores();
  const managed = useMemo(() => new ManagedApi(api), [api]);
  const [agents, setAgents] = useState<ManagedAgent[]>([]);
  const [agentsError, setAgentsError] = useState<unknown>(null);
  const [loadingAgents, setLoadingAgents] = useState(true);
  const [agentId, setAgentId] = useState("");
  const [agent, setAgent] = useState<ManagedAgent | null>(null);
  const [inputId, setInputId] = useState("");
  const [input, setInput] = useState<ManagedInput | null>(null);
  const [loadingAgent, setLoadingAgent] = useState(false);
  const [loadingInput, setLoadingInput] = useState(false);
  const [sampling, setSampling] = useState(false);
  const [sampleRunId, setSampleRunId] = useState<string | null>(null);
  const [unknownSample, setUnknownSample] = useState<UnknownSample | null>(
    null,
  );
  const [notice, setNotice] = useState("");
  const [observationAttempt, setObservationAttempt] = useState(0);
  const [error, setError] = useState<unknown>(null);
  const [selected, setSelected] = useState(0);
  const [outcomes, setOutcomes] = useState<DebugOutcome[]>([]);
  const [running, setRunning] = useState(false);
  const [paused, setPaused] = useState(false);
  const [current, setCurrent] = useState<number | null>(null);
  const [inspected, setInspected] = useState<number | null>(null);
  const [pageOk, setPageOk] = useState(1);
  const [pageFailed, setPageFailed] = useState(1);
  const [confirmAction, setConfirmAction] = useState<(() => void) | null>(null);
  const generation = useRef(0);
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const frozenRule = useRef<RuleV1 | null>(null);
  const outcomesRef = useRef<DebugOutcome[]>([]);
  const pausedRef = useRef(false);
  const nextRef = useRef(0);
  const activeRef = useRef(false);
  const requestSeq = useRef(0);
  const previousRuleText = useRef(ruleText);
  const sampleMatches =
    input?.sample_ready &&
    sampleRunId &&
    input.sample_run_id === sampleRunId &&
    input.sample_result?.draft_id === input.draft_id &&
    input.sample_result.sample_run_id === sampleRunId;
  const currentSampleResult = sampleMatches ? input.sample_result : null;
  const sampleRows = sampleMatches ? [...(input.samples ?? [])] : [];
  sampleRows.sort(
    (left, right) =>
      (left.ordinal ?? Number.MAX_SAFE_INTEGER) -
      (right.ordinal ?? Number.MAX_SAFE_INTEGER),
  );
  const invalidOrder = sampleRows.some((item, index) => item.ordinal !== index);
  const records = invalidOrder ? [] : sampleRows.slice(0, 100);
  const usable = records.map((item, position) => ({ ...item, position }));
  const sampleState = input && sampleRunId ? sampleProgress(input) : null;
  const available = input ? unavailableReason(input, agent) : null;
  const hasSession = outcomes.length > 0 || running;
  const stop = useCallback(() => {
    generation.current++;
    requestSeq.current++;
    if (timer.current) clearTimeout(timer.current);
    timer.current = null;
    activeRef.current = false;
    setRunning(false);
    setPaused(false);
    pausedRef.current = false;
  }, []);
  const reset = useCallback(() => {
    stop();
    setError(null);
    outcomesRef.current = [];
    setOutcomes([]);
    setCurrent(null);
    setInspected(null);
    setPageOk(1);
    setPageFailed(1);
    setConfirmAction(null);
  }, [stop]);
  useEffect(() => {
    if (previousRuleText.current === ruleText) return;
    previousRuleText.current = ruleText;
    reset();
  }, [ruleText, reset]);
  useEffect(() => onSessionChange(hasSession), [hasSession, onSessionChange]);
  useEffect(() => {
    if (!session.has("agents.read") || !session.has("agents.write")) return;
    const controller = new AbortController();
    setLoadingAgents(true);
    void managed
      .agents(controller.signal)
      .then((items) => {
        if (!controller.signal.aborted) setAgents(items);
      })
      .catch((reason) => {
        if (!controller.signal.aborted) setAgentsError(reason);
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoadingAgents(false);
      });
    return () => controller.abort();
  }, [managed, session]);
  useEffect(
    () => () => {
      generation.current++;
      if (timer.current) clearTimeout(timer.current);
    },
    [],
  );
  useEffect(() => {
    if (!input || input.input_id !== inputId || !inputNeedsObservation(input))
      return;
    const token = generation.current;
    const id = input.input_id;
    const draftId = input.draft_id;
    const runId = sampleRunId;
    const timeout = window.setTimeout(() => {
      void managed
        .input(id)
        .then((next) => {
          if (token !== generation.current) return;
          if (
            next.draft_id !== draftId ||
            (runId && next.sample_run_id !== runId)
          ) {
            setSampleRunId(null);
            reset();
            setNotice(
              "Вход или проба изменились. Запустите новую пробу для текущих настроек.",
            );
          }
          setInput(next);
          setError(null);
        })
        .catch((reason) => {
          if (token === generation.current) {
            setError(reason);
            setObservationAttempt((value) => value + 1);
          }
        });
    }, 2500);
    return () => window.clearTimeout(timeout);
  }, [
    input,
    inputId,
    managed,
    observationAttempt,
    reset,
    ruleText,
    sampleRunId,
  ]);
  function withLossConfirmation(action: () => void) {
    if (hasSession) setConfirmAction(() => action);
    else action();
  }
  async function loadAgent(id: string) {
    reset();
    setAgentId(id);
    setAgent(null);
    setInputId("");
    setInput(null);
    setSampleRunId(null);
    setUnknownSample(null);
    setSelected(0);
    setNotice("");
    if (!id) return;
    const token = generation.current;
    setLoadingAgent(true);
    try {
      const next = await managed.agent(id);
      if (token === generation.current) setAgent(next);
    } catch (reason) {
      if (token === generation.current) setError(reason);
    } finally {
      if (token === generation.current) setLoadingAgent(false);
    }
  }
  async function loadInput(id: string) {
    reset();
    setInputId(id);
    setInput(null);
    setSampleRunId(null);
    setUnknownSample(null);
    setSelected(0);
    setNotice("");
    if (!id) return;
    const token = generation.current;
    setLoadingInput(true);
    try {
      const next = await managed.input(id);
      if (token !== generation.current) return;
      if (next.agent_id !== agentId) {
        setNotice(
          "Вход больше не принадлежит выбранному агенту. Выберите другой вход.",
        );
        return;
      }
      setInput(next);
    } catch (reason) {
      if (token === generation.current) setError(reason);
    } finally {
      if (token === generation.current) setLoadingInput(false);
    }
  }
  async function startSample() {
    if (!input || available || sampling || unknownSample) return;
    const prior = {
      inputId: input.input_id,
      draftId: input.draft_id,
      priorRunId: input.sample_run_id,
    };
    reset();
    const currentToken = generation.current;
    setSampleRunId(null);
    setSelected(0);
    setNotice("");
    setSampling(true);
    try {
      const result = await managed.sample(prior.inputId);
      if (currentToken !== generation.current) return;
      setInput({
        ...input,
        sample_run_id: result.sample_run_id,
        sample_ready: false,
        samples: [],
        sample_result: null,
      });
      setSampleRunId(result.sample_run_id);
      setNotice("Проба запущена. Результат появится автоматически.");
    } catch (reason) {
      if (currentToken !== generation.current) return;
      if (mayHaveCommitted(reason)) {
        setUnknownSample(prior);
        setError(reason);
        try {
          const next = await managed.input(prior.inputId);
          if (currentToken !== generation.current) return;
          setInput(next);
          if (
            next.draft_id === prior.draftId &&
            next.sample_run_id !== prior.priorRunId
          ) {
            setSampleRunId(next.sample_run_id);
            setUnknownSample(null);
            setError(null);
            setNotice(
              "Проба найдена на сервере. Результат появится автоматически.",
            );
            return;
          }
        } catch {
          // A failed read cannot establish whether the sample was started.
        }
        setNotice(
          "Исход запуска пробы неизвестен. Проверьте состояние входа перед новой попыткой.",
        );
      } else setError(reason);
    } finally {
      if (currentToken === generation.current) setSampling(false);
    }
  }
  async function refreshUnknownSample() {
    if (!unknownSample) return;
    const token = generation.current;
    setLoadingInput(true);
    try {
      const next = await managed.input(unknownSample.inputId);
      if (token !== generation.current) return;
      setInput(next);
      if (next.draft_id !== unknownSample.draftId) {
        setUnknownSample(null);
        setError(null);
        setNotice(
          "Настройки входа изменились. Выберите текущий вход и запустите новую пробу.",
        );
      } else if (next.sample_run_id !== unknownSample.priorRunId) {
        setSampleRunId(next.sample_run_id);
        setUnknownSample(null);
        setError(null);
        setNotice(
          "Проба найдена на сервере. Результат появится автоматически.",
        );
      } else {
        setNotice(
          "Запуск пробы пока не подтверждён. Не повторяйте его до выяснения результата.",
        );
      }
    } catch (reason) {
      if (token === generation.current) setError(reason);
    } finally {
      if (token === generation.current) setLoadingInput(false);
    }
  }
  function append(outcome: DebugOutcome) {
    outcomesRef.current = [...outcomesRef.current, outcome];
    setOutcomes(outcomesRef.current);
  }
  async function test(position: number, rule: RuleV1, token: number) {
    const item = usable.find((record) => record.position === position);
    if (!item) return;
    setCurrent(position);
    const request = ++requestSeq.current;
    try {
      const result = await service.preview(rule, {
        timestamp: item.timestamp,
        log: item.log,
      });
      if (token === generation.current && request === requestSeq.current)
        append({ position, result });
    } catch (reason) {
      if (token !== generation.current || request !== requestSeq.current)
        return;
      const session =
        reason instanceof ApiError && [401, 403].includes(reason.status);
      const ruleError = reason instanceof ApiError && reason.status === 422;
      append({
        position,
        error: session ? "session" : ruleError ? "rule" : "transport",
      });
      setError(reason);
      stop();
    }
  }
  async function fixedTest() {
    const rule = currentRule();
    if (!rule) return;
    reset();
    frozenRule.current = structuredClone(rule);
    const token = generation.current;
    setRunning(true);
    activeRef.current = true;
    setInspected(selected);
    await test(selected, frozenRule.current, token);
    if (token === generation.current) {
      activeRef.current = false;
      setRunning(false);
    }
  }
  async function step(token: number) {
    if (token !== generation.current || !activeRef.current || pausedRef.current)
      return;
    const item = usable[nextRef.current++];
    if (!item || !frozenRule.current) {
      activeRef.current = false;
      setRunning(false);
      return;
    }
    const started = Date.now();
    await test(item.position, frozenRule.current, token);
    if (token !== generation.current || !activeRef.current || pausedRef.current)
      return;
    if (nextRef.current >= usable.length) {
      activeRef.current = false;
      setRunning(false);
      return;
    }
    timer.current = setTimeout(
      () => void step(token),
      Math.max(0, 5000 - (Date.now() - started)),
    );
  }
  function autoStart() {
    const rule = currentRule();
    if (!rule) return;
    reset();
    frozenRule.current = structuredClone(rule);
    nextRef.current = Math.max(
      0,
      usable.findIndex((item) => item.position === selected),
    );
    activeRef.current = true;
    setRunning(true);
    void step(generation.current);
  }
  function pauseResume() {
    if (pausedRef.current) {
      pausedRef.current = false;
      setPaused(false);
      timer.current = setTimeout(() => void step(generation.current), 5000);
    } else {
      pausedRef.current = true;
      setPaused(true);
      if (timer.current) clearTimeout(timer.current);
    }
  }
  const successes = useMemo(
    () =>
      outcomes.filter(
        (item) => item.result?.status !== "failed" && item.result,
      ),
    [outcomes],
  );
  const failures = useMemo(
    () => outcomes.filter((item) => item.result?.status === "failed"),
    [outcomes],
  );
  const infrastructure = useMemo(
    () => outcomes.filter((item) => item.error && item.error !== "rule"),
    [outcomes],
  );
  const ruleErrors = useMemo(
    () => outcomes.filter((item) => item.error === "rule"),
    [outcomes],
  );
  const currentRecord = usable.find((item) => item.position === current);
  const selectedRecord = usable.find((item) => item.position === selected);
  const displayedRecord = running
    ? (currentRecord ?? selectedRecord)
    : selectedRecord;
  const inspectedOutcome = outcomes.find((item) => item.position === inspected);
  function download() {
    if (!outcomes.length || !frozenRule.current) return;
    const blob = new Blob(
      [JSON.stringify(safeDebugReport(outcomes, frozenRule.current), null, 2)],
      { type: "application/json" },
    );
    const url = URL.createObjectURL(blob);
    const link = document.createElement("a");
    link.href = url;
    link.download = "normalizer-debug-report.json";
    link.click();
    URL.revokeObjectURL(url);
  }
  const resultRow = (item: DebugOutcome) => (
    <div key={item.position} className={styles.resultRow}>
      <Button type="link" onClick={() => setInspected(item.position)}>
        Запись {item.position + 1}
      </Button>
      {item.result
        ? previewStatusLabel[item.result.status]
        : item.error === "rule"
          ? "Правило отклонено сервером"
          : "Ошибка доступа или сети"}
      {item.result && (
        <ul>
          {previewReasons(item.result).map((reason, index) => (
            <li key={index}>{reason}</li>
          ))}
        </ul>
      )}
    </div>
  );
  const paged = (
    items: DebugOutcome[],
    page: number,
    setPage: (page: number) => void,
  ) => (
    <>
      <div className={styles.list}>
        {items.slice((page - 1) * 5, page * 5).map(resultRow)}
      </div>
      {items.length > 5 && (
        <Pagination
          simple
          current={page}
          total={items.length}
          pageSize={5}
          onChange={setPage}
        />
      )}
    </>
  );
  return (
    <div className={styles.root}>
      <p>
        Выберите агента и его вход, затем запустите пробу. Она показывает до 100
        первых доступных записей в порядке чтения, не меняет рабочую позицию и
        не отправляет записи в обработку. Для группы файлов порядок между
        файлами может различаться.
      </p>
      {!session.has("agents.read") || !session.has("agents.write") ? (
        <Alert
          type="warning"
          showIcon
          message="Для пробы нужны права на чтение агента и управление его входом."
        />
      ) : (
        <>
          <label className={styles.label}>Агент</label>
          <Select
            aria-label="Агент для проверки"
            className={styles.select}
            value={agentId || undefined}
            placeholder="Выберите агента"
            disabled={sampling}
            options={agents.map((item) => ({
              value: item.agent_id,
              label: `${item.name}${item.host_name ? ` · ${item.host_name}` : ""}`,
              disabled: item.deleted || item.revoked || !item.registered,
            }))}
            onChange={(id) => withLossConfirmation(() => void loadAgent(id))}
          />
          {loadingAgents && (
            <div className={styles.activity} role="status">
              <Spin size="small" /> Загрузка списка агентов…
            </div>
          )}
          {agents.length === 0 && !agentsError && !loadingAgents && (
            <Alert type="info" message="Доступных агентов пока нет." />
          )}
          {!!agentsError && <AppRequestError error={agentsError} />}
          {loadingAgent && (
            <div className={styles.activity} role="status">
              <Spin size="small" /> Загрузка входов агента…
            </div>
          )}
          {agent && (
            <>
              <label className={styles.label}>Вход агента</label>
              <Select
                aria-label="Вход агента для проверки"
                className={styles.select}
                value={inputId || undefined}
                placeholder="Выберите вход"
                disabled={sampling}
                options={(agent.inputs ?? []).map((item) => ({
                  value: item.input_id,
                  label: `${inputKinds[item.desired_settings.kind]} · ${item.desired_settings.selector} · ${inputStates[item.state] || "состояние неизвестно"}`,
                  disabled: ["cancelled", "removing", "removed"].includes(
                    item.state,
                  ),
                }))}
                onChange={(id) =>
                  withLossConfirmation(() => void loadInput(id))
                }
              />
              {(agent.inputs ?? []).length === 0 && (
                <Alert type="info" message="У агента пока нет входов." />
              )}
            </>
          )}
          {loadingInput && (
            <div className={styles.activity} role="status">
              <Spin size="small" /> Проверка состояния входа…
            </div>
          )}
          {input && (
            <div className={styles.inputSummary}>
              <strong>{inputKinds[input.desired_settings.kind]}</strong>
              <span>{input.desired_settings.selector}</span>
              <span>{inputStates[input.state] || "Состояние неизвестно"}</span>
            </div>
          )}
          {available && <Alert type="warning" showIcon message={available} />}
          <div className={styles.actions}>
            <Button
              disabled={
                !input ||
                !!available ||
                sampling ||
                !!unknownSample ||
                !!(sampleState && !sampleState.terminal)
              }
              loading={sampling}
              onClick={() => withLossConfirmation(() => void startSample())}
            >
              Запустить пробу
            </Button>
            {unknownSample && (
              <Button
                loading={loadingInput}
                onClick={() => void refreshUnknownSample()}
              >
                Проверить состояние входа
              </Button>
            )}
          </div>
        </>
      )}
      {notice && !sampleState?.terminal && (
        <Alert type="info" showIcon message={notice} />
      )}
      {sampleState && (
        <Alert
          type={sampleState.tone}
          showIcon
          message={
            sampleState.terminal ? (
              sampleState.label
            ) : (
              <span className={styles.activity}>
                <Spin size="small" /> {sampleState.label}
              </span>
            )
          }
          description={
            currentSampleResult?.state === "applied" &&
            currentSampleResult.reason
              ? sampleReasons[currentSampleResult.reason] || sampleState.detail
              : sampleState.detail
          }
        />
      )}
      {invalidOrder && (
        <Alert
          type="warning"
          showIcon
          message="Порядок записей пробы не подтверждён. Запустите новую пробу перед проверкой."
        />
      )}
      {!invalidOrder &&
        sampleState?.terminal &&
        input?.sample_result?.state === "applied" && (
          <div role="status">
            Доступно записей: {usable.length} из 100.
            {usable.length < 100 &&
              !input.sample_result.reason &&
              " Доступная история закончилась раньше предела пробы."}
          </div>
        )}
      {!!error && <AppRequestError error={error} />}
      {sampleRunId && sampleState?.terminal && !invalidOrder && (
        <>
          {records.length === 0 ? (
            <Alert type="info" message="В пробе нет записей для проверки." />
          ) : (
            <>
              <Select
                aria-label="Запись пробы"
                className={styles.select}
                value={selected}
                virtual={false}
                options={usable.map((item) => ({
                  value: item.position,
                  label: `Запись ${item.position + 1}: ${item.log.replace(/\s+/g, " ").slice(0, 48)}${item.log.length > 48 ? "…" : ""}`,
                }))}
                onChange={(position) => {
                  setSelected(position);
                  if (!running) setCurrent(position);
                }}
              />
              <div className={styles.actions}>
                <Button
                  disabled={
                    running ||
                    !usable.some((item) => item.position === selected)
                  }
                  onClick={() => withLossConfirmation(() => void fixedTest())}
                >
                  Тест
                </Button>
                <Button
                  disabled={
                    running ||
                    !usable.some((item) => item.position === selected)
                  }
                  onClick={() => withLossConfirmation(autoStart)}
                >
                  Авто
                </Button>
                {running && (
                  <>
                    <Button onClick={pauseResume}>
                      {paused ? "Продолжить" : "Пауза"}
                    </Button>
                    <Button onClick={stop}>Остановить</Button>
                  </>
                )}
              </div>
              {running && (
                <div className={styles.activity} role="status">
                  {!paused && <Spin size="small" />}
                  {paused
                    ? "Проверка записей приостановлена."
                    : `Проверяем запись ${displayedRecord ? displayedRecord.position + 1 : selected + 1} из ${usable.length}…`}
                </div>
              )}
              <h3>
                {running ? "Проверяемая" : "Выбранная"} запись
                {displayedRecord
                  ? ` ${displayedRecord.position + 1} из ${usable.length}`
                  : ""}{" "}
                в текущей пробе
              </h3>
              <p>Номер показывает порядок чтения в текущей пробе.</p>
              {displayedRecord && (
                <p>Время записи: {displayedRecord.timestamp}</p>
              )}
              {displayedRecord ? (
                <SampleLogView
                  log={displayedRecord.log}
                  className={styles.raw}
                />
              ) : (
                <pre className={styles.raw}>Проверка ещё не запускалась.</pre>
              )}
            </>
          )}
        </>
      )}
      {sampleRunId && records.length > 0 && (
        <>
          <div className={styles.actions}>
            <span role="status">Проверено: {outcomes.length}</span>
            <Button disabled={!outcomes.length} onClick={download}>
              Скачать безопасный отчёт
            </Button>
          </div>
          <h3>Результаты ECS: {successes.length}</h3>
          {successes.length > 0 && paged(successes, pageOk, setPageOk)}
          <h3>Ошибки нормализации: {failures.length}</h3>
          {failures.length > 0 && paged(failures, pageFailed, setPageFailed)}
          {ruleErrors.length > 0 && (
            <Alert
              type="error"
              showIcon
              message="Черновик правила отклонён сервером"
              description="Проверьте поля правила и запустите новый прогон после исправления."
            />
          )}
          {infrastructure.length > 0 && (
            <Alert
              type="error"
              showIcon
              message={`Ошибки сети или доступа: ${infrastructure.length}`}
              description="Проверьте соединение и сессию перед повторным запуском."
            />
          )}
          {inspectedOutcome?.result && (
            <div className={styles.detail}>
              <Tag>{previewStatusLabel[inspectedOutcome.result.status]}</Tag>
              <h3>Результат записи {inspected! + 1} из пробы</h3>
              <ul>
                {previewReasons(inspectedOutcome.result).map(
                  (reason, index) => (
                    <li key={index}>{reason}</li>
                  ),
                )}
              </ul>
              <h3>ECS</h3>
              {inspectedOutcome.result.ecs_data === null ? (
                <p>Поля ECS для этой записи не получены.</p>
              ) : (
                <pre className={styles.raw}>
                  {JSON.stringify(inspectedOutcome.result.ecs_data, null, 2)}
                </pre>
              )}
              {(inspectedOutcome.result.diagnostics.length > 0 ||
                inspectedOutcome.result.trace.length > 0) && (
                <details>
                  <summary>Технические подробности проверки</summary>
                  {inspectedOutcome.result.diagnostics.map((item, index) => (
                    <div key={index}>{item.code}</div>
                  ))}
                  {inspectedOutcome.result.trace.map((step, index) => (
                    <div key={index}>
                      {step.variant} / {step.block}: {step.result}
                    </div>
                  ))}
                </details>
              )}
            </div>
          )}
        </>
      )}
      <ConfirmationDialog
        open={!!confirmAction}
        title="Сбросить результаты отладки?"
        message="Текущий прогон и накопленные результаты будут потеряны."
        confirmText="Продолжить"
        onCancel={() => setConfirmAction(null)}
        onConfirm={() => {
          const action = confirmAction;
          setConfirmAction(null);
          action?.();
        }}
      />
    </div>
  );
}
