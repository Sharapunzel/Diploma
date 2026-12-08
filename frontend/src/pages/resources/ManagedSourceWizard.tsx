import { useEffect, useMemo, useRef, useState } from "react";
import {
  Alert,
  Button,
  Checkbox,
  Form,
  Input,
  InputNumber,
  Modal,
  Select,
  Steps,
} from "antd";
import { useStores } from "../../app/providers/StoresProvider";
import {
  ManagedApi,
  type InputSettings,
  type ManagedAgent,
  type ManagedInput,
} from "../../app/api/managed";
import { ResourcesApi, type Normalizer } from "../../app/api/resources";
import {
  NormalizersApi,
  type PreviewResult,
  type RuleV1,
} from "../../app/api/normalizers";
import { AppRequestError } from "../../app/ui/AppRequestError";
import { ApiError } from "../../app/api/client";
import { AgentInstallWizard } from "../agents/AgentInstallWizard";
import { NormalizerEditor } from "../../widgets/normalizers/NormalizerEditor";
import { FieldHelp } from "../../shared/ui/FieldHelp";
import {
  inputProgress,
  inputNeedsObservation,
  sampleProgress,
} from "../../features/agents/managedProgress";
import styles from "./IngestPage.module.css";

const draftKey = "diploma:source-wizard";
const inputStates: Record<string, string> = {
  draft: "Подготовка черновика",
  prepared: "Черновик готов",
  active: "Работает",
  paused: "Приостановлен",
  failed: "Ошибка",
  cancelled: "Отменён",
};
type UnknownSample = { inputId: string; priorRunId: string | null };
type SafeDraft = {
  name: string;
  description: string;
  agentId: string;
  inputId: string;
  step: number;
  unknownInputSave?: UnknownInputSave | null;
  unknownSample?: UnknownSample | null;
};
type UnknownInputSave =
  | {
      kind: "create";
      agentId: string;
      beforeIds: string[];
      settings: InputSettings;
    }
  | {
      kind: "update";
      inputId: string;
      priorRevision: number;
      priorDraftId: string;
      settings: InputSettings;
    };
function readDraft(): SafeDraft {
  try {
    return {
      name: "",
      description: "",
      agentId: "",
      inputId: "",
      step: 0,
      ...JSON.parse(sessionStorage.getItem(draftKey) || "{}"),
    };
  } catch {
    return { name: "", description: "", agentId: "", inputId: "", step: 0 };
  }
}
function validateSelector(
  settings: InputSettings,
  agent: ManagedAgent | undefined,
): string | null {
  if (!agent) return "Выберите агента.";
  if (!settings.selector.trim())
    return "Укажите путь, шаблон, службу или канал.";
  const windows = agent.os_kind === "windows";
  if (
    (settings.kind === "journald" && windows) ||
    (settings.kind === "winevtlog" && !windows)
  )
    return "Этот вид входа не поддерживается выбранной ОС.";
  if (settings.kind === "file" || settings.kind === "glob") {
    const absolute = windows
      ? /^[a-zA-Z]:\\|^\\\\[^\\]+\\[^\\]+/.test(settings.selector)
      : settings.selector.startsWith("/");
    if (!absolute) return "Укажите абсолютный путь на хосте агента.";
    const hasWildcard = [..."*?[]"].some((char) =>
      settings.selector.includes(char),
    );
    if (settings.kind === "file" && hasWildcard)
      return "Для шаблона выберите вид «Группа файлов».";
    if (
      settings.kind === "glob" &&
      (!hasWildcard ||
        (windows &&
          [..."?[]"].some((char) => settings.selector.includes(char))))
    )
      return "Шаблон не соответствует синтаксису выбранной ОС.";
  }
  return null;
}
function sameInputSettings(left: InputSettings, right: InputSettings): boolean {
  return (
    left.kind === right.kind &&
    left.selector === right.selector &&
    left.read_from_head === right.read_from_head &&
    left.refresh_interval === right.refresh_interval &&
    left.rotate_wait === right.rotate_wait &&
    left.interval_sec === right.interval_sec
  );
}
function mayHaveCommitted(issue: unknown): boolean {
  return (
    !(issue instanceof ApiError) ||
    issue.code === "invalid_response" ||
    issue.status === 0 ||
    issue.status >= 500 ||
    issue.status === 408 ||
    issue.status === 429
  );
}

export function ManagedSourceWizard({
  open,
  onClose,
  onCreated,
}: {
  open: boolean;
  onClose: () => void;
  onCreated: (sourceId: string) => void;
}) {
  const { api } = useStores();
  const managed = useMemo(() => new ManagedApi(api), [api]);
  const resources = useMemo(() => new ResourcesApi(api), [api]);
  const normalizersApi = useMemo(() => new NormalizersApi(api), [api]);
  const initial = useMemo(readDraft, []);
  const [step, setStep] = useState(initial.step);
  const [name, setName] = useState(initial.name);
  const [description, setDescription] = useState(initial.description);
  const [agentId, setAgentId] = useState(initial.agentId);
  const [inputId, setInputId] = useState(initial.inputId);
  const [agents, setAgents] = useState<ManagedAgent[]>([]);
  const [agentInputs, setAgentInputs] = useState<ManagedInput[]>([]);
  const [input, setInput] = useState<ManagedInput | null>(null);
  const [settings, setSettings] = useState<InputSettings>({
    kind: "file",
    selector: "",
    read_from_head: true,
    refresh_interval: 1,
    rotate_wait: 5,
  });
  const [normalizers, setNormalizers] = useState<Normalizer[]>([]);
  const [usedNormalizers, setUsedNormalizers] = useState<Set<string>>(
    new Set(),
  );
  const [normalizerReload, setNormalizerReload] = useState(0);
  const [normalizerId, setNormalizerId] = useState("");
  const [creatingNormalizer, setCreatingNormalizer] = useState(false);
  const [preview, setPreview] = useState<PreviewResult | null>(null);
  const [previewIdentity, setPreviewIdentity] = useState("");
  const [installOpen, setInstallOpen] = useState(false);
  const [savedInputDraft, setSavedInputDraft] = useState(false);
  const createdInputIds = useRef(new Set<string>());
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const [notice, setNotice] = useState("");
  const [unknownInputSave, setUnknownInputSave] =
    useState<UnknownInputSave | null>(initial.unknownInputSave ?? null);
  const [unknownSample, setUnknownSample] = useState<UnknownSample | null>(
    initial.unknownSample ?? null,
  );
  const selectedAgent = agents.find((agent) => agent.agent_id === agentId);
  const sample = input?.sample_ready && input.samples?.[0];
  const samplePending = input
    ? sampleProgress(input)?.terminal === false ||
      unknownSample?.inputId === input.input_id
    : false;
  const sampleIdentity =
    input && sample
      ? `${input.input_id}:${input.draft_id}:${input.sample_run_id}:${sample.delivery_id}`
      : "";
  const normalizer = normalizers.find((item) => item.id === normalizerId);
  const writeUnknownDraft = (
    save: UnknownInputSave | null,
    sampleIntent: UnknownSample | null,
  ) => {
    sessionStorage.setItem(
      draftKey,
      JSON.stringify({
        name,
        description,
        agentId,
        inputId,
        step,
        unknownInputSave: save,
        unknownSample: sampleIntent,
      } satisfies SafeDraft),
    );
  };
  const rememberInputSave = (value: UnknownInputSave | null) => {
    writeUnknownDraft(value, unknownSample);
    setUnknownInputSave(value);
  };
  const rememberSample = (value: UnknownSample | null) => {
    writeUnknownDraft(unknownInputSave, value);
    setUnknownSample(value);
  };

  useEffect(() => {
    if (!open) return;
    const controller = new AbortController();
    void managed
      .agents(controller.signal)
      .then(setAgents)
      .catch((issue) => {
        if (!controller.signal.aborted) setError(issue);
      });
    return () => controller.abort();
  }, [open, managed]);
  useEffect(() => {
    if (!open) return;
    sessionStorage.setItem(
      draftKey,
      JSON.stringify({
        name,
        description,
        agentId,
        inputId,
        step,
        unknownInputSave,
        unknownSample,
      } satisfies SafeDraft),
    );
  }, [
    open,
    name,
    description,
    agentId,
    inputId,
    step,
    unknownInputSave,
    unknownSample,
  ]);
  useEffect(() => {
    if (!open || !agentId) return;
    const controller = new AbortController();
    void managed
      .agent(agentId, controller.signal)
      .then((detail) => {
        if (!controller.signal.aborted) setAgentInputs(detail.inputs || []);
      })
      .catch((issue) => {
        if (!controller.signal.aborted) setError(issue);
      });
    return () => controller.abort();
  }, [open, agentId, managed]);
  useEffect(() => {
    if (!open || !inputId) return;
    const controller = new AbortController();
    void managed
      .input(inputId, controller.signal)
      .then((next) => {
        if (!controller.signal.aborted) {
          setInput(next);
          setSettings(next.desired_settings);
        }
      })
      .catch((issue) => {
        if (!controller.signal.aborted) setError(issue);
      });
    return () => controller.abort();
  }, [open, inputId, managed]);
  useEffect(() => {
    if (!open || !input || !inputNeedsObservation(input)) return;
    let active = true;
    let timer: number;
    const inputId = input.input_id;
    const draftId = input.draft_id;
    const sampleRunId = input.sample_run_id;
    const observe = async () => {
      try {
        const next = await managed.input(inputId);
        if (!active) return;
        setInput((current) =>
          current?.input_id === inputId &&
          current.draft_id === draftId &&
          current.sample_run_id === sampleRunId
            ? next
            : current,
        );
        if (inputNeedsObservation(next))
          timer = window.setTimeout(() => void observe(), 2500);
      } catch (issue) {
        if (!active) return;
        setError(issue);
        timer = window.setTimeout(() => void observe(), 5000);
      }
    };
    timer = window.setTimeout(() => void observe(), 2500);
    return () => {
      active = false;
      window.clearTimeout(timer);
    };
  }, [open, input, managed]);
  useEffect(() => {
    if (!open || step !== 2) return;
    const controller = new AbortController();
    const load = async () => {
      const all: Normalizer[] = [];
      for (let offset = 0; ; offset += 50) {
        const page = await resources.normalizers(offset, "", controller.signal);
        all.push(...page.items);
        if (all.length >= page.total || !page.items.length) break;
      }
      const used = new Set<string>();
      for (let offset = 0; ; offset += 50) {
        const page = await resources.kafkaSources(
          offset,
          undefined,
          controller.signal,
        );
        page.items.forEach((source) => {
          if (source.normalizer_id) used.add(source.normalizer_id);
        });
        if (offset + page.items.length >= page.total || !page.items.length)
          break;
      }
      if (!controller.signal.aborted) {
        setNormalizers(all);
        setUsedNormalizers(used);
      }
    };
    void load().catch((issue) => {
      if (!controller.signal.aborted) setError(issue);
    });
    return () => controller.abort();
  }, [open, step, resources, normalizerReload]);

  const run = async (operation: () => Promise<void>) => {
    if (pending) return;
    setPending(true);
    setError(null);
    setNotice("");
    try {
      await operation();
    } catch (issue) {
      setError(issue);
    } finally {
      setPending(false);
    }
  };
  const selectInput = (id: string) => {
    setInputId(id);
    setInput(null);
    setPreview(null);
    setPreviewIdentity("");
    const selected = agentInputs.find((entry) => entry.input_id === id);
    if (selected) setSettings(selected.desired_settings);
  };
  const changeAgent = (id: string) => {
    setAgentId(id);
    setAgentInputs([]);
    selectInput("");
    setSavedInputDraft(false);
    setNotice("");
  };
  const saveInput = () =>
    void run(async () => {
      if (unknownInputSave) return;
      const problem = validateSelector(settings, selectedAgent);
      if (problem) throw new Error(problem);
      if (!selectedAgent?.registered)
        throw new Error("Агент ещё не зарегистрирован.");
      if (inputId && (!input || input.input_id !== inputId))
        throw new Error("Дождитесь загрузки выбранного черновика входа.");
      const creating = !input || input.frozen;
      const before = creating ? await managed.agent(agentId) : null;
      const requestedSettings = { ...settings };
      const saveIntent: UnknownInputSave = creating
        ? {
            kind: "create",
            agentId,
            beforeIds: (before?.inputs || []).map((item) => item.input_id),
            settings: requestedSettings,
          }
        : {
            kind: "update",
            inputId: input!.input_id,
            priorRevision: input!.desired_revision,
            priorDraftId: input!.draft_id,
            settings: requestedSettings,
          };
      writeUnknownDraft(saveIntent, unknownSample);
      let next: ManagedInput;
      try {
        next =
          input && !input.frozen
            ? await managed.updateInput(input.input_id, requestedSettings)
            : await managed.createInput(agentId, requestedSettings);
      } catch (issue) {
        rememberInputSave(mayHaveCommitted(issue) ? saveIntent : null);
        throw issue;
      }
      rememberInputSave(null);
      if (creating) createdInputIds.current.add(next.input_id);
      setInput(next);
      setInputId(next.input_id);
      setPreview(null);
      setPreviewIdentity("");
      setNotice(
        "Черновик входа сохранён. Дождитесь применения настройки на хосте, затем запустите пробу.",
      );
    });
  const startSample = () =>
    void run(async () => {
      if (
        !input ||
        input.state !== "prepared" ||
        input.frozen ||
        unknownSample?.inputId === input.input_id
      )
        return;
      const inputId = input.input_id;
      const priorRunId = input.sample_run_id;
      const sampleIntent = { inputId, priorRunId };
      writeUnknownDraft(unknownInputSave, sampleIntent);
      let result: { sample_run_id: string };
      try {
        result = await managed.sample(inputId);
      } catch (issue) {
        if (!mayHaveCommitted(issue)) {
          rememberSample(null);
          throw issue;
        }
        rememberSample(sampleIntent);
        const current = await managed.input(inputId);
        setInput(current);
        if (current.sample_run_id !== priorRunId) {
          rememberSample(null);
          setNotice(
            "Проба найдена на сервере; результат появится автоматически.",
          );
          return;
        }
        throw issue;
      }
      rememberSample(null);
      setInput({
        ...input,
        sample_run_id: result.sample_run_id,
        sample_ready: false,
        samples: [],
        sample_result: null,
      });
      setPreview(null);
      setPreviewIdentity("");
      setNotice("Проба отправлена. Результат появится здесь автоматически.");
    });
  const readUnknownInputSave = () =>
    void run(async () => {
      if (!unknownInputSave) return;
      if (unknownInputSave.kind === "update") {
        const current = await managed.input(unknownInputSave.inputId);
        setInput(current);
        setInputId(current.input_id);
        setAgentId(current.agent_id);
        setSettings(current.desired_settings);
        if (
          current.desired_revision > unknownInputSave.priorRevision &&
          current.draft_id !== unknownInputSave.priorDraftId &&
          sameInputSettings(current.desired_settings, unknownInputSave.settings)
        ) {
          rememberInputSave(null);
          setNotice(
            "Новая редакция с запрошенными настройками найдена. Проверьте её перед следующей операцией.",
          );
        } else {
          setNotice(
            "Запрошенная редакция пока не подтверждена. Первый запрос ещё может завершиться; не отправляйте сохранение повторно.",
          );
        }
        return;
      }
      const detail = await managed.agent(unknownInputSave.agentId);
      setAgentInputs(detail.inputs || []);
      const candidates = (detail.inputs || []).filter(
        (item) =>
          !unknownInputSave.beforeIds.includes(item.input_id) &&
          !item.source_id &&
          !item.frozen &&
          item.state !== "cancelled" &&
          sameInputSettings(item.desired_settings, unknownInputSave.settings),
      );
      if (candidates.length === 1) {
        setNotice(
          `Найден возможный вход ${candidates[0].input_id}. Его связь с потерянным запросом не доказана. Проверьте карточку агента; найденный вход не будет отменён при закрытии этого мастера.`,
        );
      } else if (candidates.length === 0) {
        setNotice(
          "Новый вход пока не виден. Первый запрос ещё может завершиться; не отправляйте создание повторно.",
        );
      } else {
        setNotice(
          "Найдено несколько новых входов с такими настройками. Проверьте их в карточке агента перед новой попыткой.",
        );
      }
    });
  const readUnknownSample = () =>
    void run(async () => {
      if (!unknownSample) return;
      const current = await managed.input(unknownSample.inputId);
      setInput(current);
      setInputId(current.input_id);
      setAgentId(current.agent_id);
      if (current.sample_run_id !== unknownSample.priorRunId) {
        rememberSample(null);
        setNotice(
          "Новая проба найдена на сервере. Дождитесь её подтверждённого итога.",
        );
      } else {
        setNotice(
          "Проба пока не видна. Первый запрос ещё может завершиться; не запускайте повторную пробу.",
        );
      }
    });
  const checkNormalizer = () =>
    void run(async () => {
      if (
        !sample ||
        !sampleIdentity ||
        !normalizer ||
        usedNormalizers.has(normalizer.id)
      )
        return;
      const result = await normalizersApi.preview(normalizer.rule as RuleV1, {
        timestamp: sample.timestamp,
        log: sample.log,
      });
      setPreview(result);
      setPreviewIdentity(sampleIdentity);
    });
  const activate = () =>
    void run(async () => {
      if (
        !input ||
        !normalizer ||
        previewIdentity !== sampleIdentity ||
        !preview ||
        preview.status === "failed"
      )
        return;
      const result = await managed.activate(
        input.input_id,
        name.trim(),
        description.trim() || null,
        normalizer.id,
      );
      sessionStorage.removeItem(draftKey);
      createdInputIds.current.clear();
      setInput(null);
      setInputId("");
      setAgentId("");
      setAgentInputs([]);
      setPreview(null);
      setPreviewIdentity("");
      setNormalizerId("");
      setSavedInputDraft(false);
      setStep(0);
      setName("");
      setDescription("");
      onCreated(result.source_id);
    });
  const close = () =>
    void run(async () => {
      if (unknownInputSave || unknownSample) {
        onClose();
        return;
      }
      for (const id of createdInputIds.current) {
        if (savedInputDraft && id === inputId) continue;
        const current =
          input?.input_id === id ? input : await managed.input(id);
        if (
          !current.source_id &&
          !current.frozen &&
          ["draft", "prepared", "cancelled"].includes(current.state)
        ) {
          await managed.inputAction(current.input_id, "cancel");
        }
      }
      createdInputIds.current.clear();
      if (!savedInputDraft) {
        setInput(null);
        setInputId("");
        setAgentId("");
        setAgentInputs([]);
        setPreview(null);
        setPreviewIdentity("");
        setNormalizerId("");
        setCreatingNormalizer(false);
        setStep(0);
        setName("");
        setDescription("");
        sessionStorage.removeItem(draftKey);
      }
      onClose();
    });

  return (
    <Modal
      title="Новый собственный источник"
      open={open}
      onCancel={() => void close()}
      footer={null}
      width={1100}
      destroyOnHidden
    >
      <Steps
        current={step}
        responsive
        items={[
          { title: "Общие сведения" },
          { title: "Агент и вход" },
          { title: "Нормализатор и проверка" },
        ]}
      />
      {notice && <Alert type="info" showIcon message={notice} />}
      {error !== null && (
        <AppRequestError
          error={error}
          actionLabel="Скрыть"
          onRetry={() => setError(null)}
        />
      )}
      {step !== 1 && (unknownInputSave || unknownSample) && (
        <Alert
          type="warning"
          showIcon
          message="Исход операции с входом ещё не уточнён"
          description="На шаге «Агент и вход» прочитайте серверное состояние перед новой попыткой."
        />
      )}
      {step === 0 && (
        <section className={styles.tile}>
          <h3>Общие сведения</h3>
          <p>До завершения мастера рабочий поток не начинается.</p>
          <Form layout="vertical" onFinish={() => setStep(1)}>
            <Form.Item label="Название" required>
              <Input
                aria-label="Название"
                value={name}
                onChange={(event) => setName(event.target.value)}
                maxLength={120}
              />
            </Form.Item>
            <Form.Item label="Описание">
              <Input.TextArea
                aria-label="Описание"
                value={description}
                onChange={(event) => setDescription(event.target.value)}
                maxLength={2000}
              />
            </Form.Item>
            <div className={styles.actions}>
              <Button onClick={() => void close()}>Закрыть</Button>
              <Button
                type="primary"
                disabled={!name.trim()}
                onClick={() => setStep(1)}
              >
                Далее
              </Button>
            </div>
          </Form>
        </section>
      )}
      {step === 1 && (
        <section className={styles.tile}>
          <h3>Агент и отдельный вход</h3>
          <p>
            Агент может обслуживать несколько источников. Новый вход не меняет
            соседние.
          </p>
          {unknownInputSave && (
            <Alert
              type="warning"
              showIcon
              message="Результат сохранения входа неизвестен"
              description={
                <span>
                  Прочитайте состояние входов агента. Если оно не изменилось,
                  результат остаётся неизвестным и повтор заблокирован.{" "}
                  <Button loading={pending} onClick={readUnknownInputSave}>
                    Прочитать состояние входов
                  </Button>
                </span>
              }
            />
          )}
          {unknownSample && (
            <Alert
              type="warning"
              showIcon
              message="Результат отправки пробы неизвестен"
              description={
                <span>
                  Прочитайте состояние входа. Пока новая проба не видна, повтор
                  заблокирован.{" "}
                  <Button loading={pending} onClick={readUnknownSample}>
                    Прочитать состояние пробы
                  </Button>
                </span>
              }
            />
          )}
          <div className={styles.actions}>
            <Select
              aria-label="Агент"
              className={styles.filter}
              disabled={pending || !!unknownInputSave || !!unknownSample}
              value={agentId || undefined}
              placeholder="Выберите агента"
              onChange={(id) => {
                changeAgent(id);
              }}
              options={agents
                .filter((item) => !item.revoked)
                .map((item) => ({
                  value: item.agent_id,
                  label: `${item.name}${item.host_name ? ` — ${item.host_name}` : ""}${item.registered ? "" : " (ждёт регистрации)"}`,
                }))}
            />
            <Button onClick={() => setInstallOpen(true)}>
              Установить нового агента
            </Button>
          </div>
          {selectedAgent && (
            <p>
              ОС: {selectedAgent.os_kind === "windows" ? "Windows" : "Linux"}.{" "}
              {selectedAgent.registered
                ? "Регистрация подтверждена; работу хоста проверьте по свежему сигналу."
                : "Ожидается регистрация на хосте."}
            </p>
          )}
          {agentId && (
            <>
              <Select
                aria-label="Свободный черновик входа"
                className={styles.filter}
                disabled={pending || !!unknownInputSave || !!unknownSample}
                value={inputId || undefined}
                placeholder="Создать новый вход"
                allowClear
                onChange={(id) => selectInput(id || "")}
                options={agentInputs
                  .filter(
                    (item) =>
                      !item.source_id &&
                      !item.frozen &&
                      ["draft", "prepared"].includes(item.state),
                  )
                  .map((item) => ({
                    value: item.input_id,
                    label: `${item.desired_settings.kind}: ${item.desired_settings.selector}`,
                  }))}
              />
              <Form layout="vertical">
                <Form.Item
                  label={
                    <span className={styles.fieldLabel}>
                      Вид входа
                      <FieldHelp
                        name="Вид входа"
                        text="Файл — один точный путь; группа файлов — шаблон. На Linux доступен journald, на Windows — канал журнала событий."
                      />
                    </span>
                  }
                >
                  <Select
                    value={settings.kind}
                    onChange={(kind) =>
                      setSettings({
                        kind,
                        selector: "",
                        read_from_head: true,
                        ...(kind === "file" || kind === "glob"
                          ? { refresh_interval: 1, rotate_wait: 5 }
                          : kind === "winevtlog"
                            ? { interval_sec: 1 }
                            : {}),
                      })
                    }
                    options={[
                      { value: "file", label: "Файл" },
                      { value: "glob", label: "Группа файлов" },
                      ...(selectedAgent?.os_kind === "windows"
                        ? [{ value: "winevtlog", label: "Журнал Windows" }]
                        : [{ value: "journald", label: "Служба journald" }]),
                    ]}
                  />
                </Form.Item>
                <Form.Item
                  label={
                    <span className={styles.fieldLabel}>
                      {settings.kind === "journald"
                        ? "Имя службы"
                        : settings.kind === "winevtlog"
                          ? "Канал"
                          : "Абсолютный путь или шаблон"}
                      <FieldHelp
                        name="Место чтения"
                        text="Укажите путь, службу или канал на выбранном хосте. Агент читает доступные ему записи; право настройки такого входа открывает доступ к защищённым журналам хоста."
                      />
                    </span>
                  }
                >
                  <Input
                    aria-label="Абсолютный путь или шаблон"
                    value={settings.selector}
                    onChange={(event) =>
                      setSettings({ ...settings, selector: event.target.value })
                    }
                    maxLength={1024}
                  />
                </Form.Item>
                {(settings.kind === "file" || settings.kind === "glob") && (
                  <div className={styles.grid}>
                    <Form.Item
                      label={
                        <span className={styles.fieldLabel}>
                          Проверять новые файлы, с
                          <FieldHelp
                            name="Проверка новых файлов"
                            text="Как часто агент ищет новые файлы по пути или шаблону. Допустимо от 1 до 60 секунд."
                          />
                        </span>
                      }
                    >
                      <InputNumber
                        min={1}
                        max={60}
                        value={settings.refresh_interval}
                        onChange={(value) =>
                          setSettings({
                            ...settings,
                            refresh_interval: value || 1,
                          })
                        }
                      />
                    </Form.Item>
                    <Form.Item
                      label={
                        <span className={styles.fieldLabel}>
                          Дочитывать после ротации, с
                          <FieldHelp
                            name="Ожидание ротации"
                            text="Время, в течение которого агент дочитывает прежний файл после замены. Слишком короткий срок может оставить непрочитанный хвост."
                          />
                        </span>
                      }
                    >
                      <InputNumber
                        min={5}
                        max={120}
                        value={settings.rotate_wait}
                        onChange={(value) =>
                          setSettings({ ...settings, rotate_wait: value || 5 })
                        }
                      />
                    </Form.Item>
                  </div>
                )}
                {settings.kind === "winevtlog" && (
                  <Form.Item
                    label={
                      <span className={styles.fieldLabel}>
                        Интервал, с
                        <FieldHelp
                          name="Интервал журнала Windows"
                          text="Как часто агент проверяет появление новых событий в выбранном канале."
                        />
                      </span>
                    }
                  >
                    <InputNumber
                      min={1}
                      max={60}
                      value={settings.interval_sec}
                      onChange={(value) =>
                        setSettings({ ...settings, interval_sec: value || 1 })
                      }
                    />
                  </Form.Item>
                )}
                <Checkbox
                  checked={settings.read_from_head}
                  onChange={(event) =>
                    setSettings({
                      ...settings,
                      read_from_head: event.target.checked,
                    })
                  }
                >
                  Читать доступную историю с начала
                </Checkbox>
              </Form>
              <p>
                Для glob порядок обхода файлов не гарантируется. На Windows
                используйте обратную косую черту; поддерживается * без ? и [].
              </p>
              <div className={styles.actions}>
                <Button
                  loading={pending}
                  disabled={
                    !!unknownInputSave ||
                    !!unknownSample ||
                    !selectedAgent?.registered ||
                    !!input?.frozen ||
                    (!!inputId && (!input || input.input_id !== inputId))
                  }
                  onClick={saveInput}
                >
                  Сохранить настройки входа
                </Button>
                <Button
                  disabled={
                    !input ||
                    input.state !== "prepared" ||
                    !!input.frozen ||
                    samplePending
                  }
                  loading={pending}
                  onClick={startSample}
                >
                  Проверить вход
                </Button>
              </div>
              {input && (
                <section className={styles.statusBlock} aria-live="polite">
                  <p>
                    <span className={styles.fieldLabel}>Состояние входа</span>{" "}
                    <strong>{inputStates[input.state] || "Неизвестно"}</strong>
                  </p>
                  <p>
                    <span className={styles.fieldLabel}>Редакции</span> желаемая{" "}
                    <strong>{input.desired_revision}</strong>, применённая{" "}
                    <strong>{input.applied_revision}</strong>
                  </p>
                  {input.command && input.command.kind !== "sample_source" && (
                    <Alert
                      type={inputProgress(input).tone}
                      showIcon
                      message={inputProgress(input).label}
                      description={inputProgress(input).detail}
                    />
                  )}
                  {input.command?.state === "failed" &&
                    input.command.reason && (
                      <details className={styles.value}>
                        <summary>Техническая причина команды</summary>
                        <code>{input.command.reason}</code>
                      </details>
                    )}
                  {input.warning && (
                    <p>
                      Агент сообщил предупреждение о чтении. Проверьте путь,
                      наличие записей и права чтения на хосте.
                    </p>
                  )}
                </section>
              )}
              {input && sampleProgress(input) && (
                <Alert
                  type={sampleProgress(input)?.tone}
                  showIcon
                  message={`Проба: ${sampleProgress(input)?.label}`}
                  description={`${sampleProgress(input)?.detail} Записей: ${input.sample_result?.count ?? "неизвестно"}.`}
                />
              )}
              {input?.sample_result &&
                input.sample_result.draft_id === input.draft_id &&
                input.sample_result.sample_run_id === input.sample_run_id && (
                  <section className={styles.tile}>
                    <h3>Совпадения рабочего Tail</h3>
                    {input.sample_result.matches.length ? (
                      <ul>
                        {input.sample_result.matches.map((path) => (
                          <li className={styles.value} key={path}>
                            {path}
                          </li>
                        ))}
                      </ul>
                    ) : (
                      <p>
                        {input.sample_result.reason === "no_matching_files"
                          ? "Совпадений нет."
                          : "Совпадения не подтверждены."}
                      </p>
                    )}
                    {input.sample_result.matches_truncated && (
                      <p>Список ограничен. Есть и другие файлы.</p>
                    )}
                  </section>
                )}
              {sample && (
                <section className={styles.tile}>
                  <h3>Настоящий образец</h3>
                  <p>
                    Получен из текущего черновика без сдвига рабочего курсора.
                  </p>
                  <pre className={styles.value}>{sample.log}</pre>
                </section>
              )}
              {input?.sample_run_id && !sample && (
                <Alert
                  type="warning"
                  message="Записей в образце пока нет. Вход остаётся черновиком; рабочий источник не активируется."
                />
              )}
              <Checkbox
                checked={savedInputDraft}
                onChange={(event) => setSavedInputDraft(event.target.checked)}
              >
                Сохранить черновик входа при закрытии мастера
              </Checkbox>
            </>
          )}
          <div className={styles.actions}>
            <Button onClick={() => setStep(0)}>Назад</Button>
            <Button onClick={() => void close()}>Закрыть</Button>
            <Button
              type="primary"
              disabled={!sample}
              onClick={() => setStep(2)}
            >
              Далее
            </Button>
          </div>
        </section>
      )}
      {step === 2 && (
        <section className={styles.tile}>
          <h3>Нормализатор и проверка</h3>
          <p>
            Проверка использует тот же образец входа. Правило не должно быть
            назначено другому источнику.
          </p>
          <Select
            aria-label="Свободный нормализатор"
            className={styles.filter}
            value={normalizerId || undefined}
            onChange={(id) => {
              setNormalizerId(id);
              setCreatingNormalizer(false);
              setPreview(null);
              setPreviewIdentity("");
            }}
            options={normalizers
              .filter(
                (item) =>
                  !usedNormalizers.has(item.id) && item.rule_status === "ready",
              )
              .map((item) => ({ value: item.id, label: item.name }))}
          />
          <Button
            disabled={!sample}
            onClick={() => setCreatingNormalizer((value) => !value)}
          >
            {creatingNormalizer
              ? "Скрыть создание"
              : "Создать нормализатор здесь"}
          </Button>
          {creatingNormalizer && sample && (
            <NormalizerEditor
              key={sampleIdentity}
              embedded={{
                sample,
                onCancel: () => setCreatingNormalizer(false),
                onSaved: (saved) => {
                  setNormalizers((items) => [
                    ...items.filter((item) => item.id !== saved.id),
                    saved,
                  ]);
                  setNormalizerId(saved.id);
                  setCreatingNormalizer(false);
                  setPreview(null);
                  setPreviewIdentity("");
                  setNotice(
                    "Нормализатор сохранён. Проверьте его на том же образце входа перед запуском источника.",
                  );
                },
              }}
            />
          )}
          <Button onClick={() => setStep(1)}>Назад</Button>{" "}
          <Button onClick={() => setNormalizerReload((value) => value + 1)}>
            Обновить список правил
          </Button>
          <div className={styles.actions}>
            <Button
              disabled={!normalizer || !sample}
              loading={pending}
              onClick={checkNormalizer}
            >
              Проверить правило на образце
            </Button>
          </div>
          {preview && (
            <section className={styles.tile}>
              <h3>Результат проверки: {preview.status}</h3>
              <pre className={styles.value}>
                {JSON.stringify(preview.ecs_data, null, 2)}
              </pre>
              {preview.diagnostics.length > 0 && (
                <pre className={styles.value}>
                  {JSON.stringify(preview.diagnostics, null, 2)}
                </pre>
              )}
            </section>
          )}
          <Alert
            type="info"
            message="Рабочий поток начнётся только после окончательного добавления."
          />
          <Button
            type="primary"
            loading={pending}
            disabled={
              !sample ||
              !preview ||
              preview.status === "failed" ||
              previewIdentity !== sampleIdentity ||
              !normalizer
            }
            onClick={activate}
          >
            Добавить и активировать источник
          </Button>
        </section>
      )}
      <AgentInstallWizard
        open={installOpen}
        onClose={() => setInstallOpen(false)}
        onCreated={(created) => {
          setAgents((current) => [
            ...current.filter((item) => item.agent_id !== created.agent_id),
            created,
          ]);
          changeAgent(created.agent_id);
        }}
      />
    </Modal>
  );
}
