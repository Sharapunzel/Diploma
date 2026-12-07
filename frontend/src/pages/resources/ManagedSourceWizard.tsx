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
import { AgentInstallWizard } from "../agents/AgentInstallWizard";
import { NormalizerEditor } from "../../widgets/normalizers/NormalizerEditor";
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
const sampleStates: Record<string, string> = {
  pending: "Ожидает агента",
  applied: "Проба выполнена",
  failed: "Проба не удалась",
};
type SafeDraft = {
  name: string;
  description: string;
  agentId: string;
  inputId: string;
  step: number;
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
  const selectedAgent = agents.find((agent) => agent.agent_id === agentId);
  const sample = input?.sample_ready && input.samples?.[0];
  const sampleIdentity =
    input && sample
      ? `${input.input_id}:${input.draft_id}:${input.sample_run_id}:${sample.delivery_id}`
      : "";
  const normalizer = normalizers.find((item) => item.id === normalizerId);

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
      } satisfies SafeDraft),
    );
  }, [open, name, description, agentId, inputId, step]);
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
    if (
      !open ||
      !input ||
      !["draft", "prepared"].includes(input.state) ||
      (input.state === "prepared" && !input.sample_run_id) ||
      input.sample_ready
    )
      return;
    const timer = window.setTimeout(
      () =>
        void managed
          .input(input.input_id)
          .then((next) => {
            if (next.draft_id === input.draft_id) setInput(next);
          })
          .catch(setError),
      2500,
    );
    return () => window.clearTimeout(timer);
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
      const problem = validateSelector(settings, selectedAgent);
      if (problem) throw new Error(problem);
      if (!selectedAgent?.registered)
        throw new Error("Агент ещё не зарегистрирован.");
      if (inputId && (!input || input.input_id !== inputId))
        throw new Error("Дождитесь загрузки выбранного черновика входа.");
      const creating = !input || input.frozen;
      const next =
        input && !input.frozen
          ? await managed.updateInput(input.input_id, settings)
          : await managed.createInput(agentId, settings);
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
      if (!input || input.state !== "prepared" || input.frozen) return;
      const result = await managed.sample(input.input_id);
      setInput({
        ...input,
        sample_run_id: result.sample_run_id,
        sample_ready: false,
        samples: [],
        sample_result: null,
      });
      setPreview(null);
      setPreviewIdentity("");
      setNotice("Проба запущена. Ожидается ответ агента.");
    });
  const checkSample = () =>
    void run(async () => {
      if (!input) return;
      const next = await managed.input(input.input_id);
      if (next.draft_id !== input.draft_id)
        throw new Error(
          "Черновик изменился. Старый образец больше не подходит.",
        );
      setInput(next);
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
      for (const id of createdInputIds.current) {
        if (savedInputDraft && id === inputId) continue;
        const current =
          input?.input_id === id ? input : await managed.input(id);
        if (
          !current.source_id &&
          !current.frozen &&
          ["draft", "prepared", "cancelled"].includes(current.state)
        )
          await managed.inputAction(current.input_id, "cancel");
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
        <AppRequestError error={error} onRetry={() => setError(null)} />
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
          <div className={styles.actions}>
            <Select
              aria-label="Агент"
              className={styles.filter}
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
                <Form.Item label="Вид входа">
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
                    settings.kind === "journald"
                      ? "Имя службы"
                      : settings.kind === "winevtlog"
                        ? "Канал"
                        : "Абсолютный путь или шаблон"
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
                    <Form.Item label="Обновление, с">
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
                    <Form.Item label="Ожидание ротации, с">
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
                  <Form.Item label="Интервал, с">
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
                    !input || input.state !== "prepared" || !!input.frozen
                  }
                  loading={pending}
                  onClick={startSample}
                >
                  Проверить вход
                </Button>
                <Button disabled={!input} onClick={() => void checkSample()}>
                  Обновить результат
                </Button>
              </div>
              {input && (
                <p>
                  Редакция входа: желаемая {input.desired_revision}, применённая{" "}
                  {input.applied_revision}. Состояние:{" "}
                  {inputStates[input.state] || "Неизвестно"}.{" "}
                  {input.warning ? "Проверьте предупреждение входа." : ""}
                </p>
              )}
              {input?.sample_run_id && (
                <p>
                  Проба:{" "}
                  {input.sample_result?.state
                    ? sampleStates[input.sample_result.state] ||
                      "Исход неизвестен"
                    : "Ожидается подтверждение"}
                  . Записей: {input.sample_result?.count ?? "неизвестно"}.{" "}
                  {input.sample_result?.reason === "no_matching_files"
                    ? "Файлы не найдены."
                    : input.sample_result?.matches.length && !sample
                      ? "Совпавшие файлы пусты или пока не содержат записей."
                      : ""}
                </p>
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
