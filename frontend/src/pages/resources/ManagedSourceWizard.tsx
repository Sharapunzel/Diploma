import { useEffect, useMemo, useState } from "react";
import {
  Alert,
  Button,
  Checkbox,
  Form,
  Input,
  InputNumber,
  Modal,
  Radio,
  Select,
  Spin,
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
import { ConfirmationDialog } from "../../shared/ui/ConfirmationDialog";
import { SampleLogView } from "../../shared/ui/SampleLogView";
import { ApiError, errorText } from "../../app/api/client";
import { AgentInstallWizard } from "../../widgets/ingest/AgentInstallWizard";
import { NormalizerEditor } from "../../widgets/normalizers/NormalizerEditor";
import {
  previewReasons,
  previewStatusLabel,
} from "../../widgets/normalizers/normalizerFeedback";
import { FieldHelp } from "../../shared/ui/FieldHelp";
import {
  inputProgress,
  inputNeedsObservation,
  sampleProgress,
} from "../../features/agents/managedProgress";
import styles from "../../shared/ui/IngestLayout.module.css";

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
type WizardAction =
  | "saveInput"
  | "sample"
  | "readInput"
  | "readSample"
  | "preview"
  | "activate"
  | "close";
type SafeDraft = {
  name: string;
  description: string;
  agentId: string;
  inputId: string;
  inputMode: "new" | "existing";
  createdInputIds: string[];
  savedInputDraft: boolean;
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
    const saved = JSON.parse(sessionStorage.getItem(draftKey) || "{}");
    return {
      name: "",
      description: "",
      agentId: "",
      inputId: "",
      createdInputIds: [],
      savedInputDraft: false,
      step: 0,
      ...saved,
      inputMode:
        saved.inputMode === "new" || saved.inputMode === "existing"
          ? saved.inputMode
          : saved.inputId
            ? "existing"
            : "new",
    };
  } catch {
    return {
      name: "",
      description: "",
      agentId: "",
      inputId: "",
      inputMode: "new",
      createdInputIds: [],
      savedInputDraft: false,
      step: 0,
    };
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

const wizardErrors: Record<string, string> = {
  invalid_input_selector:
    "Путь или шаблон не подходит для ОС агента. Проверьте пример под полем и исправьте значение.",
  invalid_input_settings:
    "Настройки входа не прошли проверку. Проверьте путь, вид входа и интервалы.",
  input_not_prepared:
    "Настройки ещё применяются или вход недоступен. Дождитесь подтверждения агента и проверьте его состояние.",
  input_not_sampleable:
    "Вход сейчас недоступен для проверки. Дождитесь завершения операции или выберите другой вход.",
  input_settings_pending:
    "Настройки входа ещё применяются агентом. Дождитесь подтверждения и запустите проверку снова.",
  sample_topic_unavailable:
    "Проверка входа временно недоступна. Проверьте состояние системы и повторите после восстановления.",
  source_draft_incomplete:
    "Источник не готов к запуску. Проверьте название, вход, свежий образец и правило.",
  normalizer_unavailable:
    "Правило занято или недоступно. Выберите другое свободное правило и проверьте образец.",
  source_retry_unavailable:
    "Состояние источника изменилось. Обновите вход перед повтором активации.",
  normalizer_rule_invalid:
    "Правило не прошло проверку. Исправьте указанный вариант или блок и проверьте образец повторно.",
};

function wizardErrorText(issue: unknown): string {
  if (issue instanceof ApiError) {
    if (
      issue.code === "normalizer_rule_invalid" &&
      issue.details &&
      typeof issue.details === "object" &&
      "parameter" in issue.details &&
      issue.details.parameter === "rule_size"
    )
      return errorText(issue);
    return wizardErrors[issue.code] ?? errorText(issue);
  }
  if (issue instanceof Error && issue.message && !(issue instanceof TypeError))
    return issue.message;
  return "Операция не подтверждена. Проверьте текущее состояние перед ручным повтором.";
}

function sampleReason(
  reason: string | null | undefined,
  state: string | undefined,
): string {
  if (state !== "applied") return "";
  switch (reason) {
    case "no_matching_files":
      return "Совпавших файлов нет. Проверьте путь или шаблон на хосте агента.";
    case "source_access_denied":
      return "У агента нет доступа к файлу. Проверьте права чтения на хосте и запустите проверку снова.";
    case "content_limit":
      return "Достигнут предел объёма пробы. Показаны доступные записи.";
    case "time_limit":
      return "Истекло время пробы. Показаны успевшие поступить записи.";
    case "record_limit":
      return "Достигнут предел числа записей пробы.";
    case "end_of_available_history":
      return "Показана вся доступная в момент проверки история.";
    default:
      return "Если ожидались другие записи, проверьте путь, права чтения и состояние агента.";
  }
}

const inputKindLabel: Record<InputSettings["kind"], string> = {
  file: "Файл",
  glob: "Группа файлов",
  journald: "Служба Linux",
  winevtlog: "Журнал Windows",
};

function pathHelp(
  kind: InputSettings["kind"],
  os: ManagedAgent["os_kind"] | undefined,
): string {
  if (kind === "file")
    return os === "windows"
      ? "Укажите полный путь к одному файлу без кавычек, например C:\\Logs\\security.log."
      : "Укажите полный путь к одному файлу без кавычек, например /var/log/auth.log.";
  if (kind === "glob")
    return os === "windows"
      ? "Укажите полный шаблон без кавычек, например C:\\Logs\\*.log. Знак * заменяет часть имени; ? и [] не поддерживаются. Порядок чтения между файлами не задан."
      : "Укажите полный шаблон без кавычек, например /var/log/app/*.log. * заменяет часть имени, ? один символ, [] один символ из набора. Порядок чтения между файлами не задан.";
  if (kind === "journald")
    return "Укажите имя службы Linux, сообщения которой нужно читать.";
  return "Укажите название канала журнала Windows, например Application.";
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
  const [inputMode, setInputMode] = useState<"new" | "existing">(
    initial.inputMode ?? (initial.inputId ? "existing" : "new"),
  );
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
  const [normalizersLoading, setNormalizersLoading] = useState(false);
  const [normalizerId, setNormalizerId] = useState("");
  const [creatingNormalizer, setCreatingNormalizer] = useState(false);
  const [editorSaving, setEditorSaving] = useState(false);
  const [editorExitAction, setEditorExitAction] = useState<
    "hide" | "close" | null
  >(null);
  const [preview, setPreview] = useState<PreviewResult | null>(null);
  const [previewIdentity, setPreviewIdentity] = useState("");
  const [previewCheckingSample, setPreviewCheckingSample] = useState(0);
  const [selectedSample, setSelectedSample] = useState(0);
  const [installOpen, setInstallOpen] = useState(false);
  const [savedInputDraft, setSavedInputDraft] = useState(
    initial.savedInputDraft ?? false,
  );
  const [createdInputIds, setCreatedInputIds] = useState(
    initial.createdInputIds ?? [],
  );
  const [pendingAction, setPendingAction] = useState<WizardAction | null>(null);
  const pending = pendingAction !== null;
  const [error, setError] = useState<unknown>(null);
  const [notice, setNotice] = useState("");
  const [unknownInputSave, setUnknownInputSave] =
    useState<UnknownInputSave | null>(initial.unknownInputSave ?? null);
  const [unknownSample, setUnknownSample] = useState<UnknownSample | null>(
    initial.unknownSample ?? null,
  );
  const selectedAgent = agents.find((agent) => agent.agent_id === agentId);
  const currentSampleResult =
    input &&
    input.sample_result?.draft_id === input.draft_id &&
    input.sample_result?.sample_run_id === input.sample_run_id
      ? input.sample_result
      : null;
  const sampleRows = input?.samples ?? [];
  const sampleOrderKnown = sampleRows.every(
    (entry, index) => entry.ordinal === index,
  );
  const currentSamples =
    input?.sample_ready &&
    input.sample_result?.draft_id === input.draft_id &&
    input.sample_result?.sample_run_id === input.sample_run_id &&
    sampleOrderKnown
      ? sampleRows.slice(0, 50)
      : [];
  const sample = currentSamples[selectedSample];
  const samplePending = input
    ? sampleProgress(input)?.terminal === false ||
      unknownSample?.inputId === input.input_id
    : false;
  const sampleIdentity =
    input && sample
      ? `${input.input_id}:${input.draft_id}:${input.sample_run_id}:${sample.ordinal}:${sample.delivery_id}`
      : "";
  const normalizer = normalizers.find((item) => item.id === normalizerId);
  const previewContext = `${sampleIdentity}:${normalizer?.id ?? ""}:${normalizer?.version ?? ""}`;
  const activePreview =
    preview && previewIdentity === previewContext ? preview : null;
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
        inputMode,
        createdInputIds,
        savedInputDraft,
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
        inputMode,
        createdInputIds,
        savedInputDraft,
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
    inputMode,
    createdInputIds,
    savedInputDraft,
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
          if (
            inputMode === "existing" &&
            (next.source_id ||
              next.frozen ||
              !["draft", "prepared"].includes(next.state))
          ) {
            setInputId("");
            setInput(null);
            setPreview(null);
            setPreviewIdentity("");
            setSelectedSample(0);
            setError(
              new Error(
                "Этот вход уже занят или недоступен. Выберите другой свободный вход.",
              ),
            );
            return;
          }
          setInput(next);
          setSettings(next.desired_settings);
        }
      })
      .catch((issue) => {
        if (!controller.signal.aborted) setError(issue);
      });
    return () => controller.abort();
  }, [open, inputId, inputMode, managed]);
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
    setNormalizersLoading(true);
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
    void load()
      .catch((issue) => {
        if (!controller.signal.aborted) setError(issue);
      })
      .finally(() => {
        if (!controller.signal.aborted) setNormalizersLoading(false);
      });
    return () => controller.abort();
  }, [open, step, resources, normalizerReload]);

  const run = async (action: WizardAction, operation: () => Promise<void>) => {
    if (pending) return;
    setPendingAction(action);
    setError(null);
    setNotice("");
    try {
      await operation();
    } catch (issue) {
      setError(issue);
    } finally {
      setPendingAction(null);
    }
  };
  const selectInput = (id: string) => {
    setInputId(id);
    setInput(null);
    setPreview(null);
    setPreviewIdentity("");
    setSelectedSample(0);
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
  const changeInputMode = (mode: "new" | "existing") => {
    if (mode === inputMode) return;
    setInputMode(mode);
    selectInput("");
    setSettings({
      kind: "file",
      selector: "",
      read_from_head: true,
      refresh_interval: 1,
      rotate_wait: 5,
    });
    setSavedInputDraft(false);
    setNotice("");
  };
  const saveInput = () =>
    void run("saveInput", async () => {
      if (unknownInputSave || inputMode !== "new") return;
      const problem = validateSelector(settings, selectedAgent);
      if (problem) throw new Error(problem);
      if (!selectedAgent?.registered)
        throw new Error("Агент ещё не зарегистрирован.");
      if (inputId && (!input || input.input_id !== inputId))
        throw new Error("Дождитесь загрузки выбранного черновика входа.");
      const creating = !input;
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
        next = input
          ? await managed.updateInput(input.input_id, requestedSettings)
          : await managed.createInput(agentId, requestedSettings);
      } catch (issue) {
        rememberInputSave(mayHaveCommitted(issue) ? saveIntent : null);
        throw issue;
      }
      rememberInputSave(null);
      if (creating)
        setCreatedInputIds((ids) =>
          ids.includes(next.input_id) ? ids : [...ids, next.input_id],
        );
      setInput(next);
      setInputId(next.input_id);
      setPreview(null);
      setPreviewIdentity("");
      setSelectedSample(0);
      setNotice(
        "Черновик входа сохранён. Дождитесь применения настройки на хосте, затем запустите пробу.",
      );
    });
  const startSample = () =>
    void run("sample", async () => {
      if (
        !input ||
        input.state !== "prepared" ||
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
            "Проверка входа найдена на сервере; результат появится автоматически.",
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
      setSelectedSample(0);
      setNotice(
        "Проверка входа запущена. Результат появится здесь автоматически.",
      );
    });
  const readUnknownInputSave = () =>
    void run("readInput", async () => {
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
          `Найден возможный вход «${inputKindLabel[candidates[0].desired_settings.kind]} — ${candidates[0].desired_settings.selector}». Его связь с потерянным запросом не доказана. Проверьте карточку агента; найденный вход не будет отменён при закрытии этого мастера.`,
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
    void run("readSample", async () => {
      if (!unknownSample) return;
      const current = await managed.input(unknownSample.inputId);
      setInput(current);
      setInputId(current.input_id);
      setAgentId(current.agent_id);
      if (current.sample_run_id !== unknownSample.priorRunId) {
        rememberSample(null);
        setSelectedSample(0);
        setPreview(null);
        setPreviewIdentity("");
        setNotice(
          "Новая проверка входа найдена на сервере. Дождитесь её подтверждённого итога.",
        );
      } else {
        setNotice(
          "Проверка входа пока не видна. Первый запрос ещё может завершиться; не запускайте её повторно.",
        );
      }
    });
  const checkNormalizer = () =>
    void run("preview", async () => {
      if (
        creatingNormalizer ||
        !sample ||
        !sampleIdentity ||
        !normalizer ||
        usedNormalizers.has(normalizer.id)
      )
        return;
      const checkedContext = previewContext;
      setPreviewCheckingSample(selectedSample);
      const result = await normalizersApi.preview(normalizer.rule as RuleV1, {
        timestamp: sample.timestamp,
        log: sample.log,
      });
      setPreview(result);
      setPreviewIdentity(checkedContext);
    });
  const activate = () =>
    void run("activate", async () => {
      if (
        creatingNormalizer ||
        !name.trim() ||
        !input ||
        !normalizer ||
        previewIdentity !== previewContext ||
        !preview
      )
        return;
      const result = await managed.activate(
        input.input_id,
        name.trim(),
        description.trim() || null,
        normalizer.id,
      );
      sessionStorage.removeItem(draftKey);
      setCreatedInputIds([]);
      setInput(null);
      setInputId("");
      setAgentId("");
      setAgentInputs([]);
      setPreview(null);
      setPreviewIdentity("");
      setSelectedSample(0);
      setNormalizerId("");
      setSavedInputDraft(false);
      setStep(0);
      setName("");
      setDescription("");
      onCreated(result.source_id);
    });
  const close = () =>
    void run("close", async () => {
      if (unknownInputSave || unknownSample) {
        onClose();
        return;
      }
      for (const id of createdInputIds) {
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
      setCreatedInputIds([]);
      if (!savedInputDraft) {
        setInput(null);
        setInputId("");
        setAgentId("");
        setAgentInputs([]);
        setPreview(null);
        setPreviewIdentity("");
        setSelectedSample(0);
        setNormalizerId("");
        setCreatingNormalizer(false);
        setStep(0);
        setName("");
        setDescription("");
        sessionStorage.removeItem(draftKey);
      }
      onClose();
    });
  const requestEditorExit = (action: "hide" | "close") => {
    if (editorSaving) return;
    if (creatingNormalizer) {
      setEditorExitAction(action);
    } else if (action === "close") {
      close();
    }
  };

  return (
    <Modal
      title="Новый собственный источник"
      open={open}
      onCancel={() => requestEditorExit("close")}
      footer={null}
      width={1100}
      destroyOnHidden
    >
      <div className={styles.wizardContent}>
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
            message={wizardErrorText(error)}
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
            <Form
              layout="vertical"
              onFinish={() => {
                if (name.trim()) setStep(1);
              }}
            >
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
                    <Button
                      loading={pendingAction === "readInput"}
                      onClick={readUnknownInputSave}
                    >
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
                    Прочитайте состояние входа. Пока новая проверка не видна,
                    повтор заблокирован.{" "}
                    <Button
                      loading={pendingAction === "readSample"}
                      onClick={readUnknownSample}
                    >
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
                <Radio.Group
                  aria-label="Способ выбора входа"
                  value={inputMode}
                  disabled={pending || !!unknownInputSave || !!unknownSample}
                  onChange={(event) => changeInputMode(event.target.value)}
                  options={[
                    { value: "new", label: "Создать новый вход" },
                    { value: "existing", label: "Выбрать существующий" },
                  ]}
                />
                {inputMode === "existing" ? (
                  <section className={styles.statusBlock}>
                    <label htmlFor="existing-input">
                      Свободный вход агента
                    </label>
                    <Select
                      id="existing-input"
                      aria-label="Свободный вход агента"
                      className={styles.filter}
                      disabled={
                        pending || !!unknownInputSave || !!unknownSample
                      }
                      value={inputId || undefined}
                      placeholder="Выберите вход"
                      onChange={selectInput}
                      options={agentInputs
                        .filter(
                          (item) =>
                            !item.source_id &&
                            !item.frozen &&
                            ["draft", "prepared"].includes(item.state),
                        )
                        .map((item) => ({
                          value: item.input_id,
                          label: `${inputKindLabel[item.desired_settings.kind]} — ${item.desired_settings.selector} (${inputStates[item.state] || "Состояние неизвестно"})`,
                        }))}
                    />
                    {input ? (
                      <p className={styles.value}>
                        Выбран{" "}
                        {inputKindLabel[
                          input.desired_settings.kind
                        ].toLowerCase()}
                        : {input.desired_settings.selector}. Настройки этого
                        входа здесь не изменяются.
                      </p>
                    ) : (
                      <p>
                        Выберите свободный вход. Если его нет, создайте новый.
                      </p>
                    )}
                  </section>
                ) : (
                  <Form layout="vertical">
                    <Form.Item
                      label={
                        <span className={styles.fieldLabel}>
                          Вид входа
                          <FieldHelp
                            name="Вид входа"
                            text="Файл — один точный путь; группа файлов — шаблон. На Linux доступен журнал службы, на Windows — канал журнала событий."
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
                            : [{ value: "journald", label: "Служба Linux" }]),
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
                              : settings.kind === "glob"
                                ? "Шаблон файлов"
                                : "Путь к файлу"}
                          <FieldHelp
                            name="Место чтения"
                            text={pathHelp(
                              settings.kind,
                              selectedAgent?.os_kind,
                            )}
                          />
                        </span>
                      }
                    >
                      <Input
                        aria-label={
                          settings.kind === "glob"
                            ? "Шаблон файлов"
                            : settings.kind === "file"
                              ? "Путь к файлу"
                              : "Место чтения"
                        }
                        value={settings.selector}
                        onChange={(event) =>
                          setSettings({
                            ...settings,
                            selector: event.target.value,
                          })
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
                              setSettings({
                                ...settings,
                                rotate_wait: value || 5,
                              })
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
                            setSettings({
                              ...settings,
                              interval_sec: value || 1,
                            })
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
                )}
                {inputMode === "new" && (
                  <p>{pathHelp(settings.kind, selectedAgent?.os_kind)}</p>
                )}
                <div className={styles.actions}>
                  {inputMode === "new" && (
                    <Button
                      loading={pendingAction === "saveInput"}
                      disabled={
                        pending ||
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
                  )}
                  <Button
                    disabled={
                      pending ||
                      !input ||
                      input.state !== "prepared" ||
                      samplePending
                    }
                    loading={pendingAction === "sample"}
                    onClick={startSample}
                  >
                    Проверить вход
                  </Button>
                </div>
                {input && (
                  <section className={styles.statusBlock} aria-live="polite">
                    <p>
                      <span className={styles.fieldLabel}>Состояние входа</span>{" "}
                      <strong>
                        {inputStates[input.state] || "Неизвестно"}
                      </strong>
                    </p>
                    <p>
                      <span className={styles.fieldLabel}>Настройки</span>{" "}
                      <strong>
                        {input.desired_revision === input.applied_revision
                          ? "применены агентом"
                          : "ожидают применения"}
                      </strong>
                    </p>
                    {input.desired_revision !== input.applied_revision &&
                      input.command?.state === "pending" && (
                        <div className={styles.actionProgress} role="status">
                          <Spin size="small" />
                          Ожидаем подтверждения настройки входа агентом.
                        </div>
                      )}
                    {input.command &&
                      input.command.kind !== "sample_source" && (
                        <Alert
                          type={inputProgress(input).tone}
                          showIcon
                          message={inputProgress(input).label}
                          description={inputProgress(input).detail}
                        />
                      )}
                    {input.command?.kind === "prepare_source" &&
                      input.command.state === "failed" && (
                        <p>
                          Проверьте путь, наличие записей и доступ агента к
                          журналу, затем сохраните настройки повторно.
                        </p>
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
                    message={`Проверка входа: ${sampleProgress(input)?.label}`}
                    description={[
                      sampleProgress(input)?.detail,
                      currentSampleResult?.count == null
                        ? "Число прочитанных записей пока неизвестно."
                        : `Прочитано записей агентом: ${currentSampleResult.count}.`,
                      sampleReason(
                        currentSampleResult?.reason,
                        currentSampleResult?.state,
                      ),
                    ]
                      .filter(Boolean)
                      .join(" ")}
                  />
                )}
                {samplePending && !unknownSample && (
                  <div className={styles.actionProgress} role="status">
                    <Spin size="small" />
                    Ожидаем записи текущей проверки входа.
                  </div>
                )}
                {input?.sample_result &&
                  ["file", "glob"].includes(input.desired_settings.kind) &&
                  input.sample_result.draft_id === input.draft_id &&
                  input.sample_result.sample_run_id === input.sample_run_id && (
                    <section className={styles.tile}>
                      <h3>Найденные файлы</h3>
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
                {currentSamples.length > 0 && (
                  <section className={styles.tile}>
                    <h3>Записи текущей проверки</h3>
                    <p>
                      Доступно {currentSamples.length} из первых 50 записей
                      текущей проверки. Выберите запись для проверки правила.
                      Рабочая позиция чтения не меняется.
                    </p>
                    <Select
                      aria-label="Запись для проверки правила"
                      value={selectedSample}
                      onChange={(index) => {
                        setSelectedSample(index);
                        setPreview(null);
                        setPreviewIdentity("");
                      }}
                      options={currentSamples.map((entry, index) => ({
                        value: index,
                        label: `Запись ${index + 1}: ${entry.log.slice(0, 100)}`,
                      }))}
                    />
                    {sample && (
                      <>
                        <p>Время записи: {sample.timestamp}</p>
                        <SampleLogView
                          log={sample.log}
                          className={styles.value}
                        />
                      </>
                    )}
                  </section>
                )}
                {input?.sample_ready &&
                  sampleRows.length > 0 &&
                  !sampleOrderKnown && (
                    <Alert
                      type="warning"
                      message="Порядок записей прежней проверки неизвестен. Запустите проверку входа ещё раз, чтобы выбрать запись в подтверждённом порядке чтения."
                    />
                  )}
                {input?.sample_run_id &&
                  !sample &&
                  (sampleRows.length === 0 || sampleOrderKnown) && (
                    <Alert
                      type="warning"
                      message="Записей для проверки пока нет. Источник нельзя активировать; проверьте путь, наличие записей и доступ агента."
                    />
                  )}
                {inputMode === "new" && (
                  <Checkbox
                    checked={savedInputDraft}
                    onChange={(event) =>
                      setSavedInputDraft(event.target.checked)
                    }
                  >
                    Сохранить черновик входа при закрытии мастера
                  </Checkbox>
                )}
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
              Выберите запись из текущей проверки входа и свободный
              нормализатор. Результат относится только к этой записи.
            </p>
            {sample && (
              <section className={styles.tile}>
                <h4>Запись для проверки нормализации</h4>
                <Select
                  aria-label="Запись для проверки нормализации"
                  className={styles.filter}
                  disabled={
                    (pending && pendingAction !== "preview") ||
                    creatingNormalizer
                  }
                  value={selectedSample}
                  onChange={(index) => {
                    setSelectedSample(index);
                    setPreview(null);
                    setPreviewIdentity("");
                  }}
                  options={currentSamples.map((entry, index) => ({
                    value: index,
                    label: `Запись ${index + 1} из ${currentSamples.length}: ${entry.log.slice(0, 100)}`,
                  }))}
                />
                <p>
                  Выбрана запись №{selectedSample + 1} из{" "}
                  {currentSamples.length} в текущей пробе, в порядке чтения.
                </p>
                {creatingNormalizer && (
                  <p>
                    Завершите или закройте создание нормализатора, чтобы выбрать
                    другую запись или правило либо добавить источник.
                  </p>
                )}
                <p>Время записи: {sample.timestamp}</p>
                <SampleLogView log={sample.log} className={styles.value} />
              </section>
            )}
            <Select
              aria-label="Свободный нормализатор"
              className={styles.filter}
              loading={normalizersLoading}
              disabled={
                (pending && pendingAction !== "preview") ||
                normalizersLoading ||
                creatingNormalizer
              }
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
                    !usedNormalizers.has(item.id) &&
                    item.rule_status === "ready",
                )
                .map((item) => ({ value: item.id, label: item.name }))}
            />
            {normalizersLoading && (
              <div className={styles.actionProgress} role="status">
                <Spin size="small" />
                Загружаем доступные нормализаторы.
              </div>
            )}
            <Button
              disabled={!sample || editorSaving}
              onClick={() =>
                creatingNormalizer
                  ? requestEditorExit("hide")
                  : setCreatingNormalizer(true)
              }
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
                  onSavingChange: setEditorSaving,
                  onCancel: () => requestEditorExit("hide"),
                  onSaved: (saved) => {
                    setEditorSaving(false);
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
            {editorSaving && (
              <div className={styles.actionProgress} role="status">
                <Spin size="small" />
                Сохраняем нормализатор. Дождитесь ответа перед закрытием
                мастера.
              </div>
            )}
            <Button disabled={creatingNormalizer} onClick={() => setStep(1)}>
              Назад
            </Button>{" "}
            <Button
              loading={normalizersLoading}
              disabled={pending || normalizersLoading}
              onClick={() => setNormalizerReload((value) => value + 1)}
            >
              Обновить список правил
            </Button>
            <div className={styles.actions}>
              <Button
                disabled={
                  pending ||
                  normalizersLoading ||
                  creatingNormalizer ||
                  !normalizer ||
                  !sample
                }
                loading={pendingAction === "preview"}
                onClick={checkNormalizer}
              >
                Проверить нормализацию записи
              </Button>
            </div>
            {pendingAction === "preview" && (
              <div className={styles.actionProgress} role="status">
                <Spin size="small" />
                Проверяем нормализацию записи №{previewCheckingSample + 1}.
              </div>
            )}
            {activePreview && (
              <section className={styles.tile} aria-live="polite">
                <h3>{previewStatusLabel[activePreview.status]}</h3>
                <p>
                  Проверена запись №{selectedSample + 1} из текущей пробы
                  нормализатором «{normalizer?.name}».
                </p>
                {activePreview.status !== "complete" && (
                  <ul>
                    {previewReasons(activePreview).map((reason, index) => (
                      <li
                        key={`${activePreview.diagnostics[index]?.code ?? "reason"}-${index}`}
                      >
                        {reason}
                      </li>
                    ))}
                  </ul>
                )}
                {activePreview.ecs_data ? (
                  <>
                    <h4>Полученные поля события</h4>
                    <pre className={styles.value}>
                      {JSON.stringify(activePreview.ecs_data, null, 2)}
                    </pre>
                  </>
                ) : (
                  <p>Для этой записи нормализованные поля не получены.</p>
                )}
                {activePreview.diagnostics.length > 0 && (
                  <details>
                    <summary>Технические подробности нормализации</summary>
                    <pre className={styles.value}>
                      {JSON.stringify(activePreview.diagnostics, null, 2)}
                    </pre>
                  </details>
                )}
              </section>
            )}
            <Alert
              type="info"
              message="Что произойдёт при добавлении источника"
              description={
                activePreview?.status === "failed"
                  ? "Проверка этой записи не мешает добавить источник. После нажатия «Добавить и активировать источник» сервер создаст источник и начнёт запуск чтения. Если нормализация других записей также не удастся, они появятся в ошибках обработки, а не в списке нормализованных событий."
                  : "После нажатия «Добавить и активировать источник» сервер создаст источник и начнёт запуск чтения. Результат проверки выше относится только к выбранной записи."
              }
            />
            <Button
              type="primary"
              loading={pendingAction === "activate"}
              disabled={
                pending ||
                normalizersLoading ||
                creatingNormalizer ||
                !name.trim() ||
                !sample ||
                !preview ||
                previewIdentity !== previewContext ||
                !normalizer
              }
              onClick={activate}
            >
              Добавить и активировать источник
            </Button>
            {pendingAction === "activate" && (
              <div className={styles.actionProgress} role="status">
                <Spin size="small" />
                Ждём подтверждения создания источника сервером.
              </div>
            )}
          </section>
        )}
      </div>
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
      <ConfirmationDialog
        open={editorExitAction !== null}
        zIndex={1200}
        title="Закрыть создание нормализатора?"
        message={
          pending || editorSaving
            ? "Дождитесь завершения текущего действия. Несохранённые изменения нормализатора будут потеряны."
            : "Несохранённые изменения нормализатора будут потеряны."
        }
        confirmText={
          editorExitAction === "close" ? "Закрыть мастер" : "Закрыть создание"
        }
        confirmDisabled={pending || editorSaving}
        onCancel={() => setEditorExitAction(null)}
        onConfirm={() => {
          if (pending || editorSaving) return;
          const action = editorExitAction;
          setEditorExitAction(null);
          if (action === "hide") setCreatingNormalizer(false);
          if (action === "close") {
            setCreatingNormalizer(false);
            close();
          }
        }}
      />
    </Modal>
  );
}
