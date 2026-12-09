import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Alert,
  Button,
  Checkbox,
  Input,
  InputNumber,
  Modal,
  Select,
  Spin,
  Table,
  Tag,
} from "antd";
import { Link, useNavigate, useParams } from "react-router-dom";
import { useStores } from "../../app/providers/StoresProvider";
import {
  ManagedApi,
  type AgentSummary,
  type AgentTelemetry,
  type InputSettings,
  type ManagedAgent,
  type ManagedInput,
  type SourceTelemetry,
} from "../../app/api/managed";
import { AppRequestError } from "../../app/ui/AppRequestError";
import { ApiError } from "../../app/api/client";
import { ConfirmationDialog } from "../../shared/ui/ConfirmationDialog";
import { FieldHelp } from "../../shared/ui/FieldHelp";
import {
  inputNeedsObservation,
  inputProgress,
  sampleProgress,
} from "../../features/agents/managedProgress";
import { AgentInstallWizard } from "../../widgets/ingest/AgentInstallWizard";
import styles from "../../shared/ui/IngestLayout.module.css";

const at = (value: string | null | undefined) =>
  value ? new Date(value).toLocaleString("ru-RU") : "неизвестно";
const states: Record<string, string> = {
  active: "Работает",
  prepared: "Черновик готов",
  draft: "Подготовка черновика",
  stopping: "Остановка запрошена",
  draining: "Дренирование",
  paused: "Приостановлен",
  paused_with_gap: "Приостановлен с разрывом",
  resuming: "Возобновление запрошено",
  removed: "Снят с агента",
  removing: "Удаление запрошено",
  cancelled: "Черновик отменён",
};
const commandStates: Record<string, string> = {
  pending: "Ожидает агента",
  accepted: "Принято агентом",
  waiting: "Ожидает применения",
  applied: "Применено",
  failed: "Отказано",
  superseded: "Заменено новой командой",
};
const serviceStates: Record<string, string> = {
  running: "Работает",
  stopped: "Остановлена",
  failed: "Ошибка службы",
};
const readStates: Record<string, string> = {
  reading: "Читает",
  paused: "Приостановлено",
  stopped: "Остановлено",
  failed: "Ошибка чтения",
};
const inputKinds: Record<InputSettings["kind"], string> = {
  file: "Файл",
  glob: "Группа файлов",
  journald: "Служба journald",
  winevtlog: "Журнал Windows",
};
const sameInputSettings = (left: InputSettings, right: InputSettings) =>
  left.kind === right.kind &&
  left.selector === right.selector &&
  left.read_from_head === right.read_from_head &&
  (left.kind === "file" || left.kind === "glob"
    ? (left.refresh_interval ?? 1) === (right.refresh_interval ?? 1) &&
      (left.rotate_wait ?? 5) === (right.rotate_wait ?? 5)
    : left.kind === "winevtlog"
      ? (left.interval_sec ?? 1) === (right.interval_sec ?? 1)
      : true);

type UnknownInputCreation = {
  agentId: string;
  baselineIds: string[];
  settings: InputSettings;
  possibleId?: string;
};
type UnknownInputUpdate = {
  revision: number;
  draftId: string;
  settings: InputSettings;
};
type UnknownSample = { inputId: string; priorRunId: string | null };
type CardUnknownActions = {
  creation: UnknownInputCreation | null;
  updates: Record<string, UnknownInputUpdate>;
  sample: UnknownSample | null;
};
const emptyCardUnknown = (): CardUnknownActions => ({
  creation: null,
  updates: {},
  sample: null,
});
const readCardUnknown = (key: string | null): CardUnknownActions => {
  if (!key) return emptyCardUnknown();
  try {
    const saved = JSON.parse(
      sessionStorage.getItem(key) || "null",
    ) as Partial<CardUnknownActions> | null;
    return {
      creation: saved?.creation || null,
      updates: saved?.updates || {},
      sample: saved?.sample || null,
    };
  } catch {
    return emptyCardUnknown();
  }
};
const writeCardUnknown = (key: string | null, next: CardUnknownActions) => {
  if (!key) return;
  if (!next.creation && !Object.keys(next.updates).length && !next.sample)
    sessionStorage.removeItem(key);
  else sessionStorage.setItem(key, JSON.stringify(next));
};
const mayHaveCommitted = (issue: unknown) =>
  !(issue instanceof ApiError) ||
  issue.code === "invalid_response" ||
  issue.status === 0 ||
  issue.status >= 500 ||
  issue.status === 408 ||
  issue.status === 429;

function ActionProgress({ text }: { text: string }) {
  return (
    <span className={styles.actionProgress} role="status">
      <Spin size="small" />
      <span>{text}</span>
    </span>
  );
}

function AgentSourceState({
  source,
  name,
}: {
  source: SourceTelemetry;
  name: string;
}) {
  const observation =
    source.agent.value && typeof source.agent.value === "object"
      ? source.agent.value
      : {};
  const boundary = observation.read_boundary as
    | { state?: string; value?: { files?: { path: string; offset: number }[] } }
    | undefined;
  const files = boundary?.state === "known" ? boundary.value?.files || [] : [];
  const readState = observation.read_state as
    | { state?: string; value?: { status?: string } }
    | undefined;
  const field = (key: string) =>
    observation[key] as
      | { state?: string; value?: unknown; received_at?: string | null }
      | undefined;
  const uptime = field("uptime_seconds");
  const process = field("process_running");
  const queue = field("queue_bytes");
  const delivery = field("delivery");
  const deliveryValue = delivery?.value as
    | {
        confirmed_records_since_start?: number;
        last_progress_at?: string;
        files?: Record<string, number>;
      }
    | undefined;
  const selector = field("selector");
  return (
    <section className={styles.tile}>
      <h3>
        <Link to={`/sources/${source.source_id}`}>{name}</Link>
      </h3>
      <p className={styles.value}>
        Путь или канал:{" "}
        {selector?.state === "known"
          ? String(selector.value)
          : "не подтверждён"}
      </p>
      <div className={styles.grid}>
        <div className={styles.tile}>
          <h4>Сигнал</h4>
          <strong>
            {source.agent.state === "known"
              ? "Свежий"
              : source.agent.state === "stale"
                ? "Устарел"
                : "Неизвестен"}
          </strong>
          <p>Получен: {at(source.agent.received_at)}</p>
          <p>
            Доступность:{" "}
            {process?.state === "known"
              ? process.value === true
                ? "процесс наблюдался"
                : "процесс не работал"
              : "не подтверждена"}
          </p>
          <p>
            Работает:{" "}
            {uptime?.state === "known" && typeof uptime.value === "number"
              ? `${Math.floor(uptime.value)} с`
              : "неизвестно"}
          </p>
        </div>
        <div className={styles.tile}>
          <h4>Чтение</h4>
          <strong>
            {readState?.state === "known"
              ? readStates[String(readState.value?.status)] || "Неизвестно"
              : "Не подтверждено"}
          </strong>
          <p>Продвижение: {at(source.last_read_progress_at)}</p>
          <p>
            Очередь на хосте:{" "}
            {queue?.state === "known" ? `${queue.value} байт` : "неизвестна"}
          </p>
        </div>
        <div className={styles.tile}>
          <h4>Ожидают обработки</h4>
          <strong>
            {source.pending.state === "known"
              ? String(source.pending.value)
              : "Неизвестно"}
          </strong>
          <p>
            Состояние:{" "}
            {source.pending.state === "known"
              ? "подтверждено"
              : source.pending.state === "stale"
                ? "устарело"
                : "нет подтверждения"}
          </p>
          <p>
            Последняя подтверждённая отправка:{" "}
            {at(source.last_delivery_received_at)}
          </p>
          <p>
            Подтверждённых записей:{" "}
            {delivery?.state === "known"
              ? (deliveryValue?.confirmed_records_since_start ?? "неизвестно")
              : "неизвестно"}
          </p>
        </div>
        <div className={styles.tile}>
          <h4>Команда</h4>
          <strong>
            {source.command
              ? commandStates[source.command.state] || "Исход неизвестен"
              : "Исход неизвестен"}
          </strong>
          <p>Переход: {at(source.command?.transition_at)}</p>
        </div>
      </div>
      {files.length ? (
        <ul>
          {files.map((file) => (
            <li className={styles.value} key={file.path}>
              {file.path}: позиция чтения {file.offset}; подтверждённая отправка{" "}
              {delivery?.state === "known"
                ? (deliveryValue?.files?.[file.path] ?? "неизвестна")
                : "неизвестна"}
            </li>
          ))}
        </ul>
      ) : (
        <p>Позиции файлов не подтверждены или неприменимы.</p>
      )}
      {source.agent.reason === "agent_revoked" && (
        <Alert
          type="warning"
          message="После отзыва новый сбор не подтверждается"
          description="Доступ на сервере закрыт. Позиция и локальная очередь после последнего отчёта неизвестны; прежние подтверждённые записи продолжают обработку."
        />
      )}
    </section>
  );
}

export function ManagedAgentsPage() {
  const { id } = useParams();
  const navigate = useNavigate();
  const { api, session } = useStores();
  const managed = useMemo(() => new ManagedApi(api), [api]);
  const rotationUserId = session.data?.user?.id ?? "session";
  const cardUnknownKey = id
    ? `diploma:agent-input-unknown:${rotationUserId}:${id}`
    : null;
  const initialUnknown = useMemo(
    () => readCardUnknown(cardUnknownKey),
    [cardUnknownKey],
  );
  const [agents, setAgents] = useState<ManagedAgent[]>([]);
  const [summary, setSummary] = useState<AgentSummary | null>(null);
  const [agent, setAgent] = useState<ManagedAgent | null>(null);
  const [notFound, setNotFound] = useState(false);
  const [telemetry, setTelemetry] = useState<AgentTelemetry | null>(null);
  const [sourceNames, setSourceNames] = useState<Record<string, string>>({});
  const [installOpen, setInstallOpen] = useState(false);
  const [nameOpen, setNameOpen] = useState(false);
  const [name, setName] = useState("");
  const [inputCreateOpen, setInputCreateOpen] = useState(false);
  const [unknownInputCreation, setUnknownInputCreation] =
    useState<UnknownInputCreation | null>(initialUnknown.creation);
  const [inputEdit, setInputEdit] = useState<ManagedInput | null>(null);
  const [inputDetail, setInputDetail] = useState<ManagedInput | null>(null);
  const [unknownInputUpdates, setUnknownInputUpdates] = useState<
    Record<string, UnknownInputUpdate>
  >(initialUnknown.updates);
  const [unknownSample, setUnknownSample] = useState<UnknownSample | null>(
    initialUnknown.sample,
  );
  const [settings, setSettings] = useState<InputSettings>({
    kind: "file",
    selector: "",
    read_from_head: true,
  });
  const [confirm, setConfirm] = useState<"revoke" | "delete" | "rotate" | null>(
    null,
  );
  const [confirmInput, setConfirmInput] = useState<ManagedInput | null>(null);
  const [unknownInputRemovalId, setUnknownInputRemovalId] = useState<
    string | null
  >(null);
  const [confirmAgent, setConfirmAgent] = useState<ManagedAgent | null>(null);
  const [confirmNames, setConfirmNames] = useState<Record<string, string>>({});
  const [unknownOutcome, setUnknownOutcome] = useState(false);
  const [loading, setLoading] = useState(false);
  const busyRef = useRef(new Set<string>());
  const [busyActions, setBusyActions] = useState<string[]>([]);
  const [error, setError] = useState<unknown>(null);
  const [notice, setNotice] = useState("");
  const canWrite = session.has("agents.write");
  const rotationStorageKey = useCallback(
    (agentId: string) => `diploma:agent-rotation:${rotationUserId}:${agentId}`,
    [rotationUserId],
  );
  const isBusy = (key: string) => busyActions.includes(key);
  const inputBusy = (inputId: string) => isBusy(`input:${inputId}`);
  const agentBusy = (agentId: string) => isBusy(`agent:${agentId}`);
  const startBusy = (key: string) => {
    if (busyRef.current.has(key)) return false;
    busyRef.current.add(key);
    setBusyActions([...busyRef.current]);
    return true;
  };
  const stopBusy = (key: string) => {
    busyRef.current.delete(key);
    setBusyActions([...busyRef.current]);
  };
  useEffect(() => {
    const saved = readCardUnknown(cardUnknownKey);
    setUnknownInputCreation(saved.creation);
    setUnknownInputUpdates(saved.updates);
    setUnknownSample(saved.sample);
  }, [cardUnknownKey]);
  const rememberCreation = (value: UnknownInputCreation | null) => {
    writeCardUnknown(cardUnknownKey, {
      ...readCardUnknown(cardUnknownKey),
      creation: value,
    });
    setUnknownInputCreation(value);
  };
  const rememberUpdates = (
    change: (
      current: Record<string, UnknownInputUpdate>,
    ) => Record<string, UnknownInputUpdate>,
  ) => {
    const next = change(readCardUnknown(cardUnknownKey).updates);
    writeCardUnknown(cardUnknownKey, {
      ...readCardUnknown(cardUnknownKey),
      updates: next,
    });
    setUnknownInputUpdates(next);
  };
  const rememberSample = (value: UnknownSample | null) => {
    writeCardUnknown(cardUnknownKey, {
      ...readCardUnknown(cardUnknownKey),
      sample: value,
    });
    setUnknownSample(value);
  };
  const unknownInputRemoval =
    confirmInput !== null && confirmInput.input_id === unknownInputRemovalId;
  const linked =
    confirmAgent?.inputs?.filter(
      (input) => !!input.source_id && input.state !== "removed",
    ) || [];

  const refresh = useCallback(
    async (signal?: AbortSignal, quiet = false) => {
      if (!quiet) {
        setLoading(true);
        setError(null);
      }
      try {
        const readTelemetry = async () => {
          if (!id || !session.has("sources.read")) return null;
          const first = await managed.agentTelemetry(id, signal);
          const sources = [...first.sources];
          for (
            let offset = first.limit;
            offset < first.total_inputs;
            offset += first.limit
          ) {
            const next = await managed.agentTelemetry(id, signal, offset);
            sources.push(...next.sources);
            if (!next.sources.length) break;
          }
          return { ...first, sources };
        };
        const [nextAgents, nextSummary, detail, current] = await Promise.all([
          id ? Promise.resolve([]) : managed.agents(signal),
          id ? Promise.resolve(null) : managed.summary(signal),
          id ? managed.agent(id, signal) : Promise.resolve(null),
          readTelemetry(),
        ]);
        const names: Record<string, string> = {};
        if (!quiet && detail && session.has("sources.read"))
          await Promise.all(
            (detail.inputs || [])
              .filter((entry) => !!entry.source_id)
              .map(async (entry) => {
                try {
                  const source = await managed.source(entry.input_id, signal);
                  names[source.source_id] = source.name;
                } catch {
                  /* The source can be removed between reads. */
                }
              }),
          );
        if (!signal?.aborted) {
          if (
            detail?.access_rotation?.state === "applied" &&
            sessionStorage.getItem(rotationStorageKey(detail.agent_id)) ===
              detail.access_rotation.operation_id
          )
            sessionStorage.removeItem(rotationStorageKey(detail.agent_id));
          setAgents(nextAgents);
          setSummary(nextSummary);
          setAgent(detail);
          setNotFound(false);
          setTelemetry(current);
          if (!quiet) setSourceNames(names);
        }
      } catch (issue) {
        if (!signal?.aborted) {
          if (id && issue instanceof ApiError && issue.status === 404) {
            setAgent(null);
            setNotFound(true);
          } else setError(issue);
        }
      } finally {
        if (!signal?.aborted && !quiet) setLoading(false);
      }
    },
    [managed, id, session, rotationStorageKey],
  );
  useEffect(() => {
    const controller = new AbortController();
    void refresh(controller.signal);
    return () => controller.abort();
  }, [refresh, session.version]);
  const observing = id
    ? !!agent &&
      (!agent.registered ||
        agent.revoke_pending ||
        agent.access_rotation?.state === "pending" ||
        (agent.inputs || []).some(inputNeedsObservation) ||
        ["pending", "accepted", "waiting"].includes(
          telemetry?.command?.state || "",
        ) ||
        (telemetry?.sources || []).some((source) =>
          ["pending", "accepted", "waiting"].includes(
            source.command?.state || "",
          ),
        ))
    : !installOpen && agents.some((item) => !item.registered && !item.revoked);
  useEffect(() => {
    if (!observing) return;
    const controller = new AbortController();
    let active = true;
    let busy = false;
    const timer = window.setInterval(() => {
      if (!active || busy) return;
      busy = true;
      void refresh(controller.signal, true).finally(() => {
        busy = false;
      });
    }, 3000);
    return () => {
      active = false;
      window.clearInterval(timer);
      controller.abort();
    };
  }, [observing, refresh]);
  useEffect(() => {
    if (!inputDetail || !inputNeedsObservation(inputDetail)) return;
    const inputId = inputDetail.input_id;
    const draftId = inputDetail.draft_id;
    const sampleRunId = inputDetail.sample_run_id;
    let active = true;
    let busy = false;
    const timer = window.setInterval(() => {
      if (!active || busy) return;
      busy = true;
      void managed
        .input(inputId)
        .then((next) => {
          if (!active) return;
          setInputDetail((current) =>
            current?.input_id === inputId &&
            current.draft_id === draftId &&
            current.sample_run_id === sampleRunId
              ? next
              : current,
          );
        })
        .catch((issue) => active && setError(issue))
        .finally(() => {
          busy = false;
        });
    }, 2500);
    return () => {
      active = false;
      window.clearInterval(timer);
    };
  }, [inputDetail, managed]);
  const run = async (
    key: string,
    operation: () => Promise<void>,
    success: string,
  ) => {
    if (!startBusy(key)) return;
    setError(null);
    try {
      await operation();
      setNotice(success);
      setConfirm(null);
      await refresh();
    } catch (issue) {
      setError(issue);
    } finally {
      stopBusy(key);
    }
  };
  const chooseAction = async (
    target: ManagedAgent,
    action: "revoke" | "delete" | "rotate",
  ) => {
    const key = `agent:${target.agent_id}`;
    if (!startBusy(key)) return;
    setError(null);
    try {
      const detail = target.inputs
        ? target
        : await managed.agent(target.agent_id);
      const names: Record<string, string> = {};
      if (session.has("sources.read"))
        await Promise.all(
          (detail.inputs || [])
            .filter((entry) => !!entry.source_id)
            .map(async (entry) => {
              try {
                const source = await managed.source(entry.input_id);
                names[source.source_id] = source.name;
              } catch {
                /* Historical source can be unavailable. */
              }
            }),
        );
      setConfirmAgent(detail);
      setConfirmNames(names);
      setUnknownOutcome(false);
      setConfirm(action);
    } catch (issue) {
      setError(issue);
    } finally {
      stopBusy(key);
    }
  };
  const execute = () => {
    if (!confirmAgent || !confirm || (unknownOutcome && confirm !== "rotate"))
      return;
    const target = confirmAgent;
    const key = `agent:${target.agent_id}`;
    if (!startBusy(key)) return;
    setError(null);
    void (async () => {
      try {
        if (confirm === "revoke") {
          await managed.agentAction(target.agent_id, "revoke");
          setNotice(
            "Новые запросы агента отклоняются сервером. Остановка программы и локальная очередь не подтверждены.",
          );
        } else if (confirm === "delete") {
          await managed.deleteAgent(target.agent_id);
          setNotice(
            "Агент убран из активного списка. История и связи сохранены; пакет на хосте удаляется отдельно.",
          );
          if (id === target.agent_id) navigate("/agents");
        } else {
          const previous = target.access_rotation;
          const resume =
            previous &&
            ["pending", "partial", "failed"].includes(previous.state);
          const storageKey = rotationStorageKey(target.agent_id);
          let storedOperation = sessionStorage.getItem(storageKey);
          if (
            previous?.state === "applied" &&
            previous.operation_id === storedOperation
          ) {
            sessionStorage.removeItem(storageKey);
            storedOperation = null;
          }
          const operationId =
            storedOperation ||
            (resume ? previous.operation_id : crypto.randomUUID());
          sessionStorage.setItem(storageKey, operationId);
          const result = await managed.rotateAccess(
            target.agent_id,
            operationId,
            previous?.operation_id === operationId &&
              (previous.state === "partial" || previous.state === "failed"),
          );
          if (result.state === "applied") sessionStorage.removeItem(storageKey);
          setNotice("");
        }
        setConfirm(null);
        setConfirmAgent(null);
        await refresh();
      } catch (issue) {
        setError(issue);
        if (issue instanceof ApiError && issue.status === 0)
          setUnknownOutcome(true);
      } finally {
        stopBusy(key);
      }
    })();
  };
  const saveName = () => {
    if (!agent || !name.trim()) return;
    void run(
      `agent:${agent.agent_id}`,
      async () => {
        await managed.renameAgent(agent.agent_id, name.trim());
        setNameOpen(false);
      },
      "Имя агента сохранено.",
    );
  };
  const createInput = async () => {
    if (!agent || !inputCreateOpen || unknownInputCreation) return;
    const key = `input:create:${agent.agent_id}`;
    if (!startBusy(key)) return;
    const baselineIds = (agent.inputs || []).map((item) => item.input_id);
    const requestedSettings = { ...settings };
    const creationIntent = {
      agentId: agent.agent_id,
      baselineIds,
      settings: requestedSettings,
    };
    writeCardUnknown(cardUnknownKey, {
      ...readCardUnknown(cardUnknownKey),
      creation: creationIntent,
    });
    setError(null);
    try {
      const createdInput = await managed.createInput(
        agent.agent_id,
        requestedSettings,
      );
      rememberCreation(null);
      setInputCreateOpen(false);
      setNotice(
        "Свободный черновик входа создан. Настройте и проверьте его до привязки к источнику; рабочее чтение не запущено.",
      );
      setAgent((current) =>
        current?.agent_id === agent.agent_id
          ? { ...current, inputs: [...(current.inputs || []), createdInput] }
          : current,
      );
      await refresh();
    } catch (issue) {
      setError(issue);
      rememberCreation(mayHaveCommitted(issue) ? creationIntent : null);
    } finally {
      stopBusy(key);
    }
  };
  const readUnknownInputCreation = async () => {
    if (!unknownInputCreation) return;
    const key = `input:create:${unknownInputCreation.agentId}`;
    if (!startBusy(key)) return;
    setError(null);
    try {
      const current = await managed.agent(unknownInputCreation.agentId);
      setAgent(current);
      const added = (current.inputs || []).filter(
        (item) =>
          !unknownInputCreation.baselineIds.includes(item.input_id) &&
          item.source_id === null &&
          JSON.stringify(item.desired_settings) ===
            JSON.stringify(unknownInputCreation.settings),
      );
      rememberCreation({
        ...unknownInputCreation,
        possibleId: added.length === 1 ? added[0].input_id : undefined,
      });
      setNotice(
        added.length === 1
          ? "Найден похожий свободный вход. Список не доказывает, что это результат потерянного запроса; проверьте его в карточке. Повторное создание заблокировано."
          : "Исход создания пока не подтверждён. Повторный запрос может создать второй вход, поэтому создание заблокировано.",
      );
    } catch (issue) {
      setError(issue);
    } finally {
      stopBusy(key);
    }
  };
  const saveInput = () => {
    if (
      !inputEdit ||
      unknownInputUpdates[inputEdit.input_id] !== undefined ||
      unknownSample?.inputId === inputEdit.input_id
    )
      return;
    const inputId = inputEdit.input_id;
    const priorRevision = inputEdit.desired_revision;
    const priorDraftId = inputEdit.draft_id;
    const requestedSettings = { ...settings };
    const key = `input:${inputId}`;
    if (!startBusy(key)) return;
    const updateIntent = {
      revision: priorRevision,
      draftId: priorDraftId,
      settings: requestedSettings,
    };
    writeCardUnknown(cardUnknownKey, {
      ...readCardUnknown(cardUnknownKey),
      updates: {
        ...readCardUnknown(cardUnknownKey).updates,
        [inputId]: updateIntent,
      },
    });
    setError(null);
    void managed
      .updateInput(inputId, requestedSettings)
      .then(async () => {
        setInputEdit(null);
        rememberUpdates((current) => {
          const next = { ...current };
          delete next[inputId];
          return next;
        });
        setNotice(
          "Изменение входа отправлено. Дождитесь подтверждения агента и выполните новую пробу; старый образец недействителен.",
        );
        await refresh();
      })
      .catch((issue) => {
        setError(issue);
        if (mayHaveCommitted(issue))
          rememberUpdates((current) => ({
            ...current,
            [inputId]: updateIntent,
          }));
        else
          rememberUpdates((current) => {
            const next = { ...current };
            delete next[inputId];
            return next;
          });
      })
      .finally(() => stopBusy(key));
  };
  const readUnknownInputUpdate = async () => {
    if (!inputEdit) return;
    const key = `input:${inputEdit.input_id}`;
    if (!startBusy(key)) return;
    try {
      const current = await managed.input(inputEdit.input_id);
      setInputEdit(current);
      setSettings(current.desired_settings);
      setError(null);
      const prior = unknownInputUpdates[current.input_id];
      if (
        prior &&
        (current.desired_revision > prior.revision ||
          current.draft_id !== prior.draftId) &&
        sameInputSettings(current.desired_settings, prior.settings)
      ) {
        rememberUpdates((updates) => {
          const next = { ...updates };
          delete next[current.input_id];
          return next;
        });
        setNotice(
          "Изменение входа найдено на сервере. Проверьте настройки и ход применения.",
        );
      } else {
        setNotice(
          "Отправленное изменение не подтверждено: редакция ещё старая или сохранённые настройки отличаются. Повторное сохранение заблокировано до выяснения исхода.",
        );
      }
      await refresh();
    } catch (issue) {
      setError(issue);
    } finally {
      stopBusy(key);
    }
  };
  const inspectInput = async (inputId: string) => {
    const key = `input:${inputId}`;
    if (!startBusy(key)) return;
    setError(null);
    try {
      const current = await managed.input(inputId);
      setInputDetail(current);
      if (
        unknownSample?.inputId === inputId &&
        current.sample_run_id !== unknownSample.priorRunId
      )
        rememberSample(null);
    } catch (issue) {
      setError(issue);
    } finally {
      stopBusy(key);
    }
  };
  const sampleInput = async () => {
    if (
      !inputDetail ||
      unknownSample !== null ||
      unknownInputUpdates[inputDetail.input_id] !== undefined
    )
      return;
    const inputId = inputDetail.input_id;
    const priorRunId = inputDetail.sample_run_id;
    const key = `input:${inputId}`;
    if (!startBusy(key)) return;
    const sampleIntent = { inputId, priorRunId };
    writeCardUnknown(cardUnknownKey, {
      ...readCardUnknown(cardUnknownKey),
      sample: sampleIntent,
    });
    setError(null);
    try {
      const result = await managed.sample(inputId);
      rememberSample(null);
      setInputDetail((current) =>
        current?.input_id === inputId
          ? {
              ...current,
              sample_run_id: result.sample_run_id,
              sample_ready: false,
              samples: [],
              sample_result: null,
            }
          : current,
      );
      setNotice(
        "Новая проба отправлена. Ход и результат появятся автоматически.",
      );
    } catch (issue) {
      setError(issue);
      if (mayHaveCommitted(issue)) {
        rememberSample(sampleIntent);
        try {
          const current = await managed.input(inputId);
          setInputDetail(current);
          if (current.sample_run_id !== priorRunId) {
            rememberSample(null);
            setError(null);
            setNotice(
              "Проба найдена на сервере; результат появится автоматически.",
            );
          }
        } catch (readIssue) {
          setError(readIssue);
        }
      } else rememberSample(null);
    } finally {
      stopBusy(key);
    }
  };
  const readUnknownSample = async () => {
    if (!unknownSample) return;
    const key = `input:${unknownSample.inputId}`;
    if (!startBusy(key)) return;
    try {
      const current = await managed.input(unknownSample.inputId);
      setInputDetail(current);
      setError(null);
      if (current.sample_run_id !== unknownSample.priorRunId) {
        rememberSample(null);
        setNotice(
          "Проба найдена на сервере; результат появится автоматически.",
        );
      } else {
        setNotice(
          "Новая проба пока не подтверждена. Исход первого запроса остаётся неизвестным; повторная отправка заблокирована.",
        );
      }
    } catch (issue) {
      setError(issue);
    } finally {
      stopBusy(key);
    }
  };
  const removeInput = () => {
    if (!confirmInput || unknownInputRemoval) return;
    if (confirmInput.source_id) {
      const sourceId = confirmInput.source_id;
      const inputId = confirmInput.input_id;
      setConfirmInput(null);
      navigate(`/sources/${sourceId}`, {
        state: { requestedInputRemoval: inputId },
      });
      return;
    }
    const inputId = confirmInput.input_id;
    const key = `input:${inputId}`;
    if (!startBusy(key)) return;
    setError(null);
    void managed
      .inputAction(inputId, "cancel")
      .then(async () => {
        setConfirmInput(null);
        setUnknownInputRemovalId(null);
        rememberUpdates((current) => {
          const next = { ...current };
          delete next[inputId];
          return next;
        });
        if (unknownSample?.inputId === inputId) rememberSample(null);
        setNotice("Черновик входа отменён и убран из активного списка.");
        setAgent((current) =>
          current
            ? {
                ...current,
                inputs: current.inputs?.filter(
                  (item) => item.input_id !== inputId,
                ),
              }
            : current,
        );
        if (inputDetail?.input_id === inputId) setInputDetail(null);
        await refresh();
      })
      .catch((issue) => {
        setError(issue);
        if (issue instanceof ApiError && issue.status === 0)
          setUnknownInputRemovalId(inputId);
      })
      .finally(() => stopBusy(key));
  };
  const inputFormBusy = inputEdit
    ? inputBusy(inputEdit.input_id)
    : !!agent && isBusy(`input:create:${agent.agent_id}`);

  return (
    <main className={styles.page}>
      {!id && (
        <section className={styles.tile}>
          <header className={styles.heading}>
            <div>
              <h2>Агенты</h2>
              <p>
                Учётная запись, свежая работа службы и состояние входов
                показываются отдельно.
              </p>
            </div>
            {canWrite && (
              <Button type="primary" onClick={() => setInstallOpen(true)}>
                Установить агента
              </Button>
            )}
          </header>
          {summary && (
            <div className={styles.grid}>
              <div className={styles.tile}>
                <strong>{summary.total}</strong>
                <p>Всего</p>
              </div>
              <div className={styles.tile}>
                <strong>{summary.confirmed_running}</strong>
                <p>Подтверждённо работают</p>
              </div>
              <div className={styles.tile}>
                <strong>{summary.confirmed_stopped_or_faulted}</strong>
                <p>Подтверждённо остановлены или отказали</p>
              </div>
              <div className={styles.tile}>
                <strong>{summary.unknown}</strong>
                <p>Состояние неизвестно</p>
              </div>
            </div>
          )}
          <p className={styles.tableHint}>
            Таблица прокручивается по горизонтали.
          </p>
          <Table
            rowKey="agent_id"
            dataSource={agents}
            loading={loading}
            scroll={{ x: 650 }}
            pagination={{ pageSize: 20 }}
            columns={[
              {
                title: "Агент",
                dataIndex: "name",
                render: (name: string, item: ManagedAgent) => (
                  <Link to={`/agents/${item.agent_id}`}>{name}</Link>
                ),
              },
              {
                title: "Хост",
                dataIndex: "host_name",
                render: (value: string | null) => value || "Не сообщён",
              },
              {
                title: "Связь",
                render: (_: unknown, item: ManagedAgent) => (
                  <Tag>
                    {item.revoked
                      ? "Доступ отозван"
                      : item.registered
                        ? "Зарегистрирован; работа требует свежего сигнала"
                        : "Ожидает регистрации"}
                  </Tag>
                ),
              },
              {
                title: "Последняя связь",
                render: (_: unknown, item: ManagedAgent) =>
                  at(item.last_seen_at),
              },
              {
                title: "Действия",
                render: (_: unknown, item: ManagedAgent) =>
                  canWrite ? (
                    <div className={styles.actions}>
                      {!item.revoked && (
                        <Button
                          danger
                          disabled={agentBusy(item.agent_id)}
                          onClick={() => void chooseAction(item, "revoke")}
                        >
                          Отозвать доступ
                        </Button>
                      )}
                      <Button
                        danger
                        disabled={!item.revoked || agentBusy(item.agent_id)}
                        title={
                          !item.revoked ? "Сначала отзовите доступ" : undefined
                        }
                        onClick={() => void chooseAction(item, "delete")}
                      >
                        Удалить
                      </Button>
                      {agentBusy(item.agent_id) && (
                        <ActionProgress text="Подготовка действия…" />
                      )}
                    </div>
                  ) : (
                    "Нет права управления"
                  ),
              },
            ]}
          />
        </section>
      )}
      {id && (
        <section className={styles.page}>
          <div className={styles.actions}>
            <Button onClick={() => navigate("/agents")}>
              К списку агентов
            </Button>
            <Button loading={loading} onClick={() => void refresh()}>
              Обновить
            </Button>
          </div>
          {notFound && (
            <Alert
              type="warning"
              message="Агент не найден"
              description={
                <Link to="/agents">Вернуться к активным агентам</Link>
              }
            />
          )}
          {agent && (
            <>
              <section className={styles.tile}>
                <header className={styles.heading}>
                  <div>
                    <h2>{agent.name}</h2>
                    <p>
                      Хост: {agent.host_name || "не сообщён"}. ОС:{" "}
                      {agent.os_kind}. Последний отчёт:{" "}
                      {at(telemetry?.last_report_received_at)}.
                    </p>
                  </div>
                  {canWrite && !agent.revoked && !agent.deleted && (
                    <Button
                      onClick={() => {
                        setName(agent.name);
                        setNameOpen(true);
                      }}
                    >
                      Изменить имя
                    </Button>
                  )}
                </header>
                {!agent.registered && !agent.revoked && (
                  <Alert
                    type="info"
                    showIcon
                    message="Ожидается регистрация агента"
                    description="Запустите локальный setup на хосте. Подтверждение регистрации появится здесь автоматически; оно ещё не означает, что служба читает журналы."
                  />
                )}
                <div className={styles.tile}>
                  <h3 className={styles.fieldLabel}>
                    Статус работы агента
                    <FieldHelp
                      name="Статус работы агента"
                      text="Статус основан на последнем сообщении службы. Отсутствие свежего сигнала не доказывает, что служба остановлена или очередь доставлена."
                    />
                  </h3>
                  <strong>
                    {agent.deleted
                      ? "Удалён из активного списка"
                      : agent.revoked
                        ? "Доступ отозван"
                        : telemetry?.service.state === "known"
                          ? serviceStates[String(telemetry.service.value)] ||
                            "Неизвестно"
                          : telemetry?.service.state === "stale"
                            ? "Сигнал устарел"
                            : "Нет подтверждения"}
                  </strong>
                  <p>
                    Последний отчёт: {at(telemetry?.last_report_received_at)}
                  </p>
                  <p>
                    Отсутствие свежего сигнала не доказывает остановку службы на
                    хосте.
                  </p>
                </div>
                {agent.revoked && (
                  <Alert
                    type="warning"
                    message={
                      agent.deleted
                        ? "Историческая карточка агента"
                        : "Серверный доступ отозван"
                    }
                    description="Новые запросы управления и приёма отклоняются. Локальная очередь и остановка программы на хосте не подтверждены. Сохранённые события и связи остаются доступными."
                  />
                )}
                {agent.access_rotation && (
                  <Alert
                    type={
                      agent.access_rotation.state === "applied"
                        ? "success"
                        : "warning"
                    }
                    message={
                      agent.access_rotation.state === "applied"
                        ? "Доступ к данным и управлению обновлён"
                        : agent.access_rotation.state === "partial"
                          ? "Часть доступа обновлена"
                          : agent.access_rotation.state === "failed"
                            ? "Обновление доступа отклонено"
                            : agent.access_rotation.state === "revoked"
                              ? "Операция прервана отзывом"
                              : "Обновление доступа ожидает подтверждения"
                    }
                    description={`Данные: ${commandStates[agent.access_rotation.ingest] || "не начато"}; управление: ${commandStates[agent.access_rotation.control] || "не начато"}. ${agent.access_rotation.state === "partial" || agent.access_rotation.state === "failed" ? "Проверьте связь и продолжите операцию той же кнопкой." : ""}`}
                  />
                )}
                {canWrite && !agent.deleted && (
                  <div className={styles.actions}>
                    {!agent.revoked && (
                      <>
                        <Button
                          disabled={
                            agentBusy(agent.agent_id) ||
                            agent.access_rotation?.state === "pending"
                          }
                          onClick={() => void chooseAction(agent, "rotate")}
                        >
                          {agent.access_rotation?.state === "partial" ||
                          agent.access_rotation?.state === "failed"
                            ? "Продолжить обновление доступа"
                            : "Обновить доступ к данным и управлению"}
                        </Button>
                        <Button
                          danger
                          disabled={agentBusy(agent.agent_id)}
                          onClick={() => void chooseAction(agent, "revoke")}
                        >
                          Отозвать доступ
                        </Button>
                      </>
                    )}
                    <Button
                      danger
                      disabled={!agent.revoked || agentBusy(agent.agent_id)}
                      title={
                        !agent.revoked ? "Сначала отзовите доступ" : undefined
                      }
                      onClick={() => void chooseAction(agent, "delete")}
                    >
                      Удалить
                    </Button>
                    {agentBusy(agent.agent_id) && (
                      <ActionProgress text="Выполняется действие с агентом…" />
                    )}
                  </div>
                )}
              </section>
              <section className={styles.tile}>
                <header className={styles.heading}>
                  <h3 className={styles.fieldLabel}>
                    Входы и источники
                    <FieldHelp
                      name="Входы агента"
                      text="Каждый вход читает отдельный журнал. Свободный черновик можно отменить; рабочий вход удаляется через остановку и обработку остатка своего источника."
                    />
                  </h3>
                  {canWrite &&
                    agent.registered &&
                    !agent.revoked &&
                    !agent.deleted && (
                      <Button
                        loading={isBusy(`input:create:${agent.agent_id}`)}
                        onClick={() => {
                          setSettings({
                            kind: "file",
                            selector: "",
                            read_from_head: true,
                            refresh_interval: 1,
                            rotate_wait: 5,
                          });
                          setInputCreateOpen(true);
                        }}
                      >
                        Добавить вход
                      </Button>
                    )}
                </header>
                <p>
                  Параметры чтения блокируются после первого рабочего запуска,
                  включая паузу.
                </p>
                {isBusy(`input:create:${agent.agent_id}`) && (
                  <ActionProgress text="Создаётся свободный черновик входа…" />
                )}
                {unknownInputCreation?.agentId === agent.agent_id &&
                  !inputCreateOpen && (
                    <Alert
                      type="warning"
                      showIcon
                      message="Результат создания входа неизвестен"
                      description="Откройте «Добавить вход» и прочитайте входы агента. Повторное создание пока заблокировано."
                    />
                  )}
                {agent.inputs?.some(
                  (entry) => !["cancelled", "removed"].includes(entry.state),
                ) ? (
                  <>
                    <p className={styles.tableHint}>
                      Таблица прокручивается по горизонтали: справа есть
                      действия.
                    </p>
                    <Table
                      rowKey="input_id"
                      dataSource={(agent.inputs || []).filter(
                        (entry) =>
                          !["cancelled", "removed"].includes(entry.state),
                      )}
                      scroll={{ x: 700 }}
                      pagination={{ pageSize: 20 }}
                      columns={[
                        {
                          title: "Вход",
                          render: (_: unknown, item: ManagedInput) => (
                            <span className={styles.value}>
                              {inputKinds[item.desired_settings.kind]}:{" "}
                              {item.desired_settings.selector}
                            </span>
                          ),
                        },
                        {
                          title: "Источник",
                          render: (_: unknown, item: ManagedInput) =>
                            item.source_id ? (
                              <Link to={`/sources/${item.source_id}`}>
                                {sourceNames[item.source_id] || item.source_id}
                              </Link>
                            ) : (
                              "Свободный черновик"
                            ),
                        },
                        {
                          title: "Состояние",
                          render: (_: unknown, item: ManagedInput) => (
                            <div
                              className={`${styles.statusBlock} ${!inputProgress(item).terminal ? styles.actionMuted : ""}`}
                              aria-live="polite"
                            >
                              {!inputProgress(item).terminal && (
                                <ActionProgress text="Ожидается ответ агента…" />
                              )}
                              <Tag>
                                {states[item.state] || "Исход неизвестен"}
                              </Tag>
                              {unknownInputUpdates[item.input_id] !==
                                undefined && (
                                <div>
                                  Исход изменения неизвестен. Откройте настройки
                                  и прочитайте состояние входа.
                                </div>
                              )}
                              {unknownSample?.inputId === item.input_id && (
                                <div>
                                  Исход отправки пробы неизвестен. Откройте
                                  пробу и прочитайте состояние входа.
                                </div>
                              )}
                              {unknownInputRemovalId === item.input_id && (
                                <div>
                                  Исход отмены неизвестен. Откройте удаление и
                                  прочитайте состояние входа.
                                </div>
                              )}
                              <div>
                                <span className={styles.fieldLabel}>
                                  Редакция
                                </span>{" "}
                                {item.desired_revision} →{" "}
                                {item.applied_revision}
                              </div>
                              <div>
                                <span className={styles.fieldValue}>
                                  {inputProgress(item).label}
                                </span>
                              </div>
                              {item.state === "draining" && (
                                <div>
                                  Источник обрабатывает принятый остаток;
                                  завершённая пауза ещё не подтверждена.
                                </div>
                              )}
                              {item.command?.state === "failed" && (
                                <>
                                  <p>{inputProgress(item).detail}</p>
                                  {item.command.reason && (
                                    <details className={styles.value}>
                                      <summary>Техническая причина</summary>
                                      <code>{item.command.reason}</code>
                                    </details>
                                  )}
                                </>
                              )}
                            </div>
                          ),
                        },
                        {
                          title: "Действия",
                          render: (_: unknown, item: ManagedInput) => (
                            <div className={styles.actions}>
                              {!item.source_id && (
                                <Button
                                  loading={inputBusy(item.input_id)}
                                  onClick={() =>
                                    void inspectInput(item.input_id)
                                  }
                                >
                                  Проба входа
                                </Button>
                              )}
                              {canWrite && !item.frozen && !item.source_id && (
                                <Button
                                  disabled={inputBusy(item.input_id)}
                                  onClick={() => {
                                    setInputEdit(item);
                                    setSettings(item.desired_settings);
                                  }}
                                >
                                  Изменить черновик
                                </Button>
                              )}
                              {item.source_id &&
                                session.has("sources.read") && (
                                  <Link to={`/sources/${item.source_id}`}>
                                    Карточка источника
                                  </Link>
                                )}
                              {canWrite && item.state !== "removed" && (
                                <Button
                                  danger
                                  disabled={
                                    inputBusy(item.input_id) ||
                                    (!!item.source_id &&
                                      (!session.has("sources.read") ||
                                        !session.has("sources.write")))
                                  }
                                  title={
                                    item.source_id &&
                                    (!session.has("sources.read") ||
                                      !session.has("sources.write"))
                                      ? "Для связанного источника нужны права чтения и управления источниками"
                                      : undefined
                                  }
                                  onClick={() => setConfirmInput(item)}
                                >
                                  Удалить вход
                                </Button>
                              )}
                              {inputBusy(item.input_id) && (
                                <ActionProgress text="Выполняется действие с входом…" />
                              )}
                            </div>
                          ),
                        },
                      ]}
                    />
                  </>
                ) : (
                  <p>
                    Входов пока нет. Агент остаётся доступен для новых
                    источников.
                  </p>
                )}
                {telemetry?.sources.map((source) => (
                  <AgentSourceState
                    key={source.source_id}
                    source={source}
                    name={sourceNames[source.source_id] || source.source_id}
                  />
                ))}
              </section>
              {agent.revoked && (
                <section className={styles.tile}>
                  <h3>Удаление программы с хоста</h3>
                  <p>
                    Действие в приложении не удаляет установленную программу.
                    Проверьте локальную очередь и остановите службу на хосте.
                  </p>
                  <p>
                    Linux: <code>dpkg -r diploma-managed-agent</code> или{" "}
                    <code>rpm -e diploma-managed-agent</code>. Windows: штатное
                    удаление MSI.
                  </p>
                </section>
              )}
            </>
          )}
        </section>
      )}
      {notice && (
        <Alert
          type="success"
          showIcon
          closable
          message={notice}
          onClose={() => setNotice("")}
        />
      )}
      {error !== null && (
        <AppRequestError error={error} onRetry={() => void refresh()} />
      )}
      <AgentInstallWizard
        open={installOpen}
        onClose={() => setInstallOpen(false)}
        onCreated={() => void refresh()}
      />
      <Modal
        title="Имя агента"
        open={nameOpen}
        onCancel={() => !agentBusy(agent?.agent_id || "") && setNameOpen(false)}
        footer={
          <Button
            type="primary"
            loading={agentBusy(agent?.agent_id || "")}
            onClick={saveName}
          >
            Сохранить
          </Button>
        }
      >
        <div className={styles.formFields}>
          <div className={styles.formField}>
            <div className={styles.fieldLabel}>
              <label htmlFor="agent-name">Название агента</label>
              <FieldHelp
                name="Название агента"
                text="Подпись агента в приложении. Имя хоста после регистрации сообщит сам агент."
              />
            </div>
            <Input
              id="agent-name"
              value={name}
              onChange={(event) => setName(event.target.value)}
              maxLength={120}
            />
          </div>
          {agentBusy(agent?.agent_id || "") && (
            <ActionProgress text="Сохраняется название…" />
          )}
        </div>
      </Modal>
      <Modal
        title={inputEdit ? "Параметры черновика входа" : "Новый свободный вход"}
        open={inputCreateOpen || inputEdit !== null}
        onCancel={() => {
          if (inputFormBusy) return;
          setInputEdit(null);
          setInputCreateOpen(false);
        }}
        footer={
          <Button
            type="primary"
            loading={inputFormBusy}
            disabled={
              !settings.selector.trim() ||
              !!unknownInputCreation ||
              (inputEdit !== null &&
                (unknownInputUpdates[inputEdit.input_id] !== undefined ||
                  unknownSample?.inputId === inputEdit.input_id))
            }
            onClick={inputEdit ? saveInput : () => void createInput()}
          >
            {inputEdit ? "Сохранить" : "Создать черновик"}
          </Button>
        }
      >
        <div className={styles.formFields}>
          {unknownInputCreation && !inputEdit && (
            <Alert
              type="warning"
              showIcon
              message="Результат создания входа неизвестен"
              description={
                <div className={styles.formFields}>
                  <span>
                    Ответ сервера потерян. Прочитайте входы агента; если запись
                    пока не видна, не отправляйте создание повторно.
                  </span>
                  <Button
                    loading={inputFormBusy}
                    onClick={() => void readUnknownInputCreation()}
                  >
                    Прочитать входы агента
                  </Button>
                </div>
              }
            />
          )}
          {inputEdit &&
            unknownInputUpdates[inputEdit.input_id] !== undefined && (
              <Alert
                type="warning"
                showIcon
                message="Результат изменения входа неизвестен"
                description={
                  <span>
                    Перед повтором прочитайте сохранённые настройки и редакцию
                    входа.{" "}
                    <Button
                      loading={inputFormBusy}
                      onClick={() => void readUnknownInputUpdate()}
                    >
                      Прочитать состояние входа
                    </Button>
                  </span>
                }
              />
            )}
          {inputEdit && unknownSample?.inputId === inputEdit.input_id && (
            <Alert
              type="warning"
              message="Сначала уточните исход пробы"
              description="Закройте это окно, откройте «Проба входа» и прочитайте её состояние."
            />
          )}
          <p>
            {inputEdit
              ? "После первого рабочего запуска эти параметры неизменны. Изменение создаёт новую редакцию и отменяет прежний образец."
              : "Вход будет свободным черновиком. После создания его можно проверить до привязки к источнику; рабочее чтение не начнётся."}
          </p>
          <div className={styles.formField}>
            <div className={styles.fieldLabel}>
              <label htmlFor="agent-input-kind">Вид входа</label>
              <FieldHelp
                name="Вид входа"
                text="Файл — один точный путь; группа файлов — шаблон с символом *. Служба journald и журнал Windows доступны только на соответствующей ОС."
              />
            </div>
            <Select
              id="agent-input-kind"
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
                ...(agent?.os_kind === "windows"
                  ? [{ value: "winevtlog", label: "Журнал Windows" }]
                  : [{ value: "journald", label: "Служба journald" }]),
              ]}
            />
          </div>
          <div className={styles.formField}>
            <div className={styles.fieldLabel}>
              <label htmlFor="agent-input-selector">
                {settings.kind === "journald"
                  ? "Служба"
                  : settings.kind === "winevtlog"
                    ? "Канал журнала"
                    : settings.kind === "glob"
                      ? "Шаблон пути"
                      : "Путь к файлу"}
              </label>
              <FieldHelp
                name="Путь или канал"
                text={
                  settings.kind === "journald"
                    ? "Укажите имя службы systemd, например ssh.service. Проба покажет доступные записи без сдвига рабочего чтения."
                    : settings.kind === "winevtlog"
                      ? "Укажите название канала Windows, например Application. Проба не запускает рабочий сбор."
                      : settings.kind === "glob"
                        ? "Укажите абсолютный путь с символом * для группы файлов. На Windows шаблон поддерживает только *. Проба покажет совпавшие файлы."
                        : "Укажите абсолютный путь к одному файлу без шаблонных символов. Агенту нужны права чтения на хосте."
                }
              />
            </div>
            <Input
              id="agent-input-selector"
              maxLength={1024}
              value={settings.selector}
              onChange={(event) =>
                setSettings({ ...settings, selector: event.target.value })
              }
            />
          </div>
          <div className={styles.formField}>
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
            <FieldHelp
              name="Чтение с начала"
              text="При первом рабочем запуске агент начинает с доступной старой части журнала. Разовая проба не сдвигает рабочую позицию."
            />
          </div>
          {(settings.kind === "file" || settings.kind === "glob") && (
            <>
              <div className={styles.formField}>
                <div className={styles.fieldLabel}>
                  <label htmlFor="agent-input-refresh">
                    Интервал проверки файлов, с
                  </label>
                  <FieldHelp
                    name="Интервал проверки файлов"
                    text="Как часто агент ищет новые записи и файлы, подходящие под путь или шаблон."
                  />
                </div>
                <InputNumber
                  id="agent-input-refresh"
                  min={1}
                  max={60}
                  value={settings.refresh_interval ?? 1}
                  onChange={(value) =>
                    setSettings({ ...settings, refresh_interval: value || 1 })
                  }
                />
              </div>
              <div className={styles.formField}>
                <div className={styles.fieldLabel}>
                  <label htmlFor="agent-input-rotate">
                    Ожидание ротации, с
                  </label>
                  <FieldHelp
                    name="Ожидание ротации"
                    text="Сколько времени агент ждёт старый файл после его переименования, чтобы дочитать доступные записи."
                  />
                </div>
                <InputNumber
                  id="agent-input-rotate"
                  min={5}
                  max={120}
                  value={settings.rotate_wait ?? 5}
                  onChange={(value) =>
                    setSettings({ ...settings, rotate_wait: value || 5 })
                  }
                />
              </div>
            </>
          )}
          {settings.kind === "winevtlog" && (
            <div className={styles.formField}>
              <div className={styles.fieldLabel}>
                <label htmlFor="agent-input-interval">Интервал чтения, с</label>
                <FieldHelp
                  name="Интервал чтения"
                  text="Как часто агент проверяет появление новых записей в канале Windows."
                />
              </div>
              <InputNumber
                id="agent-input-interval"
                min={1}
                max={60}
                value={settings.interval_sec ?? 1}
                onChange={(value) =>
                  setSettings({ ...settings, interval_sec: value || 1 })
                }
              />
            </div>
          )}
          {inputFormBusy && (
            <ActionProgress
              text={
                inputEdit
                  ? "Настройки сохраняются…"
                  : "Создаётся свободный черновик…"
              }
            />
          )}
        </div>
      </Modal>
      <Modal
        title="Проверка черновика входа"
        open={inputDetail !== null}
        onCancel={() => setInputDetail(null)}
        footer={
          <div className={styles.actions}>
            {canWrite &&
              inputDetail?.state === "prepared" &&
              !inputDetail.frozen && (
                <Button
                  type="primary"
                  loading={inputBusy(inputDetail.input_id)}
                  disabled={
                    sampleProgress(inputDetail)?.terminal === false ||
                    unknownSample !== null ||
                    unknownInputUpdates[inputDetail.input_id] !== undefined
                  }
                  onClick={() => void sampleInput()}
                >
                  Новая проба
                </Button>
              )}
          </div>
        }
      >
        {inputDetail && (
          <div className={styles.modalContent} aria-live="polite">
            {unknownSample?.inputId === inputDetail.input_id && (
              <Alert
                type="warning"
                showIcon
                message="Результат отправки пробы неизвестен"
                description={
                  <span>
                    Перед новой пробой прочитайте состояние входа, чтобы не
                    отправить её повторно.{" "}
                    <Button
                      loading={inputBusy(inputDetail.input_id)}
                      onClick={() => void readUnknownSample()}
                    >
                      Прочитать состояние входа
                    </Button>
                  </span>
                }
              />
            )}
            {unknownSample &&
              unknownSample.inputId !== inputDetail.input_id && (
                <Alert
                  type="warning"
                  message="Сначала уточните другую пробу"
                  description="Исход отправки пробы другого входа неизвестен. Откройте его и прочитайте состояние до нового запуска."
                />
              )}
            {unknownInputUpdates[inputDetail.input_id] !== undefined && (
              <Alert
                type="warning"
                message="Сначала уточните изменение входа"
                description="Закройте это окно, откройте «Изменить черновик» и прочитайте его состояние."
              />
            )}
            <p>
              <span className={styles.fieldLabel}>Вход</span>{" "}
              <span className={`${styles.value} ${styles.fieldValue}`}>
                {inputDetail.desired_settings.selector}
              </span>
            </p>
            <p>
              <span className={styles.fieldLabel}>Редакция</span>{" "}
              <span className={styles.fieldValue}>
                {inputDetail.desired_revision} → {inputDetail.applied_revision}
              </span>
            </p>
            {inputBusy(inputDetail.input_id) && (
              <ActionProgress text="Выполняется действие с входом…" />
            )}
            {sampleProgress(inputDetail)?.terminal === false && (
              <ActionProgress text="Агент выполняет пробу…" />
            )}
            {inputDetail.command &&
              inputDetail.command.kind !== "sample_source" && (
                <Alert
                  type={inputProgress(inputDetail).tone}
                  showIcon
                  message={inputProgress(inputDetail).label}
                  description={inputProgress(inputDetail).detail}
                />
              )}
            {inputDetail.command?.state === "failed" &&
              inputDetail.command.reason && (
                <details className={styles.value}>
                  <summary>Техническая причина команды</summary>
                  <code>{inputDetail.command.reason}</code>
                </details>
              )}
            {sampleProgress(inputDetail) ? (
              <Alert
                type={sampleProgress(inputDetail)?.tone}
                showIcon
                message={`Проба: ${sampleProgress(inputDetail)?.label}`}
                description={`${sampleProgress(inputDetail)?.detail} Записей: ${inputDetail.sample_result?.count ?? "неизвестно"}.`}
              />
            ) : (
              <p>Проба не запускалась.</p>
            )}
            {inputDetail.sample_result?.reason === "no_matching_files" && (
              <Alert type="warning" message="Файлы не найдены" />
            )}
            {inputDetail.sample_result?.matches.length ? (
              <ul>
                {inputDetail.sample_result.matches.map((path) => (
                  <li className={styles.value} key={path}>
                    {path}
                  </li>
                ))}
              </ul>
            ) : (
              <p>Совпадения не подтверждены.</p>
            )}
            {inputDetail.sample_result?.matches_truncated && (
              <p>Список совпадений усечён.</p>
            )}
            {inputDetail.samples?.length ? (
              <pre className={styles.value}>{inputDetail.samples[0].log}</pre>
            ) : (
              <p>Образца записей нет. Активация источника недоступна.</p>
            )}
          </div>
        )}
      </Modal>
      <ConfirmationDialog
        open={confirm !== null}
        pending={!!confirmAgent && agentBusy(confirmAgent.agent_id)}
        confirmDisabled={unknownOutcome && confirm !== "rotate"}
        danger={confirm === "revoke" || confirm === "delete"}
        title={
          confirm === "revoke"
            ? "Отозвать доступ агента?"
            : confirm === "delete"
              ? "Удалить агента из активного списка?"
              : "Обновить доступ к данным и управлению?"
        }
        message={
          confirm === "revoke"
            ? `Сервер сразу закроет новые запросы агента «${confirmAgent?.name || ""}». Уже подтверждённые записи продолжат обработку; результат текущих пакетов и локальная очередь могут быть неизвестны. Остановка программы на хосте не доказана.`
            : confirm === "delete"
              ? `Агент «${confirmAgent?.name || ""}» исчезнет из активного списка. Его ID, связи и события сохранятся. Программа на хосте удаляется отдельно.`
              : `Доступ агента «${confirmAgent?.name || ""}» к данным и управлению обновляется одной операцией. Общий успех появится только после подтверждения обоих доступов. При частичном отказе продолжится только неподтверждённая часть.`
        }
        confirmText={
          confirm === "rotate" && unknownOutcome
            ? "Повторить с тем же идентификатором"
            : confirm === "revoke"
              ? "Отозвать доступ"
              : confirm === "delete"
                ? "Удалить"
                : "Обновить доступ"
        }
        onCancel={() => {
          setConfirm(null);
          setConfirmAgent(null);
          setUnknownOutcome(false);
        }}
        onConfirm={execute}
      >
        {!!linked.length && (
          <>
            <p>Затронутые источники:</p>
            <ul>
              {linked.map((item) => (
                <li key={item.input_id}>
                  {confirmNames[item.source_id || ""] || item.source_id}
                </li>
              ))}
            </ul>
          </>
        )}
        {unknownOutcome && (
          <div>
            <Alert
              type="warning"
              message="Результат запроса неизвестен"
              description={
                confirm === "rotate"
                  ? "Ответ на обновление доступа потерян. Повтор использует сохранённый идентификатор той же операции; чтение старого состояния не доказывает её отсутствия."
                  : "Перед ручным повтором прочитайте состояние агента и операции."
              }
            />
            <Button
              onClick={() => {
                if (!confirmAgent) return;
                void managed
                  .agent(confirmAgent.agent_id)
                  .then((current) => {
                    setConfirmAgent(current);
                    const stored = sessionStorage.getItem(
                      rotationStorageKey(current.agent_id),
                    );
                    if (
                      confirm !== "rotate" ||
                      (stored &&
                        current.access_rotation?.operation_id === stored)
                    ) {
                      setConfirm(null);
                      setUnknownOutcome(false);
                    } else {
                      setNotice(
                        "Операция обновления доступа пока не видна. Повторите её с тем же сохранённым идентификатором или проверьте позже.",
                      );
                    }
                    void refresh();
                  })
                  .catch(setError);
              }}
            >
              Обновить состояние
            </Button>
          </div>
        )}
        {!!confirmAgent && agentBusy(confirmAgent.agent_id) && (
          <ActionProgress text="Ожидается ответ на команду…" />
        )}
      </ConfirmationDialog>
      <ConfirmationDialog
        open={confirmInput !== null}
        pending={!!confirmInput && inputBusy(confirmInput.input_id)}
        confirmDisabled={unknownInputRemoval}
        danger
        title={
          confirmInput?.source_id
            ? "Перейти к удалению входа и источника?"
            : "Отменить свободный черновик входа?"
        }
        message={
          confirmInput?.source_id
            ? `Вход «${confirmInput.desired_settings.selector}» связан с источником «${sourceNames[confirmInput.source_id] || confirmInput.source_id}». Текущая стадия: ${states[confirmInput.state] || "результат неизвестен"}. На странице источника сначала останавливается чтение и подтверждается обработка остатка, затем удаляется назначение. Сохранённые события и история источника останутся доступны.`
            : `Черновик «${confirmInput?.desired_settings.selector || ""}» исчезнет из активного списка. Рабочий сбор для него не начинался.`
        }
        confirmText={
          confirmInput?.source_id ? "К удалению источника" : "Отменить черновик"
        }
        onCancel={() => {
          setConfirmInput(null);
        }}
        onConfirm={removeInput}
      >
        {unknownInputRemoval && confirmInput && (
          <div className={styles.statusBlock}>
            <Alert
              type="warning"
              showIcon
              message="Результат отмены неизвестен"
              description="Прочитайте состояние входа перед повтором действия."
            />
            <Button
              loading={inputBusy(confirmInput.input_id)}
              onClick={() => {
                const key = `input:${confirmInput.input_id}`;
                if (!startBusy(key)) return;
                void managed
                  .input(confirmInput.input_id)
                  .then((current) => {
                    setError(null);
                    setUnknownInputRemovalId(null);
                    if (["cancelled", "removed"].includes(current.state)) {
                      setConfirmInput(null);
                      setNotice("Черновик входа отменён.");
                      void refresh();
                    } else setConfirmInput(current);
                  })
                  .catch(setError)
                  .finally(() => stopBusy(key));
              }}
            >
              Прочитать состояние входа
            </Button>
          </div>
        )}
        {!!confirmInput && inputBusy(confirmInput.input_id) && (
          <ActionProgress text="Ожидается ответ для входа…" />
        )}
      </ConfirmationDialog>
    </main>
  );
}
