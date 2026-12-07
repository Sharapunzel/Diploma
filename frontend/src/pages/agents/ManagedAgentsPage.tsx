import { useCallback, useEffect, useMemo, useState } from "react";
import {
  Alert,
  Button,
  Checkbox,
  Input,
  InputNumber,
  Modal,
  Select,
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
import { AgentInstallWizard } from "./AgentInstallWizard";
import styles from "../resources/IngestPage.module.css";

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
  const [agents, setAgents] = useState<ManagedAgent[]>([]);
  const [summary, setSummary] = useState<AgentSummary | null>(null);
  const [agent, setAgent] = useState<ManagedAgent | null>(null);
  const [notFound, setNotFound] = useState(false);
  const [telemetry, setTelemetry] = useState<AgentTelemetry | null>(null);
  const [sourceNames, setSourceNames] = useState<Record<string, string>>({});
  const [installOpen, setInstallOpen] = useState(false);
  const [nameOpen, setNameOpen] = useState(false);
  const [name, setName] = useState("");
  const [inputEdit, setInputEdit] = useState<ManagedInput | null>(null);
  const [inputDetail, setInputDetail] = useState<ManagedInput | null>(null);
  const [settings, setSettings] = useState<InputSettings>({
    kind: "file",
    selector: "",
    read_from_head: true,
  });
  const [confirm, setConfirm] = useState<"revoke" | "delete" | "rotate" | null>(
    null,
  );
  const [confirmAgent, setConfirmAgent] = useState<ManagedAgent | null>(null);
  const [confirmNames, setConfirmNames] = useState<Record<string, string>>({});
  const [unknownOutcome, setUnknownOutcome] = useState(false);
  const [loading, setLoading] = useState(false);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const [notice, setNotice] = useState("");
  const canWrite = session.has("agents.write");
  const linked =
    confirmAgent?.inputs?.filter(
      (input) => !!input.source_id && input.state !== "removed",
    ) || [];

  const refresh = useCallback(
    async (signal?: AbortSignal) => {
      setLoading(true);
      setError(null);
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
        if (detail && session.has("sources.read"))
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
          setAgents(nextAgents);
          setSummary(nextSummary);
          setAgent(detail);
          setNotFound(false);
          setTelemetry(current);
          setSourceNames(names);
        }
      } catch (issue) {
        if (!signal?.aborted) {
          if (id && issue instanceof ApiError && issue.status === 404) {
            setAgent(null);
            setNotFound(true);
          } else setError(issue);
        }
      } finally {
        if (!signal?.aborted) setLoading(false);
      }
    },
    [managed, id, session],
  );
  useEffect(() => {
    const controller = new AbortController();
    void refresh(controller.signal);
    return () => controller.abort();
  }, [refresh, session.version]);
  const run = async (operation: () => Promise<void>, success: string) => {
    if (pending) return;
    setPending(true);
    setError(null);
    try {
      await operation();
      setNotice(success);
      setConfirm(null);
      await refresh();
    } catch (issue) {
      setError(issue);
    } finally {
      setPending(false);
    }
  };
  const chooseAction = async (
    target: ManagedAgent,
    action: "revoke" | "delete" | "rotate",
  ) => {
    setPending(true);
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
      setPending(false);
    }
  };
  const execute = () => {
    if (!confirmAgent || !confirm || pending || unknownOutcome) return;
    const target = confirmAgent;
    setPending(true);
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
          await managed.rotateAccess(
            target.agent_id,
            resume ? previous.operation_id : crypto.randomUUID(),
            previous?.state === "partial" || previous?.state === "failed",
          );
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
        setPending(false);
      }
    })();
  };
  const saveName = () => {
    if (!agent || !name.trim()) return;
    void run(async () => {
      await managed.renameAgent(agent.agent_id, name.trim());
      setNameOpen(false);
    }, "Имя агента сохранено.");
  };
  const saveInput = () => {
    if (!inputEdit) return;
    void run(async () => {
      await managed.updateInput(inputEdit.input_id, settings);
      setInputEdit(null);
    }, "Черновик входа изменён. Дождитесь применения и выполните новую пробу; старый образец недействителен.");
  };
  const inspectInput = async (inputId: string) => {
    setPending(true);
    setError(null);
    try {
      setInputDetail(await managed.input(inputId));
    } catch (issue) {
      setError(issue);
    } finally {
      setPending(false);
    }
  };
  const sampleInput = async () => {
    if (!inputDetail || pending) return;
    setPending(true);
    setError(null);
    try {
      await managed.sample(inputDetail.input_id);
      setInputDetail(await managed.input(inputDetail.input_id));
      setNotice(
        "Новая проба запущена. Дождитесь ответа агента и обновите результат.",
      );
    } catch (issue) {
      setError(issue);
    } finally {
      setPending(false);
    }
  };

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
                          disabled={pending}
                          onClick={() => void chooseAction(item, "revoke")}
                        >
                          Отозвать доступ
                        </Button>
                      )}
                      <Button
                        danger
                        disabled={!item.revoked || pending}
                        title={
                          !item.revoked ? "Сначала отзовите доступ" : undefined
                        }
                        onClick={() => void chooseAction(item, "delete")}
                      >
                        Удалить
                      </Button>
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
                <div className={styles.tile}>
                  <h3>Статус работы агента</h3>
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
                            pending ||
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
                          disabled={pending}
                          onClick={() => void chooseAction(agent, "revoke")}
                        >
                          Отозвать доступ
                        </Button>
                      </>
                    )}
                    <Button
                      danger
                      disabled={!agent.revoked || pending}
                      title={
                        !agent.revoked ? "Сначала отзовите доступ" : undefined
                      }
                      onClick={() => void chooseAction(agent, "delete")}
                    >
                      Удалить
                    </Button>
                  </div>
                )}
              </section>
              <section className={styles.tile}>
                <h3>Входы и источники</h3>
                <p>
                  Параметры чтения блокируются после первого рабочего запуска,
                  включая паузу.
                </p>
                {agent.inputs?.length ? (
                  <>
                    <p className={styles.tableHint}>
                      Таблица прокручивается по горизонтали: справа есть
                      действия.
                    </p>
                    <Table
                      rowKey="input_id"
                      dataSource={agent.inputs}
                      scroll={{ x: 700 }}
                      pagination={{ pageSize: 20 }}
                      columns={[
                        {
                          title: "Вход",
                          render: (_: unknown, item: ManagedInput) => (
                            <span className={styles.value}>
                              {item.desired_settings.kind}:{" "}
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
                            <>
                              <Tag>
                                {states[item.state] || "Исход неизвестен"}
                              </Tag>
                              <div>
                                Редакция {item.desired_revision} →{" "}
                                {item.applied_revision}
                              </div>
                            </>
                          ),
                        },
                        {
                          title: "Действия",
                          render: (_: unknown, item: ManagedInput) => (
                            <div className={styles.actions}>
                              {!item.source_id && (
                                <Button
                                  onClick={() =>
                                    void inspectInput(item.input_id)
                                  }
                                >
                                  Проба входа
                                </Button>
                              )}
                              {canWrite && !item.frozen && !item.source_id && (
                                <Button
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
        onCancel={() => !pending && setNameOpen(false)}
        footer={
          <Button type="primary" loading={pending} onClick={saveName}>
            Сохранить
          </Button>
        }
      >
        <Input
          value={name}
          onChange={(event) => setName(event.target.value)}
          maxLength={120}
        />
      </Modal>
      <Modal
        title="Параметры черновика входа"
        open={inputEdit !== null}
        onCancel={() => !pending && setInputEdit(null)}
        footer={
          <Button type="primary" loading={pending} onClick={saveInput}>
            Сохранить
          </Button>
        }
      >
        <p>
          После первого рабочего запуска эти параметры неизменны. Изменение
          создаёт новую редакцию и отменяет прежний образец.
        </p>
        <Select
          aria-label="Вид входа"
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
        <Input
          aria-label="Путь или канал"
          value={settings.selector}
          onChange={(event) =>
            setSettings({ ...settings, selector: event.target.value })
          }
        />
        <Checkbox
          checked={settings.read_from_head}
          onChange={(event) =>
            setSettings({ ...settings, read_from_head: event.target.checked })
          }
        >
          Читать доступную историю с начала
        </Checkbox>
        {(settings.kind === "file" || settings.kind === "glob") && (
          <>
            <label>
              Обновление, с{" "}
              <InputNumber
                min={1}
                max={60}
                value={settings.refresh_interval ?? 1}
                onChange={(value) =>
                  setSettings({ ...settings, refresh_interval: value || 1 })
                }
              />
            </label>
            <label>
              Ожидание ротации, с{" "}
              <InputNumber
                min={5}
                max={120}
                value={settings.rotate_wait ?? 5}
                onChange={(value) =>
                  setSettings({ ...settings, rotate_wait: value || 5 })
                }
              />
            </label>
          </>
        )}
        {settings.kind === "winevtlog" && (
          <label>
            Интервал, с{" "}
            <InputNumber
              min={1}
              max={60}
              value={settings.interval_sec ?? 1}
              onChange={(value) =>
                setSettings({ ...settings, interval_sec: value || 1 })
              }
            />
          </label>
        )}
      </Modal>
      <Modal
        title="Проверка черновика входа"
        open={inputDetail !== null}
        onCancel={() => setInputDetail(null)}
        footer={
          <div className={styles.actions}>
            <Button
              onClick={() => {
                if (inputDetail) void inspectInput(inputDetail.input_id);
              }}
            >
              Обновить результат
            </Button>
            {canWrite &&
              inputDetail?.state === "prepared" &&
              !inputDetail.frozen && (
                <Button
                  type="primary"
                  loading={pending}
                  onClick={() => void sampleInput()}
                >
                  Новая проба
                </Button>
              )}
          </div>
        }
      >
        {inputDetail && (
          <>
            <p>
              Вход:{" "}
              <span className={styles.value}>
                {inputDetail.desired_settings.selector}
              </span>
              . Редакция {inputDetail.desired_revision} →{" "}
              {inputDetail.applied_revision}.
            </p>
            <p>
              Проба: {inputDetail.sample_result?.state || "не запускалась"};
              записей {inputDetail.sample_result?.count ?? "неизвестно"}.
            </p>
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
          </>
        )}
      </Modal>
      <ConfirmationDialog
        open={confirm !== null}
        pending={pending}
        confirmDisabled={unknownOutcome}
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
          confirm === "revoke"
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
              description="Перед ручным повтором прочитайте состояние агента и операции."
            />
            <Button
              onClick={() => {
                if (!confirmAgent) return;
                void managed
                  .agent(confirmAgent.agent_id)
                  .then((current) => {
                    setConfirmAgent(current);
                    setConfirm(null);
                    setUnknownOutcome(false);
                    void refresh();
                  })
                  .catch(setError);
              }}
            >
              Обновить состояние
            </Button>
          </div>
        )}
      </ConfirmationDialog>
    </main>
  );
}
