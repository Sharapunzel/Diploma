import { useCallback, useEffect, useMemo, useState } from "react";
import { Alert, Button, Input, Modal, Select, Table, Tag } from "antd";
import { Link, useLocation, useNavigate, useParams } from "react-router-dom";
import { useStores } from "../../app/providers/StoresProvider";
import {
  ManagedApi,
  type ManagedAgent,
  type ManagedInput,
  type SourceTelemetry,
} from "../../app/api/managed";
import {
  ResourcesApi,
  type KafkaSource,
  type Normalizer,
} from "../../app/api/resources";
import { AppRequestError } from "../../app/ui/AppRequestError";
import { ApiError } from "../../app/api/client";
import { ConfirmationDialog } from "../../shared/ui/ConfirmationDialog";
import { FieldHelp } from "../../shared/ui/FieldHelp";
import { ManagedSourceWizard } from "./ManagedSourceWizard";
import { SourceTelemetryView } from "./SourceTelemetryView";
import { SourceDeletion } from "./SourceDeletion";
import styles from "./IngestPage.module.css";

type ManagedLink = { agent: ManagedAgent; input: ManagedInput };
type ManagedAction = {
  label: string;
  input: ManagedInput;
  revoked: boolean;
  action: "stop" | "resume" | "remove" | "accept-uncertain";
};
type LegacyAction =
  | {
      label: string;
      sourceId: string;
      assigned: boolean;
      action: "legacy-remove";
    }
  | {
      label: string;
      sourceId: string;
      assigned: false;
      action: "legacy-risk-remove";
      removalMarker: string;
    };
type Action = ManagedAction | LegacyAction;
const knownStates: Record<string, string> = {
  active: "Работает",
  stopping: "Остановка запрошена",
  draining: "Ожидается обработка остатка",
  paused: "Приостановлен после обработки",
  paused_with_gap: "Приостановлен с разрывом",
  resuming: "Возобновление запрошено",
  removing: "Удаление запрошено",
  removed: "Удалён на агенте",
  provisioning: "Подготовка",
  activating: "Включение запрошено",
  prepared: "Черновик готов",
};
const commandStates: Record<string, string> = {
  pending: "Ожидает отправки",
  accepted: "Принята агентом",
  waiting: "Ожидает применения",
  applied: "Применена агентом",
  failed: "Отказано",
  superseded: "Заменена новой командой",
};

export function SourcesPage() {
  const { id: selectedId } = useParams();
  const navigate = useNavigate();
  const location = useLocation();
  const { api, session } = useStores();
  const managed = useMemo(() => new ManagedApi(api), [api]);
  const resources = useMemo(() => new ResourcesApi(api), [api]);
  const [sources, setSources] = useState<KafkaSource[]>([]);
  const [selected, setSelected] = useState<KafkaSource | null>(null);
  const [missing, setMissing] = useState(false);
  const [page, setPage] = useState(1);
  const [total, setTotal] = useState(0);
  const [links, setLinks] = useState<Record<string, ManagedLink>>({});
  const [legacyLinks, setLegacyLinks] = useState<Record<string, boolean>>({});
  const [managedSources, setManagedSources] = useState<Record<string, boolean>>(
    {},
  );
  const [legacyReadError, setLegacyReadError] = useState(false);
  const [normalizers, setNormalizers] = useState<Normalizer[]>([]);
  const [normalizerSearch, setNormalizerSearch] = useState("");
  const [telemetry, setTelemetry] = useState<Record<string, SourceTelemetry>>(
    {},
  );
  const [telemetryErrors, setTelemetryErrors] = useState<
    Record<string, unknown>
  >({});
  const [linkReadState, setLinkReadState] = useState<
    "loaded" | "forbidden" | "error"
  >("loaded");
  const [search, setSearch] = useState("");
  const [wizardOpen, setWizardOpen] = useState(false);
  const [editOpen, setEditOpen] = useState(false);
  const [editName, setEditName] = useState("");
  const [editDescription, setEditDescription] = useState("");
  const [editLoading, setEditLoading] = useState(false);
  const [normalizerChoice, setNormalizerChoice] = useState<string | null>(null);
  const [confirm, setConfirm] = useState<Action | null>(null);
  const [loading, setLoading] = useState(false);
  const [pending, setPending] = useState(false);
  const [unknownOutcome, setUnknownOutcome] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const [notice, setNotice] = useState("");
  const [removalGuide, setRemovalGuide] = useState<
    "history" | "waiting" | null
  >(null);
  const canWrite = session.has("sources.write");
  const linked = selected ? links[selected.id] : undefined;
  const focused = selected ? telemetry[selected.id] : undefined;
  const requestedInputRemoval = (
    location.state as { requestedInputRemoval?: string } | null
  )?.requestedInputRemoval;

  const refresh = useCallback(
    async (signal?: AbortSignal, quiet = false) => {
      if (!quiet) {
        setLoading(true);
        setError(null);
      }
      try {
        let nextSources: KafkaSource[];
        let nextSelected: KafkaSource | null = null;
        let nextTotal = 0;
        if (selectedId) {
          try {
            nextSelected = await resources.kafkaSource(selectedId, signal);
          } catch (issue) {
            if (issue instanceof ApiError && issue.status === 404) {
              if (!signal?.aborted) {
                setSelected(null);
                setMissing(true);
                if (!quiet) setLoading(false);
              }
              return;
            }
            throw issue;
          }
          nextSources = [nextSelected];
        } else {
          const result = await resources.kafkaSources(
            (page - 1) * 20,
            undefined,
            signal,
            { q: search.trim(), limit: 20 },
          );
          nextSources = result.items;
          nextTotal = result.total;
        }
        const nextLinks: Record<string, ManagedLink> = {};
        const nextLegacyLinks: Record<string, boolean> = {};
        const nextManagedSources: Record<string, boolean> = {};
        let nextLegacyReadError = false;
        let nextLinkState: "loaded" | "forbidden" | "error" = "loaded";
        let linksRead = false;
        if (!session.has("agents.read")) nextLinkState = "forbidden";
        else if (nextSources.length) {
          try {
            const result = await managed.sourceLinks(
              nextSources.map((source) => source.id),
              signal,
            );
            result.forEach(({ source_id, agent, input }) => {
              nextLinks[source_id] = { agent, input };
            });
            linksRead = true;
          } catch {
            nextLinkState = "error";
          }
        }
        if (nextSources.length) {
          try {
            const result = await resources.legacySourceLinks(
              nextSources.map((source) => source.id),
              signal,
            );
            result.forEach(({ source_id, assigned, managed }) => {
              nextLegacyLinks[source_id] = assigned;
              nextManagedSources[source_id] = managed;
            });
          } catch {
            nextLegacyReadError = true;
          }
        }
        const nextNormalizers: Normalizer[] = [];
        if (!quiet && session.has("normalizers.read")) {
          if (selectedId) {
            const result = await resources.normalizers(
              0,
              normalizerSearch,
              signal,
              selectedId,
            );
            nextNormalizers.push(...result.items);
            if (
              nextSelected?.normalizer_id &&
              !nextNormalizers.some(
                (item) => item.id === nextSelected.normalizer_id,
              )
            )
              nextNormalizers.push(
                await resources.normalizer(nextSelected.normalizer_id, signal),
              );
          } else {
            const ids = [
              ...new Set(
                nextSources
                  .map((source) => source.normalizer_id)
                  .filter((value): value is string => !!value),
              ),
            ];
            await Promise.all(
              ids.map(async (normalizerId) => {
                try {
                  nextNormalizers.push(
                    await resources.normalizer(normalizerId, signal),
                  );
                } catch {
                  /* An individual association may have changed between reads. */
                }
              }),
            );
          }
        }
        const nextTelemetry: Record<string, SourceTelemetry> = {};
        const nextTelemetryErrors: Record<string, unknown> = {};
        await Promise.all(
          nextSources
            .filter((source) => !source.is_archived)
            .map(async (source) => {
              try {
                nextTelemetry[source.id] = await managed.sourceTelemetry(
                  source.id,
                  signal,
                );
              } catch (issue) {
                nextTelemetryErrors[source.id] = issue;
              }
            }),
        );
        if (!signal?.aborted) {
          setSources(nextSources);
          setSelected(nextSelected);
          setMissing(false);
          setTotal(nextTotal);
          if (!quiet) setNormalizers(nextNormalizers);
          if (linksRead || nextLinkState !== "error") setLinks(nextLinks);
          setLegacyLinks(nextLegacyLinks);
          setManagedSources(nextManagedSources);
          setLegacyReadError(nextLegacyReadError);
          setTelemetry(nextTelemetry);
          setTelemetryErrors(nextTelemetryErrors);
          setLinkReadState(nextLinkState);
        }
      } catch (issue) {
        if (!signal?.aborted) setError(issue);
      } finally {
        if (!signal?.aborted && !quiet) setLoading(false);
      }
    },
    [resources, managed, session, selectedId, page, search, normalizerSearch],
  );

  useEffect(() => {
    const controller = new AbortController();
    void refresh(controller.signal);
    return () => controller.abort();
  }, [refresh, session.version]);
  const observingRemoval =
    !!selectedId &&
    !selected?.is_archived &&
    !!linked &&
    ((["stopping", "draining", "resuming", "removing"].includes(
      linked.input.state,
    ) &&
      (!focused?.command ||
        ["pending", "accepted", "waiting", "applied"].includes(
          focused.command.state,
        ))) ||
      (linked.agent.revoked && linked.input.state === "draining") ||
      selected?.removal_state === "draining" ||
      ["pending", "accepted", "waiting"].includes(
        focused?.command?.state || "",
      ));
  useEffect(() => {
    if (!observingRemoval) return;
    const controller = new AbortController();
    let active = true;
    let busy = false;
    const timer = window.setInterval(() => {
      if (!active || busy) return;
      busy = true;
      void refresh(controller.signal, true).finally(() => {
        busy = false;
      });
    }, 4000);
    return () => {
      active = false;
      window.clearInterval(timer);
      controller.abort();
    };
  }, [observingRemoval, refresh]);
  useEffect(() => {
    if (!requestedInputRemoval || !selected || !linked || !canWrite) return;
    if (linked.input.input_id !== requestedInputRemoval) return;
    navigate(location.pathname, { replace: true, state: null });
    if (selected.is_archived || linked.input.state === "removed") {
      setRemovalGuide("history");
    } else if (
      linked.agent.revoked
        ? !["draining", "removed"].includes(linked.input.state)
        : ["active", "paused", "paused_with_gap"].includes(linked.input.state)
    ) {
      setRemovalGuide(null);
      setUnknownOutcome(false);
      setConfirm({
        label: selected.name,
        input: linked.input,
        action: "remove",
        revoked: linked.agent.revoked,
      });
    } else {
      setRemovalGuide("waiting");
    }
  }, [
    requestedInputRemoval,
    selected,
    linked,
    canWrite,
    navigate,
    location.pathname,
  ]);
  useEffect(() => {
    if (
      removalGuide === "waiting" &&
      selected &&
      (selected.is_archived ||
        !linked ||
        (focused?.command &&
          !["pending", "accepted", "waiting", "applied"].includes(
            focused.command.state,
          )) ||
        !["stopping", "draining", "resuming", "removing"].includes(
          linked.input.state,
        ))
    )
      setRemovalGuide(null);
  }, [removalGuide, selected, linked, focused]);

  const retryTelemetry = async (id: string) => {
    setTelemetryErrors((current) => {
      const next = { ...current };
      delete next[id];
      return next;
    });
    try {
      const next = await managed.sourceTelemetry(id);
      setTelemetry((current) => ({ ...current, [id]: next }));
    } catch (issue) {
      setTelemetryErrors((current) => ({ ...current, [id]: issue }));
    }
  };

  const select = (id: string) => {
    setNormalizerChoice(null);
    navigate(id ? `/sources/${id}` : "/sources");
  };
  const run = async (operation: () => Promise<void>, success: string) => {
    if (pending) return;
    setPending(true);
    setError(null);
    try {
      await operation();
      setNotice(success);
      await refresh();
    } catch (issue) {
      setError(issue);
      if (confirm && issue instanceof ApiError && issue.status === 0)
        setUnknownOutcome(true);
    } finally {
      setPending(false);
    }
  };
  const act = (item: Action) => {
    if (item.action === "accept-uncertain") {
      void run(async () => {
        await managed.acceptUnconfirmedDelivery(item.input.input_id);
        setConfirm(null);
      }, "Риск принят. Проверьте завершение удаления и состояние истории.");
      return;
    }
    if (item.action === "legacy-remove") {
      void run(
        async () => {
          await resources.deleteLegacySource(item.sourceId);
          setConfirm(null);
          setUnknownOutcome(false);
        },
        item.assigned
          ? "Отзыв права записи запрошен. Дождитесь подтверждения ACL и обработки остатка."
          : "Удаление начато. Принятый остаток будет обработан до архивации источника.",
      );
      return;
    }
    if (item.action === "legacy-risk-remove") {
      void run(async () => {
        try {
          await resources.acceptLegacyUnprovenRemoval(
            item.sourceId,
            item.removalMarker,
          );
        } catch (issue) {
          if (issue instanceof ApiError && issue.status === 409) {
            setConfirm(null);
            setUnknownOutcome(false);
            await refresh();
          }
          throw issue;
        }
        setConfirm(null);
        setUnknownOutcome(false);
      }, "Риск принят. Источник перенесён в историю с недоказанным остатком.");
      return;
    }
    if (!("input" in item)) return;
    const firstStop =
      item.action === "remove" &&
      item.input.state === "active" &&
      !item.revoked;
    void run(
      async () => {
        const nextInput = await managed.inputAction(
          item.input.input_id,
          firstStop ? "stop" : (item.action as "stop" | "resume" | "remove"),
        );
        if (nextInput.source_id) {
          const sourceId = nextInput.source_id;
          setLinks((current) => {
            const previous = current[sourceId];
            return previous
              ? { ...current, [sourceId]: { ...previous, input: nextInput } }
              : current;
          });
          setTelemetry((current) => {
            const next = { ...current };
            delete next[sourceId];
            return next;
          });
        }
        setConfirm(null);
        setUnknownOutcome(false);
      },
      item.revoked
        ? "Обработка подтверждённого остатка начата. Остановка хоста и локальная очередь не подтверждены."
        : item.action === "stop"
          ? "Команда остановки принята. Дренирование и состояние хоста проверьте отдельно."
          : item.action === "resume"
            ? "Команда возобновления принята. Ожидается подтверждение агента."
            : firstStop
              ? "Для удаления сначала запрошена остановка. Дождитесь обработки остатка и повторите удаление."
              : "Команда удаления принята. События и архив сохранятся; состояние на хосте проверьте отдельно.",
    );
  };
  const saveEdit = () => {
    if (!linked) return;
    void run(async () => {
      await managed.updateSource(linked.input.input_id, {
        name: editName,
        description: editDescription || null,
      });
      setEditOpen(false);
    }, "Общие сведения источника сохранены.");
  };
  const openEdit = async () => {
    if (!linked || !selected) return;
    setEditLoading(true);
    setError(null);
    try {
      const current = await managed.source(linked.input.input_id);
      if (current.source_id !== selected.id)
        throw new Error("Связь источника изменилась. Обновите карточку.");
      setEditName(current.name);
      setEditDescription(current.description || "");
      setEditOpen(true);
    } catch (issue) {
      setError(issue);
    } finally {
      setEditLoading(false);
    }
  };
  const changeNormalizer = () => {
    if (!linked) return;
    void run(async () => {
      await managed.setNormalizer(
        linked.input.input_id,
        normalizerChoice === null
          ? selected?.normalizer_id || null
          : normalizerChoice || null,
      );
      setNormalizerChoice(null);
    }, "Назначение нормализатора сохранено. Возобновите источник после проверки состояния.");
  };
  const visible = sources;
  const normalizerName = (id: string | null) =>
    id
      ? normalizers.find((item) => item.id === id)?.name ||
        "Сведения недоступны"
      : "Не назначен";
  const sourceState = (source: KafkaSource, item?: ManagedLink) => {
    if (source.is_archived)
      return source.removal_risk_accepted
        ? "Удалён с недоказанным остатком"
        : source.removal_warning === "history_completeness_unconfirmed"
          ? "Удалён с неподтверждённой полнотой истории"
          : item?.input.drain_warning === "delivery_outcome_unknown" ||
              item?.input.drain_warning === "retention_gap_and_delivery_unknown"
            ? "Удалён с неподтверждённой доставкой"
            : source.removal_warning === "retention_gap_confirmed" ||
                item?.input.drain_warning === "retention_gap_confirmed"
              ? "Удалён с подтверждённым разрывом истории"
              : "Удалён после обработки остатка";
    if (source.removal_state === "revoking")
      return source.removal_warning === "acl_revocation_failed"
        ? "Отзыв права записи не завершён"
        : "Ожидается отзыв права записи";
    if (source.removal_state === "draining") {
      if (source.removal_warning === "normalizer_unavailable")
        return "Удаление ожидает рабочего нормализатора";
      if (source.removal_warning === "topic_identity_unavailable")
        return "Удаление ожидает проверки прежнего канала";
      if (source.removal_warning === "identity_history_unknown")
        return "Удаление остановлено: прежний канал не установлен";
      return "Обрабатывается принятый остаток";
    }
    if (item?.agent.revoked) return "Серверный доступ агента отозван";
    if (item) return knownStates[item.input.state] || "Неизвестно";
    return source.is_enabled ? "Включён" : "Выключен";
  };
  const processingState = (item: ManagedLink) =>
    item.agent.revoked && item.input.state === "removed"
      ? "источник перенесён в историю на сервере"
      : item.input.uncertain_delivery_risk_accepted_at &&
          item.input.state === "draining"
        ? "риск неполной истории принят; удаление продолжается"
        : item.input.drain_warning === "delivery_outcome_unknown"
          ? "результат доставки не подтверждён"
          : item.agent.revoked && item.input.state === "active"
            ? "Активен для обработки принятого остатка"
            : knownStates[item.input.state] || "неизвестно";
  const openAction = (
    source: KafkaSource,
    input: ManagedInput,
    action: ManagedAction["action"],
  ) => {
    setUnknownOutcome(false);
    setConfirm({
      label: source.name,
      input,
      action,
      revoked: !!links[source.id]?.agent.revoked,
    });
  };
  const actionButtons = (source: KafkaSource) => {
    const item = links[source.id];
    if (!canWrite) return null;
    if (source.is_archived) return null;
    if (linkReadState === "error")
      return (
        <span>Управление недоступно: связь с агентом не подтверждена.</span>
      );
    if (
      !item &&
      (legacyReadError ||
        managedSources[source.id] === true ||
        (linkReadState === "forbidden" && managedSources[source.id] !== false))
    )
      return (
        <span>
          Управление недоступно: связь не подтверждена. Повторите чтение.
        </span>
      );
    if (!item) {
      if (source.removal_state === "draining")
        return (
          <span>
            {source.removal_warning === "identity_history_unknown"
              ? "Полнота остатка не доказана. Решение доступно в карточке."
              : "Удаление продолжается после проверки остатка."}
          </span>
        );
      return (
        <Button
          danger
          onClick={() => {
            setUnknownOutcome(false);
            setConfirm({
              action: "legacy-remove",
              sourceId: source.id,
              label: source.name,
              assigned: !!legacyLinks[source.id],
            });
          }}
        >
          Удалить
        </Button>
      );
    }
    if (item.agent.revoked)
      return (
        <>
          {item.input.state !== "draining" &&
            item.input.state !== "removed" && (
              <Button
                danger
                onClick={() => openAction(source, item.input, "remove")}
              >
                Удалить
              </Button>
            )}
          {item.input.state === "draining" && (
            <span>
              {item.input.drain_warning === "delivery_outcome_unknown"
                ? "Результат доставки требует решения в карточке."
                : "Обработка принятого остатка продолжается."}
            </span>
          )}
        </>
      );
    const state = item.input.state;
    return (
      <>
        {state === "active" && (
          <Button onClick={() => openAction(source, item.input, "stop")}>
            Остановить
          </Button>
        )}
        {["paused", "paused_with_gap"].includes(state) && (
          <Button onClick={() => openAction(source, item.input, "resume")}>
            Возобновить
          </Button>
        )}
        {["active", "paused", "paused_with_gap"].includes(state) ? (
          <Button
            danger
            onClick={() => openAction(source, item.input, "remove")}
          >
            Удалить
          </Button>
        ) : (
          <span>
            {["stopping", "draining"].includes(state)
              ? "Удаление доступно после подтверждённой остановки и обработки остатка."
              : "Дождитесь подтверждения текущей команды перед управлением."}
          </span>
        )}
      </>
    );
  };

  return (
    <main className={styles.page}>
      {removalGuide && (
        <Alert
          type="info"
          showIcon
          closable
          message={
            removalGuide === "history"
              ? "Источник уже находится в истории; сохранённые события доступны."
              : "Удаление ожидает завершения текущей стадии остановки или обработки остатка. Состояние источника показано ниже."
          }
          onClose={() => setRemovalGuide(null)}
        />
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
      {!selectedId && (
        <section className={styles.tile}>
          <header className={styles.heading}>
            <div>
              <h2>Собственные источники</h2>
              <p>
                Состояние чтения, обработки и хранения подтверждается отдельными
                сигналами.
              </p>
            </div>
            {canWrite &&
              session.has("agents.read") &&
              session.has("normalizers.read") && (
                <Button type="primary" onClick={() => setWizardOpen(true)}>
                  Добавить источник
                </Button>
              )}
          </header>
          <Input.Search
            aria-label="Поиск собственных источников"
            className={styles.filter}
            placeholder="Название источника"
            value={search}
            onChange={(event) => {
              setSearch(event.target.value);
              setPage(1);
            }}
          />
          <p className={styles.tableHint}>
            Таблица прокручивается по горизонтали: справа есть действия.
          </p>
          <Table
            rowKey="id"
            dataSource={visible}
            loading={loading}
            scroll={{ x: 800 }}
            pagination={{
              current: page,
              pageSize: 20,
              total,
              onChange: setPage,
            }}
            columns={[
              {
                title: "Источник",
                dataIndex: "name",
                render: (name: string, source: KafkaSource) => (
                  <Link to={`/sources/${source.id}`}>{name}</Link>
                ),
              },
              {
                title: "Агент и вход",
                render: (_: unknown, source: KafkaSource) => {
                  const item = links[source.id];
                  return item ? (
                    <span>
                      {item.agent.name}
                      <br />
                      <span className={styles.value}>
                        {item.input.desired_settings.selector}
                      </span>
                    </span>
                  ) : linkReadState === "forbidden" ? (
                    "Связь недоступна: нет права чтения агентов"
                  ) : linkReadState === "error" ? (
                    "Связь не загружена: ошибка чтения"
                  ) : legacyReadError ? (
                    "Старое назначение не проверено: ошибка чтения"
                  ) : legacyLinks[source.id] ? (
                    "Прежнее назначение Fluent Bit"
                  ) : (
                    "Связь не найдена"
                  );
                },
              },
              {
                title: "Нормализатор",
                render: (_: unknown, source: KafkaSource) =>
                  normalizerName(source.normalizer_id),
              },
              {
                title: "Состояние",
                render: (_: unknown, source: KafkaSource) => {
                  const item = links[source.id];
                  const signal = telemetry[source.id];
                  return (
                    <>
                      <Tag>{sourceState(source, item)}</Tag>
                      {item?.agent.revoked && (
                        <div>
                          Обработка остатка: {processingState(item)}. Остановка
                          хоста и локальная очередь не подтверждены.
                          {item.agent.deleted &&
                            " Агент удалён из активного списка."}
                        </div>
                      )}
                      <div>
                        Сигнал:{" "}
                        {signal?.agent.state === "known"
                          ? "свежий"
                          : signal?.agent.state === "stale"
                            ? "устарел"
                            : "неизвестен"}
                      </div>
                      {telemetryErrors[source.id] && (
                        <div>
                          <span>Ошибка телеметрии.</span>{" "}
                          <Button
                            size="small"
                            onClick={() => void retryTelemetry(source.id)}
                          >
                            Повторить
                          </Button>
                        </div>
                      )}
                    </>
                  );
                },
              },
              {
                title: "Действия",
                render: (_: unknown, source: KafkaSource) => (
                  <div className={styles.actions}>
                    {actionButtons(source)}
                    {session.has("events.read") && (
                      <Link to={`/events?source_id=${source.id}`}>События</Link>
                    )}
                  </div>
                ),
              },
            ]}
          />
          {!loading && visible.length === 0 && (
            <p>Подходящих источников нет.</p>
          )}
        </section>
      )}
      {selectedId && missing && !loading && (
        <Alert
          type="warning"
          message="Источник не найден или удалён"
          description={<Link to="/sources">Вернуться к списку источников</Link>}
        />
      )}
      {selectedId && loading && !selected && (
        <p role="status">Загрузка карточки источника…</p>
      )}
      {selectedId && selected?.id === selectedId && (
        <section className={styles.page}>
          <section className={styles.tile}>
            {selected.is_archived && (
              <Alert
                type={
                  selected.removal_warning === "retention_gap_confirmed" ||
                  selected.removal_risk_accepted ||
                  linked?.input.drain_warning === "retention_gap_confirmed" ||
                  selected.removal_warning ===
                    "history_completeness_unconfirmed" ||
                  linked?.input.drain_warning === "delivery_outcome_unknown" ||
                  linked?.input.drain_warning ===
                    "retention_gap_and_delivery_unknown"
                    ? "warning"
                    : "info"
                }
                showIcon
                message={`Источник ${sourceState(selected, linked).toLowerCase()}`}
                description={
                  <>
                    {(selected.removal_warning === "retention_gap_confirmed" ||
                      linked?.input.drain_warning ===
                        "retention_gap_confirmed" ||
                      linked?.input.drain_warning ===
                        "retention_gap_and_delivery_unknown") &&
                      "Часть записей утрачена из-за срока хранения в системе приёма. Разрыв истории подтверждён. "}
                    {selected.removal_warning ===
                      "history_completeness_unconfirmed" &&
                      "Прежний канал не удалось достоверно установить. Полнота истории не подтверждена; часть записей могла остаться необработанной. "}
                    {selected.removal_risk_accepted && (
                      <>
                        Полнота принятого остатка не доказана; принятые, но не
                        обработанные записи могли не стать событиями. Решение
                        администратора принято{" "}
                        {selected.removal_risk_accepted_at
                          ? new Date(
                              selected.removal_risk_accepted_at,
                            ).toLocaleString("ru-RU")
                          : "в неизвестное время"}
                        .
                        {selected.removal_risk_accepted_by_user_id &&
                          ` ID администратора: ${selected.removal_risk_accepted_by_user_id}.`}{" "}
                      </>
                    )}
                    {(linked?.input.drain_warning ===
                      "delivery_outcome_unknown" ||
                      linked?.input.drain_warning ===
                        "retention_gap_and_delivery_unknown") &&
                      "Результат одной или нескольких доставок не подтверждён. Часть записей могла остаться необработанной. "}
                    Историческая карточка, события, архив и результаты анализа
                    сохранены.
                    {selected.origin_connection_name &&
                      ` Исходное подключение: ${selected.origin_connection_name}.`}
                    {session.has("events.read") && (
                      <Link to={`/events?source_id=${selected.id}`}>
                        {" "}
                        Открыть события
                      </Link>
                    )}
                  </>
                }
              />
            )}
            {linked?.agent.revoked && (
              <Alert
                type="warning"
                showIcon
                message="Серверный доступ агента отозван"
                description={
                  <>
                    Обработка остатка: {processingState(linked)}. Остановка
                    хоста и локальная очередь не подтверждены.
                    {linked.input.drain_warning ===
                      "delivery_outcome_unknown" &&
                      !linked.input.uncertain_delivery_risk_accepted_at &&
                      " Сервер сверяет результат доставки. Если подтверждение не появится, можно принять риск неполной истории; проверка остальных принятых записей продолжится."}
                    {!!linked.input.uncertain_delivery_risk_accepted_at &&
                      linked.input.state === "draining" &&
                      " Риск неполной истории принят. Завершение удаления ожидает проверки системы приёма."}
                    {linked.agent.deleted &&
                      " Агент удалён из активного списка."}
                  </>
                }
              />
            )}
            {!linked && selected.removal_state && !selected.is_archived && (
              <Alert
                type="info"
                showIcon
                message={sourceState(selected)}
                description={
                  selected.removal_warning === "acl_revocation_failed"
                    ? "Отзыв права записи не подтверждён. Повторите удаление после проверки состояния системы приёма."
                    : selected.removal_warning === "normalizer_unavailable"
                      ? "Обработка остатка остановлена: назначьте совместимый нормализатор для этого источника и повторите удаление."
                      : selected.removal_warning ===
                          "topic_identity_unavailable"
                        ? "Обработка остатка остановлена: проверьте прежний канал включением источника и повторите удаление."
                        : selected.removal_warning ===
                            "identity_history_unknown"
                          ? "Для прежнего канала есть сохранённые записи, но его идентичность неизвестна. Привязка к текущему каналу небезопасна. Полнота принятого остатка не доказана; источник и нормализатор сохранены. Можно явно принять риск и завершить удаление."
                          : "Источник остаётся доступен для обработки ранее принятого остатка."
                }
              />
            )}
            <header className={styles.heading}>
              <div>
                <h2 className={styles.value}>{selected.name}</h2>
                <p>
                  {linked?.input.desired_settings.selector ||
                    (selected.is_archived
                      ? "Исторический источник"
                      : "Сведения о входе недоступны")}
                </p>
              </div>
              <Button onClick={() => select("")}>К списку</Button>
            </header>
            <div className={styles.grid}>
              <div className={styles.tile}>
                <h3>Связанный агент</h3>
                <strong>
                  {linked ? (
                    <Link to={`/agents/${linked.agent.agent_id}`}>
                      {linked.agent.name}
                    </Link>
                  ) : linkReadState === "forbidden" ? (
                    "Нет права чтения агента"
                  ) : linkReadState === "error" ? (
                    "Ошибка чтения связи"
                  ) : legacyReadError ? (
                    "Старое назначение не проверено"
                  ) : legacyLinks[selected.id] ? (
                    "Прежнее назначение Fluent Bit"
                  ) : (
                    "Связь не найдена"
                  )}
                </strong>
              </div>
              <div className={styles.tile}>
                <h3>Нормализатор</h3>
                <strong>{normalizerName(selected.normalizer_id)}</strong>
              </div>
            </div>
            {linked ? (
              <>
                <div className={styles.grid}>
                  <div className={styles.tile}>
                    <h3>
                      Вход{" "}
                      <FieldHelp
                        name="Настройки входа"
                        text="После первого рабочего запуска настройки чтения неизменны, включая паузу. Для другого пути создайте новый вход и источник."
                      />
                    </h3>
                    <strong>{processingState(linked)}</strong>
                    <p>
                      Редакция: {linked.input.applied_revision} /{" "}
                      {linked.input.desired_revision} (применена / желаемая)
                    </p>
                  </div>
                  <div className={styles.tile}>
                    <h3>Команда</h3>
                    <strong>
                      {focused?.command
                        ? commandStates[focused.command.state] ||
                          "Исход неизвестен"
                        : "Нет подтверждения"}
                    </strong>
                    <p>
                      Переход:{" "}
                      {focused?.command?.transition_at
                        ? new Date(
                            focused.command.transition_at,
                          ).toLocaleString("ru-RU")
                        : "неизвестно"}
                    </p>
                  </div>
                  <div className={styles.tile}>
                    <h3>Сигнал хоста</h3>
                    <strong>
                      {focused?.agent.state === "known"
                        ? "Свежий"
                        : focused?.agent.state === "stale"
                          ? "Устарел"
                          : "Нет подтверждения"}
                    </strong>
                    <p>Отсутствие связи не подтверждает остановку.</p>
                  </div>
                </div>
                {canWrite && (
                  <div className={styles.actions}>
                    <Button
                      loading={editLoading}
                      onClick={() => void openEdit()}
                    >
                      Изменить сведения
                    </Button>
                    {actionButtons(selected)}
                  </div>
                )}
              </>
            ) : !selected.is_archived ? (
              <Alert
                type="warning"
                message={
                  linkReadState === "forbidden"
                    ? "Связь с агентом недоступна по правам"
                    : linkReadState === "error"
                      ? "Не удалось прочитать связь с агентом"
                      : "Для этого источника нет управляемого входа"
                }
                description="Состояние хоста и дренирование нельзя подтвердить. Повторите чтение или проверьте права."
              />
            ) : null}
            {!linked && canWrite && !selected.is_archived && (
              <div className={styles.actions}>{actionButtons(selected)}</div>
            )}
          </section>
          {!selected.is_archived && (
            <SourceTelemetryView key={selected.id} sourceId={selected.id} />
          )}
          {!linked &&
            managedSources[selected.id] === false &&
            canWrite &&
            !selected.is_archived &&
            selected.removal_state === "draining" &&
            selected.removal_warning === "normalizer_unavailable" && (
              <section className={styles.tile}>
                <h3>Продолжить удаление: нормализатор</h3>
                {session.has("normalizers.read") ? (
                  <div className={styles.actions}>
                    <Select
                      aria-label="Нормализатор для остатка"
                      className={styles.filter}
                      showSearch
                      filterOption={false}
                      onSearch={setNormalizerSearch}
                      value={normalizerChoice || undefined}
                      onChange={(value) => setNormalizerChoice(value)}
                      options={normalizers.map((item) => ({
                        value: item.id,
                        label: item.name,
                      }))}
                    />
                    <Button
                      loading={pending}
                      disabled={!normalizerChoice}
                      onClick={() =>
                        void run(async () => {
                          await resources.setLegacySourceNormalizer(
                            selected.id,
                            normalizerChoice!,
                          );
                          await resources.deleteLegacySource(selected.id);
                          setNormalizerChoice(null);
                        }, "Нормализатор назначен. Проверьте следующий шаг удаления.")
                      }
                    >
                      Назначить для остатка
                    </Button>
                  </div>
                ) : (
                  <p>Для выбора нормализатора требуется право чтения правил.</p>
                )}
              </section>
            )}
          {!linked &&
            managedSources[selected.id] === false &&
            canWrite &&
            !selected.is_archived &&
            selected.removal_state === "draining" &&
            selected.removal_warning === "topic_identity_unavailable" && (
              <section className={styles.tile}>
                <h3>Продолжить удаление: прежний канал</h3>
                <Button
                  loading={pending}
                  onClick={() =>
                    void run(async () => {
                      await resources.confirmLegacySourceTopic(selected.id);
                      await resources.deleteLegacySource(selected.id);
                    }, "Прежний канал подтверждён. Обработка остатка продолжается.")
                  }
                >
                  Проверить прежний канал
                </Button>
              </section>
            )}
          {!linked &&
            managedSources[selected.id] === false &&
            !selected.is_archived &&
            selected.removal_state === "draining" &&
            selected.removal_warning === "identity_history_unknown" && (
              <section className={styles.tile}>
                <h3>Полнота остатка не доказана</h3>
                <p>
                  Есть сохранённая история, но прежний канал нельзя достоверно
                  отличить от текущего. Принятые системой записи могут ожидать
                  обработки. Источник и нормализатор сохранены.
                </p>
                {canWrite &&
                  !legacyReadError &&
                  !legacyLinks[selected.id] &&
                  selected.removal_unknown_checked_at && (
                    <Button
                      danger
                      onClick={() => {
                        const marker = selected.removal_unknown_checked_at;
                        if (!marker) return;
                        setUnknownOutcome(false);
                        setConfirm({
                          action: "legacy-risk-remove",
                          sourceId: selected.id,
                          label: selected.name,
                          assigned: false,
                          removalMarker: marker,
                        });
                      }}
                    >
                      Принять риск и удалить источник
                    </Button>
                  )}
              </section>
            )}
          {linked &&
            canWrite &&
            linked.agent.revoked &&
            linked.input.state === "draining" &&
            (linked.input.drain_warning === "delivery_outcome_unknown" ||
              linked.input.uncertain_delivery_risk_accepted_at) && (
              <section className={styles.tile}>
                <h3>Результат доставки не подтверждён</h3>
                <p>
                  {linked.input.uncertain_delivery_risk_accepted_at
                    ? "Риск неполной истории принят. Сервер продолжит сверку и проверку остатка перед завершением удаления."
                    : "Проверьте события источника и состояние хоста. Сервер продолжит сверку. Можно принять риск, что эта доставка не подтверждена; остальные принятые записи должны быть обработаны."}
                </p>
                {!linked.input.uncertain_delivery_risk_accepted_at && (
                  <Button
                    danger
                    onClick={() =>
                      openAction(selected, linked.input, "accept-uncertain")
                    }
                  >
                    Принять риск неизвестной доставки
                  </Button>
                )}
              </section>
            )}
          {linked && canWrite && session.has("normalizers.read") && (
            <section className={styles.tile}>
              <h3>
                Назначение нормализатора{" "}
                <FieldHelp
                  name="Смена правила"
                  text="Для смены или удаления правила остановите источник, дождитесь обработки остатка и проверьте состояние агента."
                />
              </h3>
              <div className={styles.actions}>
                <Select
                  aria-label="Свободный нормализатор"
                  className={styles.filter}
                  allowClear
                  showSearch
                  filterOption={false}
                  onSearch={setNormalizerSearch}
                  value={
                    normalizerChoice === null
                      ? selected.normalizer_id || undefined
                      : normalizerChoice || undefined
                  }
                  onChange={(value) => setNormalizerChoice(value || "")}
                  options={normalizers.map((item) => ({
                    value: item.id,
                    label: item.name,
                  }))}
                />
                <Button
                  loading={pending}
                  disabled={
                    !["paused", "paused_with_gap"].includes(linked.input.state)
                  }
                  onClick={changeNormalizer}
                >
                  Сохранить назначение
                </Button>
              </div>
            </section>
          )}
          <SourceDeletion
            key={`delete:${selected.id}`}
            sourceId={selected.id}
            sourceName={selected.name}
          />
        </section>
      )}
      <ManagedSourceWizard
        open={wizardOpen}
        onClose={() => setWizardOpen(false)}
        onCreated={(id) => {
          setWizardOpen(false);
          select(id);
          setNotice(
            "Источник подготовлен. Подтверждение рабочего запуска ожидается от агента.",
          );
        }}
      />
      <Modal
        title="Общие сведения источника"
        open={editOpen}
        onCancel={() => !pending && setEditOpen(false)}
        footer={
          <div className={styles.actions}>
            <Button onClick={() => setEditOpen(false)} disabled={pending}>
              Отмена
            </Button>
            <Button type="primary" loading={pending} onClick={saveEdit}>
              Сохранить
            </Button>
          </div>
        }
      >
        <label>
          Название
          <Input
            value={editName}
            maxLength={120}
            onChange={(event) => setEditName(event.target.value)}
          />
        </label>
        <label>
          Описание
          <Input.TextArea
            value={editDescription}
            maxLength={2000}
            onChange={(event) => setEditDescription(event.target.value)}
          />
        </label>
      </Modal>
      <ConfirmationDialog
        open={confirm !== null}
        pending={pending}
        confirmDisabled={unknownOutcome}
        danger={
          confirm?.action === "remove" ||
          confirm?.action === "legacy-remove" ||
          confirm?.action === "legacy-risk-remove" ||
          confirm?.action === "accept-uncertain"
        }
        title={
          confirm?.action === "accept-uncertain"
            ? "Принять риск неизвестной доставки?"
            : confirm?.action === "legacy-risk-remove"
              ? "Удалить источник с недоказанным остатком?"
              : confirm?.action === "remove" ||
                  confirm?.action === "legacy-remove"
                ? "Удалить источник?"
                : confirm?.action === "stop"
                  ? "Остановить источник?"
                  : "Возобновить источник?"
        }
        message={
          confirm
            ? `«${confirm.label}»: ${
                confirm.action === "accept-uncertain"
                  ? "результат этой доставки не подтверждён. Сервер продолжит сверку и завершит удаление только после обработки остальных принятых записей. Неизвестный пакет может отсутствовать в истории; проверьте события и состояние хоста."
                  : confirm.action === "legacy-risk-remove"
                    ? "полнота принятого остатка не доказана. Принятые, но не обработанные записи могут не стать событиями. Остановите прежний Fluent Bit на хосте. Сохранённые события и результаты анализа останутся."
                    : confirm.action === "legacy-remove"
                      ? confirm.assigned
                        ? "Сначала приложение отзовёт право записи агента в канал и дождётся подтверждения. Затем обработает принятый остаток и сохранит историю."
                        : "Приложение не управляет Fluent Bit на этом хосте. Если он продолжит отправку после удаления источника, новые записи не будут обработаны. Уже принятый остаток система доработает; сохранённая история останется."
                      : confirm.action === "remove" && confirm.revoked
                        ? "сервер обработает подтверждённый остаток и сохранит историю. Состояние хоста и локальной очереди неизвестно; проверьте их отдельно."
                        : confirm.action === "stop"
                          ? "чтение остановится, уже полученные записи будут обработаны до подтверждённой границы."
                          : confirm.action === "remove" &&
                              confirm.input.state === "active"
                            ? "сначала будет запрошена остановка и обработка остатка. После подтверждения паузы повторите удаление; сохранённая история останется."
                            : confirm.action === "remove"
                              ? "доступ агента к этому входу будет снят; сохранённые события, архив и результаты анализа останутся. Другие входы агента продолжат работу."
                              : "чтение продолжится с сохранённой позиции при подтверждении команды агентом."
              }`
            : ""
        }
        confirmText={
          confirm?.action === "accept-uncertain"
            ? "Принять риск"
            : confirm?.action === "legacy-risk-remove"
              ? "Принять риск и удалить"
              : confirm?.action === "remove" ||
                  confirm?.action === "legacy-remove"
                ? "Удалить"
                : confirm?.action === "stop"
                  ? "Остановить"
                  : "Возобновить"
        }
        onCancel={() => {
          setConfirm(null);
          setUnknownOutcome(false);
        }}
        onConfirm={() => {
          if (confirm) act(confirm);
        }}
      >
        {unknownOutcome && (
          <div>
            <Alert
              type="warning"
              message="Результат команды неизвестен"
              description="Перед повтором прочитайте текущее состояние источника."
            />
            <Button
              onClick={() => {
                if (!confirm) return;
                if ("sourceId" in confirm) {
                  void resources
                    .kafkaSource(confirm.sourceId)
                    .then((current) => {
                      const staleRisk =
                        confirm.action === "legacy-risk-remove" &&
                        (current.removal_state !== "draining" ||
                          current.removal_warning !==
                            "identity_history_unknown" ||
                          current.removal_unknown_checked_at !==
                            confirm.removalMarker);
                      setConfirm(
                        current.is_archived || staleRisk ? null : confirm,
                      );
                      if (current.removal_risk_accepted)
                        setNotice("Источник удалён с недоказанным остатком.");
                      setUnknownOutcome(false);
                      void refresh().then(() => {
                        if (staleRisk && !current.removal_risk_accepted)
                          setError(
                            new ApiError(
                              409,
                              "legacy_removal_risk_unavailable",
                            ),
                          );
                      });
                    })
                    .catch(setError);
                  return;
                }
                void managed
                  .input(confirm.input.input_id)
                  .then((current) => {
                    setConfirm(
                      ["active", "paused", "paused_with_gap"].includes(
                        current.state,
                      ) ||
                        (confirm.action === "accept-uncertain" &&
                          current.state === "draining" &&
                          current.drain_warning === "delivery_outcome_unknown")
                        ? { ...confirm, input: current }
                        : null,
                    );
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
