import { useEffect, useMemo, useRef, useState } from "react";
import { Alert, Select } from "antd";
import { Link } from "react-router-dom";
import { useStores } from "../../app/providers/StoresProvider";
import {
  ManagedApi,
  type Evidence,
  type SourceTelemetry,
  type SourceLiveUpdate,
  type TelemetrySeries,
} from "../../app/api/managed";
import { AppRequestError } from "../../app/ui/AppRequestError";
import { ApiError } from "../../app/api/client";
import { TelemetryTrend } from "../../widgets/ingest/TelemetryTrend";
import { FieldHelp } from "../../shared/ui/FieldHelp";
import { SourceErrorsDialog } from "./SourceErrorsDialog";
import styles from "../../shared/ui/IngestLayout.module.css";

const periods = [
  { value: "1h", label: "Час", hours: 1, granularity: "minute" },
  { value: "24h", label: "Сутки", hours: 24, granularity: "minute" },
  { value: "7d", label: "7 суток", hours: 168, granularity: "minute" },
  { value: "30d", label: "30 суток", hours: 720, granularity: "hour" },
  { value: "90d", label: "90 суток", hours: 2160, granularity: "hour" },
] as const;
const tailSkipWarning = "Строка длиннее буфера Tail, часть журнала пропущена";
const reasonText: Record<string, string> = {
  agent_report_stale: "Сигнал агента устарел.",
  system_position_unavailable: "Позиция обработки неизвестна.",
  system_position_stale: "Позиция обработки давно не измерялась.",
  processing_gap: "Есть разрыв в подтверждённой обработке.",
  drain_boundary_missing: "Граница дренирования неизвестна.",
  result_baseline_incomplete: "Исходные счётчики ещё собираются.",
  legacy_deletion_baseline_unknown:
    "Для старого источника объём истории нельзя подтвердить.",
  no_matching_files: "Исходные файлы не найдены.",
  initial_result_missing:
    "Часть исходных записей не получила долговечного результата.",
  reading_initial_files: "Агент продолжает читать исходные файлы.",
  read_position_unknown: "Продвижение чтения неизвестно.",
  initial_read_incomplete: "Исходная часть прочитана не полностью.",
};
const readText: Record<string, string> = {
  reading: "Читает",
  paused: "Приостановлено",
  stopped: "Остановлено",
  failed: "Ошибка чтения",
};
const at = (value: string | null | undefined) =>
  value ? new Date(value).toLocaleString("ru-RU") : "неизвестно";
const number = (value: unknown) =>
  typeof value === "number" && Number.isFinite(value)
    ? value.toLocaleString("ru-RU")
    : "неизвестно";
const field = (value: unknown): Evidence | null =>
  value && typeof value === "object" && "state" in value
    ? (value as Evidence)
    : null;
const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};

function Metric({
  label,
  evidence,
  value,
  help,
}: {
  label: string;
  evidence: Evidence;
  value: unknown;
  help: string;
}) {
  const known =
    evidence.state === "known" &&
    typeof value === "number" &&
    Number.isFinite(value);
  return (
    <div className={styles.tile}>
      <h4>
        {label} <FieldHelp name={label} text={help} />
      </h4>
      <strong>{known ? number(value) : "неизвестно"}</strong>
      <p>
        {known
          ? "Подтверждено"
          : evidence.state === "stale"
            ? "Сигнал устарел"
            : evidence.state === "error"
              ? "Ошибка"
              : "Нет подтверждения"}
        . Наблюдение: {at(evidence.observed_at)}. Получено:{" "}
        {at(evidence.received_at)}.
      </p>
      {evidence.reason && (
        <p>
          {reasonText[evidence.reason] || "Проверьте состояние этого участка."}
        </p>
      )}
    </div>
  );
}

function mergePoints(
  previous: Record<string, unknown>[],
  incoming: Record<string, unknown>[],
  earliest: number,
): Record<string, unknown>[] {
  const keyed = new Map<string, Record<string, unknown>>();
  for (const point of [...previous, ...incoming]) {
    const key = String(point.at ?? "");
    const time = Date.parse(key);
    if (Number.isFinite(time) && time >= earliest) keyed.set(key, point);
  }
  return [...keyed.entries()]
    .sort(([left], [right]) => Date.parse(left) - Date.parse(right))
    .map(([, point]) => point);
}

export function SourceTelemetryView({
  sourceId,
  sourceName,
  agentName,
  agentId,
  normalizerName,
  onSnapshot,
  onGone,
}: {
  sourceId: string;
  sourceName: string;
  agentName?: string;
  agentId?: string;
  normalizerName?: string;
  onSnapshot?: (value: SourceTelemetry) => void;
  onGone?: () => void;
}) {
  const { api, session } = useStores();
  const managed = useMemo(() => new ManagedApi(api), [api]);
  const [telemetry, setTelemetry] = useState<SourceTelemetry | null>(null);
  const [series, setSeries] = useState<TelemetrySeries | null>(null);
  const [period, setPeriod] = useState<(typeof periods)[number]["value"]>("1h");
  const [error, setError] = useState<unknown>(null);
  const [loading, setLoading] = useState(false);
  const [reload, setReload] = useState(0);
  const [connected, setConnected] = useState(false);
  const [streamStarted, setStreamStarted] = useState(false);
  const [gone, setGone] = useState(false);
  const [accessLost, setAccessLost] = useState(false);
  const [errorsOpen, setErrorsOpen] = useState(false);
  const snapshotCallback = useRef(onSnapshot);
  snapshotCallback.current = onSnapshot;
  const goneCallback = useRef(onGone);
  goneCallback.current = onGone;
  const selected = periods.find((item) => item.value === period)!;
  useEffect(() => {
    if (gone || accessLost) return;
    setConnected(false);
    setStreamStarted(false);
    const stream = new EventSource(managed.sourceStreamUrl(sourceId));
    const update = (event: Event) => {
      try {
        const next = JSON.parse(
          (event as MessageEvent).data,
        ) as SourceLiveUpdate;
        if (next.telemetry.source_id !== sourceId) return;
        setStreamStarted(true);
        setConnected(true);
        setTelemetry(next.telemetry);
        snapshotCallback.current?.(next.telemetry);
        const point =
          selected.granularity === "minute"
            ? next.minute_point
            : next.hour_point;
        if (!point) return;
        setSeries((current) =>
          current &&
          current.source_id === sourceId &&
          current.granularity === selected.granularity
            ? {
                ...current,
                points: mergePoints(
                  current.points,
                  [point],
                  Date.now() - selected.hours * 3_600_000,
                ),
              }
            : current,
        );
      } catch {
        setConnected(false);
      }
    };
    stream.addEventListener("update", update);
    stream.addEventListener("unavailable", () => {
      setStreamStarted(true);
      setConnected(false);
    });
    stream.addEventListener("gone", () => {
      setConnected(false);
      setGone(true);
      stream.close();
      goneCallback.current?.();
    });
    stream.addEventListener("access_lost", () => {
      setConnected(false);
      setAccessLost(true);
      setError(new ApiError(403, "forbidden"));
      stream.close();
      void session.refresh();
    });
    stream.onerror = () => {
      setStreamStarted(true);
      setConnected(false);
    };
    return () => {
      stream.removeEventListener("update", update);
      stream.onerror = null;
      stream.close();
    };
  }, [
    sourceId,
    managed,
    selected.granularity,
    selected.hours,
    session,
    gone,
    accessLost,
  ]);
  useEffect(() => {
    const controller = new AbortController();
    setTelemetry(null);
    setSeries(null);
    setError(null);
    setLoading(true);
    const load = async () => {
      const current = await managed.sourceTelemetry(
        sourceId,
        controller.signal,
      );
      if (!controller.signal.aborted)
        setTelemetry((previous) => previous ?? current);
      const end = new Date();
      const start = new Date(end.getTime() - selected.hours * 3_600_000);
      const all: Record<string, unknown>[] = [];
      const step =
        selected.granularity === "minute"
          ? 24 * 3_600_000
          : selected.hours * 3_600_000;
      for (let from = start.getTime(); from < end.getTime(); from += step) {
        const to = Math.min(end.getTime(), from + step);
        let after: string | undefined;
        const interval = selected.granularity === "minute" ? 60_000 : 3_600_000;
        const maxPages = Math.ceil((to - from) / interval / 500) + 1;
        for (let page = 0; page < maxPages; page++) {
          const next = await managed.series(
            sourceId,
            new Date(from).toISOString(),
            new Date(to).toISOString(),
            selected.granularity,
            after,
            controller.signal,
          );
          all.push(...next.points);
          if (!next.next_cursor) {
            after = undefined;
            break;
          }
          if (next.next_cursor === after)
            throw new Error(
              "История телеметрии не продвигается. Повторите чтение.",
            );
          after = next.next_cursor;
        }
        if (after)
          throw new Error("История телеметрии неполная. Повторите чтение.");
      }
      if (!controller.signal.aborted) {
        setSeries((previous) => ({
          source_id: sourceId,
          granularity: selected.granularity,
          interval_seconds: selected.granularity === "minute" ? 60 : 3600,
          points: mergePoints(
            all,
            previous?.source_id === sourceId &&
              previous.granularity === selected.granularity
              ? previous.points
              : [],
            start.getTime(),
          ),
          next_cursor: null,
        }));
      }
    };
    void load()
      .catch((issue) => {
        if (!controller.signal.aborted) setError(issue);
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoading(false);
      });
    return () => controller.abort();
  }, [sourceId, period, managed, selected.hours, selected.granularity, reload]);
  const agent = object(telemetry?.agent.value);
  const pending = telemetry?.pending;
  const processing = telemetry?.processing;
  const storage = telemetry?.storage;
  const counts = object(processing?.value);
  const totals = object(counts.totals);
  const store = object(storage?.value);
  const agentField = (name: string) => field(agent[name]);
  const evidenceValue = (name: string) => agentField(name)?.value;
  const read = object(evidenceValue("read_boundary"));
  const files = Array.isArray(read.files)
    ? (read.files as Record<string, unknown>[])
    : [];
  const seriesPoints = series?.points || [];
  const metric = (
    point: Record<string, unknown>,
    minuteKey: string,
    hourKey: string,
  ) => field(point[series?.granularity === "minute" ? minuteKey : hourKey]);
  return (
    <section className={styles.page} aria-label="Показатели источника">
      <div className={styles.actions}>
        <Select
          aria-label="Период телеметрии"
          value={period}
          onChange={setPeriod}
          options={periods.map((item) => ({
            value: item.value,
            label: item.label,
          }))}
        />
        <span role="status">
          {gone
            ? "Источник больше не доступен"
            : accessLost
              ? "Доступ к источнику утрачен"
              : connected
                ? "Поступают обновления"
                : streamStarted
                  ? "Связь с показателями потеряна; выполняется восстановление"
                  : "Подключение к показателям…"}
        </span>
        <span>
          Минутные измерения хранятся до 7 суток, часовые — до 90 суток.
        </span>
      </div>
      {loading && <p aria-live="polite">Загрузка измерений…</p>}
      {error !== null && (
        <AppRequestError
          error={error}
          onRetry={() => setReload((value) => value + 1)}
        />
      )}
      {telemetry && !gone && !accessLost && (
        <>
          <section className={styles.tile}>
            <h3>
              Агент{" "}
              <FieldHelp
                name="Состояние агента"
                text="Свежий отчёт подтверждает работу агента на хосте. Отсутствие связи не означает завершённую остановку."
              />
            </h3>
            {agentName && (
              <p>
                Агент:{" "}
                {agentId ? (
                  <Link to={`/agents/${agentId}`}>{agentName}</Link>
                ) : (
                  agentName
                )}
                .
              </p>
            )}
            <div className={styles.grid}>
              <div className={styles.tile}>
                <h4>Сигнал</h4>
                <strong>
                  {telemetry.agent.state === "known"
                    ? "Свежий"
                    : telemetry.agent.state === "stale"
                      ? "Устарел"
                      : "Неизвестен"}
                </strong>
                <p>
                  Наблюдение: {at(telemetry.agent.observed_at)}. Получен:{" "}
                  {at(telemetry.agent.received_at)}.{" "}
                  {telemetry.agent.reason &&
                    (reasonText[telemetry.agent.reason] || "Проверьте агента.")}
                </p>
              </div>
              <Metric
                label="Работа процесса, секунд"
                evidence={
                  agentField("process_uptime_seconds") || telemetry.agent
                }
                value={evidenceValue("process_uptime_seconds")}
                help="Время работы процесса агента по последнему отчёту хоста. Между отчётами число не увеличивается."
              />
              <Metric
                label="Очередь доставки, байт"
                evidence={agentField("queue_bytes") || telemetry.agent}
                value={evidenceValue("queue_bytes")}
                help="Объём локальной очереди, сообщённый агентом. Неизвестное значение не означает пустую очередь."
              />
            </div>
            <div className={styles.statusBlock}>
              <p>
                <strong>
                  {telemetry.agent.state === "known" &&
                  agentField("read_state")?.state === "known"
                    ? readText[
                        String(object(evidenceValue("read_state")).status)
                      ] || "Состояние чтения неизвестно"
                    : "Чтение не подтверждено свежим отчётом"}
                </strong>
                . Путь или канал:{" "}
                <span className={styles.value}>
                  {String(evidenceValue("selector") || "неизвестно")}
                </span>
                .
              </p>
              <p>
                Позиция чтения{" "}
                <FieldHelp
                  name="Позиция чтения"
                  text="Последняя позиция, сообщённая агентом для файла. Между отчётами положение не обновляется; неизвестная позиция не означает начало файла."
                />
                :{" "}
                {files.length
                  ? files
                      .map(
                        (file) =>
                          `${String(file.path || "Файл")}: ${number(file.offset)} байт`,
                      )
                      .join("; ")
                  : "неизвестно"}
                . Последнее продвижение: {at(telemetry.last_read_progress_at)}.
                Отчёт получен: {at(telemetry.agent.received_at)}.
              </p>
            </div>
            {telemetry.history.applicability === "applicable" &&
              telemetry.history.code !== "complete" && (
                <Alert
                  type="info"
                  message="История на момент запуска ещё не подтверждена полностью"
                  description={
                    telemetry.history.reason
                      ? reasonText[telemetry.history.reason] ||
                        "Проверьте обработку доступных при запуске записей."
                      : "Чтение и обработка доступных при запуске записей могут продолжаться."
                  }
                />
              )}
            {telemetry.input_warning && (
              <Alert
                type="warning"
                message={
                  telemetry.input_warning === tailSkipWarning
                    ? "Часть журнала могла быть пропущена"
                    : "Предупреждение чтения"
                }
                description={
                  telemetry.input_warning === tailSkipWarning
                    ? "Строка длиннее буфера чтения; проверьте источник."
                    : "Проверьте состояние чтения источника."
                }
              />
            )}
            {telemetry.drain_warning && (
              <Alert
                type="warning"
                message="Дренирование не подтверждено"
                description="Проверьте связь и состояние источника."
              />
            )}
          </section>
          <section className={styles.tile}>
            <h3>
              Система{" "}
              <FieldHelp
                name="Показатели обработки"
                text="Остаток измеряется отдельно от результатов обработки. Пауза или отсутствие связи не превращают неизвестное значение в ноль."
              />
            </h3>
            {normalizerName && <p>Нормализатор: {normalizerName}.</p>}
            <div className={styles.grid}>
              <Metric
                label="Ожидают обработки, записей"
                evidence={pending!}
                value={pending?.value}
                help="Принятые системой записи, для которых ещё нет долговечного результата. Измеряется сервером и может обновляться отдельно от отчёта агента."
              />
              <Metric
                label="Обработано всего"
                evidence={processing!}
                value={
                  Object.keys(totals).length
                    ? Object.values(totals).reduce<number>(
                        (sum, value) =>
                          sum + (typeof value === "number" ? value : 0),
                        0,
                      )
                    : null
                }
                help="Накопленные долговечные результаты обработки этого источника по последнему серверному измерению."
              />
              <div className={styles.tile}>
                <h4>
                  Отклонённые записи{" "}
                  <FieldHelp
                    name="Ошибки обработки"
                    text="Число записей с ошибкой по последнему измерению системы. Поиск может уже содержать новые ошибки и сужаться фильтрами. Ошибка правила не означает потерю ранее сохранённого события."
                  />
                </h4>
                <button
                  type="button"
                  className={styles.metricButton}
                  onClick={() => setErrorsOpen(true)}
                  disabled={!session.has("events.read")}
                  aria-label="Открыть ошибки обработки этого источника"
                >
                  <strong>
                    {processing?.state === "known"
                      ? number(totals.failed)
                      : "неизвестно"}
                  </strong>
                  <span>
                    Измерено:{" "}
                    {at(processing?.observed_at || processing?.received_at)}.
                    Открыть причины.
                  </span>
                </button>
              </div>
            </div>
            <div className={styles.grid}>
              <TelemetryTrend
                title="Остаток обработки"
                unit="записей"
                points={seriesPoints}
                granularity={selected.granularity}
                extract={(point) => {
                  const item = metric(point, "pending", "pending_end");
                  return item?.state === "known" &&
                    typeof item.value === "number"
                    ? item.value
                    : null;
                }}
              />
              <TelemetryTrend
                title="Динамика обработки"
                unit={
                  selected.granularity === "minute"
                    ? "записей за минуту"
                    : "записей за час"
                }
                points={seriesPoints}
                granularity={selected.granularity}
                extract={(point) => {
                  const values = object(
                    point[
                      selected.granularity === "minute" ? "delta" : "processed"
                    ],
                  );
                  return Object.keys(values).length
                    ? Object.values(values).reduce<number>(
                        (sum, value) =>
                          sum + (typeof value === "number" ? value : 0),
                        0,
                      )
                    : null;
                }}
              />
            </div>
          </section>
          <section className={styles.tile}>
            <h3>Хранилище</h3>
            <div className={styles.grid}>
              <Metric
                label="Доступные события"
                evidence={storage!}
                value={store.unique_available_events}
                help="Уникальные события, доступные в рабочей и архивной истории по последнему измерению."
              />
              <Metric
                label="Горячие копии"
                evidence={storage!}
                value={store.hot_copies}
                help="Копии событий в рабочем хранилище по последнему измерению."
              />
              <Metric
                label="Архивированные события"
                evidence={storage!}
                value={store.archived_copies}
                help="События, имеющие архивную копию по последнему измерению."
              />
              <Metric
                label="Ещё не архивировано"
                evidence={storage!}
                value={store.unarchived_events}
                help="События без архивной копии по последнему измерению; неизвестное значение не равно нулю."
              />
            </div>
            <div className={styles.grid}>
              <TelemetryTrend
                title="Объём архива"
                unit="байт"
                points={seriesPoints}
                granularity={selected.granularity}
                extract={(point) => {
                  const item = metric(point, "storage", "storage_end");
                  const value = object(item?.value).archive_file_bytes;
                  return item?.state === "known" && typeof value === "number"
                    ? value
                    : null;
                }}
              />
              <TelemetryTrend
                title="Ещё не архивировано"
                unit="событий"
                points={seriesPoints}
                granularity={selected.granularity}
                extract={(point) => {
                  const item = metric(point, "storage", "storage_end");
                  const value = object(item?.value).unarchived_events;
                  return item?.state === "known" && typeof value === "number"
                    ? value
                    : null;
                }}
              />
              <TelemetryTrend
                title="Доля в архиве"
                unit="%"
                points={seriesPoints}
                granularity={selected.granularity}
                extract={(point) => {
                  const item = metric(point, "storage", "storage_end");
                  const value = object(item?.value);
                  return item?.state === "known" &&
                    typeof value.archived_copies === "number" &&
                    typeof value.unique_available_events === "number" &&
                    value.unique_available_events > 0
                    ? Math.min(
                        100,
                        (value.archived_copies /
                          value.unique_available_events) *
                          100,
                      )
                    : null;
                }}
              />
            </div>
            <p>
              Доля рассчитана по числу доступных уникальных событий и архивных
              копий. При нуле доступных событий доля неизвестна. Сжатие:{" "}
              {storage?.state === "known"
                ? number(store.compression_ratio)
                : "неизвестно"}
              . Последнее подтверждение копирования:{" "}
              {at(store.last_archive_progress_at as string)}.
            </p>
            {Boolean(store.archive_error_reason) && (
              <Alert
                type="error"
                message="Ошибка архивирования"
                description="Проверьте доступность хранилища и повторите обновление."
              />
            )}
          </section>
          <SourceErrorsDialog
            open={errorsOpen}
            onClose={() => setErrorsOpen(false)}
            sourceId={sourceId}
            sourceName={sourceName}
            reasons={object(counts.reasons)}
            inputWarning={telemetry.input_warning}
          />
        </>
      )}
    </section>
  );
}
