import { useEffect, useMemo, useState } from "react";
import { Alert, Button, Select } from "antd";
import { useStores } from "../../app/providers/StoresProvider";
import {
  ManagedApi,
  type Evidence,
  type SourceTelemetry,
  type TelemetrySeries,
} from "../../app/api/managed";
import { AppRequestError } from "../../app/ui/AppRequestError";
import { TelemetryTrend } from "../../widgets/ingest/TelemetryTrend";
import { FieldHelp } from "../../shared/ui/FieldHelp";
import styles from "./IngestPage.module.css";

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
const commandText: Record<string, string> = {
  pending: "Ожидает отправки",
  accepted: "Принята агентом",
  waiting: "Ожидает применения",
  applied: "Применена агентом",
  failed: "Отказано",
  superseded: "Заменена новой командой",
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
}: {
  label: string;
  evidence: Evidence;
  value: unknown;
}) {
  const known =
    evidence.state === "known" &&
    typeof value === "number" &&
    Number.isFinite(value);
  return (
    <div className={styles.tile}>
      <h4>{label}</h4>
      <strong>{known ? number(value) : "неизвестно"}</strong>
      <p>
        {known
          ? "Подтверждено"
          : evidence.state === "stale"
            ? "Сигнал устарел"
            : evidence.state === "error"
              ? "Ошибка"
              : "Нет подтверждения"}
        . Наблюдение: {at(evidence.received_at || evidence.observed_at)}.
      </p>
      {evidence.reason && (
        <p>
          {reasonText[evidence.reason] || "Проверьте состояние этого участка."}
        </p>
      )}
    </div>
  );
}

export function SourceTelemetryView({ sourceId }: { sourceId: string }) {
  const { api } = useStores();
  const managed = useMemo(() => new ManagedApi(api), [api]);
  const [telemetry, setTelemetry] = useState<SourceTelemetry | null>(null);
  const [series, setSeries] = useState<TelemetrySeries | null>(null);
  const [period, setPeriod] = useState<(typeof periods)[number]["value"]>("1h");
  const [error, setError] = useState<unknown>(null);
  const [loading, setLoading] = useState(false);
  const [reload, setReload] = useState(0);
  const selected = periods.find((item) => item.value === period)!;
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
      if (!controller.signal.aborted) setTelemetry(current);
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
        setTelemetry(current);
        setSeries({
          source_id: sourceId,
          granularity: selected.granularity,
          interval_seconds: selected.granularity === "minute" ? 60 : 3600,
          points: all,
          next_cursor: null,
        });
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
  const archived =
    typeof store.archived_copies === "number" ? store.archived_copies : null;
  const available =
    typeof store.unique_available_events === "number"
      ? store.unique_available_events
      : null;
  const archiveShare =
    archived !== null && available !== null && available > 0
      ? Math.min(100, (archived / available) * 100)
      : null;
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
        <Button
          loading={loading}
          onClick={() => setReload((value) => value + 1)}
        >
          Обновить
        </Button>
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
      {telemetry && (
        <>
          <section className={styles.tile}>
            <h3>
              Агент{" "}
              <FieldHelp
                name="Состояние агента"
                text="Свежий отчёт подтверждает работу агента на хосте. Отсутствие связи не означает завершённую остановку."
              />
            </h3>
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
                  Получен: {at(telemetry.agent.received_at)}.{" "}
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
              />
              <Metric
                label="Очередь доставки, байт"
                evidence={agentField("queue_bytes") || telemetry.agent}
                value={evidenceValue("queue_bytes")}
              />
              <div className={styles.tile}>
                <h4>Чтение входа</h4>
                <strong>
                  {telemetry.agent.state === "known" &&
                  agentField("read_state")?.state === "known"
                    ? readText[
                        String(object(evidenceValue("read_state")).status)
                      ] || "Неизвестно"
                    : "Нет свежего подтверждения"}
                </strong>
                <p>
                  Путь или канал:{" "}
                  <span className={styles.value}>
                    {String(evidenceValue("selector") || "неизвестно")}
                  </span>
                </p>
                <p>
                  Последнее продвижение: {at(telemetry.last_read_progress_at)}.
                </p>
              </div>
            </div>
            {files.length ? (
              <div className={styles.tile}>
                <h4>Позиции файлов</h4>
                <ul>
                  {files.map((file, index) => (
                    <li className={styles.value} key={index}>
                      {String(file.path || "Файл")}: позиция{" "}
                      {number(file.offset)}
                    </li>
                  ))}
                </ul>
              </div>
            ) : (
              <p>Файлы и позиции не подтверждены.</p>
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
            <div className={styles.grid}>
              <Metric
                label="Ожидают обработки, записей"
                evidence={pending!}
                value={pending?.value}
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
              />
              <div className={styles.tile}>
                <h4>Команда источника</h4>
                <strong>
                  {telemetry.command
                    ? commandText[telemetry.command.state] || "Исход неизвестен"
                    : "Исход неизвестен"}
                </strong>
                <p>
                  Переход: {at(telemetry.command?.transition_at)}.{" "}
                  {telemetry.command?.reason &&
                    (reasonText[telemetry.command.reason] ||
                      "Проверьте состояние команды.")}
                </p>
              </div>
              <div className={styles.tile}>
                <h4>Редакция агента</h4>
                <strong>
                  {telemetry.applied_agent_revision} /{" "}
                  {telemetry.desired_agent_revision}
                </strong>
                <p>Применённая / желаемая</p>
              </div>
              <div className={styles.tile}>
                <h4>Редакция входа</h4>
                <strong>
                  {telemetry.applied_input_revision} /{" "}
                  {telemetry.desired_input_revision}
                </strong>
                <p>Применённая / желаемая</p>
              </div>
            </div>
          </section>
          <TelemetryTrend
            title="Остаток обработки"
            unit="записей"
            points={seriesPoints}
            granularity={selected.granularity}
            extract={(point) => {
              const item = metric(point, "pending", "pending_end");
              return item?.state === "known" && typeof item.value === "number"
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
          <section className={styles.tile}>
            <h3>Ошибки обработки</h3>
            <div className={styles.grid}>
              <Metric
                label="Записи с ошибкой обработки, шт."
                evidence={processing!}
                value={totals.failed}
              />
              <Metric
                label="Ошибки правила, шт."
                evidence={processing!}
                value={
                  counts.reasons && typeof counts.reasons === "object"
                    ? [
                        "no_variant_matched",
                        "required_mapping_missing",
                        "conversion_failed",
                        "empty_ecs",
                        "normalization_failed",
                      ].reduce((sum, reason) => {
                        const value = object(counts.reasons)[reason];
                        return sum + (typeof value === "number" ? value : 0);
                      }, 0)
                    : null
                }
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
              />
              <Metric
                label="Горячие копии"
                evidence={storage!}
                value={store.hot_copies}
              />
              <Metric
                label="Архивированные события"
                evidence={storage!}
                value={store.archived_copies}
              />
              <Metric
                label="Ещё не архивировано"
                evidence={storage!}
                value={store.unarchived_events}
              />
              <Metric
                label="Доля в архиве, %"
                evidence={storage!}
                value={
                  archiveShare === null
                    ? null
                    : Math.round(archiveShare * 10) / 10
                }
              />
              <Metric
                label="Байты файлов архива"
                evidence={storage!}
                value={store.archive_file_bytes}
              />
              <Metric
                label="Оценка байтов вне архива"
                evidence={storage!}
                value={store.unarchived_logical_bytes_estimate}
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
          <section className={styles.tile}>
            <h3>История на момент запуска</h3>
            {telemetry.history.applicability === "not_applicable" ? (
              <p>Для этого вида входа исходная файловая история неприменима.</p>
            ) : (
              <>
                <strong>
                  {(
                    {
                      waiting: "Ожидает начала",
                      processing: "Обрабатывается",
                      complete: "Обработка завершена",
                      unconfirmed: "Полнота не подтверждена",
                    } as Record<string, string>
                  )[telemetry.history.code || ""] || "Неизвестно"}
                </strong>
                <p>
                  {telemetry.history.reason
                    ? reasonText[telemetry.history.reason] ||
                      "Причина требует проверки."
                    : "Состояние относится только к файлам, доступным при первом запуске."}
                </p>
                {telemetry.history.files.map((file) => (
                  <p className={styles.value} key={file.path}>
                    {file.path}: прочитано {number(file.read_offset)} из{" "}
                    {number(file.initial_size)} байт; доставлено до{" "}
                    {number(file.confirmed_delivery_offset)}, обработано до{" "}
                    {number(file.processed_offset)}.
                  </p>
                ))}
              </>
            )}
          </section>
        </>
      )}
    </section>
  );
}
