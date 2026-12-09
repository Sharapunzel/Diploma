import { useEffect, useMemo, useRef, useState } from "react";
import { Alert, Button, Input, Modal, Pagination, Select } from "antd";
import { useStores } from "../../app/providers/StoresProvider";
import {
  DiagnosticsApi,
  type ProcessingError,
  type RawPayload,
} from "../../app/api/diagnostics";
import { AppRequestError } from "../../app/ui/AppRequestError";
import styles from "../../shared/ui/IngestLayout.module.css";

const stageOptions = [
  { value: "decode", label: "Чтение записи" },
  { value: "envelope", label: "Проверка данных" },
  { value: "normalization", label: "Применение правила" },
];
const stageLabel = (stage: string) =>
  stageOptions.find((item) => item.value === stage)?.label ?? "Обработка";
const reasonLabels: Record<string, string> = {
  no_variant_matched: "Ни один вариант правила не подошёл к записи.",
  required_mapping_missing: "Правилу не хватило обязательного значения.",
  conversion_failed: "Значение не удалось преобразовать.",
  empty_ecs: "Правило не сформировало событие.",
  normalization_failed: "Правило не смогло обработать запись.",
  payload_too_large:
    "Запись превысила допустимый объём; сохранён только маркер без исходного содержимого.",
};
const time = (value: string) => new Date(value).toLocaleString("ru-RU");
function explanation(item: ProcessingError): string {
  const causes = [
    ...new Set(
      item.diagnostics
        .map((diagnostic) => diagnostic.code)
        .filter((code): code is string => !!code && !!reasonLabels[code]),
    ),
  ];
  const specific = causes.filter((code) => code !== "normalization_failed");
  if (specific.length)
    return specific.map((code) => reasonLabels[code]).join(" ");
  if (causes.length) return reasonLabels[causes[0]];
  return item.stage === "normalization"
    ? "Правило не сформировало результат для этой записи. Проверьте правило и исходные данные."
    : "Запись не прошла этот этап обработки. Проверьте её формат и настройки источника.";
}
function decodeRaw(payload: RawPayload): string {
  try {
    const bytes = Uint8Array.from(atob(payload.data), (char) =>
      char.charCodeAt(0),
    );
    return new TextDecoder("utf-8", { fatal: false }).decode(bytes);
  } catch {
    return "Сохранённое содержимое не удалось показать.";
  }
}

export function SourceErrorsDialog({
  open,
  onClose,
  sourceId,
  sourceName,
  reasons,
  inputWarning,
}: {
  open: boolean;
  onClose: () => void;
  sourceId: string;
  sourceName: string;
  reasons: Record<string, unknown>;
  inputWarning: string | null;
}) {
  const { api, session } = useStores();
  const diagnostics = useMemo(() => new DiagnosticsApi(api), [api]);
  const [query, setQuery] = useState("");
  const [search, setSearch] = useState("");
  const [stage, setStage] = useState<string | undefined>();
  const [reason, setReason] = useState<string | undefined>();
  const [start, setStart] = useState("");
  const [end, setEnd] = useState("");
  const [page, setPage] = useState(1);
  const [items, setItems] = useState<ProcessingError[]>([]);
  const [total, setTotal] = useState(0);
  const [selected, setSelected] = useState<ProcessingError | null>(null);
  const [raw, setRaw] = useState<RawPayload | null>(null);
  const [loading, setLoading] = useState(false);
  const [rawLoading, setRawLoading] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const [rawError, setRawError] = useState<unknown>(null);
  const rawRequest = useRef<AbortController | null>(null);
  useEffect(() => {
    rawRequest.current?.abort();
    rawRequest.current = null;
    setSelected(null);
    setRaw(null);
    setRawError(null);
    setRawLoading(false);
    return () => rawRequest.current?.abort();
  }, [open, sourceId]);
  useEffect(() => {
    if (!open || !session.has("events.read")) return;
    const controller = new AbortController();
    rawRequest.current?.abort();
    rawRequest.current = null;
    setSelected(null);
    setRaw(null);
    setRawLoading(false);
    setLoading(true);
    setError(null);
    void diagnostics
      .errors(
        {
          sourceId,
          type: stage,
          reason,
          q: search.trim(),
          start: start || undefined,
          end: end || undefined,
          offset: (page - 1) * 20,
        },
        controller.signal,
      )
      .then((result) => {
        if (controller.signal.aborted) return;
        setItems(result.items.filter((item) => item.source_id === sourceId));
        setTotal(result.total);
      })
      .catch((issue) => {
        if (!controller.signal.aborted) setError(issue);
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoading(false);
      });
    return () => controller.abort();
  }, [
    open,
    sourceId,
    stage,
    reason,
    search,
    start,
    end,
    page,
    diagnostics,
    session,
  ]);
  const choose = (item: ProcessingError) => {
    rawRequest.current?.abort();
    rawRequest.current = null;
    setSelected(item);
    setRaw(null);
    setRawError(null);
    setRawLoading(false);
  };
  const readRaw = () => {
    if (!selected || !session.has("processing_errors.raw.read")) return;
    rawRequest.current?.abort();
    const controller = new AbortController();
    rawRequest.current = controller;
    setRawLoading(true);
    setRawError(null);
    void diagnostics
      .raw(selected.id, controller.signal)
      .then((value) => {
        if (!controller.signal.aborted) setRaw(value);
      })
      .catch((issue) => {
        if (!controller.signal.aborted) setRawError(issue);
      })
      .finally(() => {
        if (!controller.signal.aborted) setRawLoading(false);
      });
  };
  const changeFilter = (setter: (value: string) => void, value: string) => {
    rawRequest.current?.abort();
    setter(value);
    setPage(1);
    setItems([]);
    setTotal(0);
    setSelected(null);
    setRaw(null);
  };
  return (
    <Modal
      title={`Ошибки обработки: ${sourceName}`}
      open={open}
      onCancel={onClose}
      footer={null}
      width={1000}
      destroyOnHidden
    >
      <div className={styles.modalContent}>
        <p>
          Показаны сохранённые ошибки обработки этого источника. Ошибка правила
          означает отсутствие нормализованного результата для записи; её не
          следует считать отдельной потерей ранее созданного события.
        </p>
        {inputWarning ===
          "Строка длиннее буфера Tail, часть журнала пропущена" && (
          <Alert
            type="warning"
            message="Есть пропуск до сохранения записи"
            description="Слишком длинная строка была пропущена при чтении. Её исходное содержимое и точное число таких строк здесь недоступны."
          />
        )}
        <div className={styles.grid}>
          <Input.Search
            aria-label="Поиск ошибок"
            placeholder="Поиск по коду и сведениям об ошибке"
            value={query}
            maxLength={100}
            onChange={(event) => setQuery(event.target.value)}
            onSearch={(value) => changeFilter(setSearch, value)}
            enterButton="Найти"
          />
          <Select
            aria-label="Этап ошибки"
            allowClear
            placeholder="Все этапы"
            value={stage}
            onChange={(value) => changeFilter(setStage, value)}
            options={stageOptions}
          />
          <Select
            aria-label="Причина ошибки"
            allowClear
            placeholder="Все причины"
            value={reason}
            onChange={(value) => changeFilter(setReason, value)}
            options={[
              ...new Set([
                ...Object.keys(reasonLabels),
                ...Object.keys(reasons),
              ]),
            ]
              .filter((value) => /^[a-z][a-z0-9_]{0,63}$/.test(value))
              .map((value) => ({ value, label: reasonLabels[value] ?? value }))}
          />
          <label className={styles.formField}>
            С начала
            <Input
              aria-label="Начало периода ошибок"
              type="datetime-local"
              value={start}
              onChange={(event) => changeFilter(setStart, event.target.value)}
            />
          </label>
          <label className={styles.formField}>
            До
            <Input
              aria-label="Конец периода ошибок"
              type="datetime-local"
              value={end}
              onChange={(event) => changeFilter(setEnd, event.target.value)}
            />
          </label>
        </div>
        {loading && <p role="status">Загрузка ошибок…</p>}
        {error !== null && <AppRequestError error={error} />}
        {!loading && error === null && (
          <p>
            Найдено записей об ошибках: {total}. Поиск читает сохранённые строки
            сразу и может включать более новые записи, чем число на карточке.
            Фильтры сужают список.
          </p>
        )}
        {!loading && error === null && items.length === 0 && (
          <Alert
            type="info"
            message="Сохранённых ошибок за выбранный период нет"
            description="Если строка была пропущена до создания записи, исходное содержимое здесь отсутствует. Проверьте предупреждения агента и путь чтения."
          />
        )}
        {!loading && error === null && items.length > 0 && (
          <div className={styles.errorList}>
            {items.map((item) => (
              <Button
                key={item.id}
                block
                type={selected?.id === item.id ? "primary" : "default"}
                onClick={() => choose(item)}
              >
                {time(item.backend_processed_at)} · {stageLabel(item.stage)} ·{" "}
                {explanation(item)}
              </Button>
            ))}
          </div>
        )}
        {!loading && error === null && total > 20 && (
          <Pagination
            current={page}
            pageSize={20}
            total={total}
            onChange={(value) => setPage(value)}
            showSizeChanger={false}
          />
        )}
        {selected && (
          <section className={styles.tile} aria-label="Карточка ошибки">
            <h3>Ошибка от {time(selected.backend_processed_at)}</h3>
            <p>
              Этап: {stageLabel(selected.stage)}. {explanation(selected)}
            </p>
            <p>
              Получена системой: {time(selected.backend_received_at)}. Статус:
              результат этого этапа не получен.
            </p>
            {selected.diagnostics.length > 0 && (
              <details>
                <summary>Сведения для проверки правила</summary>
                <pre className={styles.value}>
                  {JSON.stringify(selected.diagnostics, null, 2)}
                </pre>
              </details>
            )}
            {selected.diagnostics.some(
              (item) => item.code === "payload_too_large",
            ) ? (
              <p>
                Исходная длинная строка не сохранена. Доступен только маркер
                ошибки.
              </p>
            ) : session.has("processing_errors.raw.read") ? (
              <>
                <Button loading={rawLoading} onClick={readRaw}>
                  Показать сохранённую исходную запись
                </Button>
                {rawError !== null && (
                  <AppRequestError
                    error={rawError}
                    message="Исходное содержимое недоступно. Запись могла быть пропущена до сохранения; проверьте состояние входа."
                  />
                )}
                {raw &&
                  (raw.original_size > 0 ? (
                    <>
                      <pre className={styles.value}>{decodeRaw(raw)}</pre>
                      {raw.truncated && (
                        <p>Показана только часть сохранённой записи.</p>
                      )}
                    </>
                  ) : (
                    <p>Исходное содержимое не сохранено.</p>
                  ))}
              </>
            ) : (
              <p>Исходное содержимое недоступно по вашим правам.</p>
            )}
          </section>
        )}
      </div>
    </Modal>
  );
}
