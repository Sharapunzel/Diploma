import { useEffect, useState } from "react";
import { Input, Pagination, Select } from "antd";
import type { AggregatesApi, SourceField } from "../../app/api/aggregates";
import { AggregateError } from "./AggregateError";
import { FieldLabel } from "./AggregateHelp";
import styles from "./Aggregates.module.css";

export function EntityFieldPicker({
  api,
  source,
  value,
  disabled,
  onChange,
}: {
  api: AggregatesApi;
  source: string;
  value: string;
  disabled: boolean;
  onChange: (value: string) => void;
}) {
  const [query, setQuery] = useState("");
  const [offset, setOffset] = useState(0);
  const [fields, setFields] = useState<SourceField[]>([]);
  const [total, setTotal] = useState(0);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const [retry, setRetry] = useState(0);
  useEffect(() => {
    const controller = new AbortController();
    setFields([]);
    setTotal(0);
    setError(null);
    if (!source) {
      setLoading(false);
      return () => controller.abort();
    }
    setLoading(true);
    const timer = setTimeout(() => {
      void api
        .fieldCatalog(source, query, offset, controller.signal, 50)
        .then((page) => {
          if (!controller.signal.aborted) {
            setFields(page.items);
            setTotal(page.total);
          }
        })
        .catch((cause) => {
          if (!controller.signal.aborted) setError(cause);
        })
        .finally(() => {
          if (!controller.signal.aborted) setLoading(false);
        });
    }, 200);
    return () => {
      clearTimeout(timer);
      controller.abort();
    };
  }, [api, source, query, offset, retry]);
  const eligible = (field: SourceField) => field.supported && !field.is_array;
  return (
    <div className={styles.field}>
      <FieldLabel
        required
        help="Одно ECS-поле собственного источника. Строки, числа и boolean различаются как разные значения. Отсутствие, массив и объект исключаются с диагностикой."
      >
        Поле группировки сущностей
      </FieldLabel>
      <Input
        aria-label="Поиск поля группировки"
        placeholder="Поиск по имени ECS-поля"
        value={query}
        disabled={disabled || !source}
        onChange={(event) => {
          setQuery(event.target.value);
          setOffset(0);
        }}
      />
      <Select
        aria-label="Поле группировки сущностей"
        className={styles.fullWidth}
        value={value || undefined}
        disabled={disabled || !source || loading || error !== null}
        loading={loading}
        placeholder="Выберите одиночное поле"
        onChange={onChange}
        options={[
          ...(value && !fields.some((field) => field.name === value)
            ? [{ value, label: `${value} (вне текущей страницы каталога)` }]
            : []),
          ...fields.map((field) => ({
            value: field.name,
            label: `${field.name} · ${field.type}${field.is_array ? "[]" : ""} · ${field.description || "Без описания"}${eligible(field) ? "" : ` — ${field.reason || "непригодно для группировки"}`}`,
            disabled: !eligible(field),
          })),
        ]}
        notFoundContent={
          loading
            ? "Загрузка…"
            : error
              ? "Каталог недоступен"
              : "Поля не найдены"
        }
      />
      {error !== null && (
        <AggregateError error={error} onRetry={() => setRetry((x) => x + 1)} />
      )}
      {source && !error && (
        <p className={styles.notice} role="status">
          {loading ? (
            <>
              <span>Обновляем каталог полей…</span> При первом открытии
              проверяем всю историю источника.
            </>
          ) : (
            `Найдено полей — ${total}. Страница ${offset / 50 + 1}.`
          )}
        </p>
      )}
      {total > 50 && (
        <Pagination
          current={offset / 50 + 1}
          pageSize={50}
          total={total}
          showSizeChanger={false}
          onChange={(page) => setOffset((page - 1) * 50)}
        />
      )}
    </div>
  );
}
