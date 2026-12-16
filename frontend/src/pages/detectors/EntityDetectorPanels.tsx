import { useEffect, useMemo, useState } from "react";
import { Alert, Button, Empty, Input, Pagination, Table, Tag } from "antd";
import type { ColumnsType } from "antd/es/table";
import { observer } from "mobx-react-lite";
import type {
  DetectorCard,
  EntityNorm,
  EntityPage,
  EntityStatus,
  HistoryRange,
} from "../../app/api/detectors";
import { displayTime } from "../../features/aggregates/time";
import type {
  DetectorWorkspace,
  DraftStore,
} from "../../features/detectors/Workspace";
import { FieldHelp } from "../../shared/ui/FieldHelp";
import { entityLabel } from "../../shared/format/entityValue";
import management from "./DetectorManagement.module.css";
import styles from "./EntityDetectorPanels.module.css";

const statusLabels: Record<string, string> = {
  learning: "Собирает личную историю",
  ready: "Личная норма готова; остаётся под наблюдением",
  candidate: "Есть кандидаты для общей модели",
  selected: "Входит в начальное обучение модели",
  insufficient_candidates: "Не хватает кандидатов для равной доли",
  budget_excluded: "Не вошла в когорту из-за бюджета",
};
const reasonLabels: Record<string, string> = {
  insufficient_candidates:
    "Не хватает последующих пригодных точек для равной доли в первоначальном обучении.",
  insufficient_model_inputs:
    "Недостаточно сбалансированных входов для готовности общей модели.",
  budget_excluded:
    "Лимит первоначального набора достигнут; сущность остаётся под наблюдением.",
  history_gap:
    "В личной истории есть разрыв; проверьте настройку разрешения разрывов.",
};
function reasonText(reason: string | null) {
  if (!reason) return null;
  if (reason.startsWith("quality:"))
    return "Точка исключена из-за качества признака.";
  return (
    reasonLabels[reason] ?? "Причина неучастия указана в диагностике детектора."
  );
}
function outcomeReasonText(reason: string | null | undefined) {
  if (!reason) return null;
  return reasonText(reason) ===
    "Причина неучастия указана в диагностике детектора."
    ? `Код причины: ${reason}`
    : reasonText(reason);
}
function valueText(entity: EntityStatus) {
  return entityLabel(entity.value_json, entity.value_type);
}

function PhaseTrack({
  name,
  ranges,
  zone,
}: {
  name: string;
  ranges: HistoryRange[];
  zone: string;
}) {
  const grouped = useMemo(() => {
    if (ranges.length <= 96)
      return ranges.map((range) => ({ ...range, count: 1 }));
    const size = Math.ceil(ranges.length / 96);
    const result = [];
    for (let i = 0; i < ranges.length; i += size) {
      const end = Math.min(ranges.length, i + size);
      result.push({
        start_utc: ranges[i].start_utc,
        end_utc: ranges[end - 1].end_utc,
        count: end - i,
      });
    }
    return result;
  }, [ranges]);
  const first = ranges.length ? Date.parse(ranges[0].start_utc) : 0;
  const last = ranges.length
    ? Date.parse(ranges[ranges.length - 1].end_utc)
    : 0;
  const span = Math.max(1, last - first);
  return (
    <div className={styles.phase} role="group" aria-label={name}>
      <strong>{name}</strong>
      {ranges.length ? (
        <>
          <div className={styles.phaseLine}>
            {grouped.map((range, index) => (
              <span
                key={`${range.start_utc}:${index}`}
                style={{
                  left: `${((Date.parse(range.start_utc) - first) / span) * 100}%`,
                  width: `${Math.max(0.5, ((Date.parse(range.end_utc) - Date.parse(range.start_utc)) / span) * 100)}%`,
                }}
                title={`${displayTime(range.start_utc, zone)} — ${displayTime(range.end_utc, zone)}${range.count > 1 ? ` · ${range.count} окон` : ""}`}
              />
            ))}
          </div>
          <small>
            {ranges.length.toLocaleString("ru-RU")} окон ·{" "}
            {displayTime(ranges[0].start_utc, zone)} —{" "}
            {displayTime(ranges[ranges.length - 1].end_utc, zone)}
          </small>
          {grouped.length < ranges.length && (
            <small>
              Плотные окна объединены на рисунке; количество и крайние границы
              указаны.
            </small>
          )}
        </>
      ) : (
        <small>Пригодных окон этой фазы нет.</small>
      )}
    </div>
  );
}

export const EntityHistoryPanel = observer(
  ({ draft, zone }: { draft: DraftStore; zone: string }) => {
    const history = draft.currentHistory?.entity_history;
    const item =
      history?.page.items.find(
        (row) => row.entity_key === draft.selectedEntityKey,
      ) ?? null;
    const columns: ColumnsType<EntityStatus> = [
      {
        title: "Сущность",
        key: "entity",
        render: (_, row) => (
          <button
            type="button"
            className={styles.entityButton}
            onClick={() => draft.selectEntity(row.entity_key)}
            aria-pressed={draft.selectedEntityKey === row.entity_key}
          >
            {valueText(row)}
          </button>
        ),
      },
      {
        title: "Личная история",
        key: "history",
        render: (_, row) => `Собрано ${row.n} из ${row.k}`,
      },
      {
        title: "Кандидаты / выборка",
        key: "inputs",
        render: (_, row) => `${row.candidates} / ${row.selected}`,
      },
      {
        title: "Доля",
        key: "share",
        render: (_, row) =>
          `${(row.share * 100).toLocaleString("ru-RU", { maximumFractionDigits: 2 })}%`,
      },
      {
        title: "Состояние",
        key: "status",
        render: (_, row) => (
          <div>
            <span>{statusLabels[row.status] ?? "Состояние уточняется"}</span>
            {reasonText(row.reason) && (
              <small className={styles.reason}>{reasonText(row.reason)}</small>
            )}
          </div>
        ),
      },
    ];
    return (
      <section className={styles.panel} aria-labelledby="entity-history-title">
        <h4 id="entity-history-title">Сущности в истории прогрева</h4>
        {!history ? (
          <p>
            Выберите агрегат и K, чтобы увидеть личный прогрев и вклад в общую
            модель.
          </p>
        ) : (
          <>
            <p>
              Собрано {history.prepared_entities.toLocaleString("ru-RU")} личных
              норм из {history.observed_entities.toLocaleString("ru-RU")}{" "}
              наблюдаемых сущностей. Для общей RCF отобрано{" "}
              <strong>{history.selected_inputs.toLocaleString("ru-RU")}</strong>{" "}
              входов (T), минимум{" "}
              <strong>{history.required_inputs.toLocaleString("ru-RU")}</strong>{" "}
              (M). Кандидатов:{" "}
              {history.candidate_inputs.toLocaleString("ru-RU")}.
            </p>
            {history.actual_end_utc && (
              <p>
                Фактический конец обеих фаз:{" "}
                {displayTime(history.actual_end_utc, zone)}. Если оценка
                начнётся позже, промежуток не обучает модель и не обновляет
                нормы.
              </p>
            )}
            {history.local_hours.length > 0 && draft.includeTimeOfDay && (
              <p>
                История затрагивает {history.local_hours.length} часовых
                областей местных суток. Отсутствие других часов ограничивает
                сравнение во времени суток.
              </p>
            )}
            <div className={styles.search}>
              <label htmlFor="entity-history-search">
                Поиск значения сущности
              </label>
              <Input
                id="entity-history-search"
                value={draft.entitySearch}
                onChange={(event) => draft.searchEntity(event.target.value)}
                placeholder="Поиск по значению"
                disabled={draft.frozen}
              />
            </div>
            <div className={styles.tableScroll}>
              <Table<EntityStatus>
                size="small"
                rowKey="entity_key"
                columns={columns}
                dataSource={history.page.items}
                pagination={false}
                scroll={{ x: 760 }}
                locale={{
                  emptyText: <Empty description="По запросу сущностей нет" />,
                }}
              />
            </div>
            <Pagination
              current={history.page.offset / history.page.limit + 1}
              pageSize={history.page.limit}
              total={history.page.total}
              showSizeChanger={false}
              onChange={(page) =>
                draft.entityPage((page - 1) * history.page.limit)
              }
            />
            {history.cohort_truncated && (
              <p>
                Список начальной когорты ограничен. Полный состав зафиксирован
                сервером; выборка на странице остаётся постраничной.
              </p>
            )}
            {item && (
              <div className={styles.phaseGrid}>
                <p>
                  Для «{valueText(item)}» собрано {item.n} из {item.k} личных
                  наблюдений; это не числовой вход RCF. В начальном обучении:{" "}
                  {item.selected} из {history.selected_inputs} входов.
                </p>
                {reasonText(item.reason) && (
                  <p>
                    {reasonText(item.reason)} Сущность остаётся под наблюдением
                    после запуска.
                  </p>
                )}
              </div>
            )}
          </>
        )}
      </section>
    );
  },
);

function qualityText(norm: EntityNorm) {
  if (norm.actual === null)
    return norm.quality
      ? `Нет пригодного факта · ${norm.quality}`
      : "Нет пригодного факта";
  if (norm.quality === null) return "Без замечаний";
  if (norm.quality === "no_values")
    return "Отсутствующее значение принято как 0 по настройке агрегата";
  return norm.quality;
}

function NormValues({
  title,
  median,
  mad,
  scale,
  start,
  end,
  zone,
}: {
  title: string;
  median: string | null | undefined;
  mad: string | null | undefined;
  scale: string | null | undefined;
  start?: string | null;
  end?: string | null;
  zone: string;
}) {
  return (
    <section className={styles.normBlock}>
      <h5>{title}</h5>
      {median === null || median === undefined ? (
        <p>Пока не вычислена.</p>
      ) : (
        <>
          <dl>
            <div>
              <dt>Медиана</dt>
              <dd>{median}</dd>
            </div>
            <div>
              <dt>Наблюдаемый MAD</dt>
              <dd>{mad ?? "—"}</dd>
            </div>
            <div>
              <dt>Применённый масштаб</dt>
              <dd>{scale ?? "—"}</dd>
            </div>
          </dl>
          {start && end && (
            <p className={styles.reason}>
              Период нормы: {displayTime(start, zone)} —{" "}
              {displayTime(end, zone)}
            </p>
          )}
        </>
      )}
    </section>
  );
}

export function EntityNormsPanel({
  entity,
  includeTimeOfDay,
  mode,
  zone,
}: {
  entity: EntityStatus | null;
  includeTimeOfDay: boolean;
  mode: "preview" | "card";
  zone: string;
}) {
  const [featureKey, setFeatureKey] = useState<string | null>(null);
  if (!entity)
    return (
      <p>
        Выберите сущность в плитке «История для прогрева», чтобы увидеть её
        личные нормы и преобразование признака.
      </p>
    );
  const normReady =
    entity.status !== "learning" &&
    !!entity.norms?.some((norm) => norm.initial_median !== null);
  const norms = entity.norms ?? [];
  const selected =
    norms.find((norm) => norm.feature_key === featureKey) ?? norms[0] ?? null;
  const hasInput =
    selected !== null &&
    selected.actual !== null &&
    selected.deviation_current !== null &&
    selected.deviation_initial !== null;
  const hasPriorNorm =
    mode === "card" && selected?.evaluation_current_median != null;
  const inputMedian =
    mode === "preview"
      ? selected?.current_median
      : selected?.evaluation_current_median;
  const inputScale =
    mode === "preview"
      ? selected?.current_scale
      : selected?.evaluation_current_scale;
  return (
    <div className={styles.norms}>
      <div className={styles.helpLine}>
        <h4>Нормы «{valueText(entity)}»</h4>
        <FieldHelp
          name="Начальная и текущая нормы"
          text="Действующая текущая норма включает уже обработанную точку. Отклонение последней оценки рассчитано по норме до этой точки. При нулевом начальном MAD технический масштаб равен 1 в исходных единицах; текущий масштаб не опускается ниже начального. Масштаб не является измеренным разбросом."
        />
      </div>
      {norms.length > 0 && (
        <label className={styles.featurePicker}>
          Признак
          <select
            value={selected?.feature_key ?? ""}
            onChange={(event) => setFeatureKey(event.target.value)}
          >
            {norms.map((norm) => (
              <option key={norm.feature_key} value={norm.feature_key}>
                {norm.feature_name || norm.feature_key}
              </option>
            ))}
          </select>
        </label>
      )}
      {selected && (
        <p>
          Последний факт: <strong>{selected.actual ?? "отсутствует"}</strong> ·
          Качество: {qualityText(selected)}.
        </p>
      )}
      {!normReady && (
        <p>
          {statusLabels[entity.status] ?? "Личная норма ещё не готова"}. Собрано{" "}
          {entity.n} из {entity.k}.{" "}
          {reasonText(entity.reason) && (
            <>При начальном отборе: {reasonText(entity.reason)}</>
          )}
          Преобразование появится после достаточной личной истории и следующей
          пригодной точки.
        </p>
      )}
      {normReady && selected && (
        <div className={styles.normGrid}>
          <NormValues
            title="Начальная норма"
            median={selected.initial_median}
            mad={selected.initial_mad}
            scale={selected.initial_scale}
            zone={zone}
          />
          {hasPriorNorm && (
            <NormValues
              title={
                entity.last_outcome_kind === "evaluated"
                  ? "Норма до последней оценки"
                  : "Норма до последней точки"
              }
              median={selected.evaluation_current_median}
              mad={selected.evaluation_current_mad}
              scale={selected.evaluation_current_scale}
              start={selected.evaluation_period_start_utc}
              end={selected.evaluation_period_end_utc}
              zone={zone}
            />
          )}
          <NormValues
            title={
              mode === "card"
                ? "Действующая текущая норма"
                : hasInput
                  ? "Текущая норма для показанного входа"
                  : "Текущая норма на конец проверенной истории"
            }
            median={selected.current_median}
            mad={selected.current_mad}
            scale={selected.current_scale}
            start={selected.period_start_utc}
            end={selected.period_end_utc}
            zone={zone}
          />
          <section className={styles.normBlock}>
            <h5>Преобразование последнего факта</h5>
            {hasInput && inputMedian != null && inputScale != null ? (
              <dl className={styles.transform}>
                <div>
                  <dt>От текущей нормы до точки</dt>
                  <dd>
                    ({selected.actual} − {inputMedian}) / {inputScale} ={" "}
                    <strong>{selected.deviation_current}</strong>
                  </dd>
                </div>
                <div>
                  <dt>От начальной нормы</dt>
                  <dd>
                    ({selected.actual} − {selected.initial_median}) /{" "}
                    {selected.initial_scale} ={" "}
                    <strong>{selected.deviation_initial}</strong>
                  </dd>
                </div>
              </dl>
            ) : (
              <p>Для последнего факта отклонения не вычислены.</p>
            )}
          </section>
        </div>
      )}
      {includeTimeOfDay && (
        <p>
          Календарные координаты модели: sin и cos местного времени середины
          окна.
          {entity.time_coordinates
            ? ` Последняя пара: sin ${entity.time_coordinates.sin}, cos ${entity.time_coordinates.cos}; UTC-середина ${entity.time_coordinates.midpoint_utc}.`
            : " Для этой сущности пока нет пригодной календарной пары."}{" "}
          Эти координаты не являются числовым значением группировочного
          ECS-поля.
        </p>
      )}
      {selected?.initial_mad === "0" && (
        <p>
          Нулевой начальный MAD сохраняется как наблюдение; единица применяется
          только как технический масштаб. Для долевых признаков она может быть
          грубой.
        </p>
      )}
      {selected &&
        selected.current_mad !== null &&
        selected.current_scale !== selected.current_mad && (
          <p>
            Текущий применённый масштаб ограничен снизу начальным. Он не
            подменяет наблюдаемый текущий MAD.
          </p>
        )}
    </div>
  );
}

function ModelVector({
  title,
  description,
  values,
  names,
}: {
  title: string;
  description: string;
  values: readonly (string | number)[] | null | undefined;
  names: string[];
}) {
  return (
    <div>
      <dt>{title}</dt>
      <dd className={styles.reason}>{description}</dd>
      <dd>
        {values?.length ? (
          <ol className={styles.coordinates}>
            {values.map((value, index) => (
              <li key={`${index}:${names[index] ?? "coordinate"}`}>
                <span>{names[index] || `Координата ${index + 1}`}</span>
                <strong>{String(value)}</strong>
              </li>
            ))}
          </ol>
        ) : (
          "Пока нет входа"
        )}
      </dd>
    </div>
  );
}

export function EntityModelDiagnostics({
  entity,
  card,
}: {
  entity: EntityStatus;
  card: DetectorCard;
}) {
  const metric = (value: number | null | undefined) =>
    value === null || value === undefined
      ? "Нет оценки"
      : value.toLocaleString("ru-RU", { maximumSignificantDigits: 8 });
  return (
    <section
      className={styles.modelDiagnostics}
      aria-label="Вход и оценка модели для сущности"
    >
      <h5>Вход и оценка общей RCF</h5>
      <p>
        Показана последняя обработанная точка этой сущности. Подготовленные
        значения сохраняют исходную десятичную запись; фактический вход модели
        после числового преобразования может немного отличаться.
      </p>
      <dl>
        <ModelVector
          title="Подготовленный вход"
          description="Отклонения от текущей и начальной личных норм; при настройке времени суток — также sin и cos середины окна."
          values={entity.prepared_input}
          names={card.feature_names}
        />
        <ModelVector
          title="Фактический вход RCF"
          description="Числа, переданные общей модели для этой точки в том же порядке координат."
          values={entity.ml_input}
          names={card.feature_names}
        />
        <div>
          <dt>Результат точки</dt>
          <dd>
            {entity.last_outcome_kind === "evaluated"
              ? "Оценена моделью"
              : entity.last_outcome_kind === "skipped"
                ? "Пропущена без оценки"
                : "Точек после прогрева ещё нет"}
          </dd>
          {entity.last_outcome_reason && (
            <dd>{outcomeReasonText(entity.last_outcome_reason)}</dd>
          )}
        </div>
        <div>
          <dt>Показатели последней оценки</dt>
          <dd>Счёт RCF: {metric(entity.score)}</dd>
          <dd>Степень аномальности: {metric(entity.grade)}</dd>
          <dd>Уверенность: {metric(entity.confidence)}</dd>
          <dd className={styles.reason}>
            Показатели относятся к фактическому входу последней оценённой точки,
            а не к личному прогрессу K.
          </dd>
        </div>
      </dl>
    </section>
  );
}

export function EntityCardPanel({
  card,
  workspace,
  zone,
  refreshVersion,
}: {
  card: DetectorCard;
  workspace: DetectorWorkspace;
  zone: string;
  refreshVersion: number;
}) {
  const [search, setSearch] = useState("");
  const [query, setQuery] = useState("");
  const [offset, setOffset] = useState(0);
  const [sort, setSort] = useState("share");
  const [direction, setDirection] = useState<"asc" | "desc">("desc");
  const [page, setPage] = useState<EntityPage | null>(
    card.entity_history?.page ?? null,
  );
  const [selectedKey, setSelectedKey] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState(false);
  const [retryVersion, setRetryVersion] = useState(0);
  useEffect(() => {
    const timer = setTimeout(() => {
      setOffset(0);
      setQuery(search.trim());
    }, 300);
    return () => clearTimeout(timer);
  }, [search]);
  useEffect(() => {
    const controller = new AbortController();
    const limit = 20;
    setLoading(true);
    void workspace
      .entities(
        card.id,
        { search: query, limit, offset, sort, direction },
        controller.signal,
      )
      .then((result) => {
        if (!controller.signal.aborted) {
          setPage(result);
          setError(false);
        }
      })
      .catch(() => {
        if (!controller.signal.aborted) setError(true);
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoading(false);
      });
    return () => controller.abort();
  }, [
    workspace,
    card.id,
    query,
    offset,
    sort,
    direction,
    refreshVersion,
    retryVersion,
  ]);
  const history = card.entity_history;
  function heading(label: string, help: string, key?: string) {
    return (
      <span>
        {key ? (
          <Button
            type="link"
            size="small"
            aria-label={
              label +
              " · сортировать " +
              (sort === key && direction === "desc"
                ? "по возрастанию"
                : "по убыванию")
            }
            onClick={() => {
              setOffset(0);
              setDirection(
                sort === key && direction === "desc" ? "asc" : "desc",
              );
              setSort(key);
            }}
          >
            {label} {sort === key ? (direction === "desc" ? "↓" : "↑") : "↕"}
          </Button>
        ) : (
          label
        )}
        <FieldHelp name={label} text={help} />
      </span>
    );
  }
  const entity =
    page?.items.find((item) => item.entity_key === selectedKey) ?? null;
  const columns: ColumnsType<EntityStatus> = [
    {
      title: heading(
        "Сущность",
        "Значение поля группировки. Выберите его для просмотра личных норм.",
      ),
      key: "entity",
      render: (_, item) => (
        <button
          type="button"
          className={styles.entityButton}
          aria-pressed={item.entity_key === selectedKey}
          onClick={() => setSelectedKey(item.entity_key)}
        >
          {valueText(item)}
        </button>
      ),
    },
    {
      title: heading(
        "Личная история",
        "Сколько пригодных точек собрано сейчас из требуемых K.",
        "n",
      ),
      key: "history",
      render: (_, item) => item.n + " из " + item.k,
    },
    {
      title: heading(
        "Кандидаты",
        "Сколько входов подходило для начального обучения общей модели.",
        "candidates",
      ),
      dataIndex: "candidates",
    },
    {
      title: heading(
        "Выборка",
        "Сколько входов попало в первоначальную выборку.",
        "selected",
      ),
      dataIndex: "selected",
    },
    {
      title: heading(
        "Доля",
        "Часть общей выборки, которую составили отобранные входы этой сущности.",
        "share",
      ),
      key: "share",
      render: (_, item) =>
        `${(item.share * 100).toLocaleString("ru-RU", { maximumFractionDigits: 2 })}%`,
    },
    {
      title: heading(
        "Состояние",
        "Личная норма может быть готова сейчас даже без участия в начальном обучении.",
      ),
      key: "status",
      render: (_, item) => (
        <div>
          <Tag
            style={{ whiteSpace: "normal" }}
            color={item.status === "learning" ? "gold" : "green"}
          >
            {statusLabels[item.status] ?? "Состояние уточняется"}
          </Tag>
          <Tag color={item.selected ? "blue" : "default"}>
            {item.selected ? "Участник обучения" : "Без участия"}
          </Tag>
          {reasonText(item.reason) && (
            <small className={styles.reason}>
              При начальном отборе: {reasonText(item.reason)}
            </small>
          )}
        </div>
      ),
    },
  ];
  return (
    <section
      className={management.tile}
      aria-labelledby="detector-entities-title"
    >
      <h3 id="detector-entities-title">
        Сущности и личные нормы{" "}
        <FieldHelp
          name="Личные нормы"
          text="Общая RCF получает отклонения от личных норм. Для последней оценки показана норма до точки и действующая норма после её обработки. До первой оценки видна норма после прогрева. Значения приведены в исходных единицах."
        />
      </h3>
      <div className={management.actions}>
        <strong>История K · {card.history_k}</strong>
        <FieldHelp
          name="История K"
          text="Сколько пригодных точек нужно для личной нормы каждой сущности."
        />
        {history && (
          <>
            <Tag color="green">
              Нормы · {history.prepared_entities} из {history.observed_entities}
            </Tag>
            <Tag color="blue">
              Входы RCF · {history.selected_inputs} из {history.required_inputs}
            </Tag>
            <FieldHelp
              name="Участие в прогреве"
              text={`Всего кандидатов · ${history.candidate_inputs}. Показаны число отобранных входов и минимум для обучения общей модели. Доля отражает участие сущности в этой выборке. ${history.actual_end_utc ? "Конец истории · " + displayTime(history.actual_end_utc, zone) : ""}`}
            />
          </>
        )}
        <span>
          Время суток ·{" "}
          {card.include_time_of_day ? "учитывается" : "не используется"}
        </span>
        <FieldHelp
          name="Время суток"
          text={`Для времени суток берётся середина окна в часовом поясе агрегата (${card.timezone ?? "не указан"}). ${card.include_time_of_day && history ? "Часовых областей в истории · " + history.local_hours.length : ""}`}
        />
      </div>
      {error && (
        <Alert
          type="error"
          showIcon
          message={
            page
              ? "Не удалось обновить сущности; показаны прежние данные"
              : "Не удалось загрузить сущности"
          }
          action={
            <Button
              size="small"
              onClick={() => setRetryVersion((version) => version + 1)}
            >
              Повторить
            </Button>
          }
        />
      )}
      <div className={styles.search}>
        <label htmlFor="detector-entity-search">Поиск значения сущности</label>
        <Input
          id="detector-entity-search"
          value={search}
          onChange={(event) => setSearch(event.target.value)}
          placeholder="Поиск по значению"
        />
      </div>
      <div className={styles.tableScroll}>
        <Table<EntityStatus>
          size="small"
          rowKey="entity_key"
          columns={columns}
          dataSource={page?.items ?? []}
          loading={loading}
          pagination={false}
          scroll={{ x: 760 }}
          locale={{
            emptyText: <Empty description="По запросу сущностей нет" />,
          }}
        />
      </div>
      {page && (
        <Pagination
          current={page.offset / page.limit + 1}
          pageSize={page.limit}
          total={page.total}
          showSizeChanger={false}
          onChange={(pageNumber) => {
            setOffset((pageNumber - 1) * page.limit);
            setSelectedKey(null);
          }}
        />
      )}
      {entity && (
        <div className={styles.phaseGrid}>
          <h4>Диагностика «{valueText(entity)}»</h4>
          <p>
            {statusLabels[entity.status] ?? "Состояние уточняется"}. Собрано{" "}
            {entity.n} из {entity.k} личных наблюдений. Кандидатов:{" "}
            {entity.candidates}; выбрано для общей RCF: {entity.selected}.{" "}
            {reasonText(entity.reason)}
          </p>
          <PhaseTrack
            name="Изучение поведения"
            ranges={entity.learning_windows}
            zone={zone}
          />
          <PhaseTrack
            name="Кандидаты обучения на поведении"
            ranges={entity.candidate_windows}
            zone={zone}
          />
          <PhaseTrack
            name="Отобранные входы общей RCF"
            ranges={entity.selected_windows}
            zone={zone}
          />
          <EntityNormsPanel
            entity={entity}
            includeTimeOfDay={!!card.include_time_of_day}
            mode="card"
            zone={zone}
          />
          <EntityModelDiagnostics entity={entity} card={card} />
        </div>
      )}
    </section>
  );
}
