import {
  memo,
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { Button, Checkbox, Select, Spin } from "antd";
import type {
  DetectorActivityPeriod,
  DetectorActivityWindow,
} from "../../app/api/detectors";
import { DetectorsApi } from "../../app/api/detectors";
import { AppRequestError } from "../../app/ui/AppRequestError";
import { useStores } from "../../app/providers/StoresProvider";
import {
  exactMeasurement,
  featureCaption,
  measurement,
  percent,
} from "../../shared/format/measurement";
import { entityLabel as formatEntity } from "../../shared/format/entityValue";
import { useDebouncedSearch } from "../../shared/hooks/useDebouncedSearch";
import { useRead } from "../../shared/hooks/useRead";
import { FieldHelp } from "../../shared/ui/FieldHelp";
import { displayTime } from "../aggregates/time";
import {
  activityLine,
  activityTimeline,
  activityValueScale,
} from "./activityChart";
import styles from "./DetectorWorkChart.module.css";
import { useActivityRead } from "./useActivityRead";

const WIDTH = 1000;
const HEIGHT = 202;
const ticks = [0, 0.25, 0.5, 0.75, 1];
const expectedNames = {
  actual: "Совпадает с фактическим в обычном окне",
  aws_rcf: "Ожидание модели RCF",
  preceding_median: "Медиана предыдущих значений",
};
type ActivityFocus = {
  id: string;
  onFocused?: () => void;
};
type ActivitySelection = (findingId: string) => void;

function windowLabel(window: DetectorActivityWindow) {
  return window.anomalous
    ? "Аномальное окно"
    : window.kind === "skipped"
      ? "Пропущенное окно"
      : window.kind === "unavailable"
        ? "Значение недоступно"
        : "Обычное окно";
}

function sourceValue(window: DetectorActivityWindow) {
  return window.zeroed
    ? "подставлен 0"
    : exactMeasurement(window.original ?? null);
}

function valueDescription(window: DetectorActivityWindow) {
  const value = exactMeasurement(window.actual);
  if (window.original != null)
    return `Исходный признак · ${sourceValue(window)} · Координата модели · ${value}`;
  return window.zeroed
    ? `Исходный признак · подставлен 0 · Фактическое · ${value}`
    : value;
}

function WindowDetail({
  window,
  zone,
  canJump,
}: {
  window: DetectorActivityWindow;
  zone: string;
  canJump: boolean;
}) {
  return (
    <div className={styles.details}>
      <strong>{windowLabel(window)}</strong>
      <span>
        {displayTime(window.start_utc, zone)} —{" "}
        {displayTime(window.end_utc, zone)}
      </span>
      {window.kind !== "skipped" && (
        <dl>
          {(window.original != null || window.zeroed) && (
            <>
              <dt>Исходный признак</dt>
              <dd>{sourceValue(window)}</dd>
            </>
          )}
          <dt>
            {window.original == null ? "Фактическое" : "Координата модели"}
          </dt>
          <dd>{exactMeasurement(window.actual)}</dd>
          <dt>Ожидаемое</dt>
          <dd>
            {exactMeasurement(window.expected)}
            {window.expected_origin && (
              <small>{expectedNames[window.expected_origin]}</small>
            )}
          </dd>
          <dt>Уверенность оценки</dt>
          <dd>
            {window.confidence === null
              ? "Нет значения"
              : percent.format(window.confidence)}
          </dd>
        </dl>
      )}
      {window.empty_window && !window.reason && (
        <span>В снимке окна нет событий.</span>
      )}
      {window.reason && <span>{window.reason}</span>}
      {canJump && <small>Нажмите метку, чтобы перейти к строке находки.</small>}
    </div>
  );
}

function ChartCursor({
  windows,
  x,
  time,
  zone,
  focus,
  onFindingSelect,
}: {
  windows: DetectorActivityWindow[];
  x: (window: DetectorActivityWindow) => number;
  time: Intl.DateTimeFormat;
  zone: string;
  focus?: ActivityFocus;
  onFindingSelect?: ActivitySelection;
}) {
  const [cursor, setCursor] = useState<number>();
  const [visible, setVisible] = useState(false);
  const position = Math.min(cursor ?? windows.length - 1, windows.length - 1);
  const current = windows[position];
  const left = (100 * x(current)) / WIDTH;
  const marks = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (!focus?.onFocused) return;
    const target = Array.from(
      marks.current?.querySelectorAll<HTMLElement>("[data-finding-id]") ?? [],
    ).find((mark) => mark.dataset.findingId === focus.id);
    target?.scrollIntoView?.({ block: "center", inline: "nearest" });
    target?.focus({ preventScroll: true });
    focus.onFocused();
  }, [focus]);

  const anomalies = useMemo(
    () =>
      windows.flatMap((item, index) => {
        if (!item.anomalous) return [];
        const jump = item.finding_id && onFindingSelect;
        const show = () => {
          setCursor(index);
          setVisible(true);
        };
        const props = {
          className: styles.marker,
          "data-window-mark": "",
          "data-anomaly": true,
          "data-finding-id": item.finding_id ?? undefined,
          "data-highlighted":
            (focus && focus.id === item.finding_id) || undefined,
          style: {
            left: `clamp(7px, ${(100 * x(item)) / WIDTH}%, 100% - 7px)`,
          },
          "aria-label": `${windowLabel(item)} · ${time.format(new Date(item.start_utc))}${jump ? " · К строке таблицы" : ""}`,
          onFocus: show,
          onPointerEnter: show,
          tabIndex: -1,
        };
        return jump ? (
          <button
            type="button"
            key={item.index}
            {...props}
            onClick={() => jump(item.finding_id!)}
          />
        ) : (
          <span role="img" key={item.index} {...props} />
        );
      }),
    [windows, x, focus, onFindingSelect, time],
  );

  return (
    <div
      ref={marks}
      className={styles.windows}
      role="group"
      aria-label="Окна на графике"
      onBlur={() => setVisible(false)}
      onPointerLeave={() => setVisible(false)}
      onKeyDown={(event) => {
        if (event.key === "Escape") setVisible(false);
      }}
    >
      <div
        role="slider"
        tabIndex={0}
        aria-label="Окно графика"
        className={styles.cursor}
        aria-valuemin={1}
        aria-valuemax={windows.length}
        aria-valuenow={position + 1}
        aria-valuetext={`${windowLabel(current)} · ${time.format(new Date(current.start_utc))} · ${valueDescription(current)} ${current.reason ?? ""}`}
        onFocus={() => setVisible(true)}
        onPointerMove={(event) => {
          const rect = event.currentTarget.getBoundingClientRect();
          const target = (WIDTH * (event.clientX - rect.left)) / rect.width;
          let low = 0,
            high = windows.length - 1;
          while (low < high) {
            const mid = (low + high) >>> 1;
            if (x(windows[mid]) < target) low = mid + 1;
            else high = mid;
          }
          setCursor(
            low > 0 && target - x(windows[low - 1]) < x(windows[low]) - target
              ? low - 1
              : low,
          );
          setVisible(true);
        }}
        onKeyDown={(event) => {
          if (event.key === "Enter" && current.finding_id && onFindingSelect) {
            onFindingSelect(current.finding_id);
            return;
          }
          const keys: Record<string, number> = {
            ArrowLeft: position - 1,
            ArrowRight: position + 1,
            Home: 0,
            End: windows.length - 1,
          };
          if (keys[event.key] === undefined) return;
          event.preventDefault();
          setCursor(Math.max(0, Math.min(windows.length - 1, keys[event.key])));
          setVisible(true);
        }}
      />
      {anomalies}
      {visible && (
        <>
          <span
            aria-hidden="true"
            className={styles.guide}
            style={{ left: left + "%" }}
          />
          <div
            role="tooltip"
            className={styles.bubble}
            style={
              left < 50 ? { left: left + "%" } : { right: 100 - left + "%" }
            }
          >
            <WindowDetail
              window={current}
              zone={zone}
              canJump={!!current.finding_id && !!onFindingSelect}
            />
          </div>
        </>
      )}
    </div>
  );
}

const Plot = memo(function Plot({
  timeline,
  period,
  zone,
  focus,
  onFindingSelect,
}: {
  timeline: ReturnType<typeof activityTimeline>;
  period: DetectorActivityPeriod;
  zone: string;
  focus?: ActivityFocus;
  onFindingSelect?: ActivitySelection;
}) {
  const windows = timeline.items;
  const first = Date.parse(period.timestamp_from);
  const end = Date.parse(period.timestamp_to);
  const span = Math.max(1, end - first);
  const x = (window: DetectorActivityWindow) => {
    const bounds = timeline.bounds.get(window.index)!;
    const left = Math.max(first, bounds.start);
    const right = Math.min(end, bounds.end);
    return (((left + right) / 2 - first) / span) * WIDTH;
  };
  const scale = activityValueScale(
    windows.flatMap((window) => [window.actual, window.expected]),
    HEIGHT - 16,
  );
  const valueY = (value: string | null) => {
    const pixel = scale?.position(value);
    return pixel == null ? null : pixel + 8;
  };
  const lines = [
    {
      key: "actual",
      y: (window: DetectorActivityWindow) => valueY(window.actual),
    },
    {
      key: "expected",
      y: (window: DetectorActivityWindow) => valueY(window.expected),
    },
    {
      key: "confidence",
      y: (window: DetectorActivityWindow) =>
        window.confidence === null ? null : HEIGHT * (1 - window.confidence),
    },
  ] as const;
  const time = new Intl.DateTimeFormat("ru-RU", {
    timeZone: zone,
    day: "2-digit",
    month: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
  return (
    <figure className={styles.figure} aria-label="Оценки окон детектора">
      <div className={styles.axes} aria-hidden="true">
        <span>Значение</span>
        <span>Уверенность оценки</span>
      </div>
      <div className={styles.plotRow}>
        <div className={styles.leftAxis} aria-hidden="true">
          {scale && (
            <>
              <span title={measurement(scale.high)}>
                {measurement(scale.high)}
              </span>
              <span title={measurement(scale.low)}>
                {measurement(scale.low)}
              </span>
            </>
          )}
        </div>
        <div className={styles.plot}>
          <svg
            viewBox={`0 0 ${WIDTH} ${HEIGHT}`}
            preserveAspectRatio="none"
            aria-hidden="true"
          >
            {ticks.map((tick) => (
              <g key={tick} className={styles.grid}>
                <line x1={tick * WIDTH} x2={tick * WIDTH} y1={0} y2={HEIGHT} />
                <line x1={0} x2={WIDTH} y1={tick * HEIGHT} y2={tick * HEIGHT} />
              </g>
            ))}
            {lines.map(({ key, y }) => (
              <g key={key} data-series={key} className={styles.series}>
                <path
                  d={[
                    activityLine(windows, x, y, timeline.follows),
                    ...windows.flatMap((window, index) => {
                      const position = y(window);
                      const previous = windows[index - 1];
                      const next = windows[index + 1];
                      if (
                        position === null ||
                        (previous &&
                          timeline.follows(previous, window) &&
                          y(previous) !== null) ||
                        (next &&
                          timeline.follows(window, next) &&
                          y(next) !== null)
                      )
                        return [];
                      return [`M${x(window) - 4},${position} h8`];
                    }),
                  ].join(" ")}
                />
              </g>
            ))}
          </svg>
          <ChartCursor
            windows={windows}
            x={x}
            time={time}
            zone={zone}
            focus={focus}
            onFindingSelect={onFindingSelect}
          />
          <div className={styles.time} aria-hidden="true">
            {[0, 0.5, 1].map((fraction) => (
              <span key={fraction}>
                {time.format(new Date(first + span * fraction))}
              </span>
            ))}
          </div>
        </div>
        <div className={styles.rightAxis} aria-hidden="true">
          <span>100%</span>
          <span>50%</span>
          <span>0%</span>
        </div>
      </div>
      <figcaption className={styles.legend}>
        <span data-line="actual">Фактическое</span>
        <span data-line="expected">Ожидаемое</span>
        <span data-line="confidence">Уверенность оценки</span>
        <span data-line="anomaly">Аномалия</span>
        <FieldHelp
          name="Чтение графика"
          text="В обычном окне ожидаемое совпадает с фактическим. Метка аномалии отражает решение модели по всем признакам и открывает сохранённую находку при наличии доступа. Наведите указатель на окно или воспользуйтесь стрелками влево и вправо, чтобы увидеть значения и причины пропуска."
        />
      </figcaption>
    </figure>
  );
});

export type ChartChoice = {
  detectorId: string;
  entityKey?: string;
  entityLabel?: string;
  feature?: string;
  hideEmpty?: boolean;
};

export function DetectorWorkChart({
  choice,
  onChoice,
  entity,
  detectorId,
  period,
  periodKey = `${period.timestamp_from}:${period.timestamp_to}`,
  zone,
  hideEmptyByDefault,
  focus,
  onDisplayedPeriodChange,
  onFindingSelect,
}: {
  choice?: ChartChoice;
  onChoice?: (choice: ChartChoice) => void;
  detectorId: string;
  entity?: boolean;
  period: DetectorActivityPeriod;
  periodKey?: string | number;
  zone: string;
  hideEmptyByDefault: boolean;
  focus?: ActivityFocus;
  onDisplayedPeriodChange?: (period: DetectorActivityPeriod) => void;
  onFindingSelect?: (
    findingId: string,
    period: DetectorActivityPeriod,
    feature: string,
    entityKey?: string,
  ) => void;
}) {
  const { api } = useStores();
  const client = useMemo(() => new DetectorsApi(api), [api]);
  const [search, setSearch] = useState("");
  const [offset, setOffset] = useState(0);
  const query = useDebouncedSearch(search);
  const [localChoice, setLocalChoice] = useState<ChartChoice>();
  const fetchEntities = useCallback(
    (signal: AbortSignal) =>
      client.entities(detectorId, { search: query, limit: 50, offset }, signal),
    [client, detectorId, query, offset],
  );
  const entities = useRead(entity && query === search ? fetchEntities : null);
  // Findings owns the selection during navigation. The standalone detector
  // card uses the same state locally, without a second manual override.
  const current = onChoice ? choice : localChoice;
  const restored = current?.detectorId === detectorId ? current : undefined;
  const entityKey = entity ? restored?.entityKey : undefined;
  const option = entities.data?.items.find(
    (item) => item.entity_key === entityKey,
  );
  const entityLabel =
    restored?.entityLabel ??
    (option && formatEntity(option.value_json, option.value_type));
  const hideEmpty = restored?.hideEmpty ?? hideEmptyByDefault;
  const feature = restored?.feature;
  const save = (change: Partial<ChartChoice>) =>
    (onChoice ?? setLocalChoice)({
      detectorId,
      entityKey,
      entityLabel,
      feature,
      hideEmpty,
      ...change,
    });
  return (
    <>
      {entity && (
        <div className={styles.toolbar}>
          <span>Сущность</span>
          <Select
            showSearch
            filterOption={false}
            aria-label="Сущность на графике"
            placeholder="Выберите сущность"
            labelInValue
            value={
              entityKey
                ? {
                    value: entityKey,
                    label: entityLabel ?? entityKey,
                  }
                : undefined
            }
            options={entities.data?.items.map((item) => ({
              label: formatEntity(item.value_json, item.value_type),
              value: item.entity_key,
            }))}
            loading={search !== query || entities.loading}
            onSearch={(q) => {
              setSearch(q);
              setOffset(0);
            }}
            onChange={({ value, label }) => {
              save({ entityKey: value, entityLabel: String(label) });
            }}
          />
          {(offset > 0 || (entities.data?.total ?? 0) > 50) && (
            <>
              <Button disabled={!offset} onClick={() => setOffset(offset - 50)}>
                Назад
              </Button>
              <Button
                disabled={offset + 50 >= (entities.data?.total ?? 0)}
                onClick={() => setOffset(offset + 50)}
              >
                Далее
              </Button>
            </>
          )}
          {!!entities.error && (
            <AppRequestError error={entities.error} onRetry={entities.retry} />
          )}
          <span>
            Ряд показывает координаты модели. Факт в исходных единицах доступен
            у точки.
          </span>
        </div>
      )}
      {(!entity || entityKey) && (
        <WorkChart
          entityKey={entityKey}
          key={`${detectorId}:${periodKey}:${entityKey ?? ""}`}
          detectorId={detectorId}
          period={period}
          feature={feature ?? null}
          onFeatureChange={(feature) => save({ feature })}
          zone={zone}
          hideEmpty={hideEmpty}
          onHideEmptyChange={(hideEmpty) => save({ hideEmpty })}
          focus={focus}
          onDisplayedPeriodChange={onDisplayedPeriodChange}
          onFindingSelect={onFindingSelect}
        />
      )}
    </>
  );
}

function WorkChart({
  entityKey,
  detectorId,
  period,
  feature,
  onFeatureChange,
  zone,
  hideEmpty,
  onHideEmptyChange,
  focus,
  onDisplayedPeriodChange,
  onFindingSelect,
}: {
  detectorId: string;
  period: DetectorActivityPeriod;
  entityKey?: string;
  feature: string | null;
  onFeatureChange: (feature: string) => void;
  zone: string;
  hideEmpty: boolean;
  onHideEmptyChange: (hideEmpty: boolean) => void;
  focus?: ActivityFocus;
  onDisplayedPeriodChange?: (period: DetectorActivityPeriod) => void;
  onFindingSelect?: (
    findingId: string,
    period: DetectorActivityPeriod,
    feature: string,
    entityKey?: string,
  ) => void;
}) {
  const { api } = useStores();
  const detectors = useMemo(() => new DetectorsApi(api), [api]);
  const load = useCallback(
    async (period: DetectorActivityPeriod, signal: AbortSignal) => {
      const first = await detectors.activity(
        detectorId,
        period,
        feature,
        null,
        signal,
        undefined,
        entityKey,
      );
      const pages = [first.items];
      let before = first.next_before;
      while (before !== null) {
        signal.throwIfAborted();
        const page = await detectors.activity(
          detectorId,
          period,
          first.feature,
          before,
          signal,
          undefined,
          entityKey,
        );
        if (
          (page.next_before !== null &&
            BigInt(page.next_before) >= BigInt(before)) ||
          page.items.some((item) => BigInt(item.index) >= BigInt(before!))
        )
          throw new Error("Нарушена последовательность окон детектора.");
        pages.push(page.items);
        before = page.next_before;
      }
      return { ...first, items: pages.reverse().flat(), next_before: null };
    },
    [detectors, detectorId, feature, entityKey],
  );
  const response = useActivityRead(load, period);
  const { displayed } = response;
  const displayedPeriod = displayed?.period;
  useLayoutEffect(() => {
    if (displayedPeriod) onDisplayedPeriodChange?.(displayedPeriod);
  }, [displayedPeriod, onDisplayedPeriodChange]);
  const data = displayed?.data;
  const timeline = useMemo(
    () => data && activityTimeline(data.items, hideEmpty, focus?.id),
    [data, hideEmpty, focus?.id],
  );
  const selectRef = useRef(onFindingSelect);
  useLayoutEffect(() => {
    selectRef.current = onFindingSelect;
  }, [onFindingSelect]);
  const selectFinding = useCallback(
    (id: string) => {
      if (data && displayedPeriod)
        selectRef.current?.(id, displayedPeriod, data.feature, entityKey);
    },
    [data, displayedPeriod, entityKey],
  );
  const initialLoading = response.loading && !displayed;
  const chart = useRef<HTMLDivElement>(null);
  useEffect(() => {
    function resetHeight() {
      chart.current?.style.removeProperty("min-height");
    }
    window.addEventListener("resize", resetHeight);
    return () => window.removeEventListener("resize", resetHeight);
  }, []);
  return (
    <div ref={chart} className={styles.chart} aria-busy={initialLoading}>
      {response.loading && displayed && (
        <span role="status">Обновляем период. Показаны предыдущие оценки.</span>
      )}
      {initialLoading && <Spin aria-label="Загрузка оценок детектора" />}
      {response.error !== undefined && (
        <AppRequestError
          error={response.error}
          onRetry={response.loading ? undefined : response.retry}
        />
      )}
      {data && displayedPeriod && (
        <>
          <div className={styles.toolbar}>
            <span>Признак</span>
            <Select
              aria-label="Признак на графике"
              value={data.feature}
              options={data.features.map(({ key, name }, index) => ({
                value: key,
                label: featureCaption(name, index),
              }))}
              onChange={(key: string) => {
                if (chart.current)
                  chart.current.style.minHeight =
                    chart.current.offsetHeight + "px";
                onFeatureChange(key);
              }}
            />
            <Checkbox
              checked={hideEmpty}
              onChange={(event) => onHideEmptyChange(event.target.checked)}
            >
              Скрыть пустые окна
            </Checkbox>
            <FieldHelp
              name="Скрыть пустые окна"
              text="Скрывает значения и метки окон без событий или без точки выбранной сущности в рассчитанном окне, в том числе при остановке источника. Линия соединяет значения через пустые окна. Время сохраняется, на ошибках и недоступных участках остаётся разрыв."
            />
            <span>Время событий · {zone}</span>
          </div>
          {timeline && timeline.items.length > 0 ? (
            <Plot
              key={data.feature}
              timeline={timeline}
              period={displayedPeriod}
              zone={zone}
              focus={focus}
              onFindingSelect={onFindingSelect && selectFinding}
            />
          ) : data.items.length ? (
            <p>В выбранном периоде все сохранённые окна пустые.</p>
          ) : (
            <p>За выбранный период сохранённых оценок и пропусков нет.</p>
          )}
        </>
      )}
    </div>
  );
}
