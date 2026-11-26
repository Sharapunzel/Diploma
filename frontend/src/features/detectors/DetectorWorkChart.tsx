import {
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { Button, Checkbox, Select, Spin, Tooltip } from "antd";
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
export type ActivityFocus = { id: string; at: string };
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
          <dt>Фактическое</dt>
          <dd>
            {exactMeasurement(window.actual)}
            {window.zeroed && " · подставлен 0"}
          </dd>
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
      {window.empty_window && <span>В снимке окна нет событий.</span>}
      {window.reason && <span>{window.reason}</span>}
      {canJump && <small>Нажмите метку, чтобы перейти к строке находки.</small>}
    </div>
  );
}

function Plot({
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
  const [focusedWindow, setFocusedWindow] = useState<number>();
  const focusedIndex = windows.findIndex(
    (window) => window.index === focusedWindow,
  );
  const focused = focusedIndex < 0 ? windows.length - 1 : focusedIndex;
  const marks = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (!focus) return;
    const target = Array.from(
      marks.current?.querySelectorAll<HTMLElement>("[data-finding-id]") ?? [],
    ).find((mark) => mark.dataset.findingId === focus.id);
    target?.scrollIntoView?.({ block: "center", inline: "nearest" });
    target?.focus({ preventScroll: true });
  }, [focus]);
  const first = Math.max(
    timeline.bounds.get(timeline.first.index)!.start,
    Date.parse(period.timestamp_from),
  );
  const last = timeline.last!;
  const right = timeline.bounds.get(last.index)!.end;
  const end =
    right -
    (last.kind === "skipped"
      ? Math.max(0, Date.parse(last.end_utc) - Date.parse(period.timestamp_to))
      : 0);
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
          <div
            className={styles.windows}
            ref={marks}
            role="group"
            aria-label="Окна на графике"
            onKeyDown={(event) => {
              const keys: Record<string, number> = {
                ArrowLeft: focused - 1,
                ArrowRight: focused + 1,
                Home: 0,
                End: windows.length - 1,
              };
              const index = keys[event.key];
              if (index === undefined) return;
              event.preventDefault();
              const targets =
                event.currentTarget.querySelectorAll<HTMLElement>(
                  "[data-window-mark]",
                );
              targets[
                Math.min(windows.length - 1, Math.max(0, index))
              ]?.focus();
            }}
          >
            {windows.map((window, index) => {
              const jump = window.finding_id && onFindingSelect;
              const props = {
                className: styles.marker,
                "data-window-mark": "",
                "data-kind": window.kind,
                "data-anomaly": window.anomalous || undefined,
                "data-zeroed": window.zeroed || undefined,
                "data-finding-id": window.finding_id ?? undefined,
                "data-highlighted":
                  (focus && focus.id === window.finding_id) || undefined,
                style: { left: `${(100 * x(window)) / WIDTH}%` },
                "aria-label": `${windowLabel(window)} · ${time.format(new Date(window.start_utc))}${window.zeroed ? " · подставлен 0" : ""}${jump ? " · К строке таблицы" : ""}`,
                onFocus: () => setFocusedWindow(window.index),
                tabIndex: focused === index ? 0 : -1,
              };
              return (
                <Tooltip
                  key={window.index}
                  title={
                    <WindowDetail
                      window={window}
                      zone={zone}
                      canJump={Boolean(jump)}
                    />
                  }
                  trigger={["hover", "focus"]}
                  color="var(--color-surface-solid)"
                  styles={{
                    body: {
                      color: "var(--color-text)",
                      border: "1px solid var(--color-border)",
                    },
                  }}
                >
                  {jump ? (
                    <button
                      type="button"
                      {...props}
                      onClick={() => jump(window.finding_id!)}
                    />
                  ) : (
                    <span role="img" {...props} />
                  )}
                </Tooltip>
              );
            })}
          </div>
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
        <span data-line="gap">Пропуск или недоступное значение</span>
        <FieldHelp
          name="Чтение графика"
          text="В обычном окне ожидаемое совпадает с фактическим. Метка аномалии отражает решение модели по всем признакам и открывает сохранённую находку при наличии доступа. Наведите указатель на окно или воспользуйтесь стрелками влево и вправо, чтобы увидеть значения и причины пропуска."
        />
      </figcaption>
    </figure>
  );
}

export function DetectorWorkChart({
  detectorId,
  period,
  periodKey = `${period.timestamp_from}:${period.timestamp_to}`,
  zone,
  hideEmptyByDefault,
  focus,
  onDisplayedPeriodChange,
  onFindingSelect,
}: {
  detectorId: string;
  period: DetectorActivityPeriod;
  periodKey?: string | number;
  zone: string;
  hideEmptyByDefault: boolean;
  focus?: ActivityFocus;
  onDisplayedPeriodChange?: (period: DetectorActivityPeriod) => void;
  onFindingSelect?: (findingId: string, period: DetectorActivityPeriod) => void;
}) {
  const [visibility, setVisibility] = useState<{
    detectorId: string;
    hideEmpty: boolean;
  }>();
  const [selection, setSelection] = useState<{
    detectorId: string;
    feature: string;
  }>();
  const hideEmpty =
    visibility?.detectorId === detectorId
      ? visibility.hideEmpty
      : hideEmptyByDefault;
  return (
    <WorkChart
      key={`${detectorId}:${periodKey}`}
      detectorId={detectorId}
      period={period}
      feature={selection?.detectorId === detectorId ? selection.feature : null}
      onFeatureChange={(feature) => setSelection({ detectorId, feature })}
      zone={zone}
      hideEmpty={hideEmpty}
      onHideEmptyChange={(hideEmpty) =>
        setVisibility({ detectorId, hideEmpty })
      }
      focus={focus}
      onDisplayedPeriodChange={onDisplayedPeriodChange}
      onFindingSelect={onFindingSelect}
    />
  );
}

function WorkChart({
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
  feature: string | null;
  onFeatureChange: (feature: string) => void;
  zone: string;
  hideEmpty: boolean;
  onHideEmptyChange: (hideEmpty: boolean) => void;
  focus?: ActivityFocus;
  onDisplayedPeriodChange?: (period: DetectorActivityPeriod) => void;
  onFindingSelect?: (findingId: string, period: DetectorActivityPeriod) => void;
}) {
  const { api } = useStores();
  const detectors = useMemo(() => new DetectorsApi(api), [api]);
  const [pageState, setPageState] = useState<{
    focus?: ActivityFocus;
    anchored: boolean;
    pages: string[];
    pinnedPeriod?: DetectorActivityPeriod;
  }>({
    focus,
    anchored: !!focus,
    pages: [],
  });
  const { pages, anchored, pinnedPeriod } =
    pageState.focus === focus ? pageState : { pages: [], anchored: !!focus };
  const before = pages.at(-1) ?? null;
  const activeFocus = anchored && !pages.length ? focus : undefined;
  const focusAt = activeFocus?.at;
  const load = useCallback(
    (period: DetectorActivityPeriod, signal: AbortSignal) =>
      detectors.activity(detectorId, period, feature, before, signal, focusAt),
    [detectors, detectorId, feature, before, focusAt],
  );
  const response = useActivityRead(load, pinnedPeriod ?? period);
  const { displayed } = response;
  const displayedPeriod = displayed?.period;
  useLayoutEffect(() => {
    if (displayedPeriod) onDisplayedPeriodChange?.(displayedPeriod);
  }, [displayedPeriod, onDisplayedPeriodChange]);
  const setPages = (pages: string[], keepAnchor = anchored) => {
    setPageState({
      focus,
      pages,
      anchored: keepAnchor,
      pinnedPeriod: pages.length ? displayedPeriod : undefined,
    });
  };
  const data = displayed?.data;
  const timeline =
    data && activityTimeline(data.items, hideEmpty, activeFocus?.id);
  const initialLoading = response.loading && !displayed;
  return (
    <div className={styles.chart} aria-busy={initialLoading}>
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
            <Select
              aria-label="Признак на графике"
              value={data.feature}
              options={data.features.map(({ key, name }, index) => ({
                value: key,
                label: featureCaption(name, index),
              }))}
              onChange={(key: string) => {
                onFeatureChange(key);
                setPages([]);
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
              text="Скрывает значения и метки окон с подтверждённым нулём событий до общего фильтра. На временной шкале остаются разрывы."
            />
            <span>Время событий · {zone}</span>
          </div>
          {timeline && timeline.items.length > 0 ? (
            <Plot
              key={`${data.feature}:${before ?? ""}:${hideEmpty}`}
              timeline={timeline}
              period={displayedPeriod}
              zone={zone}
              focus={activeFocus}
              onFindingSelect={
                onFindingSelect &&
                ((findingId) => onFindingSelect(findingId, displayedPeriod))
              }
            />
          ) : data.items.length ? (
            <p>На этой странице все сохранённые окна пустые.</p>
          ) : (
            <p>За выбранный период сохранённых оценок и пропусков нет.</p>
          )}
          {(anchored || pages.length > 0 || data.next_before) && (
            <div className={styles.toolbar}>
              <Button
                disabled={!pages.length && !anchored}
                onClick={() =>
                  setPages(pages.slice(0, -1), pages.length > 0 && anchored)
                }
              >
                Более новые окна
              </Button>
              <Button
                disabled={data.next_before === null}
                onClick={() => {
                  if (data.next_before !== null)
                    setPages([...pages, data.next_before]);
                }}
              >
                Более ранние окна
              </Button>
            </div>
          )}
        </>
      )}
    </div>
  );
}
