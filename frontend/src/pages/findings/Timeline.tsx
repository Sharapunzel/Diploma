import {
  memo,
  type ButtonHTMLAttributes,
  type PointerEvent,
  useMemo,
  useRef,
  useState,
  type CSSProperties,
} from "react";
import { ColumnLabel } from "./ColumnLabel";
import { Button, Empty, Modal, Tooltip } from "antd";
import type {
  FindingDetector,
  FindingFilters,
  FindingOverview,
  FindingRow,
  TimeBasis,
} from "../../app/api/findings";
import { timeBasisHelp, timeBasisLabel } from "../../features/findings/labels";
import {
  laneHeight,
  layoutWindows,
  minimumHitWidth,
} from "../../features/findings/windows";
import { entityValue } from "../../shared/format/entityValue";
import { measurement } from "../../shared/format/measurement";
import { displayZone, localTime } from "../../shared/time/utc";
import {
  histogramRange,
  isoTime,
  timestampUs,
} from "../../features/findings/intervals";
import { Histogram } from "./Histogram";
import styles from "./Findings.module.css";

const colors = [
  "#2f80d0",
  "#8b62d1",
  "#d48f27",
  "#299578",
  "#c85170",
  "#6477a1",
];
const timeBasisOffset: Record<TimeBasis, number> = {
  event_time: 0,
  availability_at: 1,
  backend_processed_at_historical: 2,
};
const patterns = [
  "none",
  "repeating-linear-gradient(45deg, transparent 0 3px, #0007 3px 5px)",
  "repeating-linear-gradient(90deg, transparent 0 4px, #0007 4px 6px)",
  "repeating-linear-gradient(0deg, transparent 0 3px, #0007 3px 5px)",
  "repeating-linear-gradient(-45deg, transparent 0 4px, #0007 4px 6px)",
  "repeating-radial-gradient(circle at center, transparent 0 2px, #0007 2px 3px)",
];

type WindowProps = { finding: FindingRow; precise: boolean };
function WindowTooltip({ finding, precise }: WindowProps) {
  return (
    <dl className={styles.windowTooltipDetails}>
      {finding.entity_field && (
        <div>
          <dt>{finding.entity_field}</dt>
          <dd>
            {entityValue(finding.entity_value_json ?? "")} ·{" "}
            {finding.entity_value_type}
          </dd>
        </div>
      )}
      <div>
        <dt>Начало окна</dt>
        <dd>{localTime(finding.window_start, precise)}</dd>
      </div>
      <div>
        <dt>Конец окна</dt>
        <dd>{localTime(finding.window_end, precise)}</dd>
      </div>
      <div>
        <dt>Основание времени</dt>
        <dd>
          {timeBasisLabel[finding.time_basis]}
          <small>{timeBasisHelp[finding.time_basis]}</small>
        </dd>
      </div>
      <div>
        <dt>Степень аномальности</dt>
        <dd>{measurement(finding.grade)}</dd>
      </div>
      <div>
        <dt>Уверенность оценки</dt>
        <dd>{measurement(finding.confidence)}</dd>
      </div>
    </dl>
  );
}

// Dense timelines need only the currently inspected popup.
function WindowMark({
  finding,
  precise,
  at,
  lane,
  ...props
}: ButtonHTMLAttributes<HTMLButtonElement> &
  WindowProps & {
    lane: number;
    at: (lane: number, percent: number) => FindingRow | undefined;
  }) {
  const [active, setActive] = useState<FindingRow>();
  function inspect(event: PointerEvent<HTMLButtonElement>) {
    const plot = event.currentTarget.parentElement!.getBoundingClientRect();
    const percent = ((event.clientX - plot.left) * 100) / plot.width;
    setActive(at(lane, percent) ?? finding);
  }
  return (
    <button
      {...props}
      type="button"
      data-lane={lane}
      onPointerEnter={inspect}
      onPointerMove={inspect}
      onPointerLeave={() => setActive(undefined)}
      onFocus={() => setActive(finding)}
      onBlur={() => setActive(undefined)}
      onKeyDown={(e) => {
        if (e.key === "Escape") setActive(undefined);
      }}
    >
      {active && (
        <Tooltip
          open
          arrow={false}
          trigger={[]}
          classNames={{ root: styles.windowTooltip }}
          title={<WindowTooltip finding={active} precise={precise} />}
        >
          <span className={styles.tipAnchor} />
        </Tooltip>
      )}
    </button>
  );
}

export const Timeline = memo(function Timeline({
  pending = false,
  items,
  filters,
  overview,
  total,
  onZoom,
  detectors,
  highlighted,
  onSelect,
}: {
  pending?: boolean;
  items: FindingRow[];
  filters?: FindingFilters;
  overview?: FindingOverview | null;
  total?: number;
  onZoom?: (filters: FindingFilters) => void;
  detectors: FindingDetector[];
  highlighted: string | null;
  onSelect: (id: string) => void;
}) {
  const chosenRow = useRef<string | null>(null);
  const [choices, setChoices] = useState<FindingRow[]>([]);
  const tracks = overview?.tracks ?? [];
  const distribution = useMemo(() => {
    if (!pending || !filters) return overview?.counts;
    const counts = Array<number>(48).fill(0);
    const range = histogramRange(
      filters.timestamp_from,
      filters.timestamp_to,
      counts.length,
    );
    if (!range) return undefined;
    for (const item of items) {
      const index = range.index(item.window_start);
      if (index === null) return undefined;
      counts[index]++;
    }
    return counts;
  }, [pending, filters, overview, items]);
  const layout = useMemo(
    () =>
      layoutWindows(
        items,
        pending || overview ? filters : undefined,
        overview?.tracks,
      ),
    [items, overview, filters, pending],
  );
  if (!layout)
    return (
      <Empty
        image={Empty.PRESENTED_IMAGE_SIMPLE}
        description={
          items.length
            ? "Границы окон не сохранены"
            : "За этот период находок нет"
        }
      />
    );

  const catalog = new Map(
    [...tracks, ...detectors].map((item) => [item.detector_id, item]),
  );
  for (const { finding } of layout.rows.flatMap((row) => row.marks)) {
    const id = finding.detector_id;
    if (!catalog.has(id)) catalog.set(id, finding);
  }
  const indexes = new Map(
    [...catalog.keys()].sort().map((id, index) => [id, index]),
  );
  const nameOf = (id: string) =>
    catalog.get(id)?.detector_name || "Имя не сохранено";
  const trackName = (id: string) => {
    const name = nameOf(id);
    return !catalog.get(id)?.detector_name ||
      [...catalog.keys()].some(
        (other) => other !== id && nameOf(other) === name,
      )
      ? `${name} · ${id.slice(-8)}`
      : name;
  };

  function swatch(detectorId: string, basis: TimeBasis): CSSProperties {
    const index = indexes.get(detectorId)!;
    return {
      backgroundColor: colors[index % colors.length],
      backgroundImage:
        patterns[
          (index + Math.floor(index / colors.length) + timeBasisOffset[basis]) %
            patterns.length
        ],
    };
  }

  const span = layout.end - layout.start;
  const band = (from: string, to: string) => {
    const position = (date: string) =>
      Math.min(
        1,
        Math.max(
          0,
          Number((timestampUs(date) ?? layout.start) - layout.start) /
            Number(span),
        ),
      );
    const start = position(from);
    return {
      left: start * 100 + "%",
      width: Math.max(0, position(to) - start) * 100 + "%",
    };
  };
  const precise = span < 2_000_000n;
  const divisions = precise ? 1 : 2;
  const ticks = Array.from({ length: divisions + 1 }, (_, index) => {
    const time = isoTime(
      layout.start + (span * BigInt(index)) / BigInt(divisions),
    );
    const label = localTime(time, precise);
    return {
      position: (index / divisions) * 100,
      label: precise ? label.split(", ").at(-1) : label,
    };
  });
  return (
    <>
      {distribution && filters && onZoom && total !== undefined && (
        <div className={styles.summary}>
          <div className={styles.metrics}>
            <section className={styles.tile}>
              Находки<strong>{total}</strong>
            </section>
            <section className={styles.tile}>
              Окна агрегатов<strong>{overview?.windows ?? "Уточняем…"}</strong>
            </section>
            <section className={styles.tile}>
              Исходные события
              <strong>
                {pending
                  ? "Проверяем…"
                  : (overview?.events ?? "Состав не подтверждён")}
              </strong>
            </section>
          </div>
          {total > 0 ? (
            <div className={styles.distribution}>
              <h3>
                <ColumnLabel
                  name="Количество находок по времени"
                  help="Каждый столбец считает находки по началу их окон в части выбранного периода с учётом фильтров. Выберите столбец для приближения."
                />
              </h3>
              <Histogram
                counts={distribution}
                from={filters.timestamp_from}
                to={filters.timestamp_to}
                zoom={(timestamp_from, timestamp_to) =>
                  onZoom({ ...filters, timestamp_from, timestamp_to })
                }
              />
            </div>
          ) : (
            <p>За этот период находок нет</p>
          )}
        </div>
      )}
      <h3>
        <ColumnLabel
          name="Окна находок"
          help="У обычного детектора одна дорожка. У детектора сущностей каждая сущность занимает свою дорожку на весь период. Оранжевый фон показывает прогрев, зелёный — доступные окна, штриховка — очищенные. Тонкие границы разделяют соседние окна. Выберите метку для перехода к строке. В плотной серии выберите нужную находку из списка."
        />{" "}
        · {displayZone}{" "}
        {pending && (
          <small role="status"> · Загружаем интервалы детекторов…</small>
        )}
      </h3>
      <Modal
        open={!!choices.length}
        title="Находки рядом"
        afterClose={() => {
          // The modal restores focus on close. Move to the new page only afterwards.
          const id = chosenRow.current;
          chosenRow.current = null;
          if (id) onSelect(id);
        }}
        footer={null}
        onCancel={() => setChoices([])}
      >
        {choices.map((row, i) => (
          <Button
            key={row.id}
            type="link"
            className={styles.rowLink}
            onClick={() => {
              chosenRow.current = row.id;
              setChoices([]);
            }}
          >
            {i + 1} · {localTime(row.window_start, precise)} ·{" "}
            {row.entity_value_json
              ? entityValue(row.entity_value_json) +
                " · " +
                row.entity_value_type
              : row.detector_name}{" "}
            · {measurement(row.grade)}
          </Button>
        ))}
      </Modal>
      <div className={styles.timelineScroll}>
        <div className={styles.timelineFrame}>
          <div className={styles.axis} aria-hidden="true">
            {ticks.map(({ position, label }) => (
              <span key={position} style={{ left: `${position}%` }}>
                {label}
              </span>
            ))}
          </div>
          {layout.rows.map(({ id, marks, depth, at }) => {
            const track = tracks.find((t) => t.detector_id === id);
            return (
              <div
                key={id}
                className={styles.detectorTrack}
                data-detector-track={id}
              >
                <div className={styles.trackLabel} title={trackName(id)}>
                  {trackName(id)}
                  {track && !track.available.length && (
                    <div>Нет доступных точек</div>
                  )}
                </div>
                <div
                  className={styles.windowPlot}
                  style={{ height: laneHeight + (depth - 1) * 23 }}
                >
                  {ticks.map(({ position }) => (
                    <span
                      key={position}
                      className={styles.gridLine}
                      aria-hidden="true"
                      style={{ left: `${position}%` }}
                    />
                  ))}
                  {track &&
                    (["available", "cleared"] as const).map((type) =>
                      track[type].map(([a, b]) => (
                        <span
                          key={type + a}
                          className={styles[type]}
                          title={localTime(a) + " — " + localTime(b)}
                          style={band(a, b)}
                        />
                      )),
                    )}
                  {track?.warmup_start &&
                    track.warmup_end &&
                    (timestampUs(track.warmup_start) ?? layout.end) <
                      layout.end &&
                    (timestampUs(track.warmup_end) ?? layout.start) >
                      layout.start && (
                      <Tooltip
                        arrow={false}
                        classNames={{ root: styles.windowTooltip }}
                        title={`Период прогрева · ${localTime(track.warmup_start)} — ${localTime(track.warmup_end)}`}
                        trigger={["hover", "focus", "click"]}
                      >
                        <span
                          role="img"
                          aria-label="Период прогрева"
                          tabIndex={0}
                          className={styles.warmup}
                          style={band(track.warmup_start, track.warmup_end)}
                        />
                      </Tooltip>
                    )}
                  {Array.from({ length: depth - 1 }, (_, i) => (
                    <span
                      className={styles.divider}
                      key={i}
                      style={{ top: (i + 1) * 23 + 5 }}
                    />
                  ))}
                  {marks.map(({ finding, lane, left, width }) => (
                    <WindowMark
                      key={finding.id}
                      finding={finding}
                      precise={precise}
                      id={`finding-window-${finding.id}`}
                      type="button"
                      className={styles.windowMark}
                      data-highlighted={highlighted === finding.id || undefined}
                      aria-label={`Находка: ${nameOf(finding.detector_id)}${finding.entity_value_json ? " · " + entityValue(finding.entity_value_json) : ""} · ${localTime(finding.window_start, precise)} — ${localTime(finding.window_end, precise)} · К строке таблицы`}
                      style={
                        {
                          "--window-start": `${left}%`,
                          "--hit-width": `${minimumHitWidth}px`,
                          width: `${width}%`,
                          top: lane * 23 + 6,
                          ...swatch(finding.detector_id, finding.time_basis),
                        } as CSSProperties
                      }
                      lane={lane}
                      at={at}
                      onClick={(event) => {
                        if (event.detail) {
                          const button = event.currentTarget;
                          const rect = button.getBoundingClientRect();
                          const x = event.clientX || rect.left + rect.width / 2;
                          const hitWidth =
                            minimumHitWidth *
                            (rect.height / button.offsetHeight || 1);
                          const hit = Array.from(
                            button.parentElement!.querySelectorAll<HTMLButtonElement>(
                              `[data-lane="${lane}"]`,
                            ),
                          ).filter((node) => {
                            const r = node.getBoundingClientRect();
                            const padding = Math.max(
                              0,
                              (hitWidth - r.width) / 2,
                            );
                            return (
                              x >= r.left - padding && x < r.right + padding
                            );
                          });
                          if (hit.length > 1) {
                            const ids = new Set(hit.map((node) => node.id));
                            setChoices(
                              marks
                                .filter((mark) =>
                                  ids.has("finding-window-" + mark.finding.id),
                                )
                                .map((mark) => mark.finding),
                            );
                            return;
                          }
                        }
                        onSelect(finding.id);
                      }}
                    />
                  ))}
                </div>
              </div>
            );
          })}
        </div>
      </div>
      {layout.count < items.length && (
        <p className={styles.description}>
          Находок без сохранённых границ окна: {items.length - layout.count}.
        </p>
      )}
    </>
  );
});
