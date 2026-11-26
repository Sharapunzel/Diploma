import type { CSSProperties } from "react";
import { Empty, Tooltip } from "antd";
import type {
  FindingDetector,
  FindingRow,
  TimeBasis,
} from "../../app/api/findings";
import { timeBasisHelp, timeBasisLabel } from "../../features/findings/labels";
import { laneHeight, layoutWindows } from "../../features/findings/windows";
import { measurement } from "../../shared/format/measurement";
import { displayZone, localTime } from "../../shared/time/utc";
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

function WindowTooltip({ finding }: { finding: FindingRow }) {
  return (
    <dl className={styles.windowTooltipDetails}>
      <div>
        <dt>Начало окна</dt>
        <dd>{localTime(finding.window_start)}</dd>
      </div>
      <div>
        <dt>Конец окна</dt>
        <dd>{localTime(finding.window_end)}</dd>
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

export function Timeline({
  items,
  detectors,
  highlighted,
  onSelect,
}: {
  items: FindingRow[];
  detectors: FindingDetector[];
  highlighted: string | null;
  onSelect: (id: string) => void;
}) {
  const layout = layoutWindows(items);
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

  const catalog = new Map(detectors.map((item) => [item.detector_id, item]));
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
  const divisions = Math.min(
    Math.max(4, Math.ceil(layout.minWidth / 320)),
    Math.max(1, Math.floor(span / 1000)),
  );
  const ticks = Array.from({ length: divisions + 1 }, (_, index) => ({
    position: (index / divisions) * 100,
    label: localTime(
      new Date(layout.start + (span * index) / divisions).toISOString(),
    ),
  }));
  return (
    <>
      <div>Окна находок · {displayZone}</div>
      <div className={styles.timelineScroll}>
        <div
          className={styles.timelineFrame}
          style={{ minWidth: layout.minWidth + 168 }}
        >
          <div className={styles.axis} aria-hidden="true">
            {ticks.map(({ position, label }) => (
              <span key={position} style={{ left: `${position}%` }}>
                {label}
              </span>
            ))}
          </div>
          {layout.rows.map(({ id, marks, depth }) => (
            <div
              key={id}
              className={styles.detectorTrack}
              data-detector-track={id}
            >
              <div className={styles.trackLabel} title={trackName(id)}>
                {trackName(id)}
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
                {marks.map(({ finding, lane, left, width }) => (
                  <Tooltip
                    key={finding.id}
                    title={<WindowTooltip finding={finding} />}
                    trigger={["hover", "focus"]}
                    arrow={false}
                    classNames={{ root: styles.windowTooltip }}
                  >
                    <button
                      id={`finding-window-${finding.id}`}
                      type="button"
                      className={styles.windowMark}
                      data-highlighted={highlighted === finding.id || undefined}
                      aria-label={`Находка: ${nameOf(finding.detector_id)} · ${localTime(finding.window_start)} — ${localTime(finding.window_end)} · К строке таблицы`}
                      style={{
                        left: `${left}%`,
                        width: `${width}%`,
                        top: lane * 23 + 6,
                        ...swatch(finding.detector_id, finding.time_basis),
                      }}
                      onClick={() => onSelect(finding.id)}
                    />
                  </Tooltip>
                ))}
              </div>
            </div>
          ))}
        </div>
      </div>
      {layout.count < items.length && (
        <p className={styles.description}>
          Находок без сохранённых границ окна: {items.length - layout.count}.
        </p>
      )}
    </>
  );
}
