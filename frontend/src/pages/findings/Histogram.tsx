import { Tooltip } from "antd";
import { histogramRange } from "../../features/findings/intervals";
import { localTime } from "../../shared/time/utc";
import styles from "./Findings.module.css";

const plural = new Intl.PluralRules("ru-RU");
function eventUnit(count: number) {
  switch (plural.select(count)) {
    case "one":
      return " событие";
    case "few":
      return " события";
    default:
      return " событий";
  }
}

export function Histogram({
  counts,
  from,
  to,
  zoom,
  partial = false,
}: {
  counts: number[];
  from: string;
  to: string;
  zoom?: (from: string, to: string) => void;
  partial?: boolean;
}) {
  const max = Math.max(0, ...counts);
  const range = histogramRange(from, to, counts.length);
  if (!range) return null;
  const stepSeconds = Number(range.duration) / counts.length / 1_000_000;
  const stepText =
    stepSeconds >= 3600 && stepSeconds % 60 === 0
      ? Math.floor(stepSeconds / 3600) +
        " ч " +
        Math.round((stepSeconds % 3600) / 60) +
        " мин"
      : stepSeconds >= 60 && stepSeconds % 60 === 0
        ? stepSeconds / 60 + " мин"
        : stepSeconds < 0.001
          ? Number((stepSeconds * 1_000_000).toFixed(3)) + " мкс"
          : Number(stepSeconds.toFixed(6)) + " с";
  const edges = Array.from({ length: counts.length + 1 }, (_, i) =>
    range.edge(i),
  );
  const labels = edges.map((edge) => localTime(edge, range.fractional));
  return (
    <>
      <p className={styles.description}>
        Шаг {stepText} · максимум {max} · ← → для перехода
      </p>
      <div className={styles.histogram} data-compact={!zoom}>
        {counts.map((n, i) => {
          const canZoom =
            n > 0 && range.duration > 1n && edges[i] !== edges[i + 1];
          const label =
            labels[i] +
            " — " +
            labels[i + 1] +
            " · " +
            (partial ? "Подтверждено " : "") +
            n +
            (zoom
              ? " находок" + (canZoom ? " · Нажмите, чтобы приблизить" : "")
              : eventUnit(n));
          return (
            <Tooltip
              title={label}
              arrow={false}
              classNames={{ root: styles.windowTooltip }}
              key={i}
              trigger={["focus", "hover", "click"]}
            >
              <button
                type="button"
                aria-label={label}
                tabIndex={i === 0 ? 0 : -1}
                onKeyDown={(event) => {
                  const destination = {
                    ArrowLeft: i - 1,
                    ArrowRight: i + 1,
                    Home: 0,
                    End: counts.length - 1,
                  }[event.key];
                  if (destination === undefined) return;
                  event.preventDefault();
                  const buttons =
                    event.currentTarget.parentElement?.querySelectorAll(
                      "button",
                    );
                  buttons?.[destination]?.focus();
                }}
                onClick={() => {
                  if (canZoom) zoom?.(edges[i], edges[i + 1]);
                }}
              >
                <span
                  style={{
                    height: n
                      ? Math.max(3, (100 * n) / max) + "%"
                      : partial
                        ? "0px"
                        : "1px",
                  }}
                />
              </button>
            </Tooltip>
          );
        })}
      </div>
      <div className={styles.timelineTools} data-compact={!zoom}>
        <small>{labels[0]}</small>
        <small>{labels[counts.length]}</small>
      </div>
    </>
  );
}
