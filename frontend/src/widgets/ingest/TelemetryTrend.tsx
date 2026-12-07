import { useMemo, useState } from "react";
import styles from "./TelemetryTrend.module.css";

type Point = Record<string, unknown>;
const formatValue = (value: number) =>
  value.toLocaleString("ru-RU", { maximumFractionDigits: 1 });
const formatTime = (value: string) =>
  new Date(value).toLocaleString("ru-RU", {
    day: "2-digit",
    month: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
  });

export function TelemetryTrend({
  title,
  unit,
  points,
  granularity,
  extract,
}: {
  title: string;
  unit: string;
  points: Point[];
  granularity: "minute" | "hour";
  extract: (point: Point) => number | null;
}) {
  const [selectedIndex, setSelectedIndex] = useState<number | null>(null);
  const interval = granularity === "minute" ? 60_000 : 3_600_000;
  const rows = useMemo(
    () =>
      points
        .map((point) => ({ at: String(point.at), value: extract(point) }))
        .filter((row) => Number.isFinite(Date.parse(row.at))),
    [points, extract],
  );
  const known = rows.filter((row) => row.value !== null);
  const maximum = Math.max(1, ...known.map((row) => row.value || 0));
  const start = rows.length ? Date.parse(rows[0].at) : 0;
  const end = rows.length ? Date.parse(rows[rows.length - 1].at) + interval : 1;
  const x = (time: number) =>
    62 + ((time - start) / Math.max(interval, end - start)) * 560;
  const y = (value: number) => 136 - (value / maximum) * 112;
  let path = "";
  let previous: number | null = null;
  let previousKnown = false;
  let missing = 0;
  const gapTimes: number[] = [];
  rows.forEach((row) => {
    const time = Date.parse(row.at);
    if (previous !== null && time - previous > interval * 1.5) {
      missing += Math.max(1, Math.round((time - previous) / interval) - 1);
      gapTimes.push((previous + time) / 2);
    }
    if (row.value === null) {
      missing += 1;
      previousKnown = false;
      gapTimes.push(time);
    } else {
      path += `${previousKnown && previous !== null && time - previous <= interval * 1.5 ? "L" : "M"}${x(time).toFixed(1)} ${y(row.value).toFixed(1)} `;
      previousKnown = true;
    }
    previous = time;
  });
  const index =
    selectedIndex !== null && selectedIndex < rows.length
      ? selectedIndex
      : rows.findIndex((row) => row.value !== null);
  const selected = index >= 0 ? rows[index] : null;
  const pointer = (clientX: number, left: number, width: number) => {
    if (!rows.length) return;
    const target =
      start +
      Math.max(0, Math.min(1, (((clientX - left) / width) * 640 - 62) / 560)) *
        (end - start);
    let nearest = 0;
    for (let at = 1; at < rows.length; at++)
      if (
        Math.abs(Date.parse(rows[at].at) - target) <
        Math.abs(Date.parse(rows[nearest].at) - target)
      )
        nearest = at;
    setSelectedIndex(nearest);
  };
  return (
    <section className={styles.chart} aria-label={title}>
      <h4>{title}</h4>
      <p className={styles.unit}>
        Единица: {unit}.{" "}
        {granularity === "minute" ? "Точка за минуту" : "Точка за час"}.
      </p>
      {known.length ? (
        <>
          <svg
            viewBox="0 0 640 184"
            role="img"
            aria-label={`${title}: ${known.length} измерений, ${missing} пропусков`}
            onPointerMove={(event) => {
              const rect = event.currentTarget.getBoundingClientRect();
              pointer(event.clientX, rect.left, rect.width);
            }}
          >
            {[0, 0.5, 1].map((fraction) => (
              <g key={fraction}>
                <line
                  x1="62"
                  x2="622"
                  y1={y(maximum * fraction)}
                  y2={y(maximum * fraction)}
                  stroke="currentColor"
                  opacity=".25"
                />
                <text x="56" y={y(maximum * fraction) + 4} textAnchor="end">
                  {formatValue(maximum * fraction)}
                </text>
              </g>
            ))}
            <path d={path} fill="none" stroke="#64f86a" strokeWidth="2.5" />
            {gapTimes.slice(0, 64).map((time, position) => (
              <line
                key={`${time}:${position}`}
                data-gap-marker="true"
                x1={x(time)}
                x2={x(time)}
                y1="24"
                y2="136"
                stroke="var(--color-warning)"
                strokeWidth="2"
                strokeDasharray="5 4"
              />
            ))}
            {selected?.value !== null && selected && (
              <circle
                cx={x(Date.parse(selected.at))}
                cy={y(selected.value)}
                r="5"
                fill="#64f86a"
                stroke="currentColor"
                strokeWidth="1"
              />
            )}
            <text x="62" y="169">
              {formatTime(rows[0].at)}
            </text>
            <text x="622" y="169" textAnchor="end">
              {formatTime(rows[rows.length - 1].at)}
            </text>
          </svg>
          <label className={styles.slider}>
            Выбрать точку графика
            <input
              type="range"
              min="0"
              max={rows.length - 1}
              value={index >= 0 ? index : 0}
              onChange={(event) => setSelectedIndex(Number(event.target.value))}
              aria-label={`Точка графика «${title}»`}
            />
          </label>
          <p className={styles.readout} aria-live="polite">
            {selected
              ? `${formatTime(selected.at)}: ${selected.value === null ? "измерение отсутствует" : `${formatValue(selected.value)} ${unit}`}`
              : "Измерений нет"}
            .
          </p>
          {missing > 0 && (
            <p>
              Пропусков измерений: {missing}. Пунктир отмечает отсутствие
              измерения; разрывы линии не означают ноль.
            </p>
          )}
        </>
      ) : (
        <p>
          Измерений за период нет. Нулевое значение показывается как точка, если
          оно подтверждено.
        </p>
      )}
    </section>
  );
}
