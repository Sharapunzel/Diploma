import type { DetectorActivityWindow } from "../../app/api/detectors";

export function activityTimeline(
  windows: DetectorActivityWindow[],
  hideEmpty: boolean,
  keep?: string,
) {
  const bounds = new Map(
    windows.map((window) => [
      window.index,
      { start: Date.parse(window.start_utc), end: Date.parse(window.end_utc) },
    ]),
  );
  const bridges = new Map<number, number>();
  // Resolve long runs once, even when several series share the same gaps.
  for (let i = windows.length - 1; hideEmpty && i >= 0; i--) {
    const window = windows[i];
    if (
      window.empty_window &&
      !window.anomalous &&
      window.kind !== "unavailable" &&
      !(keep && window.finding_id === keep)
    ) {
      const range = bounds.get(window.index)!;
      bridges.set(range.start, bridges.get(range.end) ?? range.end);
    }
  }
  const items = windows.filter(
    (window) =>
      !hideEmpty ||
      !window.empty_window ||
      window.anomalous ||
      window.kind === "unavailable" ||
      (!!keep && window.finding_id === keep),
  );
  return {
    items,
    bounds,
    first: windows[0],
    last: windows.at(-1),
    follows(previous: DetectorActivityWindow, current: DetectorActivityWindow) {
      const end = bounds.get(previous.index)!.end;
      const start = bounds.get(current.index)!.start;
      return end === start || bridges.get(end) === start;
    },
  };
}

function numberParts(value: string) {
  const parsed = /^([+-]?)(\d*)(?:\.(\d+))?(?:e([+-]?\d+))?$/i.exec(value);
  if (!parsed || !(parsed[2] || parsed[3])) return null;
  const digits = parsed[2] + (parsed[3] ?? "");
  const exponent = Number(parsed[4] ?? 0) - (parsed[3]?.length ?? 0);
  if (
    !Number.isInteger(exponent) ||
    Math.abs(exponent) > 4096 ||
    digits.length > 1024
  )
    return null;
  return { coefficient: BigInt(parsed[1] + digits), exponent };
}

/** Preserve differences between exact decimal inputs before scaling to pixels. */
export function activityValueScale(values: (string | null)[], height: number) {
  const parts = [...new Set(values)].flatMap((label) => {
    const value = label === null ? null : numberParts(label);
    return label !== null && value ? [{ ...value, label }] : [];
  });
  if (!parts.length) return null;
  const exponent = parts.reduce(
    (min, value) => Math.min(min, value.exponent),
    parts[0].exponent,
  );
  const coordinates = new Map(
    parts.map(({ label, coefficient, exponent: own }) => [
      label,
      coefficient * 10n ** BigInt(own - exponent),
    ]),
  );
  let lowLabel = parts[0].label,
    highLabel = lowLabel;
  let low = coordinates.get(lowLabel)!,
    high = low;
  for (const [label, value] of coordinates) {
    if (value < low) {
      lowLabel = label;
      low = value;
    }
    if (value >= high) {
      highLabel = label;
      high = value;
    }
  }
  return {
    low: lowLabel,
    high: highLabel,
    position(label: string | null) {
      const value = label === null ? undefined : coordinates.get(label);
      if (value === undefined) return null;
      if (low === high) return height / 2;
      return (
        height *
        (1 - Number(((value - low) * 1_000_000n) / (high - low)) / 1_000_000)
      );
    },
  };
}

export function activityLine(
  windows: DetectorActivityWindow[],
  x: (window: DetectorActivityWindow) => number,
  y: (window: DetectorActivityWindow) => number | null,
  follows = (left: DetectorActivityWindow, right: DetectorActivityWindow) =>
    left.end_utc === right.start_utc,
) {
  let previous: DetectorActivityWindow | null = null;
  return windows
    .flatMap((window) => {
      const value = y(window);
      if (value === null) {
        previous = null;
        return [];
      }
      const contiguous = previous !== null && follows(previous, window);
      previous = window;
      return [`${contiguous ? "L" : "M"}${x(window)},${value}`];
    })
    .join(" ");
}
