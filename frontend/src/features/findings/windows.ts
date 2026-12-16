import type { FindingRow, FindingFilters, Track } from "../../app/api/findings";

import { timestampUs } from "./intervals";

export const minimumHitWidth = 14;
export const laneHeight = 34;

export function windowBounds(finding: FindingRow) {
  const start = timestampUs(finding.window_start);
  const end = timestampUs(finding.window_end);
  return start !== null && end !== null && start < end ? { start, end } : null;
}

export function layoutWindows(
  findings: FindingRow[],
  period?: FindingFilters,
  tracks: Track[] = [],
) {
  const windows = findings.flatMap((finding) => {
    const bounds = windowBounds(finding);
    return bounds ? [{ finding, ...bounds }] : [];
  });
  if (!windows.length && !period) return null;
  windows.sort((left, right) => Number(left.start - right.start));
  const start = period ? timestampUs(period.timestamp_from) : windows[0].start;
  const end = period
    ? timestampUs(period.timestamp_to)
    : windows.reduce(
        (latest, item) => (item.end > latest ? item.end : latest),
        windows[0].end,
      );
  if (start === null || end === null || end <= start) return null;
  const span = Number(end - start);
  const shortest = windows.reduce(
    (shortest, item) => Math.min(shortest, Number(item.end - item.start)),
    Infinity,
  );
  const minWidth = Math.min(
    960,
    Math.max(720, Math.ceil((span / shortest) * minimumHitWidth)),
  );

  const grouped = new Map<string, typeof windows>();
  for (const track of tracks) grouped.set(track.detector_id, []);
  for (const window of windows) {
    const group = grouped.get(window.finding.detector_id) ?? [];
    group.push(window);
    grouped.set(window.finding.detector_id, group);
  }
  const rows = [...grouped.entries()]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([id, group]) => {
      // Reserve a lane for the entire period, including gaps in observation.
      const keys = [
        ...new Set(
          group.flatMap(({ finding }) =>
            finding.kind === "entity" && finding.entity_key
              ? [finding.entity_key]
              : [],
          ),
        ),
      ].sort();
      const lanes = new Map(keys.map((key, i) => [key, i]));
      const anonymous = new Map<string, number>();
      let depth = Math.max(1, lanes.size);
      const marks = group.map(({ finding, start: left, end: right }) => {
        let lane = 0;
        if (finding.kind === "entity") {
          if (finding.entity_key) lane = lanes.get(finding.entity_key)!;
          else {
            // Old snapshots without identity can only be distinguished inside their window.
            const key = left + "-" + right;
            lane = lanes.size + (anonymous.get(key) ?? 0);
            anonymous.set(key, lane + 1 - lanes.size);
            depth = Math.max(depth, lane + 1);
          }
        }
        return {
          finding,
          lane,
          left: Math.min(1, Math.max(0, Number(left - start) / span)) * 100,
          width:
            Math.max(
              0,
              Number(
                (right < end ? right : end) - (left > start ? left : start),
              ) / span,
            ) * 100,
        };
      });
      // Chromium may hit the neighbour of a fractional-pixel edge. Resolve
      // pointer positions on their own lane without reading every DOM box.
      const byLane = Array.from({ length: depth }, () => [] as typeof marks);
      for (const mark of marks) byLane[mark.lane].push(mark);
      function at(lane: number, percent: number) {
        const list = byLane[lane];
        let low = 0,
          high = list.length;
        while (low < high) {
          const middle = Math.floor((low + high) / 2);
          if (list[middle].left <= percent) low = middle + 1;
          else high = middle;
        }
        const mark = list[low - 1];
        return mark && percent < mark.left + mark.width
          ? mark.finding
          : undefined;
      }
      return { id, marks, depth, at };
    });
  return { rows, count: windows.length, start, end, minWidth };
}
