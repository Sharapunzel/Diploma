import type { FindingRow } from "../../app/api/findings";

const minimumHitWidth = 14;
export const laneHeight = 34;

export function windowBounds(finding: FindingRow) {
  const start = Date.parse(finding.window_start ?? "");
  const end = Date.parse(finding.window_end ?? "");
  return Number.isFinite(start) && Number.isFinite(end) && start < end
    ? { start, end }
    : null;
}

export function layoutWindows(findings: FindingRow[]) {
  const windows = findings.flatMap((finding) => {
    const bounds = windowBounds(finding);
    return bounds ? [{ finding, ...bounds }] : [];
  });
  if (!windows.length) return null;
  windows.sort((left, right) => left.start - right.start);
  const start = windows[0].start;
  const end = Math.max(...windows.map((window) => window.end));
  const span = end - start;
  const shortest = Math.min(
    ...windows.map((window) => window.end - window.start),
  );
  const minWidth = Math.min(
    4800,
    Math.max(720, Math.ceil((span / shortest) * minimumHitWidth)),
  );
  const minimumHitDuration = (minimumHitWidth / minWidth) * span;
  const grouped = new Map<string, typeof windows>();
  for (const window of windows) {
    const group = grouped.get(window.finding.detector_id) ?? [];
    group.push(window);
    grouped.set(window.finding.detector_id, group);
  }
  const rows = [...grouped.entries()]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([id, group]) => {
      const occupiedUntil: number[] = [];
      const marks = group.map(({ finding, start: left, end: right }) => {
        const available = occupiedUntil.findIndex((until) => until <= left);
        const lane = available < 0 ? occupiedUntil.length : available;
        occupiedUntil[lane] = Math.max(right, left + minimumHitDuration);
        return {
          finding,
          lane,
          left: ((left - start) / span) * 100,
          width: ((right - left) / span) * 100,
        };
      });
      return { id, marks, depth: occupiedUntil.length };
    });
  return { rows, count: windows.length, start, end, minWidth };
}
