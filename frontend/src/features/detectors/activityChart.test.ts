import { expect, it } from "vitest";
import type { DetectorActivityWindow } from "../../app/api/detectors";
import { exactMeasurement } from "../../shared/format/measurement";
import {
  activityLine,
  activityTimeline,
  activityValueScale,
} from "./activityChart";

it("prints the original precision in window details", () => {
  expect(
    ["0", "0.003", "0.004", "1152921504606846977", null].map(exactMeasurement),
  ).toEqual(["0", "0,003", "0,004", "1152921504606846977", "Нет данных"]);
});

it("keeps adjacent large integers and exact decimal expectations distinct on the plot", () => {
  const first = "1152921504606846976.25";
  const second = "1152921504606846977";
  const third = "1152921504606846978";
  const scale = activityValueScale([first, second, third, null], 70)!;
  expect(scale.position(first)).toBe(70);
  expect(scale.position(second)).toBeCloseTo(40, 3);
  expect(scale.position(third)).toBe(0);
  expect(scale.position(null)).toBeNull();
});

it("preserves the hour and the line break across a hidden half-hour window", () => {
  const anchor = Date.parse("2026-11-24T00:00:00Z");
  const halfHour = 30 * 60 * 1000;
  const windows = [0, 1, 2].map((index) => ({
    index,
    start_utc: new Date(anchor + index * halfHour).toISOString(),
    end_utc: new Date(anchor + (index + 1) * halfHour).toISOString(),
    empty_window: index === 1,
    finding_id: index === 1 ? "focused-finding" : null,
  })) as DetectorActivityWindow[];
  const shown = activityTimeline(windows, true);
  expect(shown.items.map(({ index }) => index)).toEqual([0, 2]);
  expect(shown.bounds.get(2)!.start - shown.bounds.get(0)!.start).toBe(
    60 * 60 * 1000,
  );
  const minutes = (window: DetectorActivityWindow) =>
    (shown.bounds.get(window.index)!.start - anchor) / 60_000;
  expect(activityLine(shown.items, minutes, () => 5, shown.follows)).toBe(
    "M0,5 M60,5",
  );
  const focused = activityTimeline(windows, true, "focused-finding");
  expect(activityLine(focused.items, minutes, () => 5, focused.follows)).toBe(
    "M0,5 L30,5 L60,5",
  );
  const hiddenAtEdge = activityTimeline(
    [{ ...windows[0], empty_window: true }, ...windows.slice(1)],
    true,
  );
  expect(hiddenAtEdge.first).toBeDefined();
  expect(hiddenAtEdge.bounds.get(hiddenAtEdge.first.index)!.start).toBe(anchor);
});

it("breaks each series at missing measurements or non-adjacent event windows", () => {
  const items = [0, 1, 2, 4, 5].map(
    (index): DetectorActivityWindow => ({
      index,
      start_utc: String(index),
      end_utc: String(index + 1),
      kind: index === 2 ? "skipped" : "evaluated",
      actual: index === 2 ? null : String(index),
      expected: null,
      expected_origin: null,
      anomalous: false,
      confidence: null,
      zeroed: false,
      reason: null,
    }),
  );
  expect(
    activityLine(
      items,
      (window) => window.index,
      (window) => (window.actual === null ? null : Number(window.actual)),
    ),
  ).toBe("M0,0 L1,1 M4,4 L5,5");
  expect(
    activityLine(
      items.filter((window) => window.index !== 2),
      (window) => window.index,
      () => 0,
    ),
  ).toBe("M0,0 L1,0 M4,0 L5,0");
});
