import { expect, test } from "vitest";
import type { FindingRow } from "../../app/api/findings";
import { layoutWindows } from "./windows";

const at = (seconds: number) =>
  new Date(Date.UTC(2026, 0, 1, 0, 0, seconds)).toISOString();
const period = { timestamp_from: at(0), timestamp_to: at(86400) };
function row(
  kind: "general" | "entity",
  start: number,
  id: string,
): FindingRow {
  return {
    id,
    kind,
    detector_id: kind,
    detector_name: kind,
    source_name: "test",
    late: false,
    accelerated_used: false,
    window_start: at(start),
    window_end: at(start + 1),
    time_basis: "event_time",
    grade: 1,
    confidence: 1,
  };
}
test("dense adjacent windows stay on one lane and only simultaneous entities stack", () => {
  const ordinary = Array.from({ length: 50 }, (_, i) =>
    row("general", i, String(i)),
  );
  const layout = layoutWindows(
    [
      ...ordinary,
      row("entity", 1, "a"),
      row("entity", 1, "b"),
      row("entity", 1, "c"),
      row("entity", 2, "d"),
    ],
    period,
  )!;
  expect(layout.count).toBe(54);
  const [entities, general] = layout.rows;
  expect(general.depth).toBe(1);
  expect(general.at(0, general.marks[1].left)).toBe(ordinary[1]);
  expect(general.at(0, general.marks[1].left / 2)).toBe(ordinary[0]);
  expect(general.at(0, 100)).toBeUndefined();
  expect(entities.at(0, entities.marks[0].left)?.id).toBe("a");
  expect(entities.at(1, entities.marks[0].left)?.id).toBe("b");
  expect(general.marks.every((mark) => mark.lane === 0)).toBe(true);
  expect(entities.depth).toBe(3);
  expect(entities.marks.map((mark) => mark.lane)).toEqual([0, 1, 2, 0]);
  expect(entities.marks[3].left).toBe(general.marks[2].left);
});
test("a detector keeps its track through warmup even with no findings", () => {
  const layout = layoutWindows(
    [],
    period,
    ["general", "entity"].map((id) => ({
      detector_id: id,
      detector_name: id,
      kind: id === "general" ? "general" : "entity",
      available: [],
      cleared: [],
      warmup_start: at(-1),
      warmup_end: at(60),
    })),
  )!;
  expect(layout.rows.map((row) => row.depth)).toEqual([1, 1]);
  expect(layout.start).toBe(BigInt(Date.parse(at(0))) * 1000n);
  expect(layout.count).toBe(0);
});
test("a sub-millisecond zoom clips marks without rounding either bound", () => {
  const layout = layoutWindows(
    [
      {
        ...row("general", 0, "a"),
        window_start: "2026-01-01T00:00:00.000102Z",
        window_end: "2026-01-01T00:00:00.000250Z",
      },
    ],
    {
      timestamp_from: "2026-01-01T00:00:00.000100Z",
      timestamp_to: "2026-01-01T00:00:00.000110Z",
    },
  )!;
  expect(layout.rows[0].marks[0]).toMatchObject({ left: 20, width: 80 });
});

test("reserves each exact entity key across all windows, including equal displayed values", () => {
  const keys = ["a", "b", "c"].map((letter) => letter.repeat(64));
  const entities = [[0, 1], [1], [2], [0, 1]].flatMap((ids, window) =>
    ids.map((i) => ({
      ...row("entity", window, window + "-" + i),
      entity_key: keys[i],
      entity_value_type: i === 0 ? "number" : "string",
      entity_value_json: i === 0 ? "1" : i === 1 ? '"1"' : '"app"',
    })),
  );
  for (const items of [entities, [...entities].reverse()]) {
    const [entity, ordinary] = layoutWindows(
      [...items, row("general", 0, "other")],
      period,
    )!.rows;
    expect(ordinary.depth).toBe(1);
    expect(entity.depth).toBe(3);
    const lanes = Object.fromEntries(
      entity.marks.map((mark) => [mark.finding.id, mark.lane]),
    );
    expect(entities.map(({ id }) => lanes[id])).toEqual([0, 1, 1, 2, 0, 1]);
  }
});
