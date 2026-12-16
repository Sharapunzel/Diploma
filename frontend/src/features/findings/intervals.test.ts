import { expect, it } from "vitest";
import { histogramRange, isoTime, timestampUs } from "./intervals";

it.each([30, 48])(
  "matches server floor division on both sides of all %i half-open bins",
  (count) => {
    const from = "2026-12-10T18:55:00.987653+00:00";
    const to = "2026-12-10T18:55:01.987654Z";
    const range = histogramRange(from, to, count)!;
    const start = BigInt(Date.UTC(2026, 11, 10, 18, 55)) * 1000n + 987653n;
    const duration = 1000001;
    const edges = Array.from({ length: count + 1 }, (_, i) =>
      Number(timestampUs(range.edge(i))! - start),
    );
    expect(range.edge(0)).toBe(from);
    expect(range.edge(count)).toBe(to);
    for (const boundary of edges) {
      for (const offset of [boundary - 1, boundary, boundary + 1]) {
        const expected =
          offset < 0 || offset >= duration
            ? null
            : Math.floor((offset * count) / duration);
        const hits = edges
          .slice(0, -1)
          .flatMap((left, i) =>
            left <= offset && offset < edges[i + 1] ? [i] : [],
          );
        expect(hits).toEqual(expected === null ? [] : [expected]);
        expect(range.index(isoTime(start + BigInt(offset)))).toBe(expected);
      }
    }
  },
);

it.each([
  [30, "033500", "033334"],
  [48, "020900", "020834"],
] as const)(
  "retains the record in the second of %i bins",
  (count, instant, lower) => {
    const range = histogramRange(
      "2026-12-10T18:55:00Z",
      "2026-12-10T18:55:01Z",
      count,
    )!;
    expect(range.edge(1)).toBe("2026-12-10T18:55:00." + lower + "Z");
    expect(range.index("2026-12-10T18:55:00." + instant + "Z")).toBe(1);
  },
);

it("preserves the fractional origin even for zooms shorter than the number of bins", () => {
  const range = histogramRange(
    "1969-12-31T23:59:59.999998Z",
    "1970-01-01T00:00:00.000001Z",
    48,
  )!;
  expect(range.edge(1)).toBe("1969-12-31T23:59:59.999999Z");
  expect(range.index(range.edge(1))).toBe(16);
  expect(range.index("1970-01-01T00:00:00Z")).toBe(32);
  expect(range.index(range.edge(48))).toBeNull();
});
