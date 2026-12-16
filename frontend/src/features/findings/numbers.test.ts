import { expect, test } from "vitest";
import { contributionShares, compareValues } from "./numbers";

test("the 5% threshold is strict and independent of presentation rounding", () => {
  const shares = contributionShares([89.99999, 5.00001, 5, 0]);
  expect(shares.map((s) => s.significant)).toEqual([true, true, false, false]);
  expect(shares[2].share).toBe(0.05);
  expect(contributionShares(Array(20).fill(1)).some((s) => s.significant)).toBe(
    false,
  );
  expect(
    contributionShares([0, 0]).every((s) => !s.share && !s.significant),
  ).toBe(true);
});

test("sorts unrounded decimals, large counters and missing values independently", () => {
  expect(compareValues("0.001", "0.002")).toBeLessThan(0);
  expect(
    compareValues("1152921504606846977", "1152921504606846976.75"),
  ).toBeGreaterThan(0);
  expect(compareValues("-2e-7", "-0.0000002")).toBe(0);
  expect(compareValues(null, "0")).toBeGreaterThan(0);
});
