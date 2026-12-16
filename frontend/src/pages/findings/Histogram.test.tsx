import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import { localTime } from "../../shared/time/utc";
import { Histogram } from "./Histogram";

afterEach(cleanup);

const start = "2026-01-01T00:00:00.000Z";
const stop = "2026-01-01T00:00:01.000Z";
function at(us: number) {
  const ms = new Date(Date.parse(start) + Math.floor(us / 1000)).toISOString();
  return us % 1000
    ? ms.replace("Z", String(us % 1000).padStart(3, "0") + "Z")
    : ms;
}

it("distinguishes all 30 one-second activity bins with identical counts", async () => {
  render(<Histogram from={start} to={stop} counts={Array(30).fill(1)} />);
  const bars = screen.getAllByRole("button");
  expect(new Set(bars.map((bar) => bar.getAttribute("aria-label"))).size).toBe(
    30,
  );
  for (const [index, from, to] of [
    [0, 0, 33334],
    [1, 33334, 66667],
    [15, 500000, 533334],
    [29, 966667, 1000000],
  ]) {
    const label =
      localTime(at(from), true) +
      " — " +
      localTime(at(to), true) +
      " · 1 событие";
    expect(bars[index].getAttribute("aria-label")).toBe(label);
    fireEvent.focus(bars[index]);
    expect(
      await screen.findByText(label, { selector: '[role="tooltip"]' }),
    ).toBeTruthy();
    fireEvent.blur(bars[index]);
  }
});

it("zooms the upper histogram to the exact interval announced by the button", async () => {
  const zoom = vi.fn();
  const { rerender } = render(
    <Histogram from={start} to={stop} counts={Array(48).fill(2)} zoom={zoom} />,
  );
  const bars = screen.getAllByRole("button");
  for (const [index, from, to] of [
    [0, 0, 20834],
    [1, 20834, 41667],
    [24, 500000, 520834],
    [47, 979167, 1000000],
  ]) {
    const label =
      localTime(at(from), true) +
      " — " +
      localTime(at(to), true) +
      " · 2 находок";
    expect(bars[index].getAttribute("aria-label")).toContain(label);
    fireEvent.focus(bars[index]);
    expect(
      await screen.findByText(bars[index].getAttribute("aria-label")!, {
        selector: '[role="tooltip"]',
      }),
    ).toBeTruthy();
    fireEvent.click(bars[index]);
    fireEvent.blur(bars[index]);
    expect(zoom).toHaveBeenLastCalledWith(at(from), at(to));
  }
  rerender(
    <Histogram
      from={start}
      to={at(48000000)}
      counts={Array(48).fill(2)}
      zoom={zoom}
    />,
  );
  expect(screen.getAllByRole("button")[0].getAttribute("aria-label")).toContain(
    localTime(start) + " — " + localTime(stop),
  );
});
