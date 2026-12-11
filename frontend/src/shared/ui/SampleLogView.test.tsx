import { afterEach, expect, it } from "vitest";
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { SampleLogView } from "./SampleLogView";

afterEach(cleanup);

it("formats a JSON event without rounding its numbers and restores its exact text", () => {
  const log =
    '{"Channel":"Security","EventRecordID":9007199254740993,"Message":"line\\r\\nnext"}';
  render(<SampleLogView log={log} />);

  const toggle = screen.getByRole("checkbox", { name: "Форматировать JSON" });
  const record = screen.getByText(/"Channel": "Security"/, { selector: "pre" });
  expect((toggle as HTMLInputElement).checked).toBe(true);
  expect(record.textContent).toContain('"EventRecordID": 9007199254740993');
  expect(record.textContent).toContain('"Message": "line\\r\\nnext"');

  fireEvent.click(toggle);
  expect(record.textContent).toBe(log);
});

it("leaves a plain log line unchanged without a JSON toggle", () => {
  const log = "  plain log line  ";
  const { container } = render(<SampleLogView log={log} />);
  expect(
    screen.queryByRole("checkbox", { name: "Форматировать JSON" }),
  ).toBeNull();
  expect(container.querySelector("pre")?.textContent).toBe(log);
});
