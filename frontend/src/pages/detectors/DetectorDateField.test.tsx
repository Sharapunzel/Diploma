import { useState } from "react";
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, expect, it } from "vitest";
import { DetectorDateField } from "./DetectorDateField";

afterEach(cleanup);

function EditingDate({ zone }: { zone: string }) {
  const [value, setValue] = useState("");
  return (
    <>
      <DetectorDateField
        field="boundary"
        label="Граница"
        help="Начало периода."
        value={value}
        onChange={setValue}
        zone={zone}
        disabled={false}
      />
      <output aria-label="Сохранённое время">{value}</output>
    </>
  );
}

it("resolves a pending repeated hour in its displayed zone and then displays the chosen instant in the new zone", () => {
  const { rerender } = render(<EditingDate zone="America/New_York" />);
  const input = screen.getByLabelText("Граница", {
    exact: true,
  }) as HTMLInputElement;
  const stored = screen.getByLabelText("Сохранённое время");
  fireEvent.change(input, { target: { value: "2026-11-01T01:30:25" } });
  expect(stored.textContent).toBe("");
  rerender(<EditingDate zone="UTC" />);
  expect(input.value.replace(/\.0+$/, "")).toBe("2026-11-01T01:30:25");
  expect(
    screen.getByText(/Незавершённый ввод в поясе America\/New_York/),
  ).toBeTruthy();
  expect(stored.textContent).toBe("");

  fireEvent.mouseDown(
    screen.getByRole("combobox", { name: "Граница · смещение" }),
  );
  fireEvent.click(screen.getByTitle(/GMT-05:00/));
  expect(stored.textContent).toBe("2026-11-01T06:30:25.000Z");
  expect(input.value.replace(/\.0+$/, "")).toBe("2026-11-01T06:30:25");
  expect(
    screen.queryByRole("combobox", { name: "Граница · смещение" }),
  ).toBeNull();
});

it("keeps a nonexistent wall time invalid across a zone change until the user clears and reenters it", () => {
  const { rerender } = render(<EditingDate zone="America/New_York" />);
  const input = screen.getByLabelText("Граница", {
    exact: true,
  }) as HTMLInputElement;
  const stored = screen.getByLabelText("Сохранённое время");
  fireEvent.change(input, { target: { value: "2026-03-08T02:30:25" } });
  rerender(<EditingDate zone="UTC" />);
  expect(screen.getByRole("alert").textContent).toContain(
    "Такого местного времени",
  );
  expect(stored.textContent).toBe("");
  fireEvent.change(input, { target: { value: "" } });
  fireEvent.change(input, { target: { value: "2026-03-08T02:30:25" } });
  expect(stored.textContent).toBe("2026-03-08T02:30:25.000Z");
});
