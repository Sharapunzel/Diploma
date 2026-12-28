import {
  act,
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import { runInAction } from "mobx";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router-dom";
import { afterEach, expect, it, vi } from "vitest";
import { ApiError } from "../../app/api/client";
import type {
  FindingCard,
  FindingDetector,
  FindingRow,
} from "../../app/api/findings";
import { StoresProvider } from "../../app/providers/StoresProvider";
import { AppStores } from "../../app/stores/AppStores";
import { FindingsPage } from "./FindingsPage";
import { Timeline } from "./Timeline";

const id = "00000000-0000-4000-8000-000000000042";
const source = "00000000-0000-4000-8000-000000000059";
const start = "2026-11-12T20:00:00.123456Z";
const end = "2026-11-12T20:00:00.123457Z";
const fixture: FindingCard = {
  id,
  detector_id: id,
  detector_name: "Детектор А",
  source_name: "Источник А",
  time_basis: "event_time",
  window_start: start,
  window_end: "2026-11-12T20:02:00.123456Z",
  grade: 0.8,
  confidence: 0.75,
  late: true,
  accelerated_used: true,
  aggregate_name: "Агрегат А",
  source_id: source,
  event_range: { timestamp_from: start, timestamp_to: end },
  event_range_reason: null,
  aggregation_started_at: start,
  aggregation_completed_at: end,
  evaluation_started_at: end,
  evaluation_completed_at: end,
  expected_origin: "aws_rcf",
  features: [
    {
      key: "first",
      name: "Первый",
      actual: "1152921504606846977",
      expected: "1152921504606846976.75",
      attribution: 3,
    },
    {
      key: "second",
      name: "Второй",
      actual: "0.003",
      expected: "0.004",
      attribution: 1,
    },
    {
      key: "third",
      name: "Третий",
      actual: "0",
      expected: null,
      attribution: 0,
    },
  ],
};
function setup(
  card = fixture,
  failFirst = true,
  rows: FindingRow[] = [fixture],
  offPage?: FindingRow,
) {
  const stores = new AppStores();
  runInAction(() => {
    stores.session.data = {
      authenticated: true,
      user: {
        id: "reader",
        username: "reader",
        email: null,
        display_name: "Reader",
      },
      role: "reader",
      permissions: ["events.read", "findings.read"],
      authentication_method: "local",
      csrf_token: "csrf",
    };
    stores.session.state = "authenticated";
  });
  let first = true;
  const request = vi.fn(async (path: string) => {
    const all = offPage ? [...rows, offPage] : rows;
    if (path === "/findings/detectors") return all;
    if (path === `/findings/${id}/statistics`)
      return { status: "unavailable", counts: [], count: null };
    if (path === `/findings/${id}`) return card;
    const chart = path.startsWith("/findings/timeline?");
    if (chart || path.startsWith("/findings?")) {
      if (!chart && first && failFirst) {
        first = false;
        throw new ApiError(503, "service_unavailable");
      }
      const query = new URLSearchParams(path.split("?")[1]);
      const filtered = query.get("grade_min") === "0.9";
      const nextPage =
        !chart &&
        offPage &&
        (query.get("anchor_id") === offPage.id || query.get("offset") === "25");
      return {
        items: filtered ? [] : chart ? all : nextPage ? [offPage] : rows,
        total: filtered ? 0 : chart ? all.length : offPage ? 26 : rows.length,
        limit: chart ? 100 : 25,
        offset: nextPage ? 25 : 0,
      };
    }
    throw new Error(`Unexpected findings request ${path}`);
  });
  stores.api.request = request as typeof stores.api.request;
  render(
    <StoresProvider stores={stores}>
      <MemoryRouter>
        <FindingsPage />
      </MemoryRouter>
    </StoresProvider>,
  );
  return { request };
}

afterEach(cleanup);

it("groups windows by detector and explains the time basis on each window", async () => {
  const second = {
    ...fixture,
    id: source,
    detector_id: source,
    detector_name: "Детектор Б",
    window_start: "2026-11-12T20:01:00.123456Z",
    window_end: "2026-11-12T20:05:00.123456Z",
  };
  const legacy = {
    ...second,
    id: "00000000-0000-4000-8000-000000000061",
    time_basis: "availability_at",
  } as const;
  const detectors = [fixture, second];
  const chart = (
    items: FindingRow[],
    options: FindingDetector[] = detectors,
  ) => (
    <Timeline
      items={items}
      detectors={options}
      highlighted={null}
      onSelect={vi.fn()}
    />
  );
  const items = [fixture, second, legacy];
  const { rerender } = render(chart(items));
  expect(screen.queryByRole("heading", { name: "Детекторы" })).toBeNull();
  expect(screen.getByText("Детектор Б")).toBeTruthy();

  const mark = (row: FindingRow) =>
    document.getElementById("finding-window-" + row.id)!;
  const first = mark(fixture);
  const middle = mark(second);
  const last = mark(legacy);
  fireEvent.focus(last);
  const tooltip = within(await screen.findByRole("tooltip"));
  expect(tooltip.getByText("Время доступности данных")).toBeTruthy();
  expect(tooltip.getByText(/Когда запись сохранилась/)).toBeTruthy();
  fireEvent.blur(last);
  expect(first.getAttribute("aria-label")).not.toMatch(/:\d{2}\.\d+/);
  expect(first.style.width).toBe("40%");
  expect(middle.style.getPropertyValue("--window-start")).toBe("20%");
  expect(middle.style.width).toBe("80%");
  expect(last.style.getPropertyValue("--window-start")).toBe(
    middle.style.getPropertyValue("--window-start"),
  );
  expect(last.style.width).toBe(middle.style.width);
  expect(first.closest("[data-detector-track]")).not.toBe(
    middle.closest("[data-detector-track]"),
  );
  expect(last.closest("[data-detector-track]")).toBe(
    middle.closest("[data-detector-track]"),
  );
  expect(last.style.top).toBe(middle.style.top);
  const color = middle.style.backgroundColor;
  expect(color).not.toBe(first.style.backgroundColor);
  expect(color).toBe(last.style.backgroundColor);
  expect(middle.style.backgroundImage).not.toBe(last.style.backgroundImage);

  rerender(chart([legacy]));
  expect(mark(legacy).style.backgroundColor).toBe(color);
  rerender(
    chart(items, [
      fixture,
      { ...second, detector_name: fixture.detector_name },
    ]),
  );
  expect(
    screen.getByText(`${fixture.detector_name} · ${id.slice(-8)}`),
  ).toBeTruthy();
  expect(
    screen.getByText(`${fixture.detector_name} · ${source.slice(-8)}`),
  ).toBeTruthy();
});

it("shows bare names and explains rows without special evaluation flags", async () => {
  await act(async () => {
    setup(fixture, false, [
      fixture,
      {
        ...fixture,
        id: source,
        detector_id: source,
        late: false,
        accelerated_used: false,
      },
    ]);
  });
  const table = screen.getByRole("region", { name: "Список находок" });
  expect(
    within(table)
      .getByRole("columnheader", { name: /^Окно/ })
      .getAttribute("aria-sort"),
  ).toBe("descending");
  expect(
    within(table).getByRole("columnheader", { name: /^Отметки/ }),
  ).toBeTruthy();
  expect(
    within(table).getAllByRole("button", {
      name: fixture.detector_name!,
    }),
  ).toHaveLength(2);
  expect(within(table).getByText("Без отметок")).toBeTruthy();
  expect(within(table).getByText("Запоздалая оценка")).toBeTruthy();
});

it("jumps to the finding on another table page and back to its window", async () => {
  const newer = {
    ...fixture,
    id: source,
    detector_id: source,
    detector_name: "Более новый детектор",
    window_start: "2026-11-12T21:00:00.000Z",
    window_end: "2026-11-12T21:02:00.000Z",
  };
  const { request } = setup(fixture, true, [newer], fixture);
  expect(
    screen
      .getByRole("region", { name: "Таймлайн находок" })
      .getAttribute("aria-busy"),
  ).toBe("true");
  const table = screen.getByRole("region", { name: "Список находок" });
  expect(
    await within(table).findByText("Не удалось загрузить находки"),
  ).toBeTruthy();
  fireEvent.click(within(table).getByRole("button", { name: "Повторить" }));
  const timeline = screen.getByRole("region", { name: "Таймлайн находок" });
  const column = await within(timeline).findByRole("button", {
    name: /^Находка: Детектор А/,
  });
  fireEvent.click(column);
  await waitFor(() => {
    const row = document.getElementById("finding-row-" + id);
    expect(row?.getAttribute("data-highlighted")).toBe("true");
    expect(document.activeElement).toBe(row);
  });
  expect(
    request.mock.calls.some(
      ([path]) =>
        path.startsWith("/findings?") &&
        new URLSearchParams(path.split("?")[1]).get("anchor_id") === id,
    ),
  ).toBe(true);
  expect(
    screen.getByTitle("2").classList.contains("ant-pagination-item-active"),
  ).toBe(true);
  vi.useFakeTimers();
  try {
    fireEvent.click(within(table).getByRole("button", { name: "На графике" }));
    expect(
      screen.getByTitle("2").classList.contains("ant-pagination-item-active"),
    ).toBe(true);
    expect(column.getAttribute("data-highlighted")).toBe("true");
    expect(document.activeElement).toBe(column);
    act(() => vi.advanceTimersByTime(1999));
    expect(column.getAttribute("data-highlighted")).toBe("true");
    act(() => vi.advanceTimersByTime(1));
    expect(column.getAttribute("data-highlighted")).toBe("true");
  } finally {
    vi.useRealTimers();
  }
});

it("shows saved exact feature values and diagnostic details in a finding", async () => {
  await act(async () => {
    setup({ ...fixture, features: [...fixture.features].reverse() }, false);
  });
  await act(async () => {
    fireEvent.click(
      screen.getByRole("button", { name: fixture.detector_name! }),
    );
  });
  const dialog = await screen.findByRole("dialog", {
    name: "Подробности находки",
  });
  expect(await within(dialog).findByText("1152921504606846977")).toBeTruthy();
  expect(within(dialog).getByText("1152921504606846976,75")).toBeTruthy();
  expect(
    within(dialog).getAllByText("0", { exact: true }).length,
  ).toBeGreaterThanOrEqual(3);
  expect(
    within(dialog).queryByRole("columnheader", { name: "Вход RCF" }),
  ).toBeNull();
  expect(
    within(dialog)
      .getAllByRole("heading")
      .map((heading) => heading.textContent),
  ).toEqual([
    "Общая информация",
    "Степень аномальности",
    "Уверенность оценки",
    expect.stringMatching(/^Как получена находка/),
    "Динамика активности",
    "Общая статистика",
    "Объяснение аномалии",
    "Вклад признаков",
    "Значения признаков",
    expect.stringMatching(/^Исходные события/),
  ]);
  expect(within(dialog).getByText("Запоздалая оценка")).toBeTruthy();
  const flow = within(dialog).getByRole("list", { name: "Поток данных" });
  expect(
    within(flow)
      .getAllByRole("listitem")
      .map((item) => item.textContent),
  ).toEqual(["ИсточникИсточник А", "АгрегатАгрегат А", "ДетекторДетектор А"]);
  expect(within(flow).queryByText("Основание времени")).toBeNull();
  expect(within(dialog).getByText("Основание времени")).toBeTruthy();
  expect(
    within(dialog).getByText(/Использован ускоренный прогрев/),
  ).toBeTruthy();
  const legend = within(dialog).getByRole("list", {
    name: "Доли вкладов признаков",
  });
  expect(legend.getAttribute("tabindex")).toBe("0");
  expect(
    within(legend)
      .getAllByRole("listitem")
      .map((row) => row.textContent?.split(/\d/)[0].trim()),
  ).toEqual(["Первый", "Второй"]);
  for (const [name, percentage] of [
    ["Первый", "75"],
    ["Второй", "25"],
  ])
    expect(within(legend).getByText(name).parentElement?.textContent).toContain(
      percentage,
    );
  expect(within(legend).queryByText("Третий")).toBeNull();
  await act(async () => {
    fireEvent.click(within(dialog).getByRole("button", { name: "Подробнее" }));
  });
  const list = (
    await screen.findByText("Все вклады признаков")
  ).closest<HTMLElement>('[role="dialog"]')!;
  expect(list).toBeTruthy();
  expect(list).not.toBe(dialog);
  expect(within(list).getByText("Третий").parentElement?.textContent).toContain(
    "0",
  );
  fireEvent.click(within(list).getByRole("button", { name: "Закрыть список" }));
  const href = within(dialog)
    .getByRole("link", { name: "Перейти к событиям" })
    .getAttribute("href")!;
  expect(new URLSearchParams(href.split("?")[1]).get("timestamp_to")).toBe(end);
  fireEvent.click(within(dialog).getByRole("button", { name: /^Закрыть$/ }));
});

it("describes filter fields with keyboard help and keeps their values editable after Escape", async () => {
  const user = userEvent.setup();
  await act(async () => {
    setup(fixture, false);
  });
  await act(async () => {
    fireEvent.click(screen.getByRole("button", { name: /^Фильтры$/ }));
  });
  const dialog = within(
    await screen.findByRole("dialog", { name: "Фильтры находок" }),
  );
  const hint = dialog.getByRole("button", {
    name: "Справка: Начало периода",
  });
  hint.focus();
  await user.keyboard("{Enter}");
  expect(
    await screen.findByText(
      "Находки с началом окна в этот момент и позже попадают в выборку.",
    ),
  ).toBeTruthy();
  expect(hint.getAttribute("aria-expanded")).toBe("true");
  fireEvent.keyDown(hint, { key: "Escape" });
  expect(hint.getAttribute("aria-expanded")).toBe("false");
  fireEvent.change(
    dialog.getByRole("spinbutton", { name: "Степень аномальности, от" }),
    { target: { value: "0.9" } },
  );
  await act(async () => {
    fireEvent.click(dialog.getByRole("button", { name: "Применить" }));
  });
  expect(
    await screen.findByText("Находок по выбранным фильтрам нет"),
  ).toBeTruthy();
});

it.each(["general", "entity"] as const)(
  "keeps absolute values and identifies one unavailable %s coordinate",
  async (kind) => {
    const features = fixture.features.map((feature, i) => ({
      ...feature,
      key: kind === "entity" ? "entity:current:" + feature.key : feature.key,
      ...(i === 1
        ? {
            attribution: null,
            attribution_reason: "rcf_small_negative_sum" as const,
          }
        : {}),
    }));
    await act(async () => {
      setup(
        {
          ...fixture,
          kind,
          features,
          ...(kind === "entity"
            ? {
                entity_field: "user.name",
                entity_value_json: '"demo"',
                original_features: fixture.features,
              }
            : {}),
        },
        false,
      );
    });
    fireEvent.click(
      screen.getByRole("button", { name: fixture.detector_name! }),
    );
    const dialog = within(await screen.findByRole("dialog"));
    const note = await dialog.findByText(
      /RCF вернула малую отрицательную сумму/,
    );
    expect(note.closest("tr")?.textContent).toContain("Второй");
    const table = within(note.closest("table")!);
    expect(table.getByText("3")).toBeTruthy();
    expect(table.getAllByText("0").length).toBeGreaterThan(0);
    expect(
      dialog.queryByRole("list", { name: "Доли вкладов признаков" }),
    ).toBeNull();
    expect(dialog.queryByText("Все вклады признаков")).toBeNull();
  },
);

it.each([
  [null, "В снимке нет полного набора вкладов RCF."],
  [0, "Все сохранённые вклады равны нулю."],
] as const)(
  "explains unavailable attribution (%s) and the missing range",
  async (attribution, label) => {
    await act(async () => {
      setup(
        {
          ...fixture,
          event_range: null,
          event_range_reason: "unavailable",
          expected_origin: "preceding_median",
          features: fixture.features.map((feature) => ({
            ...feature,
            attribution,
          })),
        },
        false,
      );
    });
    await act(async () => {
      fireEvent.click(
        screen.getByRole("button", { name: fixture.detector_name! }),
      );
    });
    const dialog = await screen.findByRole("dialog", {
      name: "Подробности находки",
    });
    expect(await within(dialog).findByText(label)).toBeTruthy();
    expect(
      within(dialog).queryByText(/RCF вернула малую отрицательную сумму/),
    ).toBeNull();
    expect(
      within(dialog).queryByRole("list", { name: "Доли вкладов признаков" }),
    ).toBeNull();
    expect(
      within(dialog).getByText(/медиане предшествующих входов/),
    ).toBeTruthy();
    expect(
      within(dialog).getByText(/отсутствует источник или точный диапазон/),
    ).toBeTruthy();
    expect(
      within(dialog).queryByRole("link", { name: "Перейти к событиям" }),
    ).toBeNull();
  },
);

it("places the pending +20900 us finding into the second bin and zooms without losing its filters", () => {
  const filters = {
    timestamp_from: "2026-11-12T20:00:00Z",
    timestamp_to: "2026-11-12T20:00:01Z",
    grade_min: "0.3",
    detector_ids: [id],
  };
  const onZoom = vi.fn();
  render(
    <Timeline
      pending
      filters={filters}
      total={1}
      items={[{ ...fixture, window_start: "2026-11-12T20:00:00.020900Z" }]}
      detectors={[]}
      highlighted={null}
      onSelect={vi.fn()}
      onZoom={onZoom}
    />,
  );
  const bars = screen.getAllByRole("button", { name: / · \d+ находок/ });
  expect(bars).toHaveLength(48);
  expect(
    bars.filter((bar) =>
      bar.getAttribute("aria-label")!.includes(" · 1 находок"),
    ),
  ).toEqual([bars[1]]);
  fireEvent.click(bars[1]);
  expect(onZoom).toHaveBeenCalledWith({
    ...filters,
    timestamp_from: "2026-11-12T20:00:00.020834Z",
    timestamp_to: "2026-11-12T20:00:00.041667Z",
  });
});
