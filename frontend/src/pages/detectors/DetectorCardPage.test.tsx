import {
  act,
  cleanup,
  fireEvent,
  render,
  screen,
  within,
} from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import { MemoryRouter, Route, Routes, useLocation } from "react-router-dom";
import { AppStores } from "../../app/stores/AppStores";
import { StoresProvider } from "../../app/providers/StoresProvider";
import { ApiError } from "../../app/api/client";
import type {
  DetectorActivityPage,
  DetectorWindow,
} from "../../app/api/detectors";
import { fixture, id } from "../../features/detectors/testData";
import { DetectorWorkChart } from "../../features/detectors/DetectorWorkChart";
import { DetectorCardPage } from "./DetectorCardPage";

afterEach(() => {
  cleanup();
  vi.useRealTimers();
  vi.restoreAllMocks();
  Object.defineProperty(document, "hidden", {
    configurable: true,
    value: false,
  });
});

function sessionStores(canReadFindings = false) {
  const stores = new AppStores();
  stores.session.accept(
    {
      authenticated: true,
      user: { id, username: "admin", email: null, display_name: "Admin" },
      role: "admin",
      permissions: [
        "detectors.read",
        "detectors.write",
        ...(canReadFindings ? ["findings.read"] : []),
      ],
      authentication_method: "local",
      csrf_token: "synthetic",
    },
    0,
  );
  return stores;
}

function FindingDestination() {
  return <output aria-label="Переход к находке">{useLocation().search}</output>;
}

function mountCard(stores: AppStores) {
  return render(
    <StoresProvider stores={stores}>
      <MemoryRouter initialEntries={["/detectors/" + id]}>
        <Routes>
          <Route path="/detectors/:id" element={<DetectorCardPage />} />
          <Route path="/findings" element={<FindingDestination />} />
        </Routes>
      </MemoryRouter>
    </StoresProvider>,
  );
}

function workPanel() {
  return within(
    screen
      .getByText("Работа детектора", { selector: "h3" })
      .closest("section")!,
  );
}

async function selectOption(control: string, option: string) {
  const scope = control === "Признак на графике" ? workPanel() : screen;
  await act(async () => {
    fireEvent.mouseDown(scope.getByRole("combobox", { name: control }));
  });
  const dropdown = document.querySelector(
    ".ant-select-dropdown:not(.ant-select-dropdown-hidden)",
  ) as HTMLElement;
  await act(async () => {
    fireEvent.click(within(dropdown).getByTitle(option, { exact: true }));
  });
}

function mockActivity(
  stores: AppStores,
  lastEvaluated: () => DetectorWindow,
  respond?: (
    page: DetectorActivityPage,
    signal: AbortSignal,
  ) => Promise<DetectorActivityPage>,
) {
  const features = [
    { key: "a", name: "Признак А" },
    { key: "b", name: "Признак Б" },
  ];
  const older = "1";
  const queries: URLSearchParams[] = [];
  vi.spyOn(stores.api, "request").mockImplementation(async (path, options) => {
    if (path.startsWith(`/detectors/${id}/entities?`))
      return {
        items: [
          { entity_key: "a".repeat(64), value_json: '"first"' },
          { entity_key: "b".repeat(64), value_json: '"second"' },
        ],
        total: 2,
        limit: 50,
        offset: 0,
      };
    if (!path.startsWith(`/detectors/${id}/activity?`))
      return { ...fixture(), last_evaluated: lastEvaluated() };
    const query = new URLSearchParams(path.split("?")[1]);
    queries.push(query);
    const before = query.get("before");
    const window = before ? evaluatedWindow(0, -9) : lastEvaluated();
    const result: DetectorActivityPage = {
      feature: query.get("feature") ?? "a",
      features,
      items: [
        {
          index: Number(window.index),
          kind: "evaluated",
          start_utc: window.start_utc,
          end_utc: window.end_utc,
          actual: before ? "11" : "12",
          expected: before ? "11" : "12",
          expected_origin: "actual",
          confidence: 0.6,
          anomalous: false,
          zeroed: false,
          reason: null,
        },
      ],
      next_before: before ? null : older,
    };
    return respond ? respond(result, options!.signal!) : result;
  });
  return { queries, older };
}

function controlledActivity(
  stores: AppStores,
  lastEvaluated: () => DetectorWindow,
) {
  const pending: {
    finish: (
      transform?: (page: DetectorActivityPage) => DetectorActivityPage,
    ) => void;
    fail: () => void;
    signal: AbortSignal;
  }[] = [];
  const { queries, older } = mockActivity(
    stores,
    lastEvaluated,
    (page, signal) =>
      new Promise((resolve, reject) => {
        pending.push({
          finish: (transform) =>
            resolve({ ...(transform?.(page) ?? page), next_before: null }),
          fail: () => reject(new ApiError(503, "service_unavailable")),
          signal,
        });
      }),
  );
  return { pending, queries, older };
}

function evaluatedWindow(index: number, minutes: number): DetectorWindow {
  const time = (minute: number) =>
    new Date(Date.UTC(2026, 10, 24, 7, minute)).toISOString();
  return {
    index,
    kind: "evaluated",
    start_utc: time(minutes),
    end_utc: time(minutes + 1),
    scheduled_at: time(minutes + 1),
    aggregation_started_at: null,
    aggregation_completed_at: null,
    evaluation_started_at: null,
    evaluation_completed_at: null,
    late: false,
    time_basis: "event_time",
    origin: "online",
    close_not_before_at: null,
    reason: null,
  };
}

it("loads older windows automatically and keeps the selected feature through polling", async () => {
  vi.useFakeTimers();
  const stores = sessionStores();
  let last = evaluatedWindow(1, 0);
  const { queries, older } = mockActivity(stores, () => last);
  try {
    await act(async () => {
      mountCard(stores);
    });
    expect(queries[0].get("timestamp_to")).toBe(last.end_utc);
    expect(queries[0].get("feature")).toBeNull();
    const panel = workPanel();
    await selectOption("Признак на графике", "Признак Б");
    expect(queries.at(-1)?.get("feature")).toBe("b");

    last = evaluatedWindow(2, 1);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(3000);
    });
    expect(queries.at(-1)?.get("timestamp_to")).toBe(last.end_utc);
    expect(queries.at(-1)?.get("timestamp_from")).toBe(
      new Date(Date.parse(last.start_utc) - 99 * 60_000).toISOString(),
    );
    expect(queries.at(-1)?.get("feature")).toBe("b");
    const beforePaging = queries.at(-2);
    expect(
      panel.queryByRole("button", { name: "Более ранние окна" }),
    ).toBeNull();
    expect(panel.getByRole("slider").getAttribute("aria-valuemax")).toBe("2");
    expect(panel.queryByRole("img", { name: /Обычное окно/ })).toBeNull();
    expect(queries.at(-1)?.get("limit")).toBe("250");
    expect(queries.at(-1)?.get("before")).toBe(older);
    expect(queries.at(-1)?.get("feature")).toBe("b");
    expect(queries.at(-1)?.get("timestamp_from")).toBe(
      beforePaging?.get("timestamp_from"),
    );
    expect(queries.at(-1)?.get("timestamp_to")).toBe(last.end_utc);
    const numberOfReads = queries.length;
    const olderPlot = panel.getByRole("figure", {
      name: "Оценки окон детектора",
    });
    const displayedEnd = panel.getByLabelText(
      "Конец периода оценок",
    ) as HTMLInputElement;
    const olderEnd = displayedEnd.value;

    last = evaluatedWindow(3, 2);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(3000);
    });
    expect(stores.detectors.card(id).card?.last_evaluated?.index).toBe(3);
    expect(queries).toHaveLength(numberOfReads + 2);
    expect(screen.getByTitle("Признак Б", { exact: true })).toBeTruthy();
    expect(displayedEnd.value).not.toBe(olderEnd);
    expect(panel.getByRole("figure", { name: "Оценки окон детектора" })).toBe(
      olderPlot,
    );

    expect(queries.at(-2)?.get("before")).toBeNull();
    expect(queries.at(-1)?.get("timestamp_to")).toBe(last.end_utc);
    expect(queries.at(-1)?.get("feature")).toBe("b");
    expect(Date.parse(displayedEnd.value + "Z")).toBe(Date.parse(last.end_utc));
  } finally {
    cleanup();
    stores.dispose();
  }
});

it("finishes slow activity reads during polling and keeps chart controls reachable", async () => {
  vi.useFakeTimers();
  const stores = sessionStores();
  let last = evaluatedWindow(1, 0);
  const { pending, queries } = controlledActivity(stores, () => last);
  const poll = async (index: number) => {
    last = evaluatedWindow(index, index - 1);
    await act(async () => vi.advanceTimersByTimeAsync(3000));
    expect(stores.detectors.card(id).card?.last_evaluated?.index).toBe(index);
  };
  try {
    await act(async () => {
      mountCard(stores);
    });
    await poll(2);
    await poll(3);
    expect(pending[0].signal.aborted).toBe(false);
    expect(pending).toHaveLength(1);
    const preceding = evaluatedWindow(0, -1);
    await act(async () =>
      pending[0].finish((page) => ({
        ...page,
        items: [
          {
            ...page.items[0],
            index: 0,
            start_utc: preceding.start_utc,
            end_utc: preceding.end_utc,
          },
          ...page.items,
        ],
      })),
    );
    expect(queries[1].get("timestamp_to")).toBe(last.end_utc);

    const panel = workPanel();
    const plot = panel.getByRole("figure", { name: "Оценки окон детектора" });
    const lastVisible = within(plot).getByRole("slider");
    expect(lastVisible.getAttribute("aria-valuetext")).toMatch(/07:00:00/);
    expect(lastVisible.tabIndex).toBe(0);
    fireEvent.focus(lastVisible);
    const end = panel.getByLabelText<HTMLInputElement>("Конец периода оценок");
    expect(Date.parse(end.value + "Z")).toBe(
      Date.parse(evaluatedWindow(1, 0).end_utc),
    );
    await poll(4);
    await poll(5);
    expect(pending[1].signal.aborted).toBe(false);
    expect(pending).toHaveLength(2);
    expect(panel.getByRole("figure", { name: "Оценки окон детектора" })).toBe(
      plot,
    );
    expect(
      panel.queryByRole("button", { name: "Более ранние окна" }),
    ).toBeNull();

    await act(async () => pending[1].finish());
    expect(within(plot).getByRole("slider").tabIndex).toBe(0);
    expect(lastVisible.getAttribute("aria-valuetext")).toMatch(/07:02:00/);
    expect(queries[2].get("timestamp_to")).toBe(last.end_utc);
    await act(async () => pending[2].finish());
    expect(lastVisible.getAttribute("aria-valuetext")).toMatch(/07:04:00/);
    expect(Date.parse(end.value + "Z")).toBe(Date.parse(last.end_utc));
  } finally {
    cleanup();
    stores.dispose();
  }
});

it("ignores a slow activity response after the user changes the feature", async () => {
  vi.useFakeTimers();
  const stores = sessionStores();
  let last = evaluatedWindow(1, 0);
  const { pending, queries } = controlledActivity(stores, () => last);
  try {
    await act(async () => {
      mountCard(stores);
    });
    await act(async () => pending[0].finish());
    last = evaluatedWindow(2, 1);
    await act(async () => vi.advanceTimersByTimeAsync(3000));
    const backgroundRead = pending[1];
    await selectOption("Признак на графике", "Признак Б");
    expect(backgroundRead.signal.aborted).toBe(true);
    expect(queries.at(-1)?.get("feature")).toBe("b");
    expect(queries.at(-1)?.get("timestamp_to")).toBe(last.end_utc);
    await act(async () => pending.at(-1)?.finish());
    await act(async () => backgroundRead.finish());
    expect(screen.getByTitle("Признак Б", { exact: true })).toBeTruthy();
    expect(screen.getByRole("slider").getAttribute("aria-valuetext")).toMatch(
      /Обычное окно · .*07:01:00/,
    );
  } finally {
    cleanup();
    stores.dispose();
  }
});

it("ignores a slow activity response after the user applies a period", async () => {
  const stores = sessionStores();
  let last = evaluatedWindow(1, 0);
  const { pending, queries } = controlledActivity(stores, () => last);
  try {
    await act(async () => {
      mountCard(stores);
    });
    await act(async () => pending[0].finish());
    await selectOption("Признак на графике", "Признак Б");
    const supersededRead = pending[1];
    last = evaluatedWindow(7, 6);
    const end = screen.getByLabelText<HTMLInputElement>("Конец периода оценок");
    const manualEnd = "2026-11-24T07:08:00";
    await act(async () => {
      fireEvent.change(end, { target: { value: manualEnd } });
    });
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Показать период" }));
    });
    expect(supersededRead.signal.aborted).toBe(true);
    expect(queries.at(-1)?.get("timestamp_to")).toBe(`${manualEnd}.000Z`);
    expect(queries.at(-1)?.get("feature")).toBe("b");
    await act(async () => pending.at(-1)?.finish());
    await act(async () => supersededRead.finish());
    expect(screen.getByRole("slider").getAttribute("aria-valuetext")).toMatch(
      /Обычное окно · .*07:06:00/,
    );
  } finally {
    cleanup();
    stores.dispose();
  }
});

it.each([false, true])(
  "shows failed activity and retries after polling with a previous page (%s)",
  async (hasPage) => {
    vi.useFakeTimers();
    const stores = sessionStores();
    let last = evaluatedWindow(1, 0);
    const { pending, queries } = controlledActivity(stores, () => last);
    try {
      await act(async () => {
        mountCard(stores);
      });
      if (hasPage) {
        await act(async () => pending[0].finish());
        last = evaluatedWindow(2, 1);
        await act(async () => vi.advanceTimersByTimeAsync(3000));
      }
      const panel = workPanel();
      const request = pending.at(-1)!;
      const startingCount = pending.length;
      const plot = panel.queryByRole("figure", {
        name: "Оценки окон детектора",
      });
      const end = panel.getByLabelText<HTMLInputElement>(
        "Конец периода оценок",
      );
      const shownEnd = end.value;
      last = evaluatedWindow(3, 2);
      await act(async () => vi.advanceTimersByTimeAsync(3000));
      await act(async () => request.fail());
      expect(panel.getByRole("alert").textContent).toContain(
        "Сервер временно недоступен.",
      );
      if (hasPage) {
        expect(
          panel.getByRole("figure", { name: "Оценки окон детектора" }),
        ).toBe(plot);
        expect(
          panel.getByRole("combobox", { name: "Признак на графике" }),
        ).toBeTruthy();
        expect(end.value).toBe(shownEnd);
      }
      last = evaluatedWindow(4, 3);
      await act(async () => vi.advanceTimersByTimeAsync(3000));
      expect(pending).toHaveLength(startingCount);
      await act(async () => {
        fireEvent.click(panel.getByRole("button", { name: "Повторить" }));
      });
      expect(queries.at(-1)?.get("timestamp_to")).toBe(last.end_utc);
      expect(panel.getByRole("alert")).toBeTruthy();
      await act(async () => pending.at(-1)?.finish());
      expect(panel.queryByRole("alert")).toBeNull();
      expect(panel.getByRole("slider").getAttribute("aria-valuetext")).toMatch(
        /Обычное окно · .*07:03:00/,
      );
    } finally {
      cleanup();
      stores.dispose();
    }
  },
);

it("retries the entire range after an older page fails and opens a finding in that range", async () => {
  vi.useFakeTimers();
  const stores = sessionStores(true);
  const last = evaluatedWindow(1, 0);
  const shownEnd = last.end_utc;
  const finding = "0ec07268-c666-483c-90d3-84589ece0dcd";
  let olderReads = 0;
  const { queries, older } = mockActivity(
    stores,
    () => last,
    async (page, signal) => {
      if (page.items[0].index === 2) {
        await new Promise<void>((resolve) =>
          signal.addEventListener("abort", () => resolve(), { once: true }),
        );
      }
      if (page.items[0].index === 0 && ++olderReads === 1) {
        throw new ApiError(503, "service_unavailable");
      }
      return {
        ...page,
        items: page.items.map((item) => ({
          ...item,
          finding_id: finding,
          anomalous: true,
        })),
      };
    },
  );
  try {
    await act(async () => {
      mountCard(stores);
    });
    const panel = workPanel();
    const initialRange = queries[0].get("timestamp_from");
    expect(panel.queryByRole("figure")).toBeNull();
    expect(panel.getByRole("alert")).toBeTruthy();
    expect(queries.at(-1)?.get("before")).toBe(older);
    expect(queries.at(-1)?.get("timestamp_from")).toBe(initialRange);
    expect(queries.at(-1)?.get("timestamp_to")).toBe(shownEnd);

    await act(async () => vi.advanceTimersByTimeAsync(3000));
    expect(queries).toHaveLength(2);
    await act(async () => {
      fireEvent.click(panel.getByRole("button", { name: "Повторить" }));
    });
    expect(queries).toHaveLength(4);
    expect(queries[3].toString()).toBe(queries[1].toString());
    expect(panel.queryByRole("alert")).toBeNull();
    await act(async () => {
      fireEvent.click(
        panel.getAllByRole("button", {
          name: /Аномальное окно .*К строке таблицы/,
        })[0],
      );
    });
    const target = new URLSearchParams(
      screen.getByLabelText("Переход к находке").textContent!,
    );
    expect(target.get("finding")).toBe(finding);
    expect(target.get("timestamp_from")).toBe(initialRange);
    expect(target.get("timestamp_to")).toBe(shownEnd);
  } finally {
    cleanup();
    stores.dispose();
  }
});

it("renders both applied and draft boundaries in the selected zone and reapplies exact UTC", async () => {
  const stores = sessionStores();
  const { queries } = mockActivity(stores, () => evaluatedWindow(1, 0));
  try {
    await act(async () => {
      mountCard(stores);
    });
    await selectOption("Часовой пояс", "Asia/Yekaterinburg");
    const from = screen.getByLabelText(
      "Начало периода оценок",
    ) as HTMLInputElement;
    const to = screen.getByLabelText(
      "Конец периода оценок",
    ) as HTMLInputElement;
    const apply = screen.getByRole("button", { name: "Показать период" });
    await act(async () => {
      fireEvent.change(from, { target: { value: "2026-11-24T12:00:35" } });
    });
    await act(async () => {
      fireEvent.change(to, { target: { value: "2026-11-24T14:01:42" } });
    });
    await act(async () => {
      fireEvent.click(apply);
    });
    const appliedQuery = queries.at(-1)?.toString();
    expect(queries.at(-1)?.get("timestamp_from")).toBe(
      "2026-11-24T07:00:35.000Z",
    );
    expect(queries.at(-1)?.get("timestamp_to")).toBe(
      "2026-11-24T09:01:42.000Z",
    );
    const readCount = queries.length;
    await selectOption("Часовой пояс", "UTC");
    expect(from.value.replace(/\.0+$/, "")).toBe("2026-11-24T07:00:35");
    expect(to.value.replace(/\.0+$/, "")).toBe("2026-11-24T09:01:42");
    expect(queries).toHaveLength(readCount);
    await act(async () => {
      fireEvent.click(apply);
    });
    expect(queries).toHaveLength(readCount + 2);
    expect(queries.at(-1)?.toString()).toBe(appliedQuery);

    await act(async () => {
      fireEvent.change(from, { target: { value: "2026-11-24T08:00:35" } });
    });
    await selectOption("Часовой пояс", "Asia/Yekaterinburg");
    expect(from.value.replace(/\.0+$/, "")).toBe("2026-11-24T13:00:35");
    expect(to.value.replace(/\.0+$/, "")).toBe("2026-11-24T14:01:42");
    expect(queries.at(-1)?.toString()).toBe(appliedQuery);
  } finally {
    cleanup();
    stores.dispose();
  }
});

it("keeps a stopped detector stopped during aggregate pause and after unpause", async () => {
  vi.useFakeTimers();
  const stores = sessionStores();
  let paused = true;
  const request = vi
    .spyOn(stores.api, "request")
    .mockImplementation(async () => ({
      ...fixture(),
      execution_state: "stopped",
      model_state: "ready",
      aggregate_paused: paused,
    }));
  try {
    await act(async () => {
      mountCard(stores);
    });
    expect(screen.getByRole("heading", { name: "RCF" })).toBeTruthy();
    expect(stores.detectors.card(id).lifecycle.isPending("load")).toBe(false);
    expect(screen.queryByRole("button", { name: "Запустить" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Возобновить" })).toBeNull();
    const status = screen.getByRole("region", { name: "Статус" });
    expect(within(status).queryByRole("progressbar")).toBeNull();
    expect(
      within(status).queryByText("История ещё не подготовлена."),
    ).toBeNull();
    expect(
      screen.getByText(/после продолжения агрегата сам не запустится/),
    ).toBeTruthy();
    paused = false;
    await act(async () => {
      fireEvent.click(
        screen.getByRole("button", { name: "Обновить состояние" }),
      );
    });
    expect(screen.getByRole("button", { name: "Возобновить" })).toBeTruthy();
    expect(request).toHaveBeenCalledTimes(2);
    expect(request.mock.calls.every(([, options]) => !options?.method)).toBe(
      true,
    );
  } finally {
    cleanup();
    stores.dispose();
  }
});

it("reads legacy history without claiming that its active aggregate was deleted", async () => {
  const stores = sessionStores();
  vi.spyOn(stores.api, "request").mockResolvedValue({
    ...fixture(),
    aggregate_semantic_basis: "availability_v1",
    aggregate_execution_mode: "retired",
    execution_state: "terminated",
    model_state: "stopped",
  });
  try {
    mountCard(stores);
    await screen.findByRole("heading", { name: "RCF" });
    expect(screen.queryByRole("button", { name: "Запустить" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Остановить" })).toBeNull();
    expect(
      screen.queryByText("Агрегат удалён: возобновление невозможно."),
    ).toBeNull();
    expect(
      screen.getByText(/Модель и история сохранены для чтения/),
    ).toBeTruthy();
    expect(
      screen.getByText(/Прежнее основание времени доступности/),
    ).toBeTruthy();
  } finally {
    cleanup();
    stores.dispose();
  }
});

it("shows the stopped status after training and retains the last evaluation and queue", async () => {
  vi.useFakeTimers();
  const stores = sessionStores();
  const end = "2026-11-10T01:00:00Z";
  const close = "2026-11-10T01:00:02Z";
  const window = {
    index: 7,
    kind: "evaluated",
    reason: null,
    start_utc: "2026-11-10T00:59:58Z",
    end_utc: end,
    scheduled_at: end,
    time_basis: "event_time",
    origin: "online",
    close_not_before_at: close,
    aggregation_started_at: close,
    aggregation_completed_at: "2026-11-10T01:00:02.123456Z",
    evaluation_started_at: close,
    evaluation_completed_at: "2026-11-10T01:00:02.654321Z",
    late: true,
  };
  const model = {
    ...fixture(),
    execution_state: "stopped",
    model_state: "ready",
    next_scheduled_at: end,
    next_close_not_before_at: close,
    last_consumed: window,
    last_evaluated: window,
    include_empty_windows: true,
    backlog: 3,
    history_mode: "manual",
    history_start_utc: "2026-11-10T00:00:00Z",
    history_end_utc: "2026-11-10T00:59:58Z",
    evaluation_mode: "after_warmup",
    first_evaluation_start_utc: "2026-11-10T00:59:58Z",
    warmup: {
      cutoff: "2026-11-10T00:59:58Z",
      step_seconds: 2,
      required_windows: 16,
      planned_windows: 16,
      materialized_windows: 16,
      feature_valid_windows: 16,
      eligible_windows: 16,
      ineligible_windows: 0,
      materialized_coverage_seconds: 32,
      eligible_coverage_seconds: 32,
      readiness: "ready",
      reason: null,
      status: "ready",
    },
    recovery: {
      reason: "aggregate_resume",
      first_index: 4,
      last_index: 7,
      started_at: close,
    },
  };
  const activity: DetectorActivityPage = {
    feature: "n",
    features: [{ key: "n", name: "События" }],
    items: [
      {
        index: window.index,
        start_utc: window.start_utc,
        end_utc: window.end_utc,
        kind: "evaluated",
        actual: "12",
        expected: "12",
        expected_origin: "actual",
        confidence: 0.6,
        anomalous: false,
        zeroed: false,
        reason: null,
      },
    ],
    next_before: null,
  };
  const request = vi
    .spyOn(stores.api, "request")
    .mockImplementation(async (path) =>
      path.startsWith(`/detectors/${id}/activity?`) ? activity : model,
    );
  try {
    await act(async () => {
      mountCard(stores);
    });
    expect(screen.getByRole("heading", { name: "RCF" })).toBeTruthy();
    const progress = screen.getByRole("progressbar", {
      name: "Пригодные окна для прогрева",
    });
    expect(progress.getAttribute("value")).toBe("16");
    expect(progress.getAttribute("max")).toBe("16");
    const scored = screen.getByRole("region", {
      name: "Последнее оценённое окно",
    });
    expect(within(scored).getByText("Окно 7")).toBeTruthy();
    expect(scored.querySelector("time")?.dateTime).toBe(window.start_utc);
    const queue = screen.getByRole("region", { name: "Очередь оценки" });
    expect(within(queue).getByText("Окон по расписанию: 3")).toBeTruthy();
    expect(queue.querySelectorAll("time")[1]?.dateTime).toBe(
      "2026-11-10T01:00:04.000Z",
    );
    expect(screen.getByText("Выбран вручную")).toBeTruthy();
    expect(
      screen
        .getByText("Начало первого окна оценки")
        .closest("dt")
        ?.nextElementSibling?.querySelector("time")?.dateTime,
    ).toBe("2026-11-10T00:59:58Z");
    const status = screen.getByRole("region", { name: "Статус" });
    expect(
      within(status).getByText("Модель готова").getAttribute("data-complete"),
    ).toBe("true");
    expect(
      within(status)
        .getByText("Остановлен вручную")
        .getAttribute("aria-current"),
    ).toBe("step");
    expect(screen.queryByText("Подробная диагностика")).toBeNull();
    expect(screen.queryByRole("heading", { name: "Исполнение" })).toBeNull();
    expect(
      screen.getByRole("figure", { name: "Оценки окон детектора" }),
    ).toBeTruthy();
    const hide = screen.getByRole("checkbox", { name: "Скрыть пустые окна" });
    expect((hide as HTMLInputElement).checked).toBe(false);
    const activityReads = () =>
      request.mock.calls.filter(([path]) =>
        path.startsWith(`/detectors/${id}/activity?`),
      );
    expect(activityReads()).toHaveLength(1);
    expect(
      new URLSearchParams(activityReads()[0][0].split("?")[1]).get(
        "timestamp_to",
      ),
    ).toBe(end);
    expect(stores.detectors.card(id).lifecycle.isPending("load")).toBe(false);
    await act(async () => {
      fireEvent.click(
        screen.getByRole("button", { name: "Обновить состояние" }),
      );
    });
    expect(stores.detectors.card(id).readVersion).toBe(2);
    expect(activityReads()).toHaveLength(1);
    expect(within(scored).getByText("Окно 7")).toBeTruthy();
  } finally {
    cleanup();
    stores.dispose();
  }
});

it("stops polling after a read error, resumes after explicit refresh, and pauses on hidden/unmounted views", async () => {
  vi.useFakeTimers();
  Object.defineProperty(document, "hidden", {
    configurable: true,
    value: false,
  });
  const stores = new AppStores();
  stores.session.accept(
    {
      authenticated: true,
      user: { id, username: "admin", email: null, display_name: "Admin" },
      role: "admin",
      permissions: ["detectors.read", "detectors.write"],
      authentication_method: "local",
      csrf_token: "synthetic",
    },
    0,
  );
  let reads = 0;
  vi.spyOn(stores.api, "request").mockImplementation(async (path) => {
    if (path !== `/detectors/${id}`) throw new Error("Unexpected request");
    reads++;
    if (reads === 2) throw new ApiError(503, "http_error");
    return { ...fixture(), execution_state: "running", model_state: "ready" };
  });
  const view = render(
    <StoresProvider stores={stores}>
      <MemoryRouter initialEntries={[`/detectors/${id}`]}>
        <Routes>
          <Route path="/detectors/:id" element={<DetectorCardPage />} />
        </Routes>
      </MemoryRouter>
    </StoresProvider>,
  );
  await act(async () => {
    await Promise.resolve();
  });
  expect(reads).toBe(1);
  await act(async () => {
    await vi.advanceTimersByTimeAsync(3000);
  });
  expect(reads).toBe(2);
  await act(async () => {
    await vi.advanceTimersByTimeAsync(9000);
  });
  expect(reads).toBe(2);
  await act(async () => {
    fireEvent.click(screen.getByRole("button", { name: "Обновить состояние" }));
  });
  expect(reads).toBe(3);
  await act(async () => {
    await vi.advanceTimersByTimeAsync(3000);
  });
  expect(reads).toBe(4);
  await act(async () => {
    Object.defineProperty(document, "hidden", {
      configurable: true,
      value: true,
    });
    document.dispatchEvent(new Event("visibilitychange"));
  });
  await act(async () => {
    await vi.advanceTimersByTimeAsync(9000);
  });
  expect(reads).toBe(4);
  await act(async () => {
    Object.defineProperty(document, "hidden", {
      configurable: true,
      value: false,
    });
    document.dispatchEvent(new Event("visibilitychange"));
  });
  expect(reads).toBe(5);
  view.unmount();
  await act(async () => {
    await vi.advanceTimersByTimeAsync(9000);
  });
  expect(reads).toBe(5);
});

it("discards the previous entity response when the graph selection changes during a read", async () => {
  const stores = sessionStores();
  const last = evaluatedWindow(1, 0);
  const { pending, queries } = controlledActivity(stores, () => last);
  try {
    await act(async () => {
      render(
        <StoresProvider stores={stores}>
          <DetectorWorkChart
            detectorId={id}
            entity
            zone="UTC"
            period={{
              timestamp_from: last.start_utc,
              timestamp_to: last.end_utc,
            }}
            hideEmptyByDefault
          />
        </StoresProvider>,
      );
    });
    await selectOption("Сущность на графике", "first");
    expect(queries[0].get("entity_key")).toBe("a".repeat(64));
    await selectOption("Сущность на графике", "second");
    expect(pending[0].signal.aborted).toBe(true);
    expect(queries[1].get("entity_key")).toBe("b".repeat(64));
    await act(async () => pending[1].finish());
    await act(async () =>
      pending[0].finish((page) => ({ ...page, items: [] })),
    );
    expect(
      screen.getByRole("figure", { name: "Оценки окон детектора" }),
    ).toBeTruthy();
    expect(screen.queryByText(/нет сохранённых оценок/)).toBeNull();
  } finally {
    stores.dispose();
  }
});
