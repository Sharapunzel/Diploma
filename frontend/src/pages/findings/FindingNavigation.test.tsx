import {
  act,
  cleanup,
  fireEvent,
  render,
  screen,
  within,
} from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, expect, it, vi } from "vitest";
import { StoresProvider } from "../../app/providers/StoresProvider";
import { AppStores } from "../../app/stores/AppStores";
import { FindingsPage } from "./FindingsPage";

const first = "00000000-0000-4000-8000-000000000001";
const second = "00000000-0000-4000-8000-000000000002";
const a = "00000000-0000-4000-8000-000000000003";
const b = "00000000-0000-4000-8000-000000000004";
const c = "00000000-0000-4000-8000-000000000005";
const later = "2026-12-01T10:02:00Z";
const from = "2026-12-01T10:00:00Z";
const to = "2026-12-01T10:01:00Z";
const numberKey = "a".repeat(64);
const stringKey = "b".repeat(64);
const entities = [
  { entity_key: numberKey, value_type: "number", value_json: "1" },
  { entity_key: stringKey, value_type: "string", value_json: '"1"' },
];

afterEach(cleanup);

async function openLinkedFinding(
  entity: boolean,
  delaySecond?: Promise<void>,
  adjacent?: "same" | "other",
) {
  const stores = new AppStores();
  stores.session.accept(
    {
      authenticated: true,
      user: {
        id: first,
        username: "reader",
        email: null,
        display_name: "Reader",
      },
      role: "reader",
      permissions: ["findings.read", "detectors.read"],
      authentication_method: "local",
      csrf_token: "synthetic",
    },
    0,
  );
  const detectors = [first, second].map((id, i) => ({
    id,
    name: i ? "Детектор Б" : "Детектор А",
    kind: entity ? "entity" : "general",
  }));
  function row(index: number) {
    const detector = detectors[entity ? 0 : index];
    const value = entities[index];
    return {
      id: index ? b : a,
      detector_id: detector.id,
      detector_name: detector.name,
      kind: detector.kind,
      window_start: from,
      window_end: to,
      time_basis: "event_time",
      grade: 0.8,
      confidence: 0.9,
      ...(entity && {
        entity_key: value.entity_key,
        entity_value_json: value.value_json,
        entity_value_type: value.value_type,
        entity_field: "user.id",
      }),
    };
  }
  const timelines: (string | null)[] = [];
  const pages: (string | null)[][] = [];
  const reads: (string | null)[] = [];
  vi.spyOn(stores.api, "request").mockImplementation(async (path) => {
    const [url, params] = path.split("?");
    const query = new URLSearchParams(params);
    if (url === "/findings/timeline") {
      const owner = query.get("detector_ids");
      timelines.push(owner);
      expect(query.has("anchor_id")).toBe(false);
      return {
        items: [row(owner === first ? 0 : 1)],
        offset: 0,
        limit: 100,
        total: 1,
        overview: {
          events: owner === first ? 17 : 33,
          windows: 1,
          counts: [1, ...Array(47).fill(0)],
          tracks: [],
        },
      };
    }
    if (url === "/findings") {
      const detector = query.get("detector_ids");
      const anchor = query.get("anchor_id");
      pages.push([detector, anchor]);
      if (detector === first && anchor === b && !entity)
        throw new Error("finding_not_found");
      if (adjacent) {
        const next = { ...row(0), id: c, window_start: to, window_end: later };
        return {
          items:
            adjacent === "same"
              ? [next, row(0)]
              : anchor === c
                ? [next]
                : [row(0)],
          limit: 25,
          offset: anchor === c ? 0 : 25,
          total: adjacent === "same" ? 27 : 26,
        };
      }
      const items = entity
        ? [row(0), row(1)]
        : [row(detector === first ? 0 : 1)];
      const offset = detector === first ? 25 : 0;
      return { items, limit: 25, offset, total: offset + items.length };
    }
    if (url === "/detectors") return { items: detectors, total: 2 };
    const detector = detectors.find((d) =>
      url.startsWith("/detectors/" + d.id),
    );
    if (!detector) throw new Error("Unexpected request " + path);
    if (url.endsWith("/entities")) return { items: entities, total: 2 };
    if (!url.endsWith("/activity")) return detector;
    const key = query.get("entity_key");
    reads.push(entity ? key : detector.id);
    const isB = entity ? key === stringKey : detector.id === second;
    if (isB && delaySecond) await delaySecond;
    const point = {
      index: 0,
      start_utc: from,
      end_utc: to,
      kind: "evaluated",
      actual: isB ? "33" : "-5",
      original: entity ? "0" : null,
      zeroed: entity && !isB,
      expected: "1",
      confidence: 0.9,
      anomalous: true,
      finding_id: isB ? b : a,
      reason: null,
    };
    return {
      feature: "n",
      features: [{ key: "n", name: "Входы" }],
      next_before: null,
      items: adjacent
        ? [
            point,
            {
              ...point,
              index: 1,
              finding_id: c,
              start_utc: to,
              end_utc: later,
              actual: "42",
            },
          ]
        : [point],
    };
  });
  const query = new URLSearchParams({
    finding: a,
    detector: first,
    timestamp_from: from,
    timestamp_to: adjacent ? later : to,
    feature: "n",
    ...(entity ? { entity: numberKey } : {}),
  });
  await act(async () => {
    render(
      <StoresProvider stores={stores}>
        <MemoryRouter initialEntries={["/findings?" + query]}>
          <FindingsPage />
        </MemoryRouter>
      </StoresProvider>,
    );
  });
  return { stores, reads, pages, timelines };
}

async function choose(label: string, option: string) {
  fireEvent.mouseDown(screen.getByRole("combobox", { name: label }));
  const dropdown = document.querySelector<HTMLElement>(
    ".ant-select-dropdown:not(.ant-select-dropdown-hidden)",
  )!;
  await act(async () => {
    fireEvent.click(within(dropdown).getByTitle(option));
  });
}

function selected(id: string) {
  const item = document.getElementById("finding-row-" + id)!;
  expect(item?.dataset.highlighted).toBe("true");
  return within(item);
}

function checkSeries(id: string, value: string) {
  const graph = within(
    screen.getByRole("figure", { name: "Оценки окон детектора" }),
  );
  const marker = graph.getByRole("button", { name: /Аномальное окно/ });
  expect(marker.dataset.findingId).toBe(id);
  expect(graph.getByRole("slider").getAttribute("aria-valuetext")).toContain(
    value,
  );
  return marker;
}

it.each([false, true])(
  "reopens the same finding and exact typed series after manual selection (late reply %s)",
  async (late) => {
    let finish!: () => void;
    const delayed = new Promise<void>((resolve) => {
      finish = resolve;
    });
    const { stores, reads } = await openLinkedFinding(
      true,
      late ? delayed : undefined,
    );
    try {
      selected(a);
      checkSeries(
        a,
        "Исходный признак · подставлен 0 · Координата модели · -5",
      );
      const control = "Сущность на графике";
      await choose(control, "1 (строка)");
      if (!late)
        checkSeries(b, "Исходный признак · 0 · Координата модели · 33");
      await act(async () => {
        fireEvent.click(
          selected(a).getByRole("button", { name: "На графике детектора" }),
        );
      });
      await act(async () => finish());
      expect(reads).toEqual([numberKey, stringKey, numberKey]);
      selected(a);
      expect(
        screen.getByRole("combobox", { name: control }).closest(".ant-select")!
          .textContent,
      ).toContain("1 (число)");
      const marker = checkSeries(a, "Координата модели · -5");
      expect(marker.dataset.highlighted).toBe("true");
      expect(document.activeElement).toBe(marker);
      const tip = within(screen.getByRole("tooltip"));
      expect(
        tip.getByText("Исходный признак").nextElementSibling?.textContent,
      ).toBe("подставлен 0");
      expect(
        tip.getByText("Координата модели").nextElementSibling?.textContent,
      ).toBe("-5");
      await choose(control, "1 (строка)");
      fireEvent.focus(checkSeries(b, "Координата модели · 33"));
      expect(screen.getByRole("tooltip").textContent).not.toContain(
        "подставлен",
      );
      expect(reads.at(-1)).toBe(stringKey);
    } finally {
      stores.dispose();
    }
  },
);

it.each(["selector", "button"])(
  "restores page two and its row without combining a foreign anchor using %s",
  async (via) => {
    const { stores, pages, reads, timelines } = await openLinkedFinding(false);
    try {
      selected(a);
      checkSeries(a, "-5");
      await choose("Детектор", "Детектор Б");
      await act(async () => {
        fireEvent.click(checkSeries(b, "33"));
      });
      const selectedB = selected(b);
      expect(document.activeElement?.id).toBe("finding-row-" + b);
      const tabs = within(
        screen.getByRole("navigation", { name: "График в находках" }),
      );
      await act(async () => {
        fireEvent.click(
          via === "selector"
            ? selectedB.getByRole("button", { name: "На графике" })
            : tabs.getByRole("button", { name: "Находки" }),
        );
      });
      const windowB = document.getElementById("finding-window-" + b)!;
      expect(windowB?.dataset.highlighted).toBe("true");
      expect(document.getElementById("finding-window-" + a)).toBeNull();
      expect(screen.getByText("Исходные события").textContent).toContain("33");
      if (via === "selector") {
        expect(document.activeElement).toBe(windowB);
        await act(async () => {
          fireEvent.click(
            tabs.getByRole("button", { name: "Работа детектора" }),
          );
        });
        await choose("Детектор", "Детектор А");
      } else
        await act(async () => {
          fireEvent.click(
            screen.getByRole("button", { name: "Вернуть фильтры таблицы" }),
          );
        });
      expect(timelines).toEqual([second, first]);
      if (via === "button") {
        expect(
          document.getElementById("finding-window-" + a)?.dataset.highlighted,
        ).toBe("true");
        expect(document.getElementById("finding-window-" + b)).toBeNull();
        expect(screen.getByText("Исходные события").textContent).toContain(
          "17",
        );
        await act(async () => {
          fireEvent.click(
            tabs.getByRole("button", { name: "Работа детектора" }),
          );
        });
      }
      expect(pages).toEqual([
        [first, a],
        [second, b],
        [first, a],
      ]);
      expect(screen.queryByText("Вернуть фильтры таблицы")).toBeNull();
      selected(a);
      expect(
        document.querySelector(".ant-pagination-item-active")?.textContent,
      ).toBe("2");
      expect(reads).toEqual(
        via === "selector" ? [first, second, first] : [first, second],
      );
      if (via === "selector") checkSeries(a, "-5");
      else checkSeries(b, "33");
    } finally {
      stores.dispose();
    }
  },
);

it.each(["same", "other"] as const)(
  "synchronizes markers in both directions on the %s table page",
  async (page) => {
    const { stores, pages, reads } = await openLinkedFinding(
      true,
      undefined,
      page,
    );
    try {
      function selection(id: string, destination: "row" | "marker") {
        const marker = document.querySelector<HTMLElement>(
          '[data-finding-id="' + id + '"]',
        )!;
        const row = document.getElementById("finding-row-" + id)!;
        expect(marker.dataset.highlighted).toBe("true");
        expect(row.dataset.highlighted).toBe("true");
        expect(
          document.querySelectorAll(
            '[data-finding-id][data-highlighted="true"]',
          ),
        ).toHaveLength(1);
        expect(
          document.querySelectorAll('tr[data-highlighted="true"]'),
        ).toHaveLength(1);
        expect(document.activeElement).toBe(
          destination === "row" ? row : marker,
        );
        expect(
          screen
            .getByRole("combobox", { name: "Сущность на графике" })
            .closest(".ant-select")!.textContent,
        ).toContain("1 (число)");
      }
      selection(a, "row");
      await act(async () => {
        fireEvent.click(
          document.querySelector('[data-finding-id="' + c + '"]')!,
        );
      });
      selection(c, "row");
      await act(async () => {
        fireEvent.click(
          selected(c).getByRole("button", { name: "На графике детектора" }),
        );
      });
      selection(c, "marker");
      const cursor = screen.getByRole("slider");
      for (const [key, id] of [
        ["Home", a],
        ["ArrowRight", c],
      ]) {
        act(() => {
          cursor.focus();
          fireEvent.keyDown(cursor, { key });
        });
        await act(async () => {
          fireEvent.keyDown(cursor, { key: "Enter" });
        });
        selection(id, "row");
      }
      await act(async () => {
        fireEvent.click(
          selected(c).getByRole("button", { name: "На графике детектора" }),
        );
      });
      selection(c, "marker");
      expect(reads).toEqual([numberKey]);
      expect(pages).toEqual(
        page === "same"
          ? [[first, a]]
          : [
              [first, a],
              [first, c],
              [first, a],
              [first, c],
            ],
      );
    } finally {
      stores.dispose();
    }
  },
);
