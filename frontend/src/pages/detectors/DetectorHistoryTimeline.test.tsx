import { cleanup, render, screen, within } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import type { HistoryCheck } from "../../app/api/detectors";
import type { DraftStore } from "../../features/detectors/Workspace";
import { DetectorHistoryTimeline } from "./DetectorHistoryTimeline";

afterEach(cleanup);

const minute = (value: number) =>
  `2026-11-10T00:${String(value).padStart(2, "0")}:00Z`;
const window = (start: number, end = start + 1) => ({
  start_utc: minute(start),
  end_utc: minute(end),
});

function preview(evaluation: number): HistoryCheck {
  return {
    status: "suitable",
    reason: null,
    evaluation_reason: null,
    checked_at: minute(7),
    anchor_utc: minute(0),
    duration_seconds: 60,
    step_seconds: 60,
    required_windows: 2,
    checked: window(0, 4),
    planned: window(0, 3),
    required: window(0, 3),
    available: [window(0, 4)],
    available_truncated: false,
    coverage_ok: true,
    first_evaluation_start_utc: minute(evaluation),
    affected_window: null,
    affected_feature: null,
    warnings: [],
    selected: [window(2, 3)],
    exclusions: [],
    eligible_windows: 2,
    eligible_coverage_seconds: 60,
    required_coverage_seconds: 0,
    zeroed_windows: 0,
    entity_history: {
      k: 2,
      required_inputs: 2,
      selected_inputs: 2,
      candidate_inputs: 3,
      prepared_entities: 2,
      observed_entities: 2,
      actual_end_utc: minute(3),
      coverage_seconds: 60,
      local_hours: [],
      cohort: [],
      page: {
        total: 2,
        limit: 20,
        offset: 0,
        items: [
          {
            entity_key: "string:alice",
            value_type: "string",
            value_json: '"alice"',
            n: 2,
            k: 2,
            candidates: 2,
            selected: 1,
            share: 0.5,
            status: "selected",
            reason: null,
            learning_windows: [window(0)],
            candidate_windows: [window(1), window(2)],
            selected_windows: [window(2)],
          },
        ],
      },
    },
  };
}

function draft(
  history: HistoryCheck,
  mode: DraftStore["evaluationMode"],
  selected: string | null,
) {
  return {
    kind: "entity",
    aggregateId: "aggregate-1",
    historyKey: "preview-1",
    currentHistory: history,
    currentHistoryError: null,
    historyPending: false,
    frozen: false,
    evaluationMode: mode,
    selectedEntityKey: selected,
  } as unknown as DraftStore;
}

it("keeps common and selected entity windows on one scale without multiplying base windows", () => {
  render(
    <DetectorHistoryTimeline
      draft={draft(preview(5), "now", "string:alice")}
      zone="UTC"
      onCheck={vi.fn()}
    />,
  );
  expect(
    screen.getByRole("figure", {
      name: "Доступная история и выборка прогрева сущностей",
    }),
  ).toBeTruthy();
  const available = screen.getByRole("group", {
    name: "Окна доступной истории сущностного агрегата",
  });
  expect(within(available).getAllByRole("button")).toHaveLength(4);
  const selected = screen.getByRole("group", {
    name: "Отобранные окна выбранной сущности",
  });
  const common = screen.getByRole("group", {
    name: "Окна выборки общей RCF",
  });
  expect(within(common).getAllByRole("button")).toHaveLength(1);
  expect(within(selected).getAllByRole("button")).toHaveLength(1);
  expect(within(selected).getByRole("button").style.left).toBe("40%");
  expect(within(common).getByRole("button").style.left).toBe("40%");
  expect(
    within(
      screen.getByRole("group", {
        name: "Окна кандидатов выбранной сущности",
      }),
    ).getAllByRole("button"),
  ).toHaveLength(2);
  expect(screen.getByText(/Подготовленных личных значений: 3/)).toBeTruthy();
  expect(screen.getByText(/T = 2; минимум M = 2/)).toBeTruthy();
  expect(screen.getByText(/доля 50%/)).toBeTruthy();
  expect(
    screen.getByRole("img", {
      name: /Фактический конец изучения поведения выбранной сущности/,
    }).style.left,
  ).toBe("20%");
  expect(
    screen.getByRole("img", {
      name: /Фактический конец обучения общей модели/,
    }).style.left,
  ).toBe("60%");
  expect(
    screen.getByRole("img", {
      name: "Пропущенный промежуток между прогревом и оценками",
    }),
  ).toBeTruthy();
  expect(screen.getByText(/Его окна не обучают модель/)).toBeTruthy();
});

it("marks a partial exclusion inside otherwise suitable shared history", () => {
  const history = preview(3);
  history.exclusions = [
    {
      ...window(1),
      reason: {
        code: "history_quality",
        message: "Низкое качество признака.",
        factor: null,
      },
      feature: "События",
    },
  ];
  render(
    <DetectorHistoryTimeline
      draft={draft(history, "after_warmup", null)}
      zone="UTC"
      onCheck={vi.fn()}
    />,
  );
  const track = screen.getByRole("group", {
    name: "Окна доступной истории сущностного агрегата",
  });
  expect(track.getAttribute("data-state")).toBe("suitable");
  expect(within(track).getAllByRole("button")).toHaveLength(5);
  const excluded = within(track).getByRole("button", {
    name: /Низкое качество признака\. Признак «События»/,
  });
  expect(excluded.getAttribute("data-excluded")).toBe("true");
  expect(excluded.style.left).toBe("25%");
  expect(screen.getByText(/Короткие красные отметки показывают/)).toBeTruthy();
  expect(
    within(
      screen.getByRole("group", { name: "Окна выборки общей RCF" }),
    ).getAllByRole("button"),
  ).toHaveLength(1);
});

it.each([
  ["after_warmup", 3, false],
  ["now", 5, true],
  ["custom", 6, true],
] as const)(
  "marks the actual warmup cutoff and first evaluation for %s",
  (mode, firstEvaluation, hasGap) => {
    render(
      <DetectorHistoryTimeline
        draft={draft(preview(firstEvaluation), mode, null)}
        zone="UTC"
        onCheck={vi.fn()}
      />,
    );
    expect(
      screen.getByRole("img", {
        name: /Фактический конец обучения общей модели/,
      }),
    ).toBeTruthy();
    expect(screen.getByText(/Единого конца личного изучения нет/)).toBeTruthy();
    expect(
      screen.queryByRole("img", {
        name: /Фактический конец изучения поведения выбранной сущности/,
      }),
    ).toBeNull();
    expect(screen.getByRole("img", { name: /Начало оценок/ })).toBeTruthy();
    expect(
      screen.getByRole("img", { name: /Начало выбранного периода/ }),
    ).toBeTruthy();
    expect(
      screen.getByRole("img", { name: /Конец выбранного периода/ }),
    ).toBeTruthy();
    expect(
      screen.queryByRole("img", {
        name: "Пропущенный промежуток между прогревом и оценками",
      }) !== null,
    ).toBe(hasGap);
    expect(
      screen.queryByRole("group", {
        name: "Окна изучения поведения выбранной сущности",
      }),
    ).toBeNull();
    expect(
      within(
        screen.getByRole("group", { name: "Окна выборки общей RCF" }),
      ).getAllByRole("button"),
    ).toHaveLength(1);
  },
);
