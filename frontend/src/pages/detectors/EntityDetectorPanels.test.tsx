import {
  cleanup,
  fireEvent,
  render,
  screen,
  within,
} from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import type { DetectorCard, EntityStatus } from "../../app/api/detectors";
import type {
  DetectorWorkspace,
  DraftStore,
} from "../../features/detectors/Workspace";
import {
  EntityCardPanel,
  EntityHistoryPanel,
  EntityModelDiagnostics,
  EntityNormsPanel,
} from "./EntityDetectorPanels";
import { TimeOfDayDial } from "./TimeOfDayDial";

afterEach(cleanup);

const entity: EntityStatus = {
  entity_key: "string:alice",
  value_type: "string",
  value_json: '"alice"',
  n: 3,
  k: 3,
  candidates: 2,
  selected: 1,
  share: 0.5,
  status: "selected",
  reason: null,
  learning_windows: [
    { start_utc: "2026-11-10T00:00:00Z", end_utc: "2026-11-10T00:01:00Z" },
  ],
  candidate_windows: [
    { start_utc: "2026-11-10T00:01:00Z", end_utc: "2026-11-10T00:02:00Z" },
  ],
  selected_windows: [
    { start_utc: "2026-11-10T00:01:00Z", end_utc: "2026-11-10T00:02:00Z" },
  ],
  norms: [
    {
      feature_key: "count",
      feature_name: "События",
      actual: "5",
      initial_median: "4",
      initial_mad: "0",
      initial_scale: "1",
      current_median: "4",
      current_mad: "0",
      current_scale: "1",
      deviation_current: "1",
      deviation_initial: "1",
      quality: null,
      period_start_utc: null,
      period_end_utc: null,
    },
  ],
  time_coordinates: {
    sin: "0",
    cos: "1",
    midpoint_utc: "2026-11-10T00:01:30Z",
  },
};

it("keeps the paged entity choice and selected contribution in the history tile", () => {
  const selectEntity = vi.fn();
  const searchEntity = vi.fn();
  const entityPage = vi.fn();
  const draft = {
    currentHistory: {
      entity_history: {
        k: 3,
        required_inputs: 513,
        selected_inputs: 1,
        candidate_inputs: 2,
        prepared_entities: 1,
        observed_entities: 1,
        actual_end_utc: "2026-11-10T00:02:00Z",
        coverage_seconds: 120,
        local_hours: [5],
        cohort: [],
        page: { total: 25, limit: 20, offset: 0, items: [entity] },
      },
    },
    selectedEntityKey: entity.entity_key,
    entitySearch: "",
    includeTimeOfDay: true,
    frozen: false,
    selectEntity,
    searchEntity,
    entityPage,
  } as unknown as DraftStore;
  render(<EntityHistoryPanel draft={draft} zone="UTC" />);
  expect(screen.getByText(/В начальном обучении:/)).toBeTruthy();
  expect(screen.queryByText("Изучение поведения")).toBeNull();
  expect(screen.queryByText("Нормы «alice»")).toBeNull();
  fireEvent.click(screen.getByRole("button", { name: "alice" }));
  expect(selectEntity).toHaveBeenCalledWith(entity.entity_key);
  fireEvent.change(
    screen.getByRole("textbox", { name: "Поиск значения сущности" }),
    { target: { value: "ali" } },
  );
  expect(searchEntity).toHaveBeenCalledWith("ali");
  fireEvent.click(screen.getByTitle("2"));
  expect(entityPage).toHaveBeenCalledWith(20);
});

it("separates observed MAD from applied scale and labels the time dial as schematic", () => {
  render(
    <>
      <EntityNormsPanel
        entity={entity}
        includeTimeOfDay
        mode="preview"
        zone="UTC"
      />
      <TimeOfDayDial durationSeconds={60} />
    </>,
  );
  expect(
    screen.getByText(/Нулевой начальный MAD сохраняется как наблюдение/),
  ).toBeTruthy();
  expect(screen.getByText("Текущая норма для показанного входа")).toBeTruthy();
  expect(screen.getByText(/Качество: Без замечаний/)).toBeTruthy();
  expect(
    within(
      screen.getByText("От текущей нормы до точки").closest("div")!,
    ).getByText(/\(5 − 4\) \/ 1 =/),
  ).toBeTruthy();
  expect(screen.getByText(/Последняя пара: sin 0, cos 1/)).toBeTruthy();
  expect(
    screen.getByRole("img", { name: /Схематичный циферблат/ }),
  ).toBeTruthy();
  expect(screen.getByText(/Масштаб рисунка:/)).toBeTruthy();
});

it("keeps personal progress visible while norm rows have no initial median", () => {
  render(
    <EntityNormsPanel
      entity={{
        ...entity,
        status: "learning",
        n: 2,
        norms: [
          {
            ...entity.norms![0],
            initial_median: null,
            initial_mad: null,
            initial_scale: null,
            current_median: null,
            current_mad: null,
            current_scale: null,
          },
        ],
      }}
      includeTimeOfDay={false}
      mode="preview"
      zone="UTC"
    />,
  );
  expect(screen.getByText(/Собрано 2 из 3/)).toBeTruthy();
  expect(screen.queryByRole("table")).toBeNull();
  expect(screen.getByText(/Последний факт:/)).toBeTruthy();
  expect(screen.queryByText("Преобразование последнего факта")).toBeNull();
});

it("keeps the active norm distinct from the norm used for the last evaluation", () => {
  const evaluated: EntityStatus = {
    ...entity,
    last_outcome_kind: "evaluated",
    norms: [
      {
        ...entity.norms![0],
        actual: "100",
        initial_median: "10",
        current_median: "55",
        current_mad: "45",
        current_scale: "45",
        evaluation_current_median: "10",
        evaluation_current_mad: "0",
        evaluation_current_scale: "1",
        deviation_current: "90",
        deviation_initial: "90",
        period_start_utc: "2026-11-10T00:01:00Z",
        period_end_utc: "2026-11-10T00:03:00Z",
        evaluation_period_start_utc: "2026-11-10T00:00:00Z",
        evaluation_period_end_utc: "2026-11-10T00:02:00Z",
      },
    ],
  };
  const { rerender } = render(
    <EntityNormsPanel
      entity={evaluated}
      includeTimeOfDay={false}
      mode="card"
      zone="UTC"
    />,
  );
  const active = screen
    .getByText("Действующая текущая норма")
    .closest("section")!;
  const before = screen
    .getByText("Норма до последней оценки")
    .closest("section")!;
  expect(within(active).getByText("55")).toBeTruthy();
  expect(within(before).getByText("10")).toBeTruthy();
  expect(within(active).getByText(/Период нормы:/)).toBeTruthy();
  expect(within(before).getByText(/Период нормы:/)).toBeTruthy();
  expect(
    within(
      screen.getByText("От текущей нормы до точки").closest("div")!,
    ).getByText(/\(100 − 10\) \/ 1 =/),
  ).toBeTruthy();
  rerender(
    <EntityNormsPanel
      entity={{ ...evaluated, last_outcome_kind: "skipped" }}
      includeTimeOfDay={false}
      mode="card"
      zone="UTC"
    />,
  );
  expect(screen.queryByText("Норма до последней оценки")).toBeNull();
  expect(screen.getByText("Норма до последней точки")).toBeTruthy();
});

it("distinguishes a good fact from a missing one and selects a feature", () => {
  const details = {
    ...entity,
    norms: [
      entity.norms![0],
      {
        ...entity.norms![0],
        feature_key: "ratio",
        feature_name: "Доля",
        actual: null,
        quality: null,
        initial_median: "0.25",
      },
    ],
  };
  render(
    <EntityNormsPanel
      entity={details}
      includeTimeOfDay={false}
      mode="preview"
      zone="UTC"
    />,
  );
  expect(screen.getByText(/Качество: Без замечаний/)).toBeTruthy();
  fireEvent.change(screen.getByRole("combobox", { name: "Признак" }), {
    target: { value: "ratio" },
  });
  expect(screen.getByText(/Качество: Нет пригодного факта/)).toBeTruthy();
  expect(screen.queryByText(/Качество: Без замечаний/)).toBeNull();
});

it("shows exact prepared coordinates, actual RCF input, evaluation metrics and skipped outcome", () => {
  const card = {
    feature_names: [
      "События · текущая норма",
      "События · начальная норма",
      "Время суток · sin",
      "Время суток · cos",
    ],
  } as DetectorCard;
  const { rerender } = render(
    <EntityModelDiagnostics
      card={card}
      entity={{
        ...entity,
        prepared_input: ["0.5000000001", "-1", "0.3", "0.95"],
        ml_input: [0.5, -1, 0.3, 0.95],
        score: 2.25,
        grade: 0.75,
        confidence: 0.9,
        last_outcome_kind: "evaluated",
        last_outcome_reason: null,
      }}
    />,
  );
  const diagnostics = within(
    screen.getByRole("region", { name: "Вход и оценка модели для сущности" }),
  );
  expect(diagnostics.getByText("Подготовленный вход")).toBeTruthy();
  expect(diagnostics.getByText("Фактический вход RCF")).toBeTruthy();
  expect(diagnostics.getByText("0.5000000001")).toBeTruthy();
  expect(diagnostics.getByText("0.5")).toBeTruthy();
  expect(diagnostics.getByText("Степень аномальности: 0,75")).toBeTruthy();
  expect(diagnostics.getByText("Уверенность: 0,9")).toBeTruthy();
  expect(diagnostics.getByText("Оценена моделью")).toBeTruthy();
  rerender(
    <EntityModelDiagnostics
      card={card}
      entity={{
        ...entity,
        prepared_input: null,
        ml_input: null,
        score: null,
        grade: null,
        confidence: null,
        last_outcome_kind: "skipped",
        last_outcome_reason: "history_gap",
      }}
    />,
  );
  expect(diagnostics.getByText("Пропущена без оценки")).toBeTruthy();
  expect(diagnostics.getByText("Счёт RCF: Нет оценки")).toBeTruthy();
  expect(diagnostics.getByText(/В личной истории есть разрыв/)).toBeTruthy();
});

it("distinguishes numeric and text identities while leaving copied paths intact in personal norms", async () => {
  const workspace = {
    entities: async () => ({
      limit: 20,
      total: 3,
      offset: 0,
      items: [
        {
          ...entity,
          entity_key: "number:1",
          value_type: "number",
          value_json: "1",
        },
        { ...entity, entity_key: "string:1", value_json: '"1"' },
        {
          ...entity,
          entity_key: "string:path",
          value_json: JSON.stringify("C:\\Logs\\rare"),
        },
      ],
    }),
  } as unknown as DetectorWorkspace;
  render(
    <EntityCardPanel
      card={{ id: "detector", history_k: 3 } as DetectorCard}
      workspace={workspace}
      zone="UTC"
      refreshVersion={0}
    />,
  );
  expect(await screen.findByRole("button", { name: "1 (число)" })).toBeTruthy();
  expect(screen.getByRole("button", { name: "1 (строка)" })).toBeTruthy();
  expect(
    screen.getByRole("button", { name: "C:\\Logs\\rare" }).textContent,
  ).toBe("C:\\Logs\\rare");
});
