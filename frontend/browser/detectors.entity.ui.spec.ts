import { expect, test, type Page } from "@playwright/test";

const detectorId = "00000000-0000-4000-8000-000000000123";
const aggregateId = "00000000-0000-4000-8000-000000000124";
const sourceId = "00000000-0000-4000-8000-000000000125";
const userId = "00000000-0000-4000-8000-000000000126";
const at = "2026-12-11T00:00:00Z";
const aggregateName = "События сотрудников по user.name";
const detectorName = "Личные отклонения сотрудников";
const span = (start: number, end: number) => ({
  start_utc: new Date(Date.parse(at) + start * 60_000).toISOString(),
  end_utc: new Date(Date.parse(at) + end * 60_000).toISOString(),
});

const entity = {
  entity_key: "string:alice",
  value_type: "string",
  value_json: '"alice"',
  n: 3,
  k: 3,
  candidates: 2,
  selected: 2,
  share: 2 / 520,
  status: "selected",
  reason: null,
  learning_windows: [span(0, 1), span(1, 2), span(2, 3)],
  candidate_windows: [span(3, 4), span(4, 5)],
  selected_windows: [span(3, 4), span(4, 5)],
  norms: [
    {
      feature_key: "count",
      feature_name: "Число событий",
      actual: "5",
      initial_median: "4",
      initial_mad: "0",
      initial_scale: "1",
      current_median: "4.5",
      current_mad: "0.5",
      current_scale: "1",
      evaluation_current_median: "4.5",
      evaluation_current_mad: "0.5",
      evaluation_current_scale: "1",
      deviation_current: "0.5",
      deviation_initial: "1",
      quality: null,
      period_start_utc: span(2, 3).start_utc,
      period_end_utc: span(4, 5).end_utc,
      evaluation_period_start_utc: span(2, 3).start_utc,
      evaluation_period_end_utc: span(4, 5).end_utc,
    },
  ],
  time_coordinates: {
    sin: "0.3",
    cos: "0.95",
    midpoint_utc: span(4, 5).start_utc,
  },
  prepared_input: ["0.5000000001", "1", "0.3", "0.95"],
  ml_input: [0.5, 1, 0.3, 0.95],
  score: 2.25,
  grade: 0.75,
  confidence: 0.9,
  last_outcome_kind: "evaluated",
  last_outcome_reason: null,
};
const entityHistory = {
  k: 3,
  required_inputs: 513,
  selected_inputs: 520,
  candidate_inputs: 600,
  prepared_entities: 10,
  observed_entities: 12,
  actual_end_utc: span(4, 5).end_utc,
  coverage_seconds: 300,
  local_hours: [5, 6],
  cohort: [{ entity_key: entity.entity_key, selected_inputs: 2 }],
  cohort_truncated: false,
  page: { total: 1, limit: 20, offset: 0, items: [entity] },
};
const currentEntity = {
  ...entity,
  status: "ready",
  norms: [
    {
      ...entity.norms[0],
      current_median: "5",
      period_start_utc: span(3, 4).start_utc,
      period_end_utc: span(5, 6).end_utc,
    },
  ],
};
const currentEntityHistory = {
  ...entityHistory,
  page: { ...entityHistory.page, items: [currentEntity] },
};
const aggregate = {
  id: aggregateId,
  name: aggregateName,
  kind: "entity",
  entity_field: "user.name",
  source_id: sourceId,
  source_name: "Учебный источник",
  source_type: "kafka",
  aggregate_rule: { features: [{ name: "Число событий" }] },
  rule_hash: "a".repeat(64),
  schedule_id: "00000000-0000-4000-8000-000000000127",
  anchor_utc: at,
  duration_seconds: 60,
  original_boundary: at,
  timezone: "Asia/Yekaterinburg",
  created_at: at,
  created_by: userId,
  state: "active",
  next_scheduled_at: at,
  next_index: 1,
  skipped_ranges: [],
  lag_seconds: 0,
  last_error: null,
  last_error_at: null,
  archived_at: null,
  deleted_at: null,
  deleted_by: null,
  semantic_basis: "event_time",
  execution_mode: "current",
  execution_reason: null,
  bootstrap_at: at,
  online_start_index: 0,
  paused: false,
  execution_generation: 0,
  active_cleanup_id: null,
  next_close_not_before_at: at,
  diagnostics: {
    exclusions: {},
    late_count: 0,
    late_start: null,
    late_end: null,
    late_reason: null,
  },
  auto_cleanup: {
    policy_version: "model_history_v1",
    status: "scheduled",
    reason: null,
    checked_at: null,
    next_check_at: at,
    reserve_windows: null,
    keep_from_index: null,
    protected_from_index: null,
    auto_cleared_total: 0,
    history_revision: 0,
    last_cleared_at: null,
    retained_from_index: null,
    retained_to_index: null,
    protected_total: null,
    protected_by: [],
  },
  execution_policy: {
    policy_version: "window_execution_v1",
    soft_latency_seconds: 5,
    hard_budget_seconds: 30,
  },
  last_execution: null,
};
const summary = {
  id: detectorId,
  kind: "entity",
  name: detectorName,
  aggregate_id: aggregateId,
  aggregate_name: aggregateName,
  aggregate_state: "active",
  aggregate_semantic_basis: "event_time",
  aggregate_execution_mode: "current",
  aggregate_paused: false,
  source_id: sourceId,
  source_name: "Учебный источник",
  created_at: at,
  execution_state: "running",
  model_state: "ready",
  accelerated: false,
  accelerated_used: false,
  reason: null,
  last_consumed: null,
  last_evaluated: null,
  backlog: 4,
  lag_seconds: 80,
};
const card = {
  ...summary,
  history_k: 3,
  include_time_of_day: true,
  entity_field: "user.name",
  timezone: "Asia/Yekaterinburg",
  entity_history: currentEntityHistory,
  include_empty_windows: false,
  allow_empty_incomplete: false,
  allow_warmup_gaps: false,
  history_mode: "automatic",
  history_start_utc: null,
  history_end_utc: null,
  evaluation_mode: "after_warmup",
  evaluation_start_utc: null,
  first_evaluation_start_utc: span(4, 5).end_utc,
  config: {
    dimensions: 4,
    trees: 100,
    sample_size: 256,
    output_after: 256,
    seed: 42,
    adaptation_mode: "adaptive",
    adaptation_speed: "standard",
    time_decay: 0.001,
  },
  feature_keys: [
    "entity:current:count",
    "entity:initial:count",
    "entity:time:sin:q6_v1",
    "entity:time:cos:q6_v1",
  ],
  feature_names: [
    "Число событий · текущая норма",
    "Число событий · начальная норма",
    "Время суток · sin",
    "Время суток · cos",
  ],
  anchor_utc: at,
  duration_seconds: 60,
  step_seconds: 60,
  revision: 1,
  execution_generation: 1,
  start_request_id: null,
  start_requested_at: null,
  execution_started_at: at,
  stopped_at: null,
  updated_at: at,
  last_failure: null,
  warmup: null,
  recovery: null,
  next_scheduled_at: null,
  next_close_not_before_at: null,
  waiting_for_point: false,
};
const history = {
  status: "suitable",
  reason: null,
  evaluation_reason: null,
  checked_at: at,
  anchor_utc: at,
  duration_seconds: 60,
  step_seconds: 60,
  required_windows: 5,
  checked: span(0, 5),
  planned: span(0, 5),
  required: span(0, 5),
  available: [span(0, 5)],
  available_truncated: false,
  coverage_ok: true,
  first_evaluation_start_utc: span(4, 5).end_utc,
  affected_window: null,
  affected_feature: null,
  warnings: [],
  selected: [span(3, 4), span(4, 5)],
  exclusions: [
    {
      ...span(2, 3),
      reason: {
        code: "history_quality",
        message: "Окно исключено для другой сущности",
        factor: null,
      },
      feature: null,
    },
  ],
  eligible_windows: 5,
  eligible_coverage_seconds: 300,
  required_coverage_seconds: 300,
  zeroed_windows: 0,
  entity_history: entityHistory,
};

async function mockApi(page: Page) {
  await page.route("**/api/v1/**", async (route) => {
    const url = new URL(route.request().url());
    const path = url.pathname;
    if (path === "/api/v1/auth/session")
      return route.fulfill({
        json: {
          authenticated: true,
          user: {
            id: userId,
            username: "review",
            email: null,
            display_name: "Учебный аналитик",
          },
          role: "admin",
          permissions: ["detectors.read", "detectors.write", "aggregates.read"],
          authentication_method: "local",
          csrf_token: "synthetic",
        },
      });
    if (path === "/api/v1/aggregates")
      return route.fulfill({ json: { total: 1, items: [aggregate] } });
    if (path === "/api/v1/detectors/history-check")
      return route.fulfill({ json: history });
    if (path === "/api/v1/detectors")
      return route.fulfill({
        json: {
          items: [summary],
          total: 1,
          limit: Number(url.searchParams.get("limit")),
          offset: Number(url.searchParams.get("offset")),
        },
      });
    if (path === `/api/v1/detectors/${detectorId}`)
      return route.fulfill({ json: card });
    if (path === `/api/v1/detectors/${detectorId}/entities`)
      return route.fulfill({ json: currentEntityHistory.page });
    return route.fulfill({
      status: 404,
      json: {
        code: "not_found",
        message: "Тестовый маршрут не задан",
        request_id: "synthetic",
        details: {},
      },
    });
  });
}

async function capture(page: Page, name: string) {
  for (const theme of ["light", "dark"] as const) {
    await page.emulateMedia({ colorScheme: theme });
    await expect(page.locator("html")).toHaveAttribute("data-theme", theme);
    for (const width of [360, 1280]) {
      await page.setViewportSize({ width, height: 720 });
      await page
        .locator('[data-testid="workspace-content"]')
        .evaluate((content) => content.scrollTo(0, 0));
      await expect
        .poll(() =>
          page.evaluate(
            () => document.documentElement.scrollWidth <= innerWidth,
          ),
        )
        .toBe(true);
      await page.screenshot({
        path: test.info().outputPath(`${name}-${theme}-${width}.png`),
        fullPage: true,
        animations: "disabled",
      });
    }
  }
}

async function captureDetail(page: Page, name: string, heading: string) {
  for (const [theme, width] of [
    ["light", 1280],
    ["dark", 360],
  ] as const) {
    await page.emulateMedia({ colorScheme: theme });
    await expect(page.locator("html")).toHaveAttribute("data-theme", theme);
    await page.setViewportSize({ width, height: 720 });
    await page
      .getByRole("heading", { name: heading })
      .evaluate((element) => element.scrollIntoView({ block: "start" }));
    await page
      .locator('[data-testid="workspace-content"]')
      .evaluate((content) => content.scrollBy(0, -72));
    await expect
      .poll(() =>
        page.evaluate(() => document.documentElement.scrollWidth <= innerWidth),
      )
      .toBe(true);
    await page.screenshot({
      path: test.info().outputPath(`${name}-detail-${theme}-${width}.png`),
      animations: "disabled",
    });
  }
}

async function captureHistoryFigure(page: Page) {
  const figure = page.getByRole("figure", {
    name: "Доступная история и выборка прогрева сущностей",
  });
  for (const theme of ["light", "dark"] as const) {
    await page.emulateMedia({ colorScheme: theme });
    await expect(page.locator("html")).toHaveAttribute("data-theme", theme);
    for (const width of [360, 1280]) {
      await page.setViewportSize({ width, height: 720 });
      await expect(figure).toBeVisible();
      await figure.screenshot({
        path: test
          .info()
          .outputPath(`entity-create-history-${theme}-${width}.png`),
        animations: "disabled",
      });
    }
  }
}

async function captureNorms(page: Page, name: string) {
  const norms = page
    .getByRole("heading", { name: "Нормы «alice»" })
    .locator("..")
    .locator("..");
  for (const theme of ["light", "dark"] as const) {
    await page.emulateMedia({ colorScheme: theme });
    await expect(page.locator("html")).toHaveAttribute("data-theme", theme);
    for (const width of [360, 1280]) {
      await page.setViewportSize({ width, height: width === 360 ? 1600 : 900 });
      await norms.screenshot({
        path: test.info().outputPath(`${name}-norms-${theme}-${width}.png`),
        animations: "disabled",
      });
    }
  }
}

test("entity detector list, creation history and card remain legible across themes and widths", async ({
  page,
}) => {
  test.setTimeout(120_000);
  await mockApi(page);
  await page.goto("/detectors?kind=entity");
  await expect(page.getByRole("link", { name: detectorName })).toBeVisible();
  await capture(page, "entity-list");

  await page.goto("/detectors/new?kind=entity");
  await expect(
    page.getByRole("heading", { name: "Создание детектора сущностей" }),
  ).toBeVisible();
  await page
    .getByRole("textbox", { name: "Имя детектора" })
    .fill("Проверка личных отклонений");
  await page.getByRole("combobox", { name: "Активный агрегат" }).click();
  await page
    .locator(".ant-select-dropdown:visible")
    .getByTitle(aggregateName)
    .click();
  await page.getByRole("textbox", { name: "Личная история K" }).fill("3");
  await page.getByRole("checkbox", { name: "Учитывать время суток" }).check();
  await expect(
    page.getByRole("heading", { name: "Сущности в истории прогрева" }),
  ).toBeVisible();
  await expect(page.getByRole("button", { name: "alice" })).toBeVisible();
  await expect(
    page.getByText("Входит в начальное обучение модели"),
  ).toBeVisible();
  await page.getByRole("button", { name: "alice" }).click();
  await capture(page, "entity-create");
  await captureDetail(page, "entity-create", "Нормы «alice»");
  await captureHistoryFigure(page);
  await captureNorms(page, "entity-create");

  const cardPage = await page.context().newPage();
  await mockApi(cardPage);
  await cardPage.goto(`/detectors/${detectorId}`);
  await expect(
    cardPage.getByRole("heading", { name: detectorName }),
  ).toBeVisible();
  await expect(cardPage.getByRole("button", { name: "alice" })).toBeVisible();
  await expect(
    cardPage.getByText("Личная норма готова; остаётся под наблюдением"),
  ).toBeVisible();
  await cardPage.getByRole("button", { name: "alice" }).click();
  await expect(cardPage.getByText("Норма до последней оценки")).toBeVisible();
  await expect(
    cardPage.getByRole("heading", { name: "Диагностика «alice»" }),
  ).toBeVisible();
  await expect(
    cardPage.getByText("Окон в очереди по расписанию"),
  ).toBeVisible();
  await expect(
    cardPage.getByRole("region", { name: "Вход и оценка модели для сущности" }),
  ).toContainText("0.5000000001");
  await expect(
    cardPage.getByRole("region", { name: "Вход и оценка модели для сущности" }),
  ).toContainText("Степень аномальности: 0,75");
  await capture(cardPage, "entity-card");
  await captureNorms(cardPage, "entity-card");
  await captureDetail(
    cardPage,
    "entity-card-summary",
    "Сущности и личные нормы",
  );
  await captureDetail(cardPage, "entity-card", "Диагностика «alice»");
  await captureDetail(cardPage, "entity-card-model", "Вход и оценка общей RCF");
});
