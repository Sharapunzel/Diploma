import { fixture as generalFixture } from "../src/features/detectors/testData";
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
  aggregate_started: true,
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
      return route.fulfill({
        json: {
          ...currentEntityHistory.page,
          limit: Number(url.searchParams.get("limit")),
          offset: Number(url.searchParams.get("offset")),
        },
      });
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
    for (const width of [320, 360, 1280, 2560]) {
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
    cardPage.getByRole("region", { name: "Очередь оценки" }),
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

test("sparse entity connects observations without drawing per-window controls", async ({
  page,
}) => {
  await mockApi(page);
  await page.setViewportSize({ width: 1440, height: 1050 });
  const last = {
    ...span(99, 100),
    index: 99,
    kind: "evaluated",
    reason: null,
    scheduled_at: span(99, 100).end_utc,
    origin: "online",
    time_basis: "event_time",
    late: false,
    close_not_before_at: null,
    aggregation_started_at: null,
    aggregation_completed_at: null,
    evaluation_started_at: null,
    evaluation_completed_at: null,
  };
  await page.route("**/api/v1/detectors/" + detectorId, (route) =>
    route.fulfill({
      json: { ...card, last_consumed: last, last_evaluated: last },
    }),
  );
  await page.route(
    "**/api/v1/detectors/" + detectorId + "/activity?*",
    (route) => {
      const params = new URL(route.request().url()).searchParams;
      expect(params.get("entity_key")).toBe(entity.entity_key);
      expect(Date.parse(params.get("timestamp_from")!)).toBe(Date.parse(at));
      expect(Date.parse(params.get("timestamp_to")!)).toBe(
        Date.parse(last.end_utc),
      );
      return route.fulfill({
        json: {
          next_before: null,
          feature: card.feature_keys[0],
          features: [
            { key: card.feature_keys[0], name: card.feature_names[0] },
          ],
          items: Array.from({ length: 100 }, (_, index) => {
            const present = [0, 50, 99].includes(index);
            return {
              ...span(index, index + 1),
              index,
              kind: present ? "evaluated" : "skipped",
              empty_window: !present,
              original: present ? (index === 50 ? "0" : "14") : null,
              actual: present ? (index === 50 ? "-5" : "2") : null,
              expected: present ? "2" : null,
              expected_origin: present
                ? index === 50
                  ? "aws_rcf"
                  : "actual"
                : null,
              anomalous: index === 50,
              confidence: present ? 0.8 : null,
              zeroed: index === 50,
              reason: present
                ? null
                : "Обработка прервана. Точки выбранной сущности нет.",
            };
          }),
        },
      });
    },
  );
  await page.goto("/detectors/" + detectorId);
  const panel = page.getByRole("region", { name: "Работа детектора" });
  await panel
    .getByRole("combobox", { name: "Сущность на графике" })
    .fill("alice");
  await page
    .locator(".ant-select-dropdown:visible")
    .getByText("alice", { exact: true })
    .click();
  const slider = panel.getByRole("slider");
  const path = panel.locator("[data-series=actual] path");
  await expect(slider).toHaveAttribute("aria-valuemax", "3");
  await expect(panel.locator("[data-window-mark]")).toHaveCount(1);
  await expect(path).toHaveAttribute("d", /^M5,.* L505,.* L995,/);
  await panel.evaluate((node) => node.scrollIntoView({ block: "center" }));
  await slider.hover();
  await expect(panel.getByRole("tooltip")).toContainText("Аномальное окно");
  await expect(slider).toHaveAttribute(
    "aria-valuetext",
    /Исходный признак · подставлен 0 · Координата модели · -5/,
  );
  const values = panel.getByRole("tooltip").locator("dd");
  await expect(values.nth(0)).toHaveText("подставлен 0");
  await expect(values.nth(1)).toHaveText("-5");
  await slider.focus();
  await expect(panel.getByRole("tooltip")).toBeVisible();
  await panel.screenshot({
    path: test.info().outputPath("original-zero.png"),
    animations: "disabled",
  });
  await slider.press("Escape");
  await expect(panel.getByRole("tooltip")).toHaveCount(0);
  await panel.screenshot({
    path: test.info().outputPath("sparse-connected.png"),
    animations: "disabled",
  });
  await panel.getByRole("checkbox", { name: "Скрыть пустые окна" }).uncheck();
  await expect(slider).toHaveAttribute("aria-valuemax", "100");
  await expect(panel.locator("[data-window-mark]")).toHaveCount(1);
  await expect(path).not.toHaveAttribute("d", / L/);
  await slider.press("Home");
  await slider.press("ArrowRight");
  await expect(panel.getByRole("tooltip")).toContainText("Обработка прервана");
  await slider.press("Escape");
  await panel.screenshot({
    path: test.info().outputPath("sparse-gaps.png"),
    animations: "disabled",
  });
});

const windowAt = (index: number) => {
  const minutes = 515 + (index - 2011) * 5;
  const period = span(minutes, minutes + 5);
  return {
    ...period,
    index,
    kind: "evaluated",
    reason: null,
    scheduled_at: period.end_utc,
    origin: "initial_history",
    time_basis: "event_time",
    late: false,
    close_not_before_at: null,
    aggregation_started_at: null,
    aggregation_completed_at: null,
    evaluation_started_at: null,
    evaluation_completed_at: null,
  };
};

for (const kind of ["general", "entity"] as const)
  test(
    "tail card keeps the evaluation, skip and current status · " + kind,
    async ({ page }) => {
      await mockApi(page);
      await page.setViewportSize({ width: 1440, height: 960 });
      const base = kind === "entity" ? card : generalFixture();
      const evaluated = windowAt(2011);
      const reason = "Промежуток пропущен без оценки.";
      const skipped = {
        ...windowAt(2012),
        kind: "skipped",
        origin: "empty_history_tail",
        reason: { code: "empty_history_tail", message: reason, factor: null },
      };
      const next = windowAt(2013);
      let state: "skip" | "first" | "next" = "skip";
      await page.route("**/api/v1/detectors/" + detectorId, (route) =>
        route.fulfill({
          json: {
            ...base,
            id: detectorId,
            duration_seconds: 300,
            model_state: "ready",
            execution_state: "running",
            backlog: 0,
            lag_seconds: 0,
            include_empty_windows: false,
            reason: {
              code: "waiting_close_deadline",
              message: "Ожидание",
              factor: null,
            },
            last_evaluated:
              state === "first" ? null : state === "next" ? next : evaluated,
            last_consumed: state === "next" ? next : skipped,
          },
        }),
      );
      const periods: string[] = [];
      await page.route(
        "**/api/v1/detectors/" + detectorId + "/activity?*",
        (route) => {
          periods.push(
            new URL(route.request().url()).searchParams.get("timestamp_to")!,
          );
          return route.fulfill({
            json: {
              next_before: null,
              feature: base.feature_keys[0],
              features: [
                { key: base.feature_keys[0], name: base.feature_names[0] },
              ],
              items: [evaluated, skipped].map((row, i) => ({
                index: row.index,
                start_utc: row.start_utc,
                end_utc: row.end_utc,
                kind: row.kind,
                empty_window: !!i,
                actual: i ? null : "12",
                expected: i ? null : "12",
                expected_origin: i ? null : "actual",
                confidence: i ? null : 0.8,
                zeroed: false,
                anomalous: false,
                reason: i ? reason : null,
              })),
            },
          });
        },
      );
      await page.goto("/detectors/" + detectorId);
      const tile = page.getByRole("region", {
        name: "Последнее оценённое окно",
      });
      await expect(tile).toContainText("08:35:00");
      await expect(tile).toContainText(reason);
      await expect(tile).toContainText("08:40:00");
      await expect(tile).toContainText("08:45:00");
      const status = page.getByRole("region", { name: "Статус" });
      await expect(status).toContainText(
        "Ожидается фиксированный срок закрытия текущего окна.",
      );
      await expect(
        page.getByRole("region", { name: "Очередь оценки" }),
      ).toContainText("очередь пуста");
      async function changeZone(zone: string) {
        await page
          .getByRole("combobox", { name: "Часовой пояс", exact: true })
          .press("ArrowDown");
        await page
          .locator(".ant-select-dropdown:visible .ant-select-item-option")
          .getByText(zone, { exact: true })
          .click();
      }
      for (const [colorScheme, width] of [
        ["light", 1440],
        ["dark", 320],
      ] as const) {
        if (width === 320) {
          await changeZone("Asia/Yekaterinburg");
          for (const boundary of ["13:35:00", "13:40:00", "13:45:00"])
            await expect(tile).toContainText(boundary);
        }
        await page.emulateMedia({ colorScheme });
        await page.setViewportSize({
          width,
          height: width === 320 ? 1320 : 960,
        });
        await status.locator("..").screenshot({
          path: test
            .info()
            .outputPath(`tail-${kind}-${colorScheme}-${width}.png`),
          animations: "disabled",
        });
      }
      await page.setViewportSize({ width: 1440, height: 960 });
      await changeZone("UTC");
      await expect(tile).toContainText("08:45:00");
      const panel = page.getByRole("region", { name: "Работа детектора" });
      if (kind === "entity") {
        await panel
          .getByRole("combobox", { name: "Сущность на графике" })
          .fill("alice");
        await page
          .locator(".ant-select-dropdown:visible")
          .getByText("alice", { exact: true })
          .click();
      }
      await expect.poll(() => periods.at(-1)).toBe(skipped.end_utc);
      await panel
        .getByRole("checkbox", { name: "Скрыть пустые окна" })
        .uncheck();
      await panel.getByRole("slider").press("End");
      await expect(panel.getByRole("tooltip")).toContainText(reason);
      await panel
        .getByLabel("Начало периода оценок", { exact: true })
        .fill("2026-12-11T08:30");
      await panel.getByRole("button", { name: "Показать период" }).click();
      const refresh = page.getByRole("button", { name: "Обновить состояние" });
      state = "first";
      await refresh.click();
      await expect(tile).toContainText("ещё не оценила");
      await expect(tile).toContainText(reason);
      state = "next";
      await refresh.click();
      await expect(tile).toContainText("08:50:00");
      await expect(tile).not.toContainText(reason);
      expect(Date.parse(periods.at(-1)!)).toBe(Date.parse(skipped.end_utc));
    },
  );

for (const [code, explanation] of [
  ["no_entities", "В этом окне нет точек наблюдаемых сущностей."],
  [
    "personal_warmup",
    "Для этой сущности ещё накапливается личная история перед первой оценкой.",
  ],
] as const)
  test("ordinary entity outcome · " + code, async ({ page }) => {
    await mockApi(page);
    let evaluation = windowAt(2011);
    const last = {
      ...windowAt(2012),
      kind: "skipped",
      reason: { code, message: "Внутреннее сообщение сервера", factor: null },
    };
    await page.route("**/api/v1/detectors/" + detectorId, (route) =>
      route.fulfill({
        json: {
          ...card,
          id: detectorId,
          duration_seconds: 300,
          model_state: "ready",
          execution_state: "running",
          backlog: 0,
          lag_seconds: 0,
          reason: {
            code: "waiting_close_deadline",
            message: "Служебное сообщение",
            factor: null,
          },
          last_evaluated: evaluation,
          last_consumed: last,
        },
      }),
    );
    await page.goto("/detectors/" + detectorId);
    const tile = page.getByRole("region", { name: "Последнее оценённое окно" });
    await expect(tile).toContainText("Окно 2011");
    for (const time of ["08:35:00", "08:40:00", "08:45:00"])
      await expect(tile).toContainText(time);
    await expect(tile).toContainText(explanation);
    await expect(tile).not.toContainText(
      /администратор|сообщение сервера|Промежуток пропущен/,
    );
    if (code === "personal_warmup")
      await expect(tile).not.toContainText(/нет точек|окно пустое/);
    await expect(page.getByRole("region", { name: "Статус" })).toContainText(
      "Ожидается фиксированный срок закрытия текущего окна.",
    );
    for (const [colorScheme, width] of [
      ["light", 1440],
      ["dark", 320],
    ] as const) {
      await page.emulateMedia({ colorScheme });
      await page.setViewportSize({ width, height: width === 320 ? 1320 : 960 });
      await tile.locator("..").screenshot({
        path: test
          .info()
          .outputPath(`entity-${code}-${colorScheme}-${width}.png`),
        animations: "disabled",
      });
    }
    if (code === "personal_warmup") {
      // Another entity in the very same window already received an evaluation.
      evaluation = windowAt(2012);
      await page.getByRole("button", { name: "Обновить состояние" }).click();
      await expect(tile).toContainText("Окно 2012");
      await expect(tile).toContainText("Прогрев отдельной сущности");
      await expect(tile).toContainText(explanation);
      await expect(tile).not.toContainText(
        /нет точек|окно пустое|Последний пропуск/,
      );
    }
  });
