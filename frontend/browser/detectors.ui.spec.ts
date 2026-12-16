import { readFileSync } from "node:fs";
import { expect, test, type Page } from "@playwright/test";
const path = process.env.DETECTOR_BROWSER_CONFIG;
if (!path)
  throw new Error("Detector UI requires the isolated browser profile fixture");
const config = JSON.parse(readFileSync(path, "utf8")) as {
  username: string;
  password: string;
  aggregate: string;
  source: string;
  anchor: string;
};
const id = "00000000-0000-4000-8000-000000000123";
async function loginAt(page: Page, path: string) {
  await page.goto(path);
  await page
    .getByRole("textbox", { name: "Имя пользователя" })
    .fill(config.username);
  await page.getByLabel("Пароль", { exact: true }).fill(config.password);
  await page.getByRole("button", { name: "Войти", exact: true }).click();
  await expect(page.getByRole("button", { name: /^Аккаунт:/ })).toBeVisible();
}
async function screenShot(page: Page, name: string) {
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
  await page.screenshot({
    path: test.info().outputPath(name + ".png"),
    fullPage: true,
    animations: "disabled",
  });
}
function card() {
  return {
    id,
    name: "Длинное имя детектора ".repeat(8),
    aggregate_id: config.aggregate,
    aggregate_name: "Агрегат ".repeat(20),
    aggregate_state: "active",
    aggregate_semantic_basis: "event_time",
    aggregate_execution_mode: "current",
    aggregate_paused: false,
    aggregate_started: true,
    source_id: config.source,
    source_name: "Источник",
    created_at: config.anchor,
    execution_state: "running",
    model_state: "ready",
    accelerated: true,
    accelerated_used: true,
    reason: null,
    last_consumed: null,
    last_evaluated: null,
    backlog: null,
    lag_seconds: null,
    config: {
      dimensions: 1,
      trees: 100,
      sample_size: 256,
      output_after: 256,
      seed: 42,
    },
    feature_keys: ["n"],
    feature_names: ["События"],
    anchor_utc: config.anchor,
    duration_seconds: 2,
    step_seconds: 1,
    revision: 0,
    execution_generation: 1,
    start_request_id: null,
    start_requested_at: null,
    execution_started_at: null,
    stopped_at: null,
    updated_at: config.anchor,
    last_failure: null,
    warmup: null,
    recovery: null,
    next_scheduled_at: null,
    next_close_not_before_at: null,
    waiting_for_point: null,
  };
}
function availableAggregate(aggregate: Record<string, unknown>) {
  // This is a contract UI mock. A previous live operation must not alter the
  // mocked create/search scenario through its real paused/cleanup state.
  return {
    ...aggregate,
    semantic_basis: "event_time",
    execution_mode: "current",
    paused: false,
    active_cleanup_id: null,
    execution_policy: {
      policy_version: "window_execution_v1",
      soft_latency_seconds: 5,
      hard_budget_seconds: Math.min(
        30,
        (4 * Number(aggregate.duration_seconds)) / 5,
      ),
    },
    last_execution: null,
    auto_cleanup: {
      policy_version: "model_history_v1",
      status: "scheduled",
      reason: null,
      checked_at: null,
      next_check_at: new Date().toISOString(),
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
  };
}
test("history checks distinguish coverage, suitability, request failure and manual dates", async ({
  page,
}) => {
  test.setTimeout(60_000);
  let result:
    | "suitable"
    | "insufficient"
    | "constant"
    | "interrupted"
    | "warning"
    | "error"
    | "gapped"
    | "dense" = "suitable";
  await page.route("**/api/v1/aggregates?**", async (route) => {
    const response = await route.fetch();
    const catalog = await response.json();
    return route.fulfill({
      json: {
        ...catalog,
        items: catalog.items.map((aggregate: Record<string, unknown>) =>
          availableAggregate(aggregate),
        ),
      },
    });
  });
  await page.route("**/api/v1/detectors/history-check", async (route) => {
    const body = route.request().postDataJSON();
    const current = result;
    const acceptsEmpty =
      current === "interrupted" &&
      body.include_empty_windows &&
      body.allow_empty_incomplete;
    const suitable =
      acceptsEmpty || ["suitable", "dense", "warning"].includes(current);
    // Keep the pending state observable without relying on network timing.
    await new Promise((resolve) => setTimeout(resolve, 850));
    if (current === "error") return route.fulfill({ status: 503 });
    const start_utc = body.history_start_utc ?? "2026-09-01T11:00:00Z";
    const first = Date.parse(start_utc);
    const instant = (seconds: number) =>
      new Date(first + seconds * 1000).toISOString();
    if (current === "gapped") {
      const enabled = body.allow_warmup_gaps;
      const accelerated = body.accelerated;
      const range = (left: number, right: number) => ({
        start_utc: instant(left),
        end_utc: instant(right),
      });
      const starts = accelerated
        ? [
            ...(enabled ? [1, 2, 3, 4, 5, 6, 7] : []),
            15,
            16,
            17,
            18,
            19,
            20,
            21,
          ]
        : [8, 18, 20, 22];
      const selected = starts.map((left) => range(left, left + 2));
      return route.fulfill({
        json: {
          status: enabled ? "suitable" : "unsuitable",
          reason: enabled
            ? null
            : {
                code: "insufficient_actual_coverage",
                message: "Не хватает охвата",
                factor: null,
              },
          evaluation_reason: null,
          checked_at: config.anchor,
          anchor_utc: start_utc,
          duration_seconds: 2,
          step_seconds: accelerated ? 1 : 2,
          required_windows: 4,
          checked: range(0, 24),
          required: enabled ? range(starts[0], starts.at(-1)! + 2) : null,
          planned: enabled ? range(starts[0], starts.at(-1)! + 2) : null,
          available: [range(0, 10), range(14, 24)],
          available_truncated: false,
          coverage_ok: enabled,
          first_evaluation_start_utc: enabled ? instant(24) : null,
          affected_window: null,
          affected_feature: null,
          warnings: [],
          selected,
          eligible_windows: selected.length,
          eligible_coverage_seconds: enabled && accelerated ? 16 : 8,
          required_coverage_seconds: accelerated ? 16 : 0,
          zeroed_windows: 0,
          exclusions: [
            {
              ...range(10, 12),
              feature: null,
              reason: {
                code: "warmup_history_cleaned",
                message: "Точка очищена",
                factor: null,
              },
            },
          ],
        },
      });
    }
    const duration = 2;
    const count = current === "dense" ? 512 : body.accelerated ? 15 : 4;
    const coverage = duration + (count - 1) * (body.accelerated ? 1 : 2);
    const period = {
      start_utc,
      end_utc:
        body.history_end_utc ??
        instant(Math.ceil(coverage / duration) * duration),
    };
    const end =
      Math.floor((Date.parse(period.end_utc) - first) / (duration * 1000)) *
      duration;
    const requiredStart = end - coverage;
    const needed = { start_utc: instant(requiredStart), end_utc: instant(end) };
    const gap = {
      start_utc: instant(requiredStart + 2),
      end_utc: instant(requiredStart + 4),
    };
    return route.fulfill({
      json: {
        status: suitable ? "suitable" : "unsuitable",
        reason: suitable
          ? null
          : {
              code:
                current === "insufficient"
                  ? "warmup_history_cleaned"
                  : current === "interrupted"
                    ? "history_quality"
                    : "constant_history",
              message:
                current === "interrupted"
                  ? "В сохранённом снимке окна нет событий, а его полнота не подтверждена. Зафиксирована остановка источника событий или их обработки. Выберите другой период."
                  : "Причина",
              factor: null,
            },
        evaluation_reason: null,
        checked_at: "2026-11-23T10:00:00Z",
        anchor_utc: start_utc,
        duration_seconds: duration,
        step_seconds: body.accelerated ? 1 : 2,
        required_windows: count,
        checked: body.history_start_utc ? period : needed,
        required: needed,
        planned: current === "insufficient" ? null : needed,
        available:
          current === "insufficient"
            ? [
                { start_utc: needed.start_utc, end_utc: gap.start_utc },
                { start_utc: gap.end_utc, end_utc: needed.end_utc },
              ]
            : [needed],
        available_truncated: false,
        coverage_ok: current !== "insufficient",
        first_evaluation_start_utc:
          current === "insufficient" ? null : needed.end_utc,
        affected_window:
          current === "insufficient" ||
          (current === "interrupted" && !acceptsEmpty)
            ? gap
            : null,
        affected_feature: null,
        warnings:
          current === "warning" || acceptsEmpty
            ? [{ ...gap, reasons: ["known_source_or_processing_stop"] }]
            : [],
      },
    });
  });
  await page.setViewportSize({ width: 1280, height: 1000 });
  await loginAt(page, "/detectors/new");
  await expect(
    page.getByText("Выберите агрегат, чтобы проверить историю."),
  ).toBeVisible();
  await screenShot(page, "detector-form-empty");
  await page.getByRole("combobox", { name: "Активный агрегат" }).click();
  await page.getByTitle("Браузерный агрегат", { exact: true }).click();
  const settings = page.getByRole("region", {
    name: "Настройки прогрева и модели",
  });
  await expect(settings).toHaveAttribute("tabindex", "0");
  await expect(
    page.getByRole("heading", {
      name: "Дополнительные настройки RCF",
      exact: true,
    }),
  ).toBeVisible();
  await page.getByLabel("Размер выборки", { exact: true }).fill("2");
  await page.getByLabel("Порог начала оценки", { exact: true }).fill("2");
  const help = page.getByRole("button", { name: "Справка: Размер выборки" });
  await help.focus();
  await page.keyboard.press("Enter");
  await expect(
    page.getByText(/Увеличьте число прошлых примеров/),
  ).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(help).toHaveAttribute("aria-expanded", "false");
  const chart = page.getByRole("figure", {
    name: "Доступная история и выборка прогрева",
  });
  const retry = page.getByRole("button", { name: "Проверить историю" });
  await expect(chart.locator('[data-state="suitable"]')).toHaveCount(1);
  await expect(chart.locator('[data-state="covered"]')).toHaveCount(1);
  const axis = chart.locator("time");
  await expect(axis).toHaveCount(9);
  await expect(axis.first()).toHaveAttribute(
    "datetime",
    "2026-09-01T11:00:00.000Z",
  );
  await expect(axis.last()).toHaveAttribute(
    "datetime",
    "2026-09-01T11:00:08.000Z",
  );
  const available = chart.getByRole("group", {
    name: "Окна доступной истории",
  });
  const required = chart.getByRole("group", { name: "Окна выборки прогрева" });
  await expect(available.getByRole("button")).toHaveCount(4);
  await expect(required.getByRole("button")).toHaveCount(4);
  const tiles = settings.getByRole("region");
  const trainingTile = await tiles.first().boundingBox();
  const evaluationTile = await tiles.nth(1).boundingBox();
  expect(trainingTile!.y).toBeCloseTo(evaluationTile!.y, 0);
  const settingsBox = await settings.boundingBox();
  expect(
    settingsBox!.x +
      settingsBox!.width -
      evaluationTile!.x -
      evaluationTile!.width,
  ).toBeLessThan(30);
  const general = await page
    .getByRole("region", { name: "Общие настройки" })
    .boundingBox();
  const historyTile = await page
    .getByRole("region", { name: "История для прогрева" })
    .boundingBox();
  expect(general!.width).toBeCloseTo(historyTile!.width, 0);
  const gridlines = chart.locator("i");
  await expect(gridlines).toHaveCount(9);
  const guide = await gridlines.nth(4).boundingBox();
  const upperTrack = await available.boundingBox();
  const lowerTrack = await required.boundingBox();
  expect(guide!.y).toBeLessThanOrEqual(upperTrack!.y);
  expect(guide!.y + guide!.height).toBeGreaterThanOrEqual(
    lowerTrack!.y + lowerTrack!.height,
  );
  expect(
    Math.abs(guide!.x - (upperTrack!.x + upperTrack!.width / 2)),
  ).toBeLessThanOrEqual(1);
  await available.getByRole("button").first().hover();
  await expect(page.getByRole("tooltip")).toContainText(/:00 — .*:02/);
  await screenShot(page, "detector-history-window-tooltip");
  await available.getByRole("button").first().focus();
  await page.keyboard.press("ArrowRight");
  await expect(available.getByRole("button").nth(1)).toBeFocused();
  const graphHelp = chart.getByRole("button", {
    name: "Справка: Доступная история",
  });
  await graphHelp.focus();
  await page.keyboard.press("Enter");
  await expect(
    page.getByText(/Сегменты показывают сохранённые окна/),
  ).toBeVisible();
  await screenShot(page, "detector-history-graph-help");
  await page.keyboard.press("Escape");
  await expect(graphHelp).toHaveAttribute("aria-expanded", "false");
  await chart.scrollIntoViewIfNeeded();
  await screenShot(page, "detector-history-normal-suitable");
  result = "warning";
  await retry.click();
  await expect(chart.locator('[data-state="suitable"]')).toHaveCount(1);
  const warning = page.getByText("Неполные окна с пригодными значениями · 1", {
    exact: true,
  });
  await warning.click();
  await expect(
    page.getByText(/Зафиксирована остановка источника или обработки/),
  ).toBeVisible();
  await screenShot(page, "detector-history-suitable-with-warning");
  await settings.scrollIntoViewIfNeeded();
  await settings.evaluate((element) => (element.scrollTop = 0));
  await screenShot(page, "detector-settings-layout");
  result = "insufficient";
  await retry.click();
  await expect(chart.locator('[data-state="neutral"]')).toHaveCount(2);
  await screenShot(page, "detector-history-checking");
  await expect(chart.locator('[data-state="unsuitable"]')).toHaveCount(2);
  await expect(available.getByRole("button")).toHaveCount(3);
  await expect(page.getByText(/Данные нужных окон очищены/)).toBeVisible();
  await chart.scrollIntoViewIfNeeded();
  await screenShot(page, "detector-history-normal-insufficient");
  result = "suitable";
  await page.getByRole("checkbox", { name: "Ускоренный прогрев" }).check();
  await expect(chart.locator('[data-state="accelerated"]')).toHaveCount(1);
  await expect(available.getByRole("button")).toHaveCount(8);
  await expect(required.getByRole("button")).toHaveCount(15);
  await expect(page.getByText(/перекрытие окон — 1 с/)).toBeVisible();
  await chart.scrollIntoViewIfNeeded();
  await screenShot(page, "detector-history-accelerated-suitable");
  result = "insufficient";
  await retry.click();
  await expect(chart.locator('[data-state="unsuitable"]')).toHaveCount(2);
  await chart.scrollIntoViewIfNeeded();
  await screenShot(page, "detector-history-accelerated-insufficient");
  result = "constant";
  await retry.click();
  await expect(chart.locator('[data-state="unsuitable"]')).toHaveCount(1);
  await expect(chart.locator('[data-state="accelerated"]')).toHaveCount(1);
  await expect(
    page.getByText(/Во всех проверенных окнах набор значений одинаков/),
  ).toBeVisible();
  await chart.scrollIntoViewIfNeeded();
  await screenShot(page, "detector-history-covered-constant");
  result = "interrupted";
  await retry.click();
  const interruption = page.getByText(
    /^В сохранённом снимке окна нет событий.*Зафиксирована остановка источника событий или их обработки\..*Окно/,
  );
  await expect(interruption).toBeVisible();
  await expect(chart.locator('[data-state="unsuitable"]')).toHaveCount(1);
  await expect(chart.locator('[data-state="accelerated"]')).toHaveCount(1);
  await screenShot(page, "detector-history-covered-interrupted");
  const main = page.getByRole("checkbox", {
    name: "Учитывать периоды без событий",
  });
  const includeEmpty = page.getByRole("checkbox", {
    name: "Включая окна с неподтверждённой полнотой сбора",
  });
  const emptyHelp = page.getByRole("button", {
    name: "Справка: Включая окна с неподтверждённой полнотой сбора",
  });
  await expect(main).not.toBeChecked();
  await expect(includeEmpty).toHaveCount(0);
  await screenShot(page, "detector-empty-periods-off");
  await main.check();
  await expect(includeEmpty).not.toBeChecked();
  await emptyHelp.focus();
  await page.keyboard.press("Enter");
  await expect(page.getByText(/ноль может отражать сбой сбора/)).toBeVisible();
  await screenShot(page, "detector-empty-incomplete-off-help");
  await page.keyboard.press("Escape");
  await includeEmpty.check();
  await expect(chart.locator('[data-state="suitable"]')).toHaveCount(1);
  await warning.click();
  await expect(
    page.getByText(/Зафиксирована остановка источника или обработки/),
  ).toBeVisible();
  await expect(
    page.getByText("При сбое сбора часть событий могла не попасть в снимок."),
  ).toBeVisible();
  await screenShot(page, "detector-empty-incomplete-on-warning");
  await includeEmpty.uncheck();
  await expect(interruption).toBeVisible();
  result = "gapped";
  await retry.click();
  await expect(
    page.getByText("Охват 8 с из 16 с · не хватает 8 с"),
  ).toBeVisible();
  await screenShot(page, "detector-warmup-short-coverage");
  const gaps = page.getByRole("checkbox", {
    name: "Разрешить разрывы при прогреве",
  });
  await expect(gaps).not.toBeChecked();
  await gaps.check();
  await expect(page.getByText("Охват 16 с из 16 с")).toBeVisible();
  await expect(
    chart.getByRole("progressbar", { name: "Набрано для прогрева" }),
  ).toBeVisible();
  await expect(required.getByRole("button")).toHaveCount(14);
  const excluded = available.getByRole("button", { name: /Точка очищена/ });
  await excluded.focus();
  await expect(page.getByRole("tooltip")).toContainText("Точка очищена");
  await page.getByRole("progressbar").scrollIntoViewIfNeeded();
  await screenShot(page, "detector-warmup-gapped-accelerated");
  const acceleratedMode = page.getByRole("checkbox", {
    name: "Ускоренный прогрев",
  });
  await acceleratedMode.uncheck();
  await expect(chart.getByText("4 из 4 пригодных окон")).toBeVisible();
  await expect(required.getByRole("button")).toHaveCount(4);
  await chart.getByRole("progressbar").scrollIntoViewIfNeeded();
  await screenShot(page, "detector-warmup-gapped-normal");
  await acceleratedMode.check();
  await gaps.uncheck();
  result = "error";
  await retry.click();
  await expect(
    page.getByText("Не удалось проверить", { exact: true }),
  ).toBeVisible();
  await expect(chart.locator('[data-state="neutral"]')).toHaveCount(2);
  await screenShot(page, "detector-history-request-error");
  result = "suitable";
  await page.getByRole("radio", { name: "Выбрать период" }).check();
  await page
    .getByLabel("Начало периода прогрева", { exact: true })
    .fill("2026-08-09T12:00");
  await page
    .getByLabel("Конец периода прогрева", { exact: true })
    .fill("2026-08-09T12:01");
  await page.setViewportSize({ width: 1280, height: 1200 });
  const firstEvaluation = page.getByText(/Начало первого окна оценки/);
  await firstEvaluation.scrollIntoViewIfNeeded();
  await expect(firstEvaluation).toContainText("12:01:00");
  await expect(firstEvaluation).toBeInViewport();
  await expect(chart).toBeInViewport();
  await screenShot(page, "detector-history-manual-archive");
  await page.setViewportSize({ width: 320, height: 450 });
  await chart.scrollIntoViewIfNeeded();
  const content = page.getByTestId("workspace-content");
  expect(
    await content.evaluate(
      (element) => element.scrollWidth <= element.clientWidth,
    ),
  ).toBe(true);
  await expect(
    page.getByRole("button", { name: "Создать без запуска" }),
  ).toBeEnabled();
  await screenShot(page, "detector-history-manual-archive-narrow");
  await page.setViewportSize({ width: 1280, height: 1000 });
  await page.emulateMedia({ colorScheme: "dark" });
  result = "dense";
  await page.getByRole("radio", { name: "Подобрать автоматически" }).check();
  await page.getByLabel("Порог начала оценки", { exact: true }).fill("256");
  await page.getByLabel("Размер выборки", { exact: true }).fill("256");
  const grouped = required.getByRole("button", { name: /Группа окон/ });
  await expect(grouped.first()).toBeVisible();
  await expect(page.getByText("Требуется 512 окон.")).toBeVisible();
  await grouped.first().hover();
  await expect(page.getByRole("tooltip")).toContainText("Группа окон");
  await screenShot(page, "detector-history-dense-dark");
});
test("mock creation retains frozen exact payload/key across navigation and waits for explicit replay", async ({
  page,
}) => {
  const requests: { key: string; body: string }[] = [];
  await page.route("**/api/v1/aggregates?**", async (route) => {
    const response = await route.fetch();
    expect(response.ok()).toBeTruthy();
    const catalog = await response.json();
    return route.fulfill({
      json: {
        ...catalog,
        items: catalog.items.map((aggregate: Record<string, unknown>) =>
          availableAggregate(aggregate),
        ),
      },
    });
  });
  await page.route("**/api/v1/detectors", async (route) => {
    if (route.request().method() !== "POST") return route.continue();
    requests.push({
      key: route.request().headers()["idempotency-key"],
      body: route.request().postData()!,
    });
    if (requests.length === 1)
      return route.fulfill({
        status: 201,
        body: "{}",
        contentType: "application/json",
      });
    return route.fulfill({
      status: 201,
      json: {
        operation_id: id,
        detector_id: id,
        action: "create",
        recorded_at: config.anchor,
        execution_generation: 0,
        start_request_id: null,
      },
    });
  });
  await page.route(`**/api/v1/detectors/${id}`, (route) =>
    route.fulfill({
      json: { ...card(), execution_state: "created", accelerated_used: false },
    }),
  );
  await page.goto("/detectors/new");
  await page
    .getByRole("textbox", { name: "Имя пользователя" })
    .fill(config.username);
  await page.getByLabel("Пароль", { exact: true }).fill(config.password);
  await page.getByRole("button", { name: "Войти", exact: true }).click();
  await page.getByRole("combobox", { name: "Активный агрегат" }).click();
  await page.getByTitle("Браузерный агрегат", { exact: true }).click();
  await page
    .getByLabel("Имя детектора", { exact: true })
    .fill("Точный черновик");
  const includeEmpty = page.getByRole("checkbox", {
    name: "Включая окна с неподтверждённой полнотой сбора",
  });
  await page
    .getByRole("checkbox", { name: "Учитывать периоды без событий" })
    .check();
  await expect(includeEmpty).not.toBeChecked();
  await includeEmpty.check();
  await expect(
    page.getByRole("heading", {
      name: "Дополнительные настройки RCF",
      exact: true,
    }),
  ).toBeVisible();
  await page
    .getByLabel("Начальное значение генератора", { exact: true })
    .fill("-9223372036854775808");
  await page
    .getByRole("button", { name: "Создать без запуска", exact: true })
    .click();
  await expect(
    page.getByRole("button", {
      name: "Повторить исходную команду",
      exact: true,
    }),
  ).toBeVisible();
  await expect(
    page.getByLabel("Имя детектора", { exact: true }),
  ).toBeDisabled();
  expect(requests).toHaveLength(1);
  expect(requests[0].body).toContain('"seed":-9223372036854775808');
  expect(JSON.parse(requests[0].body).allow_empty_incomplete).toBe(true);
  await page
    .getByRole("link", { name: "К списку детекторов", exact: true })
    .click();
  await page
    .getByRole("dialog")
    .getByRole("button", { name: "Перейти", exact: true })
    .click();
  await page
    .getByRole("button", { name: "Создать детектор", exact: true })
    .click();
  await page.getByRole("link", { name: "Обычный", exact: true }).click();
  await expect(page.getByLabel("Имя детектора", { exact: true })).toHaveValue(
    "Точный черновик",
  );
  expect(requests).toHaveLength(1);
  await page
    .getByRole("button", { name: "Повторить исходную команду", exact: true })
    .click();
  await expect(page).toHaveURL(new RegExp(`/detectors/${id}$`));
  expect(requests[1]).toEqual(requests[0]);
  await expect(
    page.getByRole("button", { name: "Запустить", exact: true }),
  ).toBeVisible();
  expect(requests).toHaveLength(2);
});
test("saved empty incomplete and fixed adaptation settings survive a real creation and reload", async ({
  page,
}) => {
  await page.setViewportSize({ width: 1280, height: 1100 });
  await loginAt(page, "/detectors/new");
  await page.getByRole("combobox", { name: "Активный агрегат" }).click();
  await page.getByTitle("Браузерный агрегат", { exact: true }).click();
  await page
    .getByLabel("Имя детектора", { exact: true })
    .fill("Детектор пауз в активности");
  const includeEmpty = page.getByRole("checkbox", {
    name: "Включая окна с неподтверждённой полнотой сбора",
  });
  await expect(includeEmpty).toHaveCount(0);
  await page
    .getByRole("checkbox", { name: "Учитывать периоды без событий" })
    .check();
  await expect(includeEmpty).not.toBeChecked();
  await includeEmpty.check();
  await page
    .getByRole("checkbox", { name: "Разрешить разрывы при прогреве" })
    .check();
  const adaptation = page.getByRole("region", { name: "Адаптация модели" });
  const speed = adaptation.getByRole("group", { name: "Скорость адаптации" });
  const adaptive = adaptation.getByRole("radio", { name: "Адаптивная" });
  const fixed = adaptation.getByRole("radio", {
    name: "Фиксированная после прогрева",
  });
  await adaptation.scrollIntoViewIfNeeded();
  await expect(adaptive).toBeChecked();
  await expect(speed.getByRole("radio", { name: "Стандартная" })).toBeChecked();
  await expect(speed.getByRole("radio", { name: "Медленная" })).toBeVisible();
  const fast = speed.getByRole("radio", { name: "Быстрая" });
  await fast.check();
  await screenShot(page, "detector-adaptation-speed-form");
  await fixed.check();
  await expect(speed).toHaveCount(0);
  await adaptive.check();
  await expect(fast).toBeChecked();
  await fixed.check();
  await screenShot(page, "detector-adaptation-fixed-form");
  const created = page.waitForResponse(
    (response) =>
      new URL(response.url()).pathname === "/api/v1/detectors" &&
      response.request().method() === "POST",
  );
  await page.getByRole("button", { name: "Создать без запуска" }).click();
  const response = await created;
  expect(response.status()).toBe(201);
  expect(response.request().postDataJSON().config).toMatchObject({
    adaptation_mode: "fixed",
  });
  expect(response.request().postDataJSON().config).not.toHaveProperty(
    "adaptation_speed",
  );
  const { detector_id: identity } = await response.json();
  try {
    await expect(page).toHaveURL(new RegExp(`/detectors/${identity}$`));
    const saved = (name: string) =>
      page.locator("dl > div").filter({
        has: page.getByRole("term").filter({ hasText: name }),
      });
    const setting = saved("Включая окна с неподтверждённой полнотой сбора");
    await expect(setting.getByRole("definition")).toHaveText("Включено");
    await page.reload();
    await expect(setting.getByRole("definition")).toHaveText("Включено");
    const savedAdaptation = saved("Адаптация модели");
    await expect(savedAdaptation.getByRole("definition")).toHaveText(
      "Фиксированная после прогрева",
    );
    await expect(saved("Скорость адаптации")).toHaveCount(0);
    await expect(
      saved("Учитывать периоды без событий").getByRole("definition"),
    ).toHaveText("Включено");
    await expect(
      saved("Разрешить разрывы при прогреве").getByRole("definition"),
    ).toHaveText("Включено");
    await setting.getByRole("button").focus();
    await page.keyboard.press("Enter");
    await expect(
      page.getByText(/ноль может отражать сбой сбора/),
    ).toBeVisible();
    await page.keyboard.press("Escape");
    await setting.scrollIntoViewIfNeeded();
    await screenShot(page, "detector-empty-incomplete-card");
    await savedAdaptation.scrollIntoViewIfNeeded();
    await screenShot(page, "detector-adaptation-fixed-card");
  } finally {
    const session = await page.request.get("/api/v1/auth/session");
    const { csrf_token: token } = await session.json();
    const removed = await page.request.delete(`/api/v1/detectors/${identity}`, {
      headers: { "X-CSRF-Token": token },
    });
    expect(removed.status()).toBe(204);
  }
});
test("saved adaptive speed is visible after reload", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 1100 });
  await loginAt(page, "/detectors/new");
  await page.getByRole("combobox", { name: "Активный агрегат" }).click();
  await page.getByTitle("Браузерный агрегат", { exact: true }).click();
  await page
    .getByLabel("Имя детектора", { exact: true })
    .fill("Детектор со сменой уровня");
  await page.getByRole("radio", { name: "Быстрая", exact: true }).check();
  const created = page.waitForResponse(
    (response) =>
      new URL(response.url()).pathname === "/api/v1/detectors" &&
      response.request().method() === "POST",
  );
  await page.getByRole("button", { name: "Создать без запуска" }).click();
  const response = await created;
  expect(response.status()).toBe(201);
  const { detector_id: identity } = await response.json();
  try {
    await expect(page).toHaveURL(new RegExp(`/detectors/${identity}$`));
    await page.reload();
    const config = page.locator("section").filter({
      has: page.getByRole("heading", {
        name: "Настройки RCF модели детектора",
      }),
    });
    await expect(
      config.getByRole("definition").filter({ hasText: "Адаптивная" }),
    ).toBeVisible();
    const speed = config.getByRole("definition").filter({ hasText: "Быстрая" });
    await expect(speed).toBeVisible();
    await speed.scrollIntoViewIfNeeded();
    await screenShot(page, "detector-adaptation-speed-card");
  } finally {
    const session = await page.request.get("/api/v1/auth/session");
    const { csrf_token: token } = await session.json();
    const removed = await page.request.delete(`/api/v1/detectors/${identity}`, {
      headers: { "X-CSRF-Token": token },
    });
    expect(removed.status()).toBe(204);
  }
});
test("mock unknown stop, explicit replay, confirmation and responsive themes", async ({
  page,
}) => {
  let calls = 0;
  const keys: string[] = [];
  const body = card();
  await page.route(`**/api/v1/detectors/${id}**`, async (route) => {
    if (route.request().method() === "POST") {
      calls++;
      keys.push(route.request().headers()["idempotency-key"]);
      if (calls === 1) return route.abort("failed");
      body.execution_state = "stopped";
      return route.fulfill({
        json: {
          operation_id: id,
          detector_id: id,
          action: "stop",
          recorded_at: config.anchor,
          execution_generation: 2,
          start_request_id: null,
        },
      });
    }
    return route.fulfill({
      body: JSON.stringify(body).replace(
        '"seed":42',
        '"seed":9223372036854775807',
      ),
      contentType: "application/json",
    });
  });
  await page.goto(`/detectors/${id}`);
  await page
    .getByRole("textbox", { name: "Имя пользователя" })
    .fill(config.username);
  await page.getByLabel("Пароль", { exact: true }).fill(config.password);
  await page.getByRole("button", { name: "Войти", exact: true }).click();
  await expect(
    page.getByText("9223372036854775807", { exact: true }),
  ).toBeVisible();
  await expect(
    page
      .locator("dl > div")
      .filter({
        has: page.getByRole("term").filter({
          hasText: "Включая окна с неподтверждённой полнотой сбора",
        }),
      })
      .getByRole("definition"),
  ).toHaveText("Выключено");
  await page.getByRole("button", { name: "Остановить", exact: true }).click();
  await expect(page.getByRole("dialog")).toContainText(id);
  await screenShot(page, "stop-target-confirmation");
  await page
    .getByRole("dialog")
    .getByRole("button", { name: "Отмена", exact: true })
    .press("Escape");
  await expect(page.getByRole("dialog")).not.toBeVisible();
  expect(calls).toBe(0);
  await page.getByRole("button", { name: "Остановить", exact: true }).click();
  await page
    .getByRole("dialog")
    .getByRole("button", { name: "Остановить", exact: true })
    .click();
  await expect(
    page.getByText(
      "Результат команды неизвестен: сервер мог принять изменение.",
      { exact: true },
    ),
  ).toBeVisible();
  expect(calls).toBe(1);
  await page
    .getByRole("button", { name: "Повторить исходную команду", exact: true })
    .click();
  await expect(
    page.getByRole("button", { name: "Возобновить", exact: true }),
  ).toBeVisible();
  expect(keys[0]).toBe(keys[1]);
  await page.getByRole("combobox", { name: "Часовой пояс" }).focus();
  await page.getByRole("combobox", { name: "Часовой пояс" }).press("ArrowDown");
  await page.getByTitle("Europe/Moscow", { exact: true }).click();
  await expect(page.locator(".ant-select-dropdown:visible")).toHaveCount(0);
  expect(calls).toBe(2);
  for (const theme of ["light", "dark"] as const) {
    await page.emulateMedia({ colorScheme: theme });
    for (const width of [320, 1280, 2560]) {
      await page.setViewportSize({ width, height: 720 });
      expect(
        await page.evaluate(
          () => document.documentElement.scrollWidth <= innerWidth,
        ),
      ).toBe(true);
      await page.screenshot({
        path: test.info().outputPath(`detector-${theme}-${width}.png`),
        fullPage: true,
        animations: "disabled",
      });
      const help = page.getByRole("button", {
        name: "Справка: Часовой пояс",
        exact: true,
      });
      await help.press("Enter");
      await expect(
        page.getByText(/Меняет только отображение абсолютных моментов/),
      ).toBeVisible();
      await screenShot(page, `detector-help-${theme}-${width}`);
      await help.press("Escape");
    }
  }
});

test("mock nonempty table and modal filters preserve drafts, failures and keyboard cancellation", async ({
  page,
}) => {
  test.setTimeout(90_000);
  const queries: string[] = [];
  let refuse = true;
  await page.route("**/api/v1/detectors?**", async (route) => {
    const url = new URL(route.request().url());
    queries.push(url.search);
    if (url.searchParams.has("aggregate_id") && refuse)
      return route.fulfill({
        status: 503,
        json: { code: "temporary_unavailable", message: "synthetic" },
      });
    return route.fulfill({
      json: {
        items: [
          {
            ...card(),
            name: url.searchParams.has("aggregate_id")
              ? "Отфильтрованный детектор с длинным именем ".repeat(4)
              : "Исходный детектор с длинным именем ".repeat(4),
          },
        ],
        total: 1,
        limit: 25,
        offset: 0,
      },
    });
  });
  await loginAt(page, "/detectors");
  await expect(page.getByRole("table")).toBeVisible();
  const trigger = page.getByRole("button", { name: "Фильтры", exact: true });
  const dialog = page.getByRole("dialog", { name: "Фильтры детекторов" });
  const apply = dialog.getByRole("button").filter({ hasText: /^Применить$/ });
  await trigger.focus();
  await page.keyboard.press("Enter");
  await page.getByRole("textbox", { name: "UUID агрегата" }).fill(id);
  await page.keyboard.press("Escape");
  await expect(page.getByRole("dialog")).not.toBeVisible();
  await expect(trigger).toBeFocused();
  expect(queries).toHaveLength(1);
  await trigger.click();
  await expect(
    page.getByRole("textbox", { name: "UUID агрегата" }),
  ).toHaveValue("");
  await page.getByRole("textbox", { name: "UUID агрегата" }).fill(id);
  await apply.click();
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(
    page.getByRole("textbox", { name: "UUID агрегата" }),
  ).toHaveValue(id);
  await expect(
    page.getByRole("link", { name: /^Исходный детектор/ }),
  ).toHaveCount(0);
  refuse = false;
  await expect(apply).toBeEnabled();
  await apply.click();
  await expect(page.getByRole("dialog")).not.toBeVisible();
  await expect(
    page.getByRole("link", { name: /^Отфильтрованный детектор/ }),
  ).toBeVisible();
  expect(new URLSearchParams(queries.at(-1)).get("offset")).toBe("0");
  for (const scheme of ["light", "dark"] as const) {
    await page.emulateMedia({ colorScheme: scheme });
    for (const width of [320, 1280, 2560]) {
      await page.setViewportSize({ width, height: 720 });
      await screenShot(page, `list-${scheme}-${width}`);
      await trigger.click();
      await expect(
        page.getByRole("textbox", { name: "UUID агрегата" }),
      ).toHaveValue(id);
      await screenShot(page, `filters-${scheme}-${width}`);
      await page
        .getByRole("dialog")
        .getByRole("button", { name: "Отмена", exact: true })
        .click();
      await expect(page.getByRole("dialog")).not.toBeVisible();
    }
  }
  // Half the CSS viewport models the layout at 200% browser zoom.
  await page.setViewportSize({ width: 640, height: 160 });
  await trigger.click();
  await screenShot(page, "filters-short-200-percent");
  await apply.scrollIntoViewIfNeeded();
  await screenShot(page, "filters-short-200-percent-actions");
  const before = queries.length;
  await page
    .getByRole("dialog")
    .getByRole("button", { name: "Сбросить", exact: true })
    .click();
  expect(queries).toHaveLength(before);
  await apply.click();
  await expect(page.getByRole("dialog")).not.toBeVisible();
  await expect(
    page.getByRole("link", { name: /^Исходный детектор/ }),
  ).toBeVisible();
  expect(new URLSearchParams(queries.at(-1)).has("aggregate_id")).toBe(false);
});

test("mock single aggregate combobox searches beyond fifty and keeps selection, errors and exact frozen intent", async ({
  page,
}) => {
  test.setTimeout(120_000);
  await loginAt(page, "/detectors");
  const response = await page.request.get(
    `/api/v1/aggregates/${config.aggregate}`,
  );
  expect(response.ok()).toBeTruthy();
  const aggregate = availableAggregate(await response.json());
  const catalog = Array.from({ length: 61 }, (_, index) => ({
    ...aggregate,
    id: `00000000-0000-4000-8000-${String(1000 + index).padStart(12, "0")}`,
    name:
      index === 55
        ? "Далёкий агрегат с длинным именем для серверного поиска"
        : index >= 59
          ? "Одинаковый агрегат"
          : `Агрегат ${index}`,
    source_name: `Источник ${index}`,
  }));
  const target = catalog[55];
  const searches: string[] = [];
  let failNext = false;
  let oldRelease: (() => void) | undefined;
  const oldResponse = new Promise<void>((resolve) => {
    oldRelease = resolve;
  });
  await page.route("**/api/v1/aggregates?**", async (route) => {
    const params = new URL(route.request().url()).searchParams;
    expect(params.get("limit")).toBe("10");
    expect(params.get("offset")).toBe("0");
    expect(params.get("state")).toBe("active");
    const q = params.get("q") ?? "";
    searches.push(q);
    if (q === "старый") await oldResponse;
    if (failNext) {
      failNext = false;
      return route.fulfill({
        status: 503,
        json: { code: "temporary_unavailable", message: "synthetic" },
      });
    }
    const found =
      q === "старый"
        ? catalog
        : catalog.filter((item) =>
            item.name.toLocaleLowerCase().includes(q.toLocaleLowerCase()),
          );
    return route.fulfill({
      json: { items: found.slice(0, 10), total: found.length },
    });
  });
  const commands: { body: string; key: string }[] = [];
  await page.route("**/api/v1/detectors", async (route) => {
    if (route.request().method() !== "POST") return route.continue();
    commands.push({
      body: route.request().postData()!,
      key: route.request().headers()["idempotency-key"],
    });
    return route.fulfill({
      status: 503,
      json: { code: "temporary_unavailable", message: "synthetic" },
    });
  });
  await page.goto("/detectors/new");
  const combo = page.getByRole("combobox", { name: "Активный агрегат" });
  await expect(page.getByText(/Показаны первые 10/)).toBeVisible();
  await combo.fill("Далёкий");
  await expect(
    page
      .locator(".ant-select-dropdown:visible")
      .getByTitle(target.name, { exact: true }),
  ).toBeVisible();
  await combo.press("ArrowDown");
  await combo.press("Enter");
  const selected = page.getByRole("region", { name: "Выбранный агрегат" });
  await expect(selected).toContainText(target.name);
  await expect(selected).toContainText(target.source_name);
  await combo.fill("старый");
  await expect.poll(() => searches.includes("старый")).toBe(true);
  await combo.fill("Одинаковый");
  await expect(
    page.getByText("Источник: Источник 59", { exact: true }),
  ).toBeVisible();
  await expect(
    page.getByText("Источник: Источник 60", { exact: true }),
  ).toBeVisible();
  oldRelease!();
  await expect(selected).toContainText(target.name);
  await expect(
    page.getByText("Источник: Источник 59", { exact: true }),
  ).toBeVisible();
  await expect(
    page.getByText("Источник: Источник 60", { exact: true }),
  ).toBeVisible();
  await combo.fill("нет такого имени");
  await expect(
    page.getByText("Активных агрегатов не найдено", { exact: true }),
  ).toBeVisible();
  failNext = true;
  await combo.fill("Далёкий");
  await expect(
    page.getByText("Поиск недоступен. Повторите запрос.", { exact: true }),
  ).toBeVisible();
  await page.getByRole("button", { name: "Повторить", exact: true }).click();
  await expect.poll(() => searches.slice(-2)).toEqual(["Далёкий", "Далёкий"]);
  await combo.focus();
  await combo.press("ArrowDown");
  await expect(
    page
      .locator(".ant-select-dropdown:visible")
      .getByTitle(target.name, { exact: true }),
  ).toBeVisible();
  await combo.press("Escape");
  await expect(selected).toContainText(target.name);
  await combo.fill("");
  await expect.poll(() => searches.at(-1)).toBe("");
  await combo.press("Escape");
  await page
    .getByRole("textbox", { name: "Имя детектора" })
    .fill("Детектор с длинным именем ".repeat(6));
  await page
    .getByRole("button", { name: "Справка: Ускоренный прогрев", exact: true })
    .click();
  await expect(
    page.getByRole("checkbox", { name: "Ускоренный прогрев", exact: true }),
  ).not.toBeChecked();
  expect(commands).toHaveLength(0);
  await page
    .getByRole("checkbox", { name: "Ускоренный прогрев", exact: true })
    .check();
  await expect(
    page.getByRole("heading", {
      name: "Дополнительные настройки RCF",
      exact: true,
    }),
  ).toBeVisible();
  await page
    .getByLabel("Начальное значение генератора", { exact: true })
    .fill("9223372036854775807");
  for (const scheme of ["light", "dark"] as const) {
    await page.emulateMedia({ colorScheme: scheme });
    for (const width of [320, 1280, 2560]) {
      await page.setViewportSize({ width, height: 720 });
      await page
        .getByRole("textbox", { name: "Имя детектора" })
        .scrollIntoViewIfNeeded();
      await screenShot(page, `create-${scheme}-${width}`);
      await page
        .getByRole("button", { name: "Справка: Активный агрегат", exact: true })
        .focus();
      await page.keyboard.press("Enter");
      await expect(
        page.getByText(/Определяет, какие измерения модель получает/),
      ).toBeVisible();
      await screenShot(page, `create-help-${scheme}-${width}`);
      await page.keyboard.press("Escape");
      await page
        .getByLabel("Начальное значение генератора", { exact: true })
        .focus();
      await screenShot(page, `create-settings-${scheme}-${width}`);
    }
  }
  await page.setViewportSize({ width: 640, height: 160 });
  await screenShot(page, "create-short-200-percent");
  await page
    .getByRole("button", { name: "Создать без запуска", exact: true })
    .click();
  await expect(
    page.getByRole("button", {
      name: "Повторить исходную команду",
      exact: true,
    }),
  ).toBeVisible();
  expect(commands).toHaveLength(1);
  expect(commands[0].body).toContain(`"aggregate_id":"${target.id}"`);
  expect(commands[0].body).toContain('"seed":9223372036854775807');
  expect(commands[0].body).toContain('"step_seconds":1');
  await expect(combo).toBeDisabled();
});
