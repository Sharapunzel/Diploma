import { expect, test, type Page } from "@playwright/test";
import { fixture as detectorFixture } from "../src/features/detectors/testData";
import {
  aggregateFixture,
  aggregateId,
  pointFixture,
  executionFixture,
  previewFixture,
  receiptFixture,
} from "../src/app/api/aggregateTestData";

const start = "2026-12-10T18:55:00Z",
  end = "2026-12-10T19:05:00Z";
const detector = "00000000-0000-4000-8000-000000000022";
const norm = {
  median: ["12"],
  mad: ["2"],
  scale: ["3"],
  period_start_utc: "2026-12-01T10:00:00Z",
  period_end_utc: start,
};
const general = {
  id: detector,
  detector_id: detector,
  detector_name: "Частота входов",
  source_name: "Стенд авторизации",
  window_start: start,
  window_end: end,
  time_basis: "event_time",
  grade: 0.73,
  confidence: 0.92,
  accelerated_used: false,
  late: false,
  kind: "general",
  event_count: 45,
  source_id: aggregateId,
  aggregate_name: "Входы за десять минут",
  event_range: { timestamp_from: start, timestamp_to: end },
  completeness: "complete",
  expected_origin: "aws_rcf",
  features: [
    {
      key: "count",
      name: "Число входов",
      actual: "45",
      model_input: "1.3",
      expected: "12",
      attribution: 1,
    },
  ],
};
const entity = {
  ...general,
  kind: "entity",
  id: aggregateId,
  detector_id: aggregateId,
  detector_name: "Отклонения пользователей",
  entity_field: "user.name",
  entity_key: "a".repeat(64),
  entity_value_type: "string",
  entity_value_json: '"analyst-01"',
  initial_norm: norm,
  current_norm_before: { ...norm, median: ["14"] },
  original_features: general.features,
  timezone: "Asia/Yekaterinburg",
  midpoint_utc: "2026-12-10T19:00:00Z",
  features: [
    "Текущая норма · входы",
    "Начальная норма · входы",
    "Синус",
    "Косинус",
  ].map((name, i) => ({
    name,
    key: [
      "entity:current:count",
      "entity:initial:count",
      "entity:time:sin:q6_v1",
      "entity:time:cos:q6_v1",
    ][i],
    actual: ["10.33", "11", "0", "1"][i],
    model_input: ["2", "3", "0", "1"][i],
    expected: ["2.5", "3.25", "0", "0"][i],
    expected_origin: "preceding_median",
    attribution: [3, 4, 0, 1][i],
  })),
};
const frames = [
  [2560, 940, 1],
  [320, 520, 1],
  [1280, 360, 1],
  [800, 600, 2],
] as const;

async function visibleTip(page: Page, text: string) {
  const tip = page.getByRole("tooltip").filter({ hasText: text });
  await expect(tip).toBeVisible();
  await expect(tip.locator("../..")).toHaveCSS("opacity", "1");
  await expect(tip.locator("../..")).not.toHaveClass(/-enter|-appear/);
  await expect(tip).toBeInViewport();
  return tip;
}

async function mock(page: Page, empty = false) {
  await page.clock.setFixedTime(new Date("2026-12-11T00:00:00Z"));
  let started = false;
  await page.route("**/api/v1/**", (route) => {
    const url = new URL(route.request().url());
    const path = url.pathname.slice("/api/v1".length);
    const ok = (json: unknown) => route.fulfill({ json });
    if (path === "/auth/session")
      return ok({
        authenticated: true,
        user: {
          id: aggregateId,
          username: "review",
          display_name: "Аналитик",
          email: null,
        },
        role: "admin",
        permissions: [
          "findings.read",
          "detectors.read",
          "detectors.write",
          "events.read",
          "aggregates.read",
          "aggregates.write",
        ],
        authentication_method: "local",
        csrf_token: "synthetic",
      });
    if (path === "/detectors")
      return ok({ items: [], total: 0, limit: 50, offset: 0 });
    const source = {
      id: aggregateId,
      source_type: "kafka",
      name: general.source_name,
    };
    if (path === "/sources/" + aggregateId) return ok(source);
    if (path === "/sources") return ok({ items: [source], total: 1 });
    if (path === "/events/sources/" + aggregateId + "/fields")
      return ok({
        items: [{ name: "event.action", type: "keyword", operators: ["eq"] }],
        total: 1,
      });
    if (path === "/events/sources/" + aggregateId + "/search")
      return ok({
        items: ["participant", "late", "unconfirmed"].map(
          (participation, index) => ({
            id: String(index),
            source_id: aggregateId,
            source_type: "kafka",
            participation,
            event_timestamp: start,
            normalization_status: "complete",
            fields: { event: { action: "login" } },
          }),
        ),
        has_more: false,
        next_cursor: null,
      });
    if (path === "/findings/detectors") return ok([general, entity]);
    if (path === "/findings" || path === "/findings/timeline")
      return ok({
        items: empty ? [] : [general, entity],
        total: empty ? 0 : 2,
        offset: 0,
        limit: 25,
        overview: {
          events: empty ? 0 : 45,
          windows: empty ? 0 : 2,
          tracks: [general, entity].map((row, i) => ({
            detector_id: row.detector_id,
            detector_name: row.detector_name,
            kind: row.kind,
            warmup_start: "2026-12-01T10:00:00Z",
            warmup_end: i ? "2026-12-08T00:00:00Z" : "2026-12-06T00:00:00Z",
            available: [["2026-12-08T00:00:00Z", end]],
            cleared: [["2026-12-07T00:00:00Z", "2026-12-08T00:00:00Z"]],
          })),
          counts: Array.from(
            { length: 48 },
            (_, i) => 2 * Number(!empty && i === 46),
          ),
        },
      });
    if (path.endsWith("/statistics"))
      return ok({
        status: "complete",
        count: 45,
        per_minute: 4.5,
        counts: [
          1, 1, 1, 7, 1, 1, 1, 10, 1, 1, 1, 1, 6, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
          1, 1, 0, 0, 0, 0, 0,
        ],
        frequent: [
          { field: "event.action", value: "login", count: 45 },
          { field: "user.name", value: "analyst-01", count: 45 },
          { field: "host.name", value: "test-node-".repeat(12), count: 12 },
        ],
      });
    if (path === "/findings/" + detector) return ok(general);
    if (path === "/findings/" + aggregateId) return ok(entity);
    if (path === "/aggregates/operators")
      return ok([
        {
          name: "count",
          kind: "feature",
          parameters: [],
          inputs: [],
          compatible_fields: [],
          arity: null,
          result: "number",
          result_nullable: false,
        },
      ]);
    if (path === "/aggregates/" + aggregateId + "/start") {
      started = true;
      return ok(receiptFixture({ action: "start" }));
    }
    const item = aggregateFixture({ started, name: "Входы по источнику" });
    if (path === "/aggregates") return ok({ items: [item], total: 1 });
    if (path === "/aggregates/" + aggregateId) return ok(item);
    if (path.endsWith("/points"))
      return ok({
        items: started ? [pointFixture()] : [],
        total: started ? 1 : 0,
      });
    return route.fulfill({
      status: 404,
      json: {
        code: "not_found",
        message: "Тестовый маршрут",
        request_id: "test",
        details: {},
      },
    });
  });
}

for (const finding of [general, entity])
  test(
    "investigate " + finding.kind + " snapshot and restore focus",
    async ({ page }) => {
      test.setTimeout(120000);
      await mock(page);
      await page.goto("/findings");
      const trigger = page
        .getByRole("row")
        .filter({ hasText: finding.detector_name })
        .getByRole("button", { name: finding.detector_name });
      await trigger.press("Enter");
      const modal = page.getByRole("dialog", { name: "Подробности находки" });
      await expect(modal.getByText("event.action")).toBeAttached();
      if (finding.kind === "entity")
        await expect(
          modal.getByText(/Стрелка отмечает середину 00:00:00/),
        ).toBeAttached();
      if (finding.kind === "entity") {
        const input = modal.getByRole("row").filter({ hasText: "10,33" });
        await expect(input.getByRole("cell")).toHaveText([
          "Число входов",
          "11",
          /3,25/,
          "4",
          "10,33",
          /2,5/,
          "3",
        ]);
        await expect(
          modal
            .getByRole("list", { name: "Доли вкладов признаков" })
            .getByRole("listitem"),
        ).toHaveText([
          /Начальная норма.*50/,
          /Текущая норма.*37,5/,
          /Косинус.*12,5/,
        ]);
      }
      for (const theme of ["light", "dark"] as const) {
        await page.emulateMedia({ colorScheme: theme });
        await expect(page.locator("html")).toHaveAttribute("data-theme", theme);
        for (const [width, height, zoom] of frames) {
          await page.setViewportSize({ width, height });
          await page.evaluate(
            (z) => (document.documentElement.style.zoom = String(z)),
            zoom,
          );
          const body = modal.locator(".ant-modal-body");
          await body.evaluate((el) => el.scrollTo(0, 0));
          await expect
            .poll(() =>
              body.evaluate(
                (el) =>
                  el.scrollWidth <= el.clientWidth + 1 &&
                  el.scrollHeight > el.clientHeight,
              ),
            )
            .toBe(true);
          await expect
            .poll(() =>
              modal.evaluate(
                (el) =>
                  el.getBoundingClientRect().right <= innerWidth + 1 &&
                  el.getBoundingClientRect().bottom <= innerHeight + 1,
              ),
            )
            .toBe(true);
          const shot = (part: string) =>
            page.screenshot({
              path: test
                .info()
                .outputPath(
                  finding.kind +
                    "-" +
                    part +
                    "-" +
                    theme +
                    "-" +
                    width +
                    ".png",
                ),
              animations: "disabled",
            });
          await shot("card");
          for (const [name, part] of [
            ["Динамика активности", "activity"],
            ["Объяснение аномалии", "explanation"],
          ]) {
            await modal
              .getByRole("heading", { name })
              .evaluate((el) => el.scrollIntoView({ block: "start" }));
            await shot(part);
            if (part === "explanation" && finding.kind === "entity") {
              await modal
                .getByRole("heading", { name: "Время суток", exact: true })
                .evaluate((el) => el.scrollIntoView({ block: "start" }));
              await shot("clock");
            }
          }
          const link = modal.getByRole("link", { name: "Перейти к событиям" });
          await modal
            .getByRole("button", { name: /^11\.12\.2026|^10\.12\.2026/ })
            .first()
            .focus();
          await page.keyboard.press("ArrowRight");
          for (
            let index = 0;
            index < 45 &&
            !(await link.evaluate((el) => el === document.activeElement));
            index++
          )
            await page.keyboard.press("Tab");
          await expect(link).toBeFocused();
          await expect(link).toHaveAttribute(
            "href",
            new RegExp("finding_id=" + finding.id),
          );
        }
      }
      await page.keyboard.press("Escape");
      await expect(trigger).toBeFocused();
    },
  );

test("timeline selection, sticky filters and account menu on a scrolled page", async ({
  page,
}) => {
  await mock(page);
  await page.goto("/findings");
  const filters = page.getByRole("button", { name: "Фильтры", exact: true });
  for (const width of [1280, 2560, 320]) {
    await page.setViewportSize({ width, height: 520 });
    await page.emulateMedia({ colorScheme: width === 320 ? "dark" : "light" });
    const content = page.getByTestId("workspace-content");
    await content.evaluate((el) => el.scrollTo(0, 0));
    await expect(page.locator("[data-detector-track]")).toHaveCount(2);
    await page.screenshot({
      path: test.info().outputPath("timeline-" + width + ".png"),
      animations: "disabled",
    });
    await page
      .locator("#finding-window-" + entity.id)
      .evaluate((el) =>
        el.scrollIntoView({ block: "center", inline: "center" }),
      );
    await page.screenshot({
      path: test.info().outputPath("tracks-" + width + ".png"),
      animations: "disabled",
    });
    const warm = page.getByRole("img", { name: "Период прогрева" }).first();
    await warm.focus();
    await visibleTip(page, "Период прогрева");
    if (width === 1280)
      await page.screenshot({
        path: test.info().outputPath("warmup.png"),
        animations: "disabled",
      });
    const bar = page.getByRole("button", { name: /2 находок/ });
    await bar.evaluate((el) => el.scrollIntoView({ block: "center" }));
    await bar.focus();
    await visibleTip(page, "приблизить");
    if (width === 1280)
      await page.screenshot({
        path: test.info().outputPath("bucket.png"),
        animations: "disabled",
      });
    await page.locator("#finding-window-" + entity.id).press("Enter");
    await expect(page.locator("#finding-row-" + entity.id)).toBeFocused();
    await expect(filters).toBeInViewport();
    await filters.click();
    await expect(
      page.getByRole("dialog", { name: "Фильтры находок" }),
    ).toBeVisible();
    await page.getByRole("button", { name: "Отмена", exact: true }).click();
    await expect(page.getByRole("dialog")).toHaveCount(0);
    await page.getByRole("button", { name: /^Аккаунт:/ }).click();
    await expect(page.getByTestId("theme-toggle")).toBeVisible();
    await page.keyboard.press("Escape");
  }
});

test("draws a complete block before slow event verification and keeps table pages local", async ({
  page,
}) => {
  await mock(page);
  let release!: () => void;
  const paused = new Promise<void>((resolve) => {
    release = resolve;
  });
  let calls = 0;
  const items = Array.from({ length: 52 }, (_, i) => ({
    ...general,
    id: general.id.slice(0, -4) + String(i).padStart(4, "0"),
  }));
  await page.route("**/api/v1/findings?*", (route) => {
    calls++;
    expect(new URL(route.request().url()).searchParams.get("limit")).toBe(
      "100",
    );
    return route.fulfill({
      json: { items, total: items.length, offset: 0, limit: 100 },
    });
  });
  await page.route("**/api/v1/findings/timeline?*", async (route) => {
    await paused;
    await route.fulfill({
      json: {
        items,
        total: items.length,
        offset: 0,
        limit: 100,
        overview: {
          counts: Array.from({ length: 48 }, (_, i) => (i === 46 ? 52 : 0)),
          tracks: [],
          events: 12,
          windows: 1,
        },
      },
    });
  });
  await page.goto("/findings");
  const timeline = page.getByRole("region", { name: "Таймлайн находок" });
  try {
    await expect(timeline.getByText("Проверяем…")).toBeVisible();
    await expect(
      timeline.getByRole("button", { name: /52 находок/ }),
    ).toBeVisible();
    await expect(timeline.locator('[id^="finding-window-"]')).toHaveCount(52);
    await expect(page.locator("tr[data-row-key]")).toHaveCount(25);
    await page.locator(".ant-pagination-item-3").click();
    await expect(page.locator("tr[data-row-key]")).toHaveCount(2);
    expect(calls).toBe(1);
  } finally {
    release();
  }
  await expect(timeline.getByText("Проверяем…")).toHaveCount(0);
  await expect(timeline.getByText("12", { exact: true })).toBeVisible();
});

test("warmup remains interactive without findings", async ({ page }) => {
  await mock(page, true);
  await page.goto("/findings");
  await expect(page.getByText("За этот период находок нет")).toBeVisible();
  const warmup = page.getByRole("img", { name: "Период прогрева" }).first();
  await warmup.hover();
  const tip = await visibleTip(page, "Период прогрева");
  await expect(tip).toBeVisible();
  await expect(tip).toContainText(/01\.12\.2026.+06\.12\.2026/);
  await page.screenshot({
    path: test.info().outputPath("warmup-empty.png"),
    animations: "disabled",
  });
  await page.mouse.move(1, 1);
  await expect(tip).toBeHidden();
  await warmup.focus();
  await expect(tip).toBeVisible();
});

test("zooming the histogram preserves the original interval", async ({
  page,
}) => {
  await mock(page);
  await page.goto("/findings");
  const period = page.getByText(/^Период: /);
  await expect(period).toBeVisible();
  const original = await period.innerText();
  await page.getByRole("button", { name: /2 находок/ }).press("Enter");
  await expect(period).not.toHaveText(original);
  const zoomed = await period.innerText();
  await page.locator("#finding-window-" + entity.id).press("Enter");
  const row = page.locator("#finding-row-" + entity.id);
  await expect(row).toBeFocused();
  await page.locator('a[href="/aggregates"]:visible').first().click();
  await expect(
    page.getByRole("button", { name: "Создать агрегат" }),
  ).toBeVisible();
  await page.locator('a[href="/findings"]:visible').first().click();
  await expect(period).toHaveText(zoomed);
  await expect(row).toHaveAttribute("data-highlighted", "true");
  await page.getByRole("button", { name: "Вернуть исходный период" }).click();
  await expect(period).toHaveText(original);
});

test("finding context reaches event search and distinguishes late arrivals", async ({
  page,
}) => {
  await mock(page);
  await page.goto("/findings");
  await page
    .getByRole("button", { name: entity.detector_name, exact: true })
    .click();
  const request = page.waitForRequest((req) => req.url().endsWith("/search"));
  await page.getByRole("link", { name: "Перейти к событиям" }).click();
  expect((await request).postDataJSON()).toMatchObject({
    finding_id: entity.id,
    timestamp_from: start,
    timestamp_to: end,
  });
  await expect(page.getByText(/user.name = analyst-01/)).toBeVisible();
  for (const label of ["В расчёте", "Опоздало", "Участие не подтверждено"])
    await expect(page.getByText(label, { exact: true })).toBeVisible();
  await page.getByText("Опоздало", { exact: true }).scrollIntoViewIfNeeded();
  await page.screenshot({
    path: test.info().outputPath("event-participation.png"),
    animations: "disabled",
  });
  await page.goBack();
  await expect(
    page.getByRole("dialog", { name: "Подробности находки" }),
  ).toContainText("analyst-01");
});

test("both aggregate types are offered from the common list", async ({
  page,
}) => {
  await mock(page);
  await page.goto("/aggregates");
  await page
    .getByRole("button", { name: "Создать агрегат", exact: true })
    .click();
  await expect(
    page.getByRole("link", { name: "Обычный", exact: true }),
  ).toBeVisible();
  await page.screenshot({
    path: test.info().outputPath("aggregate-menu.png"),
    animations: "disabled",
  });
  await page.getByRole("link", { name: "Сущностный", exact: true }).click();
  await expect(page).toHaveURL(/aggregates\/new\?kind=entity/);
  await expect(page.getByLabel("Имя агрегата", { exact: true })).toBeVisible();
  await expect(
    page.getByRole("region", { name: "Оценка ресурсов" }),
  ).toHaveCount(0);
  await page
    .locator('fieldset[aria-label="Проверка и диагностика"]')
    .scrollIntoViewIfNeeded();
  await page.screenshot({
    path: test.info().outputPath("aggregate-preview.png"),
    animations: "disabled",
  });
});

for (const kind of ["general", "entity"] as const)
  test(
    "typing the preview time zone keeps the " + kind + " draft",
    async ({ page }) => {
      await mock(page);
      const errors: string[] = [];
      page.on("pageerror", (error) => errors.push(error.message));
      await page.setViewportSize({ width: 1560, height: 1280 });
      await page.emulateMedia({
        colorScheme: kind === "entity" ? "dark" : "light",
      });
      const anchor = "2026-01-01T00:00:00Z";
      const bounds = {
        start_utc: "2026-01-01T00:05:00Z",
        end_utc: "2026-01-01T00:10:00Z",
      };
      const result = previewFixture({
        ...bounds,
        scheduled_at: bounds.end_utc,
        event_time_min: bounds.start_utc,
        event_time_max: bounds.start_utc,
        execution: executionFixture(bounds),
        ...(kind === "entity"
          ? {
              kind,
              entity_field: "user.name",
              entities: [],
              entity_total: 0,
              entity_limit: 50,
              entity_offset: 0,
              selected_entity: null,
              excluded_values: { missing: 1 },
            }
          : {}),
      });
      if (kind === "entity")
        await page.route("**/field-catalog?*", (route) =>
          route.fulfill({
            json: {
              items: [
                {
                  name: "user.name",
                  type: "keyword",
                  description: "Пользователь",
                  is_array: false,
                  supported: true,
                  reason: null,
                  operators: [],
                  provenance: ["observed"],
                  normalizer_origin: [],
                },
              ],
              total: 1,
              offset: 0,
              limit: 50,
              normalizer: null,
              catalog_hash: "a".repeat(64),
              snapshot_at: anchor,
              observation: {
                scope: "all_retained_events",
                complete: true,
                rows: 1,
              },
            },
          }),
        );
      const posts: string[] = [];
      await page.route("**/api/v1/aggregates/validate", (route) => {
        posts.push("validate");
        return route.fulfill({
          json: {
            rule_hash: result.rule_hash,
            anchor_utc: anchor,
            duration_seconds: 300,
            feature_keys: ["events"],
            budget: result.budget,
          },
        });
      });
      await page.route("**/api/v1/aggregates/previews", (route) => {
        posts.push("preview");
        expect(route.request().postDataJSON()).toMatchObject({
          schedule: {
            boundary: "2026-01-01T00:00:00+00:00",
            timezone: "UTC",
            duration_seconds: 300,
          },
          window_start_utc: "2026-01-01T00:05:00.000Z",
          ...(kind === "entity" ? { kind, entity_field: "user.name" } : {}),
        });
        return route.fulfill({
          json: {
            id: result.execution.attempt_id,
            state: "complete",
            processed_events: 1,
            total_events: 1,
            error: null,
            result,
          },
        });
      });

      await page.goto("/aggregates/new?kind=" + kind);
      await page
        .getByLabel("Имя агрегата", { exact: true })
        .fill("Входы за пять минут");
      await page
        .getByRole("combobox", { name: "Собственный источник" })
        .click();
      await page.getByText(/Стенд авторизации ·/).click();
      if (kind === "entity") {
        await page
          .getByRole("combobox", { name: "Поле группировки сущностей" })
          .click();
        await page.getByText(/user.name · keyword/).click();
      }
      const zone = page.getByLabel("Пояс отображения", { exact: true });
      const history = page.getByLabel("Начало истории и сетка окон", {
        exact: true,
      });
      const windowInput = page.getByLabel("Начало окна для расчёта", {
        exact: true,
      });
      const interval = page.getByLabel(
        "Выбранное окно предварительного расчёта",
      );
      const trial = page.getByLabel("Предварительный результат", {
        exact: true,
      });
      const validate = page.getByRole("button", {
        name: "Проверить правило",
        exact: true,
      });
      const preview = page.getByRole("button", {
        name: "Предварительный расчёт",
        exact: true,
      });
      const create = page.getByRole("button", {
        name: "Создать агрегат",
        exact: true,
      });
      await zone.fill("UTC");
      await page
        .getByLabel("Длительность, секунды", { exact: true })
        .fill("300");
      await history.fill("2026-01-01T00:00");
      await windowInput.fill("2026-01-01T00:05");
      await page.getByText("JSON", { exact: true }).click();
      const rule = page.getByLabel("Полное правило JSON", { exact: true });
      const initial = await rule.inputValue();
      const capture = async (state: string) => {
        for (const [area, label] of [
          ["zone", "Параметры процесса"],
          ["window", "Проверка и диагностика"],
        ]) {
          await page.getByLabel(label, { exact: true }).screenshot({
            path: test.info().outputPath(`${area}-${state}.png`),
            animations: "disabled",
          });
        }
      };

      for (const ready of [false, true]) {
        await expect(interval.locator("time")).toHaveText([
          "01.01.2026, 00:05:00",
          "01.01.2026, 00:10:00",
        ]);
        await zone.selectText();
        await zone.pressSequentially("A");
        for (const draft of ["A", "", "Missing/Zone"]) {
          if (draft !== "A") await zone.fill(draft);
          await expect(zone).toHaveValue(draft);
          await expect(zone).toHaveAttribute("aria-invalid", "true");
          await expect(zone).toBeEditable();
          await expect(interval.locator("time")).toHaveText([
            bounds.start_utc,
            bounds.end_utc,
          ]);
          await expect(history).toBeDisabled();
          await expect(history).toHaveValue("2026-01-01T00:00");
          await expect(rule).toBeDisabled();
          await expect(windowInput).toBeDisabled();
          await expect(windowInput).toHaveValue("2026-01-01T00:05");
          await expect(trial).toHaveCount(ready ? 1 : 0);
          if (ready && draft === "Missing/Zone" && kind === "entity")
            await capture("draft");
        }
        await zone.selectText();
        await zone.pressSequentially("Asia/Yekaterinburg");
        await expect(zone).toHaveAttribute("aria-invalid", "false");
        await expect(history).toHaveValue("2026-01-01T05:00");
        await expect(windowInput).toHaveValue("2026-01-01T05:05");
        await expect(interval.locator("time")).toHaveText([
          "01.01.2026, 05:05:00",
          "01.01.2026, 05:10:00",
        ]);
        await expect(interval.locator("time").first()).toHaveAttribute(
          "datetime",
          bounds.start_utc,
        );
        await expect(interval.locator("time").last()).toHaveAttribute(
          "datetime",
          bounds.end_utc,
        );
        await expect(rule).toHaveValue(initial);
        await expect(validate).toBeEnabled();
        if (!ready) {
          expect(posts).toEqual([]);
          await validate.click();
          await preview.click();
          await expect(trial).toContainText("Отобрано событий");
          await zone.fill("UTC");
        }
      }
      await expect(trial).toContainText("Отобрано событий");
      await expect(create).toBeEnabled();
      expect(posts).toEqual(["validate", "preview"]);
      expect(errors).toEqual([]);
      await capture("corrected-" + kind);
    },
  );

test("adjacent markers keep row focus and restore grade and confidence after a temporary selection", async ({
  page,
}) => {
  await mock(page);
  await page.setViewportSize({ width: 1420, height: 1040 });
  const card = {
    ...detectorFixture(),
    id: detector,
    name: general.detector_name,
  };
  const next = {
    ...general,
    id: aggregateId,
    window_start: end,
    window_end: "2026-12-10T19:15:00Z",
    grade: 0.22,
    confidence: 0.43,
  };
  await page.route("**/api/v1/detectors?*", (route) =>
    route.fulfill({ json: { items: [card], total: 1, limit: 50, offset: 0 } }),
  );
  await page.route("**/api/v1/detectors/" + detector, (route) =>
    route.fulfill({ json: card }),
  );
  await page.route("**/api/v1/detectors/" + detector + "/activity?*", (route) =>
    route.fulfill({
      json: {
        feature: "count",
        features: [{ key: "count", name: "Число входов" }],
        next_before: null,
        items: [general, next].map((row, index) => ({
          index,
          start_utc: row.window_start,
          end_utc: row.window_end,
          kind: "evaluated",
          actual: index ? "29" : "17",
          expected: "5",
          expected_origin: "aws_rcf",
          confidence: row.confidence,
          anomalous: true,
          finding_id: row.id,
          zeroed: false,
          reason: null,
        })),
      },
    }),
  );
  const calls: string[][] = [];
  await page.route(/\/api\/v1\/findings(?:\/timeline)?\?/, (route) => {
    const url = new URL(route.request().url()),
      params = url.searchParams;
    const timeline = url.pathname.endsWith("/timeline");
    const grade = params.get("grade_min"),
      confidence = params.get("confidence_min");
    const anchor = params.get("anchor_id");
    expect(params.get("detector_ids")).toBe(detector);
    expect([params.get("timestamp_from"), params.get("timestamp_to")]).toEqual([
      start,
      next.window_end,
    ]);
    if (grade || confidence) {
      expect([grade, confidence]).toEqual(["0.7", "0.9"]);
      expect(anchor).not.toBe(next.id);
    }
    const items = grade ? [general] : [next, general];
    const counts = Array<number>(48).fill(0);
    counts[0] = 1;
    if (!grade) counts[24] = 1;
    calls.push([
      timeline ? "timeline" : "table",
      grade ?? "",
      confidence ?? "",
      anchor ?? "",
    ]);
    return route.fulfill({
      json: {
        items,
        total: items.length,
        offset: 0,
        limit: Number(params.get("limit")),
        overview: timeline
          ? {
              counts,
              windows: items.length,
              events: items.length * 45,
              tracks: [],
            }
          : null,
      },
    });
  });
  const link = new URLSearchParams({
    finding: general.id,
    detector,
    timestamp_from: start,
    timestamp_to: next.window_end,
    feature: "count",
  });
  await page.goto("/findings?" + link);
  const marker = page.locator("[data-finding-id][data-highlighted=true]");
  const row = page.locator("tr[data-highlighted=true]");
  const cursor = page.getByRole("slider", { name: "Окно графика" });
  async function check(id: string) {
    await expect(marker).toHaveAttribute("data-finding-id", id);
    await expect(row).toHaveId("finding-row-" + id);
    await expect(row).toBeFocused();
  }
  await check(general.id);
  await page.locator('[data-finding-id="' + next.id + '"]').click();
  await check(next.id);
  await row.getByRole("button", { name: "На графике детектора" }).click();
  await expect(marker).toBeFocused();
  await cursor.press("Home");
  await cursor.press("Enter");
  await check(general.id);
  await cursor.press("ArrowRight");
  await cursor.press("Enter");
  await check(next.id);
  await page.mouse.move(0, 0);
  await row.evaluate(async (element) => {
    await Promise.all(
      element
        .getAnimations({ subtree: true })
        .map((animation) => animation.finished),
    );
  });
  await page.screenshot({
    path: test.info().outputPath("synchronized-marker.png"),
    animations: "disabled",
  });
  await page.getByRole("button", { name: "Фильтры", exact: true }).click();
  await page
    .getByRole("spinbutton", { name: "Степень аномальности, от" })
    .fill("0.7");
  await page
    .getByRole("spinbutton", { name: "Уверенность оценки, от" })
    .fill("0.9");
  await page.getByRole("button", { name: "Применить" }).click();
  const first = page.locator("#finding-window-" + general.id);
  await first.press("Enter");
  await expect(row).toHaveId("finding-row-" + general.id);
  await row.getByRole("button", { name: "На графике детектора" }).click();
  await expect(marker).toBeFocused();
  await page.locator('[data-finding-id="' + next.id + '"]').click();
  await check(next.id);
  await row.getByRole("button", { name: "На графике", exact: true }).click();
  await expect(page.locator("#finding-window-" + next.id)).toBeFocused();
  await expect(page.getByText("Исходные события")).toContainText("90");
  await page.getByRole("button", { name: "Вернуть фильтры таблицы" }).click();
  await expect(first).toHaveAttribute("data-highlighted", "true");
  await expect(page.locator("#finding-window-" + next.id)).toHaveCount(0);
  await expect(page.getByText("Исходные события")).toContainText("45");
  await expect(row).toHaveId("finding-row-" + general.id);
  expect(calls.slice(-4)).toEqual(
    expect.arrayContaining([
      ["table", "", "", next.id],
      ["timeline", "", "", ""],
      ["table", "0.7", "0.9", ""],
      ["timeline", "0.7", "0.9", ""],
    ]),
  );
});

test("second histogram bin reselects the same finding at +20900 microseconds", async ({
  page,
}) => {
  await mock(page);
  await page.setViewportSize({ width: 1420, height: 940 });
  const to = "2026-12-10T18:55:01Z";
  const finding = { ...general, window_start: "2026-12-10T18:55:00.020900Z" };
  const requests: string[][] = [];
  function offset(value: string) {
    return (
      (Date.parse(value) - Date.parse(start)) * 1000 +
      Number((value.match(/\.(\d+)/)?.[1] ?? "").padEnd(6, "0").slice(3))
    );
  }
  await page.route(/\/api\/v1\/findings(?:\/timeline)?\?/, (route) => {
    const url = new URL(route.request().url()),
      params = url.searchParams;
    const left = params.get("timestamp_from")!,
      right = params.get("timestamp_to")!;
    const timeline = url.pathname.endsWith("/timeline");
    const t = offset(finding.window_start);
    const items = t >= offset(left) && t < offset(right) ? [finding] : [];
    const counts = Array<number>(48).fill(0);
    if (items.length)
      counts[
        Math.floor(((t - offset(left)) * 48) / (offset(right) - offset(left)))
      ] = 1;
    requests.push([timeline ? "timeline" : "table", left, right]);
    return route.fulfill({
      json: {
        items,
        total: items.length,
        offset: 0,
        limit: Number(params.get("limit")),
        overview: timeline
          ? {
              counts,
              windows: items.length,
              events: items.length * 45,
              tracks: [],
            }
          : null,
      },
    });
  });
  await page.goto("/findings");
  await page.getByRole("button", { name: "Фильтры", exact: true }).click();
  for (const [name, value] of [
    ["Начало периода", start],
    ["Конец периода (исключительно)", to],
  ]) {
    const local = await page.evaluate(
      (iso) => new Date(iso).toLocaleString("sv-SE").replace(" ", "T"),
      value,
    );
    await page
      .getByLabel(name, { exact: true })
      .fill(local.replace(/:00$/, ""));
  }
  await page.getByRole("button", { name: "Применить" }).click();
  const bars = page.getByRole("button", { name: / · \d+ находок/ });
  await expect(bars).toHaveCount(48);
  const second = bars.nth(1);
  await expect(second).toHaveAccessibleName(
    /\.020834 — .*\.041667 · 1 находок/,
  );
  const original = page.getByText(/^Период: /);
  const label = await original.innerText();
  await second.hover();
  const tip = await visibleTip(page, ".020834");
  await expect(tip).toHaveText((await second.getAttribute("aria-label"))!);
  await second.click();
  const back = page.getByRole("button", { name: "Вернуть исходный период" });
  await expect(back).toBeVisible();
  await expect(original).toHaveText(/\.020834 — .*\.041667/);
  await expect(page.locator("#finding-row-" + finding.id)).toBeVisible();
  await expect(page.locator("#finding-window-" + finding.id)).toBeVisible();
  await expect(
    page.locator("#finding-window-" + finding.id),
  ).toHaveAccessibleName(/\.020900/);
  await expect(page.locator("#finding-row-" + finding.id)).toContainText(
    ".020900",
  );
  await expect(page.getByText("Исходные события")).toContainText("45");
  const bounds = ["2026-12-10T18:55:00.020834Z", "2026-12-10T18:55:00.041667Z"];
  expect(requests.slice(-2)).toEqual(
    expect.arrayContaining([
      ["table", ...bounds],
      ["timeline", ...bounds],
    ]),
  );
  await page.mouse.move(0, 0);
  await expect(page.getByRole("tooltip")).toHaveCount(0);
  await page.screenshot({
    path: test.info().outputPath("zoom-boundaries.png"),
    animations: "disabled",
  });
  const openFilters = async () => {
    await page.getByRole("button", { name: "Фильтры", exact: true }).click();
    const dialog = page.getByRole("dialog", { name: "Фильтры находок" });
    for (const part of [".020834", ".041667"])
      await expect(
        dialog.locator("small").filter({ hasText: part }),
      ).toBeVisible();
    return dialog;
  };
  for (const [theme, width] of [
    ["light", 1420],
    ["dark", 320],
  ] as const) {
    await page.emulateMedia({ colorScheme: theme });
    await page.setViewportSize({ width, height: 940 });
    const dialog = await openFilters();
    await expect(dialog).not.toHaveClass(/-enter|-appear/);
    await expect(dialog).toHaveCSS("opacity", "1");
    await page.screenshot({
      path: test.info().outputPath(`precise-filter-${theme}-${width}.png`),
      animations: "disabled",
    });
    await dialog.getByRole("button", { name: "Отмена" }).click();
    await expect(dialog).toBeHidden();
    await expect(original).toHaveText(/\.020834 — .*\.041667/);
  }
  await page.setViewportSize({ width: 320, height: 740 });
  for (const time of [".020834", ".041667"]) {
    await expect(
      page
        .locator("span[style]")
        .filter({ hasText: new RegExp("\\" + time + "$") }),
    ).toBeInViewport();
  }
  await page.screenshot({
    path: test.info().outputPath("zoom-boundaries-320.png"),
    animations: "disabled",
  });
  await back.click();
  await expect(original).toHaveText(label);
  await expect(second).toHaveAccessibleName(
    /\.020834 — .*\.041667 · 1 находок/,
  );
  await expect(page.locator("#finding-row-" + finding.id)).toBeVisible();
  await page.setViewportSize({ width: 1420, height: 940 });
  await second.click();
  await expect(back).toBeVisible();
  const dialog = await openFilters();
  await dialog.getByRole("button", { name: "Применить" }).click();
  await expect(dialog).toBeHidden();
  await expect(original).toHaveText(/\.020834 — .*\.041667/);
  expect(requests.slice(-2)).toEqual(
    expect.arrayContaining([
      ["table", ...bounds],
      ["timeline", ...bounds],
    ]),
  );
  await openFilters();
  const right = dialog.getByLabel("Конец периода (исключительно)", {
    exact: true,
  });
  await right.fill((await right.inputValue()).slice(0, 16) + ":01");
  await dialog.getByRole("button", { name: "Применить" }).click();
  await expect
    .poll(() => requests.slice(-2))
    .toEqual(
      expect.arrayContaining([
        ["table", bounds[0], new Date(to).toISOString()],
        ["timeline", bounds[0], new Date(to).toISOString()],
      ]),
    );
});

test("stable lanes and adjacent windows retain every row at different scales", async ({
  page,
}) => {
  await mock(page);
  const stamp = (minutes: number) =>
    new Date(
      Date.parse("2026-12-06T00:00:00Z") + minutes * 60000,
    ).toISOString();
  const identity = (n: number) =>
    "00000000-0000-4000-8000-" + String(n).padStart(12, "0");
  const regular = Array.from({ length: 30 }, (_, i) => ({
    ...general,
    id: identity(200 + i),
    window_start: stamp(i * 60),
    window_end: stamp((i + 1) * 60),
  }));
  const keyed = [
    [0, 0],
    [0, 1],
    [1, 1],
    [2, 2],
    [3, 0],
    [3, 1],
  ].map(([i, k], j) => ({
    ...entity,
    id: identity(300 + j),
    window_start: stamp(i * 1440),
    window_end: stamp((i + 1) * 1440),
    entity_key: "abc"[k].repeat(64),
    entity_value_json: JSON.stringify("program-" + "ABC"[k]),
  }));
  const items = [...regular, ...keyed];
  await page.route(/\/api\/v1\/findings(?:\/timeline)?\?/, (route) => {
    const url = new URL(route.request().url()),
      params = url.searchParams;
    const timeline = url.pathname.endsWith("/timeline");
    const limit = Number(params.get("limit"));
    const index = items.findIndex((row) => row.id === params.get("anchor_id"));
    const offset =
      index < 0
        ? Number(params.get("offset"))
        : Math.floor(index / limit) * limit;
    const counts = Array<number>(48).fill(0);
    for (const row of items)
      counts[
        Math.floor(
          ((Date.parse(row.window_start) -
            Date.parse(params.get("timestamp_from")!)) *
            48) /
            604800000,
        )
      ]++;
    return route.fulfill({
      json: {
        items: items.slice(offset, offset + limit),
        limit,
        offset,
        total: items.length,
        overview: timeline
          ? {
              counts,
              windows: 34,
              events: 300,
              tracks: [general, entity].map((row) => ({
                detector_id: row.detector_id,
                detector_name: row.detector_name,
                kind: row.kind,
                warmup_start: stamp(-1440),
                warmup_end: stamp(0),
                available: [[stamp(0), stamp(6000)]],
                cleared: [],
              })),
            }
          : null,
      },
    });
  });
  await page.goto("/findings");
  const mark = (id: string) => page.locator("#finding-window-" + id);
  const target = mark(keyed[3].id);
  await expect(target).toBeVisible();
  async function hoverExact(id: string, name?: string) {
    const node = mark(id);
    await page.mouse.move(0, 0);
    await node.evaluate((el) => el.scrollIntoView({ block: "center" }));
    await node.scrollIntoViewIfNeeded();
    const box = (await node.boundingBox())!;
    await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
    const label = (await node.getAttribute("aria-label"))!;
    const expected = label.split(" · ").at(-2)!.split(" — ");
    const tip = await visibleTip(page, "Начало окна");
    for (const bound of expected) await expect(tip).toContainText(bound);
    if (name) await expect(tip).toContainText(name);
  }
  await page.setViewportSize({ width: 1440, height: 920 });
  for (const index of [0, 15, 29]) await hoverExact(regular[index].id);
  await hoverExact(keyed[0].id, "program-A");
  await hoverExact(keyed[1].id, "program-B");
  for (const [i, lane] of [0, 1, 1, 2, 0, 1].entries())
    await expect(mark(keyed[i].id)).toHaveAttribute("data-lane", String(lane));
  for (const [theme, width, zoom] of [
    ["light", 1440, 1],
    ["dark", 320, 1],
    ["light", 800, 2],
  ] as const) {
    await page.emulateMedia({ colorScheme: theme });
    await page.setViewportSize({ width, height: 920 });
    await page.evaluate(
      (z) => (document.documentElement.style.zoom = String(z)),
      zoom,
    );
    await target.evaluate((el) => el.scrollIntoView({ block: "center" }));
    const a = (await mark(regular[0].id).boundingBox())!;
    const b = (await mark(regular[1].id).boundingBox())!;
    expect(Math.abs(a.x + a.width - b.x)).toBeLessThan(0.1);
    expect(a.width).toBeLessThan(14 * zoom);
    if (zoom === 1) {
      await hoverExact(regular[0].id);
      await page.screenshot({
        path: test.info().outputPath(`dense-hover-${theme}-${width}.png`),
        animations: "disabled",
      });
      await page.mouse.move(0, 0);
    }
    await page.screenshot({
      path: test.info().outputPath(`lanes-${theme}-${width}.png`),
      animations: "disabled",
    });
  }
  await page.evaluate(() => (document.documentElement.style.zoom = "1"));
  await page.setViewportSize({ width: 1440, height: 920 });
  await target.focus();
  const tip = await visibleTip(page, "program-C");
  await expect(tip).toContainText("Начало окна");
  await expect(tip).toContainText("Конец окна");
  await target.press("Enter");
  await expect(page.locator("#finding-row-" + keyed[3].id)).toBeFocused();
  const dense = mark(regular[0].id);
  await dense.evaluate((el) => el.scrollIntoView({ block: "center" }));
  const box = (await dense.boundingBox())!;
  await page.mouse.click(box.x + box.width * 0.8, box.y + 10);
  const dialog = page.getByRole("dialog", { name: "Находки рядом" });
  await expect(dialog).toBeVisible();
  await dialog.getByRole("button", { name: /^1 ·/ }).click();
  await expect(dialog).toBeHidden();
  await expect(page.locator("#finding-row-" + regular[0].id)).toBeFocused();
  await hoverExact(regular[1].id);
});

for (const kind of ["general", "entity"] as const) {
  test(`work controls keep their spacing for ${kind} detectors`, async ({
    page,
  }) => {
    await mock(page);
    const individual = kind === "entity";
    const base = detectorFixture();
    const card = {
      ...base,
      kind,
      name: individual
        ? "Поведение программ на рабочих станциях"
        : "Активность системы",
      ...(individual
        ? {
            config: { ...base.config, dimensions: 2 },
            history_k: 2,
            entity_field: entity.entity_field,
            timezone: entity.timezone,
            include_time_of_day: false,
            feature_keys: ["entity:current:count", "entity:initial:count"],
            feature_names: ["Текущая норма", "Начальная норма"],
          }
        : {}),
    };
    const item = {
      ...(individual ? entity : general),
      detector_id: card.id,
      detector_name: card.name,
    };
    const label = JSON.stringify("group-" + "long-name-".repeat(12));
    if ("entity_value_json" in item) item.entity_value_json = label;
    await page.route(/\/api\/v1\/findings(?:\/timeline)?\?/, (route) =>
      route.fulfill({
        json: {
          items: [item],
          total: 1,
          offset: 0,
          limit: Number(
            new URL(route.request().url()).searchParams.get("limit"),
          ),
        },
      }),
    );
    await page.route("**/api/v1/detectors?*", (route) =>
      route.fulfill({
        json: { items: [card], total: 1, offset: 0, limit: 50 },
      }),
    );
    const path = "**/api/v1/detectors/" + card.id;
    await page.route(path, (route) => route.fulfill({ json: card }));
    await page.route(path + "/entities?*", (route) =>
      route.fulfill({
        json: {
          items: [
            {
              entity_key: entity.entity_key,
              value_type: "string",
              value_json: label,
              n: 4,
              k: 2,
              candidates: 2,
              selected: 2,
              share: 1,
              status: "ready",
              reason: null,
              learning_windows: [],
              candidate_windows: [],
              selected_windows: [],
            },
          ],
          limit: 50,
          total: 1,
          offset: 0,
        },
      }),
    );
    await page.route(path + "/activity?*", (route) =>
      route.fulfill({
        json: {
          feature: card.feature_keys[0],
          features: card.feature_keys.map((key) => ({
            key,
            name: "Число событий за окно наблюдения",
          })),
          next_before: null,
          items: [
            {
              index: 0,
              start_utc: start,
              end_utc: end,
              kind: "evaluated",
              actual: "17",
              expected: "5",
              expected_origin: "aws_rcf",
              confidence: 0.92,
              anomalous: true,
              finding_id: item.id,
              zeroed: false,
              reason: null,
            },
          ],
        },
      }),
    );
    await page.goto(
      "/findings?" +
        new URLSearchParams({
          finding: item.id,
          detector: card.id,
          timestamp_from: start,
          timestamp_to: end,
          ...(individual ? { entity: entity.entity_key } : {}),
        }),
    );
    const feature = page.getByRole("combobox", { name: "Признак на графике" });
    await expect(feature).toBeVisible();
    const labelElement = page.locator('label[for="work-detector"]');
    const field = (name: string) =>
      page
        .getByRole("combobox", { name, exact: true })
        .locator(
          "xpath=ancestor::div[contains(concat(' ',normalize-space(@class),' '),' ant-select ')][1]",
        );
    for (const [theme, width, zoom] of [
      ["light", 1440, 1],
      ["dark", 320, 1],
      ["dark", 800, 2],
    ] as const) {
      await page.emulateMedia({ colorScheme: theme });
      await page.setViewportSize({ width, height: 960 });
      await page.evaluate(
        (z) => (document.documentElement.style.zoom = String(z)),
        zoom,
      );
      await page
        .locator('[data-testid="workspace-content"]')
        .evaluate((el) => el.scrollTo(0, 0));
      const controls = [
        labelElement,
        field("Детектор"),
        ...(individual ? [field("Сущность на графике")] : []),
        field("Признак на графике"),
      ];
      let bottom = -Infinity;
      for (const control of controls) {
        const box = (await control.boundingBox())!;
        expect(box.y - bottom).toBeGreaterThanOrEqual(7 * zoom);
        expect(box.x + box.width).toBeLessThanOrEqual(width + 1);
        bottom = box.y + box.height;
      }
      await page.screenshot({
        path: test.info().outputPath(`work-${kind}-${theme}-${width}.png`),
        animations: "disabled",
      });
    }
  });
}
test("creation before initial aggregate start explains why history is unavailable", async ({
  page,
}) => {
  await mock(page);
  const requests: string[] = [];
  page.on("request", (request) => {
    if (
      request.url().includes("/history-check") ||
      request.url().endsWith("/start")
    )
      requests.push(request.url());
  });
  await page.goto("/detectors/new");
  await page
    .getByRole("textbox", { name: "Имя детектора" })
    .fill("Отложенный запуск");
  await page.getByRole("combobox", { name: "Активный агрегат" }).click();
  const option = page
    .locator(".ant-select-dropdown:visible")
    .getByTitle("Входы по источнику");
  await expect(option).toContainText("Агрегат не запущен");
  await option.click();
  await expect(
    page.getByText(/Агрегат не запущен. Можно создать/),
  ).toBeVisible();
  await expect(
    page.getByText("Проверка истории станет доступна после запуска агрегата."),
  ).toBeVisible();
  await expect(
    page.getByRole("button", { name: "Создать без запуска" }),
  ).toBeEnabled();
  await expect(option).toBeHidden();
  await page.screenshot({
    path: test.info().outputPath("aggregate-not-started.png"),
    animations: "disabled",
  });
  expect(requests).toEqual([]);
});

test.describe("touch selection", () => {
  test.use({ hasTouch: true, viewport: { width: 320, height: 820 } });
  test("opens every adjacent window by touch without widening its time interval", async ({
    page,
  }) => {
    await mock(page);
    const items = [
      general,
      {
        ...general,
        id: aggregateId,
        window_start: end,
        window_end: "2026-12-10T19:15:00Z",
      },
    ];
    await page.route(/\/api\/v1\/findings(?:\/timeline)?\?/, (route) =>
      route.fulfill({
        json: {
          items,
          limit: Number(
            new URL(route.request().url()).searchParams.get("limit"),
          ),
          offset: 0,
          total: 2,
          overview: {
            counts: Array.from({ length: 48 }, (_, i) => (i === 46 ? 2 : 0)),
            windows: 2,
            events: 90,
            tracks: [],
          },
        },
      }),
    );
    await page.goto("/findings");
    const trigger = page.locator("#finding-window-" + general.id);
    await expect(trigger).toBeVisible();
    for (const [i, item] of items.entries()) {
      await trigger.evaluate((el) => el.scrollIntoView({ block: "center" }));
      const box = (await trigger.boundingBox())!;
      expect(box.width).toBeLessThan(2);
      await page.touchscreen.tap(box.x, box.y + 10);
      const dialog = page.getByRole("dialog", { name: "Находки рядом" });
      await expect(dialog).toBeVisible();
      const options = dialog.getByRole("button", { name: /^\d+ ·/ });
      await expect(options).toHaveCount(2);
      await options.nth(i).tap();
      await expect(page.locator("#finding-row-" + item.id)).toBeFocused();
    }
  });
});

test("explicit first start and saved point dialog", async ({ page }) => {
  await mock(page);
  await page.goto("/aggregates");
  await page.getByRole("link", { name: "Входы по источнику" }).click();
  await expect(page.getByText("Не запущен")).toBeVisible();
  await page.screenshot({
    path: test.info().outputPath("aggregate-start.png"),
  });
  await page.getByRole("button", { name: "Запустить" }).click();
  await expect(page.getByRole("button", { name: "Пауза" })).toBeVisible();
  await page.getByRole("button", { name: "Обновить точки" }).click();
  const trigger = page.getByRole("button", { name: /Выбрать точку/ }).first();
  await trigger.press("Enter");
  const modal = page.getByRole("dialog", { name: /Точка / });
  await expect(modal.getByRole("table")).toBeVisible();
  for (const width of [320, 1440]) {
    await page.setViewportSize({ width, height: 620 });
    await page.screenshot({
      path: test.info().outputPath("point-" + width + ".png"),
      animations: "disabled",
    });
  }
  await page.keyboard.press("Escape");
  await expect(trigger).toBeFocused();
});

test("entity history keeps its filter in place and shows complete window numbers", async ({
  page,
}) => {
  await mock(page);
  await page.setViewportSize({ width: 1400, height: 1000 });
  const base = "**/api/v1/aggregates/" + aggregateId;
  const value = {
    entity_key: "a".repeat(64),
    value_type: "string",
    value_json: '"rare"',
  };
  await page.route(base, (route) =>
    route.fulfill({
      json: aggregateFixture({
        kind: "entity",
        entity_field: "user.name",
        started: true,
        next_index: 320,
      }),
    }),
  );
  await page.route(base + "/entities?*", (route) =>
    route.fulfill({ json: { total: 1, items: [value] } }),
  );
  await page.route(base + "/points?*", (route) => {
    const params = new URL(route.request().url()).searchParams;
    const hidden = params.get("hide_absent") === "true";
    const offset = Number(params.get("offset"));
    const seen = [220, 162, 157, 120, 60, 0];
    const indexes = hidden
      ? seen
      : Array.from({ length: 320 }, (_, i) => 319 - i);
    const items = indexes.slice(offset, offset + 3).map((index) => {
      const id = "00000000-0000-4000-8000-" + String(index).padStart(12, "0");
      const time = (i: number) =>
        new Date(Date.parse("2026-01-01T00:00:00Z") + i * 300000).toISOString();
      const bounds = {
        window_index: index,
        start_utc: time(index),
        end_utc: time(index + 1),
      };
      const present = seen.includes(index);
      return {
        ...bounds,
        closure_id: id,
        aggregate_id: aggregateId,
        entity_key: value.entity_key,
        origin: "online",
        state: present ? "computed" : "absent",
        point_id: present ? id : null,
        calculation_reason: null,
        completeness: present ? "complete" : "interrupted",
        completeness_reason: present
          ? "received_event_snapshot"
          : "known_source_or_processing_stop",
        cleared_at: null,
        clear_reason: null,
        point: present
          ? {
              ...pointFixture({ ...bounds, id }),
              ...value,
              entity_field: "user.name",
            }
          : null,
      };
    });
    return route.fulfill({ json: { total: indexes.length, items } });
  });
  await page.goto("/aggregates/" + aggregateId);
  await page.getByRole("combobox", { name: "Значение сущности" }).fill("rare");
  await page.locator(".ant-select-dropdown:visible").getByText(/rare/).click();
  const history = page.getByRole("region", { name: "Сохранённые точки" });
  const check = history.getByRole("checkbox", { name: "Скрыть пустые окна" });
  await expect(check).toBeChecked();
  await history.getByTitle("2", { exact: true }).click();
  const number = history.getByRole("button", { name: "Выбрать окно 120" });
  await number.evaluate((el) => el.scrollIntoView({ block: "center" }));
  await expect(history).toContainText("Окна 4–6 из 6");
  expect(
    await number.evaluate((el) => {
      const text = document.createRange();
      text.selectNodeContents(el.querySelector("span")!);
      return text.getClientRects().length;
    }),
  ).toBe(1);
  const position = () =>
    check.evaluate(
      (el) =>
        el.getBoundingClientRect().top +
        document.getElementById("main")!.scrollTop,
    );
  const top = await position();
  await page.screenshot({
    path: test.info().outputPath("rare-history.png"),
    animations: "disabled",
  });
  await check.press("Space");
  await expect(history).toContainText("Окна 1–3 из 320");
  await expect(history).toContainText("Обработка прервана");
  await expect(check).toBeFocused();
  expect(Math.abs(top - (await position()))).toBeLessThan(2);
  await check.press("Space");
  await expect(history).toContainText("Окна 1–3 из 6");
  await expect(history).not.toContainText("Обработка прервана");
});

test("returning from a temporary detector restores the anchored second page", async ({
  page,
}) => {
  await mock(page);
  await page.setViewportSize({ width: 1420, height: 1040 });
  const first = { ...detectorFixture(), name: general.detector_name };
  const second = {
    ...first,
    id: "00000000-0000-4000-8000-000000000124",
    name: "Частота ошибок",
  };
  const a = { ...general, detector_id: first.id };
  const b = {
    ...general,
    id: aggregateId,
    detector_id: second.id,
    detector_name: second.name,
  };
  let zooming = false;
  const requests: URLSearchParams[] = [];
  const pages: (string | null)[][] = [];
  await page.route("**/api/v1/findings/timeline?*", (route) => {
    const params = new URL(route.request().url()).searchParams;
    expect(params.has("anchor_id")).toBe(false);
    const owner = params.get("detector_ids");
    expect([first.id, second.id]).toContain(owner);
    const row = owner === first.id ? a : b;
    return route.fulfill({
      json: {
        items: [row],
        total: 1,
        offset: 0,
        limit: 100,
        overview: {
          counts: [1, ...Array(47).fill(0)],
          events: row === a ? 17 : 29,
          windows: 1,
          tracks: [],
        },
      },
    });
  });
  await page.route("**/api/v1/findings?*", (route) => {
    const params = new URL(route.request().url()).searchParams;
    const owner = params.get("detector_ids");
    const anchor = params.get("anchor_id");
    pages.push([owner, anchor]);
    const row = owner === first.id ? a : b;
    requests.push(params);
    if (!zooming || anchor) expect(anchor).toBe(row.id);
    const offset = owner === first.id ? 25 : 0;
    return route.fulfill({
      json: { items: [row], total: offset + 1, offset, limit: 25 },
    });
  });
  await page.route("**/api/v1/detectors?*", (route) =>
    route.fulfill({
      json: { items: [first, second], total: 2, limit: 50, offset: 0 },
    }),
  );
  for (const [card, row] of [
    [first, a],
    [second, b],
  ] as const) {
    await page.route("**/api/v1/detectors/" + card.id, (route) =>
      route.fulfill({ json: card }),
    );
    await page.route(
      "**/api/v1/detectors/" + card.id + "/activity?*",
      (route) =>
        route.fulfill({
          json: {
            feature: "n",
            features: [{ key: "n", name: card.name }],
            next_before: null,
            items: [
              {
                index: 0,
                start_utc: start,
                end_utc: end,
                kind: "evaluated",
                actual: row === a ? "17" : "29",
                expected: "5",
                expected_origin: "aws_rcf",
                confidence: 0.92,
                anomalous: true,
                finding_id: row.id,
                zeroed: false,
                reason: null,
              },
            ],
          },
        }),
    );
  }
  const link = new URLSearchParams({
    finding: a.id,
    detector: first.id,
    timestamp_from: start,
    timestamp_to: end,
  });
  await page.goto("/findings?" + link);
  const selected = page.locator("tr[data-highlighted=true]");
  const graph = page.getByRole("figure", { name: "Оценки окон детектора" });
  async function pick(name: string) {
    await page
      .getByRole("combobox", { name: "Детектор", exact: true })
      .press("ArrowDown");
    await page
      .locator(".ant-select-dropdown:visible")
      .getByText(name, { exact: true })
      .click();
  }
  await expect(selected).toContainText(first.name);
  for (const via of ["selector", "button"]) {
    await pick(second.name);
    await expect(graph.getByRole("slider")).toHaveAttribute(
      "aria-valuetext",
      /29/,
    );
    await graph.getByRole("button", { name: /К строке таблицы/ }).click();
    await expect(selected).toContainText(second.name);
    await expect(selected).toBeFocused();
    const tabs = page.getByRole("navigation", { name: "График в находках" });
    const timeline = tabs.getByRole("button", { name: "Находки" });
    const work = tabs.getByRole("button", { name: "Работа детектора" });
    if (via === "selector")
      await selected
        .getByRole("button", { name: "На графике", exact: true })
        .click();
    else await timeline.click();
    const marked = page.locator(
      'button[id^="finding-window-"][data-highlighted="true"]',
    );
    await expect(marked).toHaveId("finding-window-" + b.id);
    await expect(page.getByText("Исходные события")).toContainText("29");
    await expect(page.locator("#finding-window-" + a.id)).toHaveCount(0);
    if (via === "selector") {
      await expect(marked).toBeFocused();
      await visibleTip(page, "Начало окна");
      await page.screenshot({
        path: test.info().outputPath("temporary-timeline.png"),
        animations: "disabled",
      });
      await work.click();
      await pick(first.name);
    } else {
      await page
        .getByRole("button", { name: "Вернуть фильтры таблицы" })
        .click();
      await expect(marked).toHaveId("finding-window-" + a.id);
      await expect(page.getByText("Исходные события")).toContainText("17");
      await expect(page.locator("#finding-window-" + b.id)).toHaveCount(0);
      await work.click();
    }
    await expect(selected).toHaveId("finding-row-" + a.id);
    await expect(selected).toContainText(first.name);
    await expect(page.locator(".ant-pagination-item-active")).toHaveText("2");
    await expect(graph.getByRole("slider")).toHaveAttribute(
      "aria-valuetext",
      via === "selector" ? / · 17/ : / · 29/,
    );
    if (via === "selector")
      await page.screenshot({
        path: test.info().outputPath("restored-second-page.png"),
        animations: "disabled",
      });
  }
  expect(pages).toEqual([
    [first.id, a.id],
    [second.id, b.id],
    [first.id, a.id],
    [second.id, b.id],
    [first.id, a.id],
  ]);
  zooming = true;
  await graph.getByRole("button", { name: /К строке таблицы/ }).click();
  await expect(selected).toContainText(second.name);
  await selected
    .getByRole("button", { name: "На графике", exact: true })
    .click();
  await expect(page.locator("#finding-window-" + b.id)).toBeFocused();
  await page
    .getByRole("button", { name: / · 1 находок/ })
    .first()
    .click();
  const period = () => {
    const query = requests.at(-1)!;
    return [
      query.get("detector_ids"),
      Date.parse(query.get("timestamp_from")!),
      Date.parse(query.get("timestamp_to")!),
    ];
  };
  const zoomed = [second.id, Date.parse(start), Date.parse(start) + 12500];
  await expect.poll(period).toEqual(zoomed);
  const filters = page.getByRole("button", { name: "Фильтры", exact: true });
  const dialog = page.getByRole("dialog", { name: "Фильтры находок" });
  await filters.click();
  await expect(dialog.locator("small").last()).toContainText(":12.500");
  await expect(dialog.locator("small").first()).toContainText(":55:00");
  await expect(dialog).toContainText(second.name);
  for (const [colorScheme, width] of [
    ["light", 1420],
    ["dark", 320],
  ] as const) {
    await page.emulateMedia({ colorScheme });
    await page.setViewportSize({ width, height: width === 320 ? 1250 : 1040 });
    await expect(dialog).not.toHaveClass(/-enter|-appear/);
    await expect(dialog).toHaveCSS("opacity", "1");
    await page.screenshot({
      path: test.info().outputPath(`zoom-filters-${colorScheme}-${width}.png`),
      animations: "disabled",
    });
  }
  await dialog.getByRole("button", { name: "Отмена" }).click();
  await page.setViewportSize({ width: 1420, height: 1040 });
  await filters.click();
  await dialog.getByRole("button", { name: "Применить" }).click();
  await expect(dialog).toBeHidden();
  const tabs = page.getByRole("navigation", { name: "График в находках" });
  await tabs.getByRole("button", { name: "Работа детектора" }).click();
  await expect(graph.getByRole("slider")).toHaveAttribute(
    "aria-valuetext",
    /29/,
  );
  await tabs.getByRole("button", { name: "Находки" }).click();
  expect(period()).toEqual(zoomed);
  await filters.click();
  const input = dialog.getByLabel("Конец периода (исключительно)", {
    exact: true,
  });
  await input.fill((await input.inputValue()).slice(0, 16) + ":11");
  await dialog.getByRole("button", { name: "Применить" }).click();
  await expect
    .poll(period)
    .toEqual([second.id, Date.parse(start), Date.parse(start) + 11000]);
  await page.getByRole("button", { name: "Вернуть фильтры таблицы" }).click();
  await expect(selected).toHaveId("finding-row-" + a.id);
  await expect(selected).toBeFocused();
  await expect(page.locator(".ant-pagination-item-active")).toHaveText("2");
  expect(period()).toEqual([first.id, Date.parse(start), Date.parse(end)]);
});

for (const mode of [
  "loaded",
  "unavailable",
  "pending",
  "error",
  "excluded",
  "repeat",
  "cancel",
  "stale",
  "details-control",
  "details-200",
  "details-404",
  "details-503",
] as const)
  test("filtered anchor outside first hundred · " + mode, async ({ page }) => {
    await mock(page);
    const card = {
      ...detectorFixture(),
      id: detector,
      name: general.detector_name,
    };
    await page.route("**/api/v1/detectors?*", (route) =>
      route.fulfill({
        json: { items: [card], total: 1, limit: 50, offset: 0 },
      }),
    );
    await page.route("**/api/v1/detectors/" + detector, (route) =>
      route.fulfill({ json: card }),
    );
    const details = mode.startsWith("details-");
    const excluded =
      mode === "excluded" ||
      mode === "repeat" ||
      mode === "cancel" ||
      mode === "details-404";
    if (mode === "repeat" || mode === "cancel" || details)
      await page.setViewportSize({ width: 1560, height: 1100 });
    const items = Array.from({ length: excluded ? 102 : 101 }, (_, index) => ({
      ...general,
      id: "00000000-0000-4000-8000-" + String(501 + index).padStart(12, "0"),
      window_start: new Date(Date.parse(start) + index * 5000).toISOString(),
      window_end: new Date(
        Date.parse(start) + (index + 1) * 5000,
      ).toISOString(),
    }));
    const last = items[100];
    if (details)
      await page.route("**/api/v1/findings/" + items[0].id, (route) =>
        route.fulfill({ json: items[0] }),
      );
    if (excluded) {
      last.grade = 0.25;
      last.confidence = 0.5;
    }
    let answered!: () => void;
    const finished = new Promise<void>((resolve) => {
      answered = resolve;
    });
    await page.route(
      "**/api/v1/detectors/" + detector + "/activity?*",
      (route) =>
        route.fulfill({
          json: {
            feature: "count",
            features: [{ key: "count", name: "Число входов" }],
            next_before: null,
            items: [items[0], last].map((row, index) => ({
              index: index * 100,
              start_utc: row.window_start,
              end_utc: row.window_end,
              kind: "evaluated",
              actual: "15",
              expected: "5",
              expected_origin: "aws_rcf",
              confidence: row.confidence,
              anomalous: true,
              finding_id: row.id,
              zeroed: false,
              reason: null,
            })),
          },
        }),
    );
    const anchors: (string | null)[][] = [];
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    await page.route(/\/api\/v1\/findings(?:\/timeline)?\?/, async (route) => {
      const url = new URL(route.request().url()),
        q = url.searchParams;
      const timeline = url.pathname.endsWith("/timeline");
      const grade = q.get("grade_min"),
        confidence = q.get("confidence_min");
      const limit = Number(q.get("limit"));
      const anchor = q.get("anchor_id") === last.id;
      if (timeline) {
        if (mode === "pending" || details) await gate;
        if (mode !== "loaded" && mode !== "pending" && !details)
          return route.fulfill({
            status: 503,
            json: { detail: "unavailable" },
          });
      } else if (anchor) {
        anchors.push([grade, confidence]);
        if (details) await gate;
        if (
          (mode === "error" && anchors.length === 1) ||
          mode === "details-503"
        )
          return route.fulfill({
            status: 503,
            json: { detail: "unavailable" },
          });
        if (mode === "stale" || mode === "repeat" || mode === "cancel")
          await gate;
        if ((excluded || mode === "stale") && grade)
          return route
            .fulfill({
              status: 404,
              json: {
                code: "finding_not_found",
                message: "Нет в выборке",
                request_id: "test",
                details: null,
              },
            })
            .finally(answered);
      }
      const offset = anchor ? 100 : Number(q.get("offset"));
      const visible = grade
        ? items.filter(
            (item) =>
              item.grade >= Number(grade) &&
              item.confidence >= Number(confidence),
          )
        : items;
      return route.fulfill({
        json: {
          items: visible.slice(offset, offset + limit),
          limit,
          offset,
          total: visible.length,
          overview: timeline
            ? {
                counts: [101, ...Array(47).fill(0)],
                events: 101,
                windows: 101,
                tracks: [],
              }
            : null,
        },
      });
    });
    await page.goto(
      "/findings?" +
        new URLSearchParams({
          finding: items[0].id,
          detector,
          timestamp_from: start,
          timestamp_to: end,
        }),
    );
    await page.getByRole("button", { name: "Фильтры", exact: true }).click();
    await page
      .getByRole("spinbutton", { name: "Степень аномальности, от" })
      .fill("0.7");
    await page
      .getByRole("spinbutton", { name: "Уверенность оценки, от" })
      .fill("0.9");
    await page.getByRole("button", { name: "Применить" }).click();
    await expect(
      page.getByRole("dialog", { name: "Фильтры находок" }),
    ).toBeHidden();
    if (mode === "loaded") {
      await page
        .getByRole("navigation", { name: "График в находках" })
        .getByRole("button", { name: "Находки" })
        .click();
      await expect(page.locator("#finding-window-" + last.id)).toBeVisible();
    }
    await page
      .locator("#finding-row-" + items[0].id)
      .getByRole("button", { name: "На графике детектора" })
      .click();
    const table = page.getByRole("region", { name: "Список находок" });
    const original = table.locator("#finding-row-" + items[0].id);
    const firstCell = original.locator("td").first();
    if (details) {
      const trigger = firstCell.getByRole("button", {
        name: general.detector_name,
      });
      const modal = page.getByRole("dialog", { name: "Подробности находки" });
      const period = await table.getByText(/^Период:/).innerText();
      const probing = table.getByText(/Ищем находку/);
      const checkSelection = async () => {
        await expect(probing).toHaveCount(0);
        await expect(original).toHaveAttribute("data-highlighted", "true");
        await expect(table.getByText(/^Период:/)).toHaveText(period);
        await expect(table.locator("#finding-row-" + last.id)).toHaveCount(0);
        await expect(
          table.getByText(/Повторить|Вернуть фильтры таблицы/),
        ).toHaveCount(0);
        expect(anchors).toEqual(
          mode === "details-control" ? [] : [["0.7", "0.9"]],
        );
      };
      try {
        if (mode !== "details-control") {
          await page.locator('[data-finding-id="' + last.id + '"]').click();
          await expect.poll(() => anchors).toEqual([["0.7", "0.9"]]);
          await expect(probing).toBeVisible();
        }
        await trigger.click();
        await expect(modal.getByText("event.action")).toBeAttached();
      } finally {
        release();
      }
      await checkSelection();
      await modal.getByRole("button", { name: "Закрыть", exact: true }).click();
      await expect(modal).toBeHidden();
      await expect(trigger).toBeFocused();
      await checkSelection();
      if (mode === "details-404")
        await page.screenshot({
          path: test.info().outputPath("details-return.png"),
          animations: "disabled",
        });
      await page.getByRole("button", { name: "Фильтры", exact: true }).click();
      await expect(
        page.getByRole("spinbutton", { name: "Степень аномальности, от" }),
      ).toHaveValue("0.7");
      await expect(
        page.getByRole("spinbutton", { name: "Уверенность оценки, от" }),
      ).toHaveValue("0.9");
      return;
    }
    let highlightColor = "";
    try {
      await page.locator('[data-finding-id="' + last.id + '"]').click();
      await expect.poll(() => anchors.length).toBeGreaterThan(0);
      expect(anchors[0]).toEqual(["0.7", "0.9"]);
      if (mode === "repeat")
        await page.locator('[data-finding-id="' + last.id + '"]').click();
      if (mode === "repeat" || mode === "cancel") {
        await expect(original).toHaveAttribute("data-highlighted", "true");
        await expect(table.getByRole("status")).toContainText("Ищем находку");
        if (mode === "repeat") {
          await page.screenshot({
            path: test.info().outputPath("findings-repeat-pending.png"),
            animations: "disabled",
          });
          highlightColor = await firstCell.evaluate(
            (cell) => getComputedStyle(cell).backgroundColor,
          );
        }
      }
      if (mode === "cancel")
        await page
          .getByRole("navigation", { name: "График в находках" })
          .getByRole("button", { name: "Находки" })
          .click();
      if (mode === "stale") {
        await page.locator('[data-finding-id="' + items[0].id + '"]').click();
        await expect(page.locator("#finding-row-" + items[0].id)).toBeFocused();
      }
    } finally {
      release();
    }
    if (mode === "cancel") {
      await finished;
      await expect(original).toHaveAttribute("data-highlighted", "true");
      await expect(
        table.getByRole("button", { name: "Повторить" }),
      ).toHaveCount(0);
      await expect(
        table.getByRole("button", { name: "Вернуть фильтры таблицы" }),
      ).toHaveCount(0);
      expect(anchors).toEqual([["0.7", "0.9"]]);
      await page
        .getByRole("navigation", { name: "График в находках" })
        .getByRole("button", { name: "Работа детектора" })
        .click();
      await expect(
        page.locator('[data-finding-id="' + items[0].id + '"]'),
      ).toHaveAttribute("data-highlighted", "true");
      await expect(original).toHaveAttribute("data-highlighted", "true");
      await page.screenshot({
        path: test.info().outputPath("findings-cancel-restored.png"),
        animations: "disabled",
      });
      return;
    }
    if (mode === "error") {
      await page
        .getByRole("button", { name: /Повторить/ })
        .last()
        .click();
      await expect.poll(() => anchors.length).toBe(2);
    }
    const selected = page.locator("tr[data-highlighted=true]");
    await expect(selected).toHaveId(
      "finding-row-" + (mode === "stale" ? items[0].id : last.id),
    );
    await expect(selected).toBeFocused();
    expect(anchors.at(-1)).toEqual(excluded ? [null, null] : ["0.7", "0.9"]);
    const restore = page.getByRole("button", {
      name: "Вернуть фильтры таблицы",
    });
    if (excluded) {
      await restore.click();
      await expect(page.locator("#finding-row-" + items[0].id)).toBeVisible();
      await expect(original).toHaveAttribute("data-highlighted", "true");
      await expect(original).toBeFocused();
      expect(anchors).toEqual([
        ["0.7", "0.9"],
        [null, null],
      ]);
      if (mode === "repeat") {
        // The pointer can land on the restored row when the table scrolls.
        await firstCell.hover();
        await expect(firstCell).toHaveCSS("background-color", highlightColor);
        await page.screenshot({
          path: test.info().outputPath("findings-repeat-restored.png"),
          animations: "disabled",
        });
      }
    } else await expect(restore).toHaveCount(0);
  });

test("one-second activity shows distinct bounds and membership refreshes after a deletion", async ({
  page,
}) => {
  await mock(page);
  await page.setViewportSize({ width: 1440, height: 1000 });
  const upper = "2026-12-10T18:55:01Z";
  const finding = {
    ...general,
    window_end: upper,
    event_count: 30,
    event_range: { timestamp_from: start, timestamp_to: upper },
  };
  await page.route("**/api/v1/findings/" + detector, (route) =>
    route.fulfill({ json: finding }),
  );
  let deleted = false;
  await page.route(
    "**/api/v1/events/sources/" + aggregateId + "/search",
    (route) =>
      route.fulfill({
        json: {
          history_deleted: deleted,
          has_more: false,
          next_cursor: null,
          items: Array.from({ length: deleted ? 29 : 30 }, (_, i) => ({
            id: String(30 - i),
            source_id: aggregateId,
            source_type: "kafka",
            participation: "participant",
            event_timestamp: new Date(
              Date.parse(start) + Math.ceil(((29 - i) * 1000) / 30),
            ).toISOString(),
            normalization_status: "complete",
            fields: { event: { action: "login" } },
          })),
        },
      }),
  );
  await page.route("**/api/v1/findings/" + detector + "/statistics", (route) =>
    route.fulfill({
      json: {
        status: deleted ? "partial" : "complete",
        count: deleted ? 29 : 30,
        deleted,
        frequent: [],
        counts: Array.from({ length: 30 }, (_, i) =>
          Number(!deleted || i !== 0),
        ),
        per_minute: deleted ? 1740 : 1800,
      },
    }),
  );
  await page.goto("/findings");
  await page
    .getByRole("button", { name: general.detector_name, exact: true })
    .click();
  const dialog = page.getByRole("dialog", { name: "Подробности находки" });
  const bins = dialog.getByRole("button", { name: / · 1 событие$/ });
  await expect(bins).toHaveCount(30);
  expect(
    new Set(
      await bins.evaluateAll((nodes) =>
        nodes.map((node) => node.getAttribute("aria-label")),
      ),
    ).size,
  ).toBe(30);
  await bins
    .nth(15)
    .evaluate((node) => node.scrollIntoView({ block: "center" }));
  await bins.nth(15).hover();
  const tip = await visibleTip(page, ".500");
  await expect(tip).toContainText(".533334");
  await page.screenshot({
    path: test.info().outputPath("short-interval.png"),
    animations: "disabled",
  });
  await dialog.getByRole("link", { name: "Перейти к событиям" }).click();
  await expect(
    page.getByText(/Состав подтверждён полностью · 30/),
  ).toBeVisible();
  deleted = true;
  await page.getByRole("button", { name: "Фильтры и поля" }).click();
  await page.getByRole("button", { name: "Искать", exact: true }).click();
  await expect(
    page.getByText(/Подтверждена часть событий · 29 из 30/),
  ).toBeVisible();
  await expect(page.getByText(/Состав подтверждён полностью/)).toHaveCount(0);
  await expect(page.getByRole("dialog")).toHaveCount(0);
  await page.screenshot({
    path: test.info().outputPath("refreshed-membership.png"),
    animations: "disabled",
  });
});
