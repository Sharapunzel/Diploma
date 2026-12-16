import { expect, test, type Page } from "@playwright/test";
import { config, loginFindings } from "./findings.fixtures";

const fixture = config.findings;
if (!fixture) throw new Error("Missing saved findings fixture");
test.setTimeout(90_000);

function eventSearch(page: Page, source: string) {
  return page.waitForResponse(
    (response) =>
      new URL(response.url()).pathname ===
      `/api/v1/events/sources/${source}/search`,
  );
}

for (const role of ["admin", "guest"] as const) {
  test(`${role} reads a cleared finding and opens the exact event range across reload`, async ({
    page,
  }) => {
    const capture = role === "admin";
    if (capture) {
      await page.emulateMedia({ colorScheme: "light" });
      await page.setViewportSize({ width: 1540, height: 1120 });
    }
    const borrowedApiCalls: string[] = [];
    let observeFindingReads = true;
    page.on("request", (request) => {
      if (
        observeFindingReads &&
        /\/api\/v1\/(aggregates|detectors)(\/|\?|$)/.test(request.url())
      )
        borrowedApiCalls.push(request.url());
    });
    await loginFindings(
      page,
      role === "admin" ? config.username : fixture.guest,
    );
    if (capture) {
      observeFindingReads = false;
      const origin = fixture.detectors[0];
      const currentName = fixture.detector_names[0];
      expect((await page.goto(`/detectors/${origin}`))?.ok()).toBeTruthy();
      await expect(
        page.getByRole("heading", { name: currentName }),
      ).toBeVisible();
      await page.getByRole("button", { name: "Удалить детектор" }).click();
      const deletion = page.getByRole("dialog", { name: "Удалить детектор?" });
      await expect(deletion).toContainText(currentName);
      const deleted = page.waitForResponse(
        (response) =>
          response.request().method() === "DELETE" &&
          new URL(response.url()).pathname === `/api/v1/detectors/${origin}`,
      );
      await deletion
        .getByRole("button", { name: "Удалить", exact: true })
        .click();
      expect((await deleted).status()).toBe(204);
      await expect(page).toHaveURL(/\/detectors$/);
      expect(
        (await page.request.get(`/api/v1/detectors/${origin}`)).status(),
      ).toBe(404);
      expect((await page.goto("/findings"))?.ok()).toBeTruthy();
      observeFindingReads = true;
    }
    expect((await page.reload())?.ok()).toBeTruthy();
    const nav = page.getByRole("navigation", { name: "Основное меню" });
    await expect(
      nav.getByRole("link", { name: "Находки", exact: true }),
    ).toBeVisible();
    for (const name of ["Агрегаты", "Детекторы"])
      await expect(nav.getByRole("link", { name, exact: true })).toHaveCount(
        role === "admin" ? 1 : 0,
      );
    if (capture) {
      const timeline = page.getByRole("region", { name: "Таймлайн находок" });
      await expect(
        timeline.locator(`[data-detector-track="${fixture.detectors[0]}"]`),
      ).toBeVisible();
      await expect(
        timeline.locator(`[data-detector-track="${fixture.detectors[1]}"]`),
      ).toBeVisible();
      await timeline.screenshot({
        path: test.info().outputPath("findings-detector-rows.png"),
        animations: "disabled",
      });
    }
    await page.getByRole("button", { name: "Фильтры", exact: true }).click();
    const dialog = page.getByRole("dialog", { name: "Фильтры находок" });
    const detector = dialog.getByRole("combobox", {
      name: "Детектор",
      exact: true,
    });
    await detector.click();
    await detector.fill(fixture.detectors[0]);
    await page
      .locator(".ant-select-dropdown")
      .getByText(`${fixture.detector_name} · ${fixture.detectors[0]}`, {
        exact: true,
      })
      .click();
    await dialog
      .getByRole("spinbutton", { name: "Степень аномальности, от" })
      .fill("0.8");
    await dialog
      .getByRole("spinbutton", { name: "Степень аномальности, до" })
      .fill("0.8");
    await dialog
      .getByRole("spinbutton", { name: "Уверенность оценки, от" })
      .fill("0.9");
    const filtered = page.waitForResponse((response) => {
      const url = new URL(response.url());
      return (
        url.pathname === "/api/v1/findings" &&
        url.searchParams.has("confidence_min")
      );
    });
    await dialog.getByRole("button", { name: "Применить" }).click();
    expect(await (await filtered).json()).toMatchObject({
      total: 1,
      items: [{ id: fixture.findings.primary }],
    });
    const primary = page.locator(`#finding-row-${fixture.findings.primary}`);
    await expect(primary).toBeVisible();
    if (capture) {
      await expect(
        page.getByText(/Детектор удалён\. Его сохранённые находки/),
      ).toBeVisible();
      await expect(
        page.getByRole("button", { name: "Работа детектора" }),
      ).toBeVisible();
    }
    await expect(primary).toContainText("Запоздалая оценка");
    await expect(
      primary.getByText("Использован ускоренный прогрев", { exact: false }),
    ).toBeVisible();
    if (capture) {
      const timeline = page.getByRole("region", { name: "Таймлайн находок" });
      await expect(
        timeline.getByRole("heading", { name: "Детекторы" }),
      ).toHaveCount(0);
      await expect(
        timeline.getByText("Исходные события", { exact: false }),
      ).toContainText("2");
      await page.screenshot({
        path: test.info().outputPath("findings-page.png"),
        animations: "disabled",
        fullPage: true,
      });
    }
    const column = page.locator(`#finding-window-${fixture.findings.primary}`);
    await column.hover();
    const hint = page.getByRole("tooltip");
    await expect(hint).toContainText("Начало окна");
    await expect(hint).toContainText("Конец окна");
    await expect(hint).toContainText("Время события (ECS @timestamp)");
    await expect(hint).toContainText("0,8");
    await expect(hint).toContainText("0,9");
    await column.click();
    await expect(primary).toHaveAttribute("data-highlighted", "true");
    await expect(primary).toBeFocused();
    await primary.getByRole("button", { name: "На графике" }).click();
    await expect(column).toHaveAttribute("data-highlighted", "true");
    await expect(column).toBeFocused();
    const trigger = primary.getByRole("button", {
      name: fixture.detector_name,
      exact: true,
    });
    await trigger.click();
    const details = page.getByRole("dialog", { name: "Подробности находки" });
    await expect(
      details.getByText("1152921504606846977", { exact: true }),
    ).toBeVisible();
    await expect(
      details.getByText("1152921504606846976,75", { exact: true }),
    ).toBeVisible();
    await expect(details.getByText("0", { exact: true }).first()).toBeVisible();
    await expect(
      details.getByText("Состав подтверждён полностью · 2"),
    ).toBeAttached();
    await expect(
      details.getByRole("list", { name: "Доли вкладов признаков" }),
    ).toContainText("75");
    await expect(
      details.getByRole("heading", { name: /^Как получена находка/ }),
    ).toBeAttached();
    await expect
      .poll(() =>
        details.evaluate((dialog) => dialog.contains(document.activeElement)),
      )
      .toBe(true);
    if (capture) {
      await page.setViewportSize({ width: 1540, height: 1570 });
      const card = details.locator(".ant-modal-content");
      await expect
        .poll(async () => (await card.boundingBox())?.width ?? 0)
        .toBeGreaterThan(1000);
      await page.screenshot({
        path: test.info().outputPath("finding-card.png"),
        animations: "disabled",
        clip: (await card.boundingBox())!,
      });
      const help = details.getByRole("button", {
        name: "Справка: Фактическое",
      });
      await help.focus();
      await page.keyboard.press("Enter");
      await expect(
        page.getByText("Точное значение, которое поступило на вход модели."),
      ).toBeVisible();
      await page.keyboard.press("Escape");
      await expect(help).toHaveAttribute("aria-expanded", "false");
      await expect(details).toBeVisible();

      for (const frame of [
        { width: 320, height: 560, zoom: 1 },
        { width: 800, height: 600, zoom: 2 },
      ]) {
        await page.emulateMedia({ colorScheme: "dark" });
        await page.setViewportSize({
          width: frame.width,
          height: frame.height,
        });
        await page.evaluate((zoom) => {
          document.documentElement.style.zoom = String(zoom);
        }, frame.zoom);
        await expect(page.locator("html")).toHaveAttribute(
          "data-theme",
          "dark",
        );
        expect(
          await details
            .locator(".ant-modal-body")
            .evaluate(
              (area) =>
                area.scrollWidth <= area.clientWidth + 1 &&
                area.scrollHeight > area.clientHeight,
            ),
        ).toBe(true);
        const bounds = await details.boundingBox();
        expect(bounds!.x + bounds!.width).toBeLessThanOrEqual(frame.width + 1);
        expect(bounds!.y + bounds!.height).toBeLessThanOrEqual(
          frame.height + 1,
        );
      }
      await page.evaluate(() => {
        document.documentElement.style.zoom = "";
      });
      await page.setViewportSize({ width: 1540, height: 1120 });
    }
    await expect
      .poll(() =>
        details.evaluate((dialog) => dialog.contains(document.activeElement)),
      )
      .toBe(true);
    await page.keyboard.press("Escape");
    await expect(details).toBeHidden();
    await expect(trigger).toBeFocused();
    if (role === "guest") expect(borrowedApiCalls).toEqual([]);
    else
      expect(
        borrowedApiCalls.every((url) =>
          /\/api\/v1\/detectors(?:[/?]|$)/.test(url),
        ),
      ).toBe(true);

    const sources = await page.request.get("/api/v1/sources?limit=50&offset=0");
    expect(sources.ok()).toBeTruthy();
    const catalog = (await sources.json()) as { items: { id: string }[] };
    expect(catalog.items).toHaveLength(50);
    expect(catalog.items.map(({ id }) => id)).not.toContain(fixture.source);
    await trigger.click();
    for (const navigate of [
      () => details.getByRole("link", { name: "Перейти к событиям" }).click(),
      async () => expect((await page.reload())?.ok()).toBeTruthy(),
    ]) {
      const searched = eventSearch(page, fixture.source);
      await navigate();
      const response = await searched;
      expect(response.ok()).toBeTruthy();
      expect(response.request().postDataJSON()).toMatchObject({
        finding_id: fixture.findings.primary,
        timestamp_from: fixture.from,
        timestamp_to: fixture.to,
      });

      const body = (await response.json()) as {
        items: { fields: { message: string } }[];
      };
      expect(body.items.map(({ fields }) => fields.message).sort()).toEqual([
        "findings-filtered",
        "findings-late",
        "findings-max",
        "findings-min",
      ]);
    }
    await expect(
      page.getByText(fixture.source_name, { exact: true }),
    ).toBeVisible();
    await expect(page.getByText("В расчёте", { exact: true })).toHaveCount(2);
    await expect(page.getByText("Отсеяно правилом")).toBeVisible();
    await expect(page.getByText("Опоздало")).toBeVisible();
    await expect(
      page.getByText(/Состав подтверждён полностью · 2/),
    ).toBeVisible();
    await page.getByRole("button", { name: "Фильтры и поля" }).click();
    const refreshed = page.waitForResponse(
      (response) =>
        new URL(response.url()).pathname ===
        "/api/v1/findings/" + fixture.findings.primary + "/statistics",
    );
    const repeated = eventSearch(page, fixture.source);
    await page
      .getByRole("dialog", { name: "Фильтры и поля" })
      .getByRole("button", { name: "Искать", exact: true })
      .click();
    expect((await repeated).ok()).toBeTruthy();
    expect(await (await refreshed).json()).toMatchObject({
      status: "complete",
      count: 2,
    });
    await expect(
      page.getByText(/Состав подтверждён полностью · 2/),
    ).toBeVisible();
    await expect(
      page.getByRole("dialog", { name: "Фильтры и поля" }),
    ).toBeHidden();
    if (capture)
      await page.screenshot({
        path: test.info().outputPath("four-events.png"),
        animations: "disabled",
      });
    await page.getByRole("link", { name: "Обычный поиск" }).click();
    await expect(
      page.getByText("Выберите источник для просмотра событий."),
    ).toBeVisible();
  });
}

test("detector activity dates change their display zone and reapply the same UTC boundaries", async ({
  page,
}) => {
  await page.setViewportSize({ width: 1400, height: 1050 });
  await loginFindings(page, config.username);
  const saved = fixture.activity;
  await page.goto(`/detectors/${saved.detector}`);
  const panel = page.getByRole("region", { name: "Работа детектора" });
  await expect(
    panel.getByRole("figure", { name: "Оценки окон детектора" }),
  ).toBeVisible();
  const zone = page.getByRole("combobox", { name: "Часовой пояс" });
  await zone.press("ArrowDown");
  await page
    .getByTitle("Asia/Yekaterinburg", { exact: true })
    .click({ timeout: 10_000 });
  await expect(
    panel.getByText("Время событий · Asia/Yekaterinburg"),
  ).toBeVisible();

  const lower = new Date(Date.parse(saved.start) - 1000);
  const upper = new Date(Date.parse(saved.stop) + 1000);
  const local = (instant: Date) =>
    new Date(instant.getTime() + 5 * 60 * 60 * 1000).toISOString().slice(0, 19);
  const from = panel.getByLabel("Начало периода оценок", { exact: true });
  const to = panel.getByLabel("Конец периода оценок", { exact: true });
  await from.fill(local(lower));
  await to.fill(local(upper));
  const show = panel.getByRole("button", { name: "Показать период" });
  await expect(show).toBeEnabled();
  const applyPeriod = async () => {
    const read = page.waitForResponse(
      (response) =>
        new URL(response.url()).pathname.endsWith(
          `/detectors/${saved.detector}/activity`,
        ),
      { timeout: 15_000 },
    );
    await show.click();
    const response = await read;
    expect(response.ok()).toBe(true);
    const query = new URL(response.url()).searchParams;
    expect(query.get("timestamp_from")).toBe(lower.toISOString());
    expect(query.get("timestamp_to")).toBe(upper.toISOString());
  };
  await applyPeriod();

  await zone.press("ArrowDown");
  await page.getByTitle("UTC", { exact: true }).click({ timeout: 10_000 });
  await expect(from).toHaveValue(
    new RegExp(`^${lower.toISOString().slice(0, 19)}(?:\\.000)?$`),
  );
  await expect(to).toHaveValue(
    new RegExp(`^${upper.toISOString().slice(0, 19)}(?:\\.000)?$`),
  );
  await applyPeriod();
  await expect(
    panel.getByRole("figure", { name: "Оценки окон детектора" }),
  ).toBeVisible();
  await panel.screenshot({
    path: test.info().outputPath("detector-work-timezone.png"),
    animations: "disabled",
  });
});

test("the detector card keeps the chart and makes a failed refresh retryable during polling", async ({
  page,
}) => {
  await page.setViewportSize({ width: 1400, height: 1050 });
  await loginFindings(page, config.username);
  const { detector } = fixture.activity;
  const cardPath = `/api/v1/detectors/${detector}`;
  let evaluated = 0;
  let reads = 0;
  let expectedEnd = 0;
  let releaseRead!: () => void;
  const slowRead = new Promise<void>((resolve) => {
    releaseRead = resolve;
  });
  await page.route(`**${cardPath}`, async (route) => {
    const response = await route.fetch();
    const card = await response.json();
    const last = card.last_evaluated;
    const shift =
      evaluated * (Date.parse(last.end_utc) - Date.parse(last.start_utc));
    last.start_utc = new Date(Date.parse(last.start_utc) + shift).toISOString();
    last.end_utc = new Date(Date.parse(last.end_utc) + shift).toISOString();
    await route.fulfill({ response, json: card });
    expectedEnd = Date.parse(last.end_utc);
    evaluated += 1;
  });
  await page.route(
    (url) => url.pathname === `${cardPath}/activity`,
    async (route) => {
      reads += 1;
      if (reads === 2) {
        await slowRead;
        await route.fulfill({
          status: 503,
          json: { code: "service_unavailable" },
        });
      } else {
        await route.continue();
      }
    },
  );
  try {
    await page.goto(`/detectors/${detector}`);
    const panel = page.getByRole("region", { name: "Работа детектора" });
    const plot = panel.getByRole("figure", { name: "Оценки окон детектора" });
    await expect(plot).toBeVisible();
    const to = panel.getByLabel("Конец периода оценок", { exact: true });
    const visibleEnd = await to.inputValue();
    await expect
      .poll(() => evaluated, { timeout: 20_000 })
      .toBeGreaterThanOrEqual(4);
    expect(reads).toBe(2);
    await expect(to).toHaveValue(visibleEnd);
    await expect(plot).toBeVisible();
    await expect(
      panel.getByRole("combobox", { name: "Признак на графике" }),
    ).toBeEnabled();
    await panel.screenshot({
      path: test.info().outputPath("detector-work-during-refresh.png"),
      animations: "disabled",
    });
    releaseRead();
    const error = panel.getByRole("alert");
    const retry = error.getByRole("button", { name: "Повторить" });
    await expect(retry).toBeVisible();
    await expect
      .poll(() => evaluated, { timeout: 15_000 })
      .toBeGreaterThanOrEqual(5);
    expect(reads).toBe(2);
    await expect(to).toHaveValue(visibleEnd);
    await expect(plot).toBeVisible();
    await panel.screenshot({
      path: test.info().outputPath("detector-work-retry.png"),
      animations: "disabled",
    });
    const newestReportedEnd = expectedEnd;
    await retry.click();
    await expect
      .poll(async () => Date.parse(`${await to.inputValue()}Z`))
      .toBeGreaterThanOrEqual(newestReportedEnd);
    await expect(error).toHaveCount(0);
    await expect(plot).toBeVisible();
  } finally {
    releaseRead();
  }
});

test("the same archived activity is shown on the detector card and in findings", async ({
  page,
}) => {
  await page.setViewportSize({ width: 1400, height: 1050 });
  await loginFindings(page, config.username);
  const saved = fixture.activity;
  const reads: URL[] = [];
  page.on("request", (request) => {
    const url = new URL(request.url());
    if (url.pathname.endsWith("/activity")) reads.push(url);
  });
  const figure = page.getByRole("figure", {
    name: "Оценки окон детектора",
  });
  await page.goto(`/detectors/${saved.detector}`);
  await expect(figure).toBeVisible();
  const card = page.getByRole("region", { name: "Работа детектора" });
  const hideInCard = card.getByRole("checkbox", { name: "Скрыть пустые окна" });
  await expect(hideInCard).toBeChecked();
  const cursor = figure.getByRole("slider", { name: "Окно графика" });
  await expect(cursor).toHaveAttribute("aria-valuemax", "6");
  await expect(
    figure.locator("[data-window-mark]:not([data-anomaly])"),
  ).toHaveCount(0);
  await figure
    .getByRole("button", { name: /Аномальное окно/ })
    .first()
    .focus();
  const exactWindow = page.getByRole("tooltip").filter({ hasText: "0,003" });
  await expect(exactWindow).toBeVisible();
  await expect(exactWindow).toContainText("0,004");
  await exactWindow.screenshot({
    path: test.info().outputPath("detector-work-exact.png"),
    animations: "disabled",
  });
  await hideInCard.focus();
  let hiddenPath = await figure
    .locator("[data-series=actual] path")
    .getAttribute("d");
  await card.screenshot({
    path: test.info().outputPath("detector-work-default-hidden.png"),
    animations: "disabled",
  });
  await hideInCard.uncheck();
  await expect(cursor).toHaveAttribute("aria-valuemax", "7");
  await cursor.press("End");
  await cursor.press("ArrowLeft");
  await expect(cursor).toHaveAttribute("aria-valuetext", /недоступно/);
  await cursor.press("ArrowLeft");
  await expect(cursor).toHaveAttribute("aria-valuetext", /подставлен 0/);
  await cursor.press("Escape");
  let original = await figure
    .locator("[data-series=actual] path")
    .getAttribute("d");
  expect(
    reads[0].searchParams.get("timestamp_to")?.replace("Z", "+00:00"),
  ).toBe(saved.stop);
  await expect(figure.locator("[data-anomaly=true]")).toHaveCount(2);
  await expect(figure.getByText("100%", { exact: true })).toBeAttached();
  await card
    .getByLabel("Начало периода оценок", { exact: true })
    .fill(saved.start.slice(0, 16));
  await card.getByRole("button", { name: "Показать период" }).click();
  await expect(hideInCard).not.toBeChecked();
  const actual = figure.locator("[data-series=actual] path");
  await expect(actual).not.toHaveAttribute("d", original!);
  original = await actual.getAttribute("d");
  await hideInCard.check();
  await expect(actual).not.toHaveAttribute("d", hiddenPath!);
  hiddenPath = await actual.getAttribute("d");
  await hideInCard.uncheck();
  await expect(cursor).toHaveAttribute("aria-valuemax", "7");
  await cursor.press("End");
  await cursor.press("ArrowLeft");
  await expect(cursor).toHaveAttribute("aria-valuetext", /недоступно/);
  await cursor.press("ArrowLeft");
  await expect(cursor).toHaveAttribute("aria-valuetext", /подставлен 0/);
  await cursor.press("Escape");
  await expect(
    page.getByRole("heading", { name: "Настройки процесса детектора" }),
  ).toBeVisible();
  await expect(
    page.getByRole("heading", { name: "Настройки RCF модели детектора" }),
  ).toBeVisible();
  await page.setViewportSize({ width: 320, height: 690 });
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
  await page.setViewportSize({ width: 1400, height: 1050 });
  await card.screenshot({
    path: test.info().outputPath("detector-work-card.png"),
    animations: "disabled",
  });
  await page
    .getByRole("region", { name: "Статус" })
    .locator("..")
    .screenshot({
      path: test.info().outputPath("detector-status-card.png"),
      animations: "disabled",
    });
  await page
    .getByRole("heading", { name: "Агрегат и признаки" })
    .locator("xpath=../..")
    .screenshot({
      path: test.info().outputPath("detector-settings-tiles.png"),
      animations: "disabled",
    });
  await figure
    .getByRole("button", { name: /К строке таблицы/ })
    .first()
    .click();
  await expect(page).toHaveURL(/\/findings\?.*finding=/);
  await expect(
    page
      .getByRole("region", { name: "Список находок" })
      .locator('[data-highlighted="true"]'),
  ).toHaveCount(1);

  await page.goto("/findings");
  await page.getByRole("button", { name: "Фильтры", exact: true }).click();
  const dialog = page.getByRole("dialog", { name: "Фильтры находок" });
  const local = await page.evaluate(
    ({ start, stop }) =>
      [start, stop].map((value) =>
        new Date(value)
          .toLocaleString("sv-SE")
          .replace(" ", "T")
          .replace(/:00$/, ""),
      ),
    saved,
  );
  await dialog.getByLabel("Начало периода", { exact: true }).fill(local[0]);
  await dialog
    .getByLabel("Конец периода (исключительно)", { exact: true })
    .fill(local[1]);
  const detector = dialog.getByRole("combobox", {
    name: "Детектор",
    exact: true,
  });
  await detector.click();
  await detector.fill(saved.detector);
  await page
    .locator(".ant-select-dropdown")
    .getByText(/^Архив оценок/)
    .click();
  await dialog
    .getByRole("spinbutton", { name: "Уверенность оценки, от" })
    .fill("0.99");
  await dialog.getByRole("button", { name: "Применить", exact: true }).click();
  const switcher = page.getByRole("navigation", {
    name: "График в находках",
  });
  await expect(
    switcher.getByRole("button", { name: "Находки" }),
  ).toHaveAttribute("aria-current", "true");
  await switcher.getByRole("button", { name: "Работа детектора" }).click();
  const hide = page.getByRole("checkbox", { name: "Скрыть пустые окна" });
  await expect(hide).toBeChecked();
  await expect(figure.locator("[data-series=actual] path")).toHaveAttribute(
    "d",
    hiddenPath!,
  );
  await hide.uncheck();
  await expect(figure.locator("[data-series=actual] path")).toHaveAttribute(
    "d",
    original!,
  );
  await expect(
    page.getByText("Находок по выбранным фильтрам нет"),
  ).toBeVisible();
  expect(reads.at(-1)!.searchParams.has("confidence_min")).toBe(false);
  await cursor.press("Home");
  for (let i = 0; i < 3; i++) await cursor.press("ArrowRight");
  await expect(cursor).toHaveAttribute("aria-valuetext", /Пропущенное окно/);
  await expect(
    page.getByRole("tooltip").filter({ hasText: "деление на ноль" }),
  ).toBeVisible();
  await cursor.press("ArrowRight");
  await expect(
    page.getByRole("tooltip").filter({ hasText: "подставлен 0" }),
  ).toBeVisible();
  await hide.check();
  await expect(cursor).toHaveAttribute("aria-valuemax", "6");
  await cursor.press("End");
  await cursor.press("ArrowLeft");
  await cursor.press("ArrowLeft");
  await expect(cursor).toHaveAttribute("aria-valuetext", /Пропущенное окно/);
  await cursor.press("Escape");
  await expect(figure.locator("[data-series=actual] path")).toHaveAttribute(
    "d",
    hiddenPath!,
  );
  await page.getByRole("region", { name: "Работа детектора" }).screenshot({
    path: test.info().outputPath("detector-work-findings-hidden.png"),
    animations: "disabled",
  });
  await hide.uncheck();
  await expect(
    page.getByRole("combobox", { name: "Признак на графике" }),
  ).toBeAttached();
  await page.getByTitle("Число событий", { exact: true }).click();
  await page
    .locator(".ant-select-dropdown")
    .getByText("Размер сообщения", { exact: true })
    .click();
  await expect(figure.locator("[data-anomaly=true]")).toHaveCount(2);
  await figure
    .getByRole("button", { name: /Аномальное окно/ })
    .first()
    .focus();
  await expect(
    page.getByRole("tooltip").filter({ hasText: "Ожидание модели RCF" }),
  ).toBeVisible();
  await page.getByRole("region", { name: "Работа детектора" }).screenshot({
    path: test.info().outputPath("detector-work-findings.png"),
    animations: "disabled",
  });
  await figure
    .getByRole("button", { name: /К строке таблицы/ })
    .first()
    .click();
  const results = page.getByRole("region", { name: "Список находок" });
  const anchored = results.locator('tr[data-highlighted="true"]');
  await expect(anchored).toContainText("75 %");
  await expect(
    results.getByRole("status").filter({ hasText: "таблица открыта" }),
  ).toBeVisible();
  await results.screenshot({
    path: test.info().outputPath("findings-contributions.png"),
    animations: "disabled",
  });
  await anchored
    .getByRole("button", { name: "На графике детектора", exact: true })
    .click();
  await expect(figure.locator('button[data-highlighted="true"]')).toBeFocused();
  expect(reads.at(-1)?.searchParams.has("focus_at")).toBe(false);

  await page.setViewportSize({ width: 1400, height: 550 });
  await results.evaluate((element) =>
    element.scrollIntoView({ block: "start" }),
  );
  await expect(
    page.getByRole("button", { name: "Фильтры", exact: true }),
  ).toBeInViewport();
  await page.setViewportSize({ width: 1400, height: 1050 });

  await page.getByRole("button", { name: "Фильтры", exact: true }).click();
  await detector.press("ArrowDown");
  await detector.fill(saved.regular_only);
  await page
    .locator(".ant-select-dropdown")
    .getByText(/^Детектор без находок/)
    .click();
  await dialog.screenshot({
    path: test.info().outputPath("findings-multiple-detectors.png"),
    animations: "disabled",
  });
  const multiple = page.waitForRequest((request) => {
    const url = new URL(request.url());
    return (
      url.pathname === "/api/v1/findings" &&
      url.searchParams.getAll("detector_ids").length === 2
    );
  });
  await dialog.getByRole("button", { name: "Применить", exact: true }).click();
  expect(
    new URL((await multiple).url()).searchParams.getAll("detector_ids"),
  ).toEqual([saved.detector, saved.regular_only]);
  await expect(switcher).toBeVisible();

  await page.getByRole("button", { name: "Фильтры", exact: true }).click();
  await dialog
    .locator(".ant-select-selection-item")
    .filter({ hasText: "Архив оценок" })
    .locator(".ant-select-selection-item-remove")
    .click();
  await dialog.getByRole("button", { name: "Применить", exact: true }).click();
  await switcher.getByRole("button", { name: "Работа детектора" }).click();
  await expect(cursor).toHaveAttribute("aria-valuemax", "1");
  await expect(cursor).toHaveAttribute("aria-valuetext", /Обычное окно/);
  await page.getByRole("button", { name: "Фильтры", exact: true }).click();
  await dialog.locator('.ant-select[aria-label="Детектор"]').hover();
  await dialog.locator(".ant-select-clear").click();
  await dialog.getByRole("button", { name: "Применить", exact: true }).click();
  await expect(figure).toHaveCount(0);
  await expect(switcher).toBeVisible();
  await expect(
    page.getByRole("region", { name: "Таймлайн находок" }),
  ).toBeVisible();
});

test("all entity windows and findings across page boundaries, typed path and personal norms", async ({
  page,
}) => {
  test.setTimeout(150000);
  await page.setViewportSize({ width: 1400, height: 1000 });
  await loginFindings(page, config.username);
  const series = fixture.series;
  const shot = (name: string) =>
    page.screenshot({
      path: test.info().outputPath(name + ".png"),
      animations: "disabled",
    });
  await page.goto("/detectors/" + series.detector);
  const status = page.getByRole("region", { name: "Статус" });
  await expect(status).toBeVisible();
  await status.locator("..").screenshot({
    path: test.info().outputPath("entity-status.png"),
    animations: "disabled",
  });
  const label = await page
    .getByRole("button", { name: "C:\\Logs\\daily" })
    .innerText();
  const panel = page.getByRole("region", { name: "Работа детектора" });
  await panel
    .getByLabel("Начало периода оценок", { exact: true })
    .fill(series.start.slice(0, 16));
  await panel.getByRole("button", { name: "Показать период" }).click();
  const choose = page.getByRole("combobox", { name: "Сущность на графике" });
  await choose.fill(label);
  await page
    .locator(".ant-select-dropdown:visible")
    .getByText(label, { exact: true })
    .click();
  const graph = page.getByRole("figure", { name: "Оценки окон детектора" });
  const marks = graph.locator("[data-window-mark]");
  const cursor = graph.getByRole("slider");
  await expect(cursor).toHaveAttribute("aria-valuemax", "316");
  await expect(marks).toHaveCount(102);
  await expect(
    graph.locator("[data-window-mark]:not([data-anomaly])"),
  ).toHaveCount(0);
  const line = graph.locator("[data-series=actual] path");
  expect((await line.getAttribute("d"))!.split("M").length).toBe(2);
  const hide = panel.getByRole("checkbox", { name: "Скрыть пустые окна" });
  await hide.uncheck();
  await expect(cursor).toHaveAttribute("aria-valuemax", "320");
  await expect(marks).toHaveCount(102);
  expect((await line.getAttribute("d"))!.split("M").length).toBe(3);
  await hide.check();
  await panel
    .getByRole("combobox", { name: "Признак на графике" })
    .press("ArrowDown");
  await page
    .locator(".ant-select-dropdown:visible")
    .getByText("Входы · начальная", { exact: true })
    .click();
  await expect(cursor).toHaveAttribute("aria-valuemax", "316");
  await expect(marks).toHaveCount(102);
  await expect(
    panel.getByTitle("Входы · начальная", { exact: true }),
  ).toBeVisible();
  await expect(panel.locator('[aria-busy="true"]')).toHaveCount(0);
  await panel.screenshot({
    path: test.info().outputPath("entity-period-320.png"),
    animations: "disabled",
  });
  await marks.first().press("Enter");
  await expect(page).toHaveURL(/findings\?.*feature=entity%3Ainitial%3Acount/);
  const active = page.locator('tr[data-highlighted="true"]');
  await expect(active).toContainText("daily");
  await expect(graph.locator('[data-highlighted="true"]')).toHaveCount(1);
  const focused = graph.locator('[data-highlighted="true"]');
  const finding = await focused.getAttribute("data-finding-id");
  await choose.press("ArrowDown");
  await page
    .locator(".ant-select-dropdown:visible")
    .getByText("C:\\Logs\\rare", { exact: true })
    .click();
  await expect(cursor).toHaveAttribute("aria-valuemax", "6");
  await expect(focused).toHaveCount(0);
  await active
    .getByRole("button", { name: "На графике детектора", exact: true })
    .click();
  await expect(focused).toHaveAttribute("data-finding-id", finding!);
  await expect(focused).toBeFocused();
  await expect(cursor).toHaveAttribute("aria-valuemax", "316");
  const restoredPanel = page.getByRole("region", { name: "Работа детектора" });
  await expect(restoredPanel.getByTitle(label, { exact: true })).toBeVisible();
  await restoredPanel.screenshot({
    path: test.info().outputPath("same-finding-return.png"),
    animations: "disabled",
  });
  const empty = page.getByRole("checkbox", { name: "Скрыть пустые окна" });
  await empty.uncheck();
  await expect(cursor).toHaveAttribute("aria-valuemax", "320");
  const nav = page.getByRole("navigation", { name: "Основное меню" });
  await nav.getByRole("link", { name: "Агрегаты", exact: true }).click();
  await expect(
    page.getByRole("button", { name: "Создать агрегат" }),
  ).toBeVisible();
  await nav.getByRole("link", { name: "Находки", exact: true }).click();
  await expect(active).toContainText("daily");
  await expect(empty).not.toBeChecked();
  await expect(cursor).toHaveAttribute("aria-valuemax", "320");
  await expect(graph.locator('[data-highlighted="true"]')).toHaveCount(1);
  await expect(
    page.getByTitle("Входы · начальная", { exact: true }),
  ).toBeVisible();
  await page
    .getByRole("navigation", { name: "График в находках" })
    .getByRole("button", { name: "Находки", exact: true })
    .click();
  const windows = page.locator('[id^="finding-window-"]');
  await expect(windows).toHaveCount(series.total);
  await expect(page.locator('[data-lane="1"]').first()).toBeVisible();
  await page
    .getByTestId("workspace-content")
    .evaluate((el) => el.scrollTo(0, 0));
  await shot("dense-tracks");
  await windows.last().press("Enter");
  await expect(active).toHaveAttribute(
    "id",
    (await windows.last().getAttribute("id"))!.replace(
      "finding-window-",
      "finding-row-",
    ),
  );
  await active.getByRole("button", { name: "Активность файлов" }).click();
  const dialog = page.getByRole("dialog", { name: "Подробности находки" });
  const header = dialog.getByRole("columnheader", { name: /Факт/ }).first();
  await header.click();
  const more = dialog.getByRole("button", {
    name: "Ожидаемое по начальной норме · Входы",
  });
  await more.evaluate((el) => el.scrollIntoView({ block: "center" }));
  await more.press("Enter");
  const popover = page
    .locator(".ant-popover:visible")
    .filter({ hasText: "MAD" });
  await expect(popover).toContainText("Медиана · 12");
  await expect(popover).toContainText("MAD · 0");
  await expect(popover).toContainText("Масштаб · 3");
  await expect(popover).toHaveCSS("opacity", "1");
  await expect(popover).not.toHaveClass(/-enter|-appear/);
  await shot("norm-details");
  await more.click();
  const norms = dialog.getByRole("columnheader", {
    name: "Текущая норма до оценки",
  });
  await norms.evaluate((el) => el.scrollIntoView({ block: "center" }));
  await shot("paired-inputs");
  await dialog.getByRole("button", { name: "Подробнее" }).press("Enter");
  const legend = page.getByRole("dialog", { name: "Все вклады признаков" });
  await expect(legend.getByRole("listitem")).toHaveCount(4);
  await expect(
    legend.getByText("Входы · текущая", { exact: true }),
  ).toBeVisible();
  await expect(
    legend.getByText("Ошибки · начальная", { exact: true }),
  ).toBeVisible();
  await expect(legend).not.toHaveClass(/-enter|-appear/);
  await shot("all-contributions");
  await legend.getByRole("button", { name: "Закрыть список" }).click();
  await expect(dialog).toBeVisible();
});

test("rare entity history is filtered before pagination and the selected point opens", async ({
  page,
}) => {
  await page.setViewportSize({ width: 1400, height: 1000 });
  await loginFindings(page, config.username);
  const series = fixture.series;
  await page.goto("/aggregates/entities");
  const catalog = page.getByRole("region", { name: "Список агрегатов" });
  await catalog.getByRole("button", { name: "Фильтры", exact: true }).click();
  await page.getByLabel("Поиск агрегатов по имени").fill("Активность по пути");
  const filtered = page.waitForResponse((response) => {
    const url = new URL(response.url());
    return (
      url.pathname === "/api/v1/aggregates" &&
      url.searchParams.get("q") === "Активность по пути"
    );
  });
  await page.getByRole("button", { name: "Применить фильтры" }).click();
  expect(await (await filtered).json()).toMatchObject({
    total: 1,
    items: [{ id: series.aggregate }],
  });
  await catalog.getByRole("link", { name: "Активность по пути" }).click();
  const path = "C:\\Logs\\rare";
  const searched = page.waitForResponse((response) => {
    const url = new URL(response.url());
    return (
      url.pathname === "/api/v1/aggregates/" + series.aggregate + "/entities" &&
      url.searchParams.get("q") === path
    );
  });
  await page.getByRole("combobox", { name: "Значение сущности" }).fill(path);
  expect(await (await searched).json()).toMatchObject({
    total: 1,
    items: [{ value_json: JSON.stringify(path) }],
  });
  await expect(
    page.locator(".ant-select-dropdown:visible").getByText(/rare/),
  ).toBeVisible();
  await page.screenshot({
    path: test.info().outputPath("aggregate-path-search.png"),
    animations: "disabled",
  });
  await page.locator(".ant-select-dropdown:visible").getByText(/rare/).click();
  const history = page.getByRole("region", { name: "Сохранённые точки" });
  const checkbox = history.getByRole("checkbox", {
    name: "Скрыть пустые окна",
  });
  await expect(checkbox).toBeChecked();
  await expect(history).toContainText("Окна 1–3 из 6");
  await history.getByTitle("2", { exact: true }).click();
  await expect(history).toContainText("Окна 4–6 из 6");
  const point = history.getByRole("button", { name: "Выбрать окно 120" });
  await point.evaluate((el) => el.scrollIntoView({ block: "center" }));
  await page.screenshot({
    path: test.info().outputPath("rare-history.png"),
    animations: "disabled",
  });
  const pointId = await point
    .locator("xpath=ancestor::tr")
    .locator("code")
    .first()
    .innerText();
  await point.click();
  const details = page.getByRole("dialog", { name: "Точка " + pointId });
  await expect(details).toBeVisible();
  await expect
    .poll(() =>
      details.evaluate((dialog) => dialog.contains(document.activeElement)),
    )
    .toBe(true);
  await page.keyboard.press("Escape");
  await expect(details).toBeHidden();
  await expect(point).toBeFocused();
  const before = await checkbox.evaluate(
    (el) =>
      el.getBoundingClientRect().top +
      document.querySelector("#main")!.scrollTop,
  );
  await checkbox.press("Space");
  await expect(history).toContainText("Окна 1–3 из 320");
  await expect(checkbox).toBeFocused();
  const after = await checkbox.evaluate(
    (el) =>
      el.getBoundingClientRect().top +
      document.querySelector("#main")!.scrollTop,
  );
  expect(Math.abs(after - before)).toBeLessThan(2);
  await expect(checkbox).not.toBeChecked();
  await expect(history).toContainText("Сущность отсутствовала");
});
