import { readFileSync, writeFileSync } from "node:fs";
import { test, expect, type Page } from "@playwright/test";
import { config, loginFindings } from "./findings.fixtures";

type Profile = {
  id: string;
  source: string;
  detector: string;
  name: string;
  start: string;
  stop: string;
  filtered: boolean;
  total: number;
  count: number;
  repeat: number;
  events?: number;
  verifyOrder?: boolean;
};

type Example = Pick<Profile, "id" | "detector" | "name" | "start" | "stop"> & {
  example: "general" | "entity" | "full" | "legacy";
};

const { cases, examples, phase, checks } = JSON.parse(
  readFileSync(process.env.DETECTOR_BROWSER_CONFIG!, "utf8"),
) as {
  cases: Profile[];
  examples: Example[];
  phase: string | null;
  checks: (Omit<Example, "example"> & { status: "partial" | "unavailable" })[];
};

for (const sample of checks ?? []) {
  test("evidence status " + sample.status, async ({ page }) => {
    test.setTimeout(60000);
    const params = new URLSearchParams({
      finding: sample.id,
      detector: sample.detector,
      timestamp_from: sample.start,
      timestamp_to: sample.stop,
    });
    // Open the target directly with a fresh authenticated browser context.
    // The full navigation case below exercises the interactive login.
    const login = await page.request.post("/api/v1/auth/local/login", {
      data: { username: config.username, password: config.password },
    });
    expect(login.ok()).toBe(true);
    expect((await page.goto("/findings?" + params))?.ok()).toBe(true);
    await expect(
      page.getByRole("heading", { name: "Находки", exact: true }),
    ).toBeVisible();
    const row = page.locator("#finding-row-" + sample.id);
    await row.getByRole("button", { name: sample.name, exact: true }).click();
    const dialog = page.getByRole("dialog", { name: "Подробности находки" });
    if (sample.status === "partial") {
      await expect(dialog.getByText(/Видна часть событий/)).toBeVisible({
        timeout: 20000,
      });
      await expect(
        dialog.getByText(/Только доступная часть · Подтверждено [1-9]/),
      ).toBeVisible();
      await expect(
        dialog.getByRole("link", { name: "Перейти к событиям" }),
      ).toBeVisible();
    } else {
      await expect(
        dialog.getByText("Точный диапазон событий отсутствует."),
      ).toBeVisible();
      await expect(dialog.getByText(/Подтверждено 0/)).toHaveCount(0);
    }
    await expect(dialog.getByText(/Состав подтверждён полностью/)).toHaveCount(
      0,
    );
  });
}

if (examples.length)
  test("saved feature contributions " + phase, async ({ page }) => {
    test.setTimeout(150000);
    await page.setViewportSize({ width: 1540, height: 1450 });
    await page.emulateMedia({ colorScheme: "light" });
    await loginFindings(page, config.username);
    for (const sample of examples) {
      const params = new URLSearchParams({
        finding: sample.id,
        detector: sample.detector,
        timestamp_from: sample.start,
        timestamp_to: sample.stop,
      });
      await page.goto("/findings?" + params);
      const row = page.locator("#finding-row-" + sample.id);
      const full = sample.example === "full";
      await expect(row).toBeVisible();
      if (full) await expect(row.locator("ul strong")).toHaveCount(2);
      else {
        await expect(row).not.toContainText("%");
        await expect(row.locator("ul strong")).toHaveCount(0);
      }
      await row.getByRole("button", { name: sample.name, exact: true }).click();
      const dialog = page.getByRole("dialog", { name: "Подробности находки" });
      const weights = dialog
        .getByRole("heading", { name: "Вклад признаков", exact: true })
        .locator("..");
      const table = dialog
        .getByRole("heading", { name: "Значения признаков", exact: true })
        .locator("..");
      await expect(table).toBeVisible();
      const legend = weights.getByRole("list", {
        name: "Доли вкладов признаков",
      });
      const reason = "RCF вернула малую отрицательную сумму компонентов.";
      if (full) {
        await expect(legend).toBeVisible();
        await expect(weights).toContainText("%");
        await expect(table).not.toContainText(reason);
        continue;
      }
      await expect(legend).toHaveCount(0);
      await expect(weights).toContainText(
        "В снимке нет полного набора вкладов RCF.",
      );
      await expect(weights).not.toContainText("%");
      await expect(table).not.toContainText("%");
      if (sample.example === "legacy") {
        await expect(table).not.toContainText(reason);
        continue;
      }
      const cell = (key: string) =>
        table
          .locator('tr[data-row-key="' + key + '"]')
          .last()
          .getByRole("cell");
      await expect(table.getByText(reason, { exact: true })).toHaveCount(1);
      if (sample.example === "entity") {
        await expect(cell("count").nth(3)).toContainText(reason);
        await expect(cell("count").last()).toHaveText("75");
        await expect(cell("errors").nth(3)).toHaveText("0");
        await expect(cell("errors").last()).toHaveText("5");
      } else {
        await expect(cell("a").last()).toHaveText("3");
        await expect(cell("b").last()).toContainText(reason);
        await expect(cell("c").last()).toHaveText("0");
      }
      await table.screenshot({
        path: test.info().outputPath("weights-" + sample.example + ".png"),
        animations: "disabled",
      });
    }
  });

async function open(page: Page, sample: Profile) {
  const params = new URLSearchParams({
    finding: sample.id,
    detector: sample.detector,
    timestamp_from: sample.start,
    timestamp_to: sample.stop,
  });
  const began = performance.now();
  await page.goto(sample.filtered ? "/findings?" + params : "/findings", {
    waitUntil: "domcontentloaded",
  });
  const timeline = page.getByRole("region", { name: "Таймлайн находок" });
  const row = page.locator("#finding-row-" + sample.id);
  const [list, scale] = await Promise.all([
    row.waitFor({ state: "visible" }).then(() => performance.now() - began),
    (async () => {
      if (sample.filtered) {
        await page
          .getByRole("navigation", { name: "График в находках" })
          .getByRole("button", { name: "Находки", exact: true })
          .click();
      }
      await expect(timeline).toHaveAttribute("aria-busy", "false", {
        timeout: 20000,
      });
      await expect(timeline.locator('[id^="finding-window-"]')).toHaveCount(
        sample.total,
        { timeout: 20000 },
      );
      await expect(
        timeline
          .locator("section")
          .filter({ hasText: "Окна агрегатов" })
          .locator("strong"),
      ).toHaveText(String(sample.total));
      if (sample.events !== undefined)
        await expect(
          timeline
            .locator("section")
            .filter({ hasText: "Исходные события" })
            .locator("strong"),
        ).toHaveText(String(sample.events));
      return performance.now() - began;
    })(),
  ]);
  const start = performance.now();
  const statistics = page.waitForResponse(
    (response) =>
      new URL(response.url()).pathname ===
      "/api/v1/findings/" + sample.id + "/statistics",
    { timeout: 20000 },
  );
  await row.getByRole("button", { name: sample.name, exact: true }).click();
  const dialog = page.getByRole("dialog", { name: "Подробности находки" });
  const responseStats = await statistics;
  expect(responseStats.ok()).toBe(true);
  const dataStats = await responseStats.json();
  const partial = dataStats.status === "partial";
  if (sample.count > 10000) expect(partial).toBe(true);
  if (partial) {
    expect(dataStats.count).toBeGreaterThan(0);
    expect(dataStats.count).toBeLessThan(sample.count);
    // A real multi-page search can exhaust its time budget before its row limit.
    if (sample.count <= 10000) {
      expect(sample.events).toBeUndefined();
      expect(performance.now() - start).toBeGreaterThanOrEqual(8000);
      expect(dataStats.count % 100).toBe(0);
    }
    await expect(dialog.getByText(/Состав подтверждён полностью/)).toHaveCount(
      0,
    );
  } else {
    expect(dataStats.status).toBe("complete");
    expect(dataStats.count).toBe(sample.count);
  }
  expect(dataStats.counts.reduce((sum: number, n: number) => sum + n, 0)).toBe(
    dataStats.count,
  );
  await expect(
    dialog.getByText(
      partial
        ? /Видна часть событий/
        : "Состав подтверждён полностью · " + sample.count,
    ),
  ).toBeVisible({ timeout: Math.max(1, 20000 - (performance.now() - start)) });
  const card = performance.now() - start;
  console.log(
    "pipeline browser_statistics",
    JSON.stringify([
      sample.id,
      dataStats.status,
      dataStats.count,
      sample.count,
      card,
    ]),
  );
  const before = performance.now();
  const response = () =>
    page.waitForResponse(
      (r) =>
        new URL(r.url()).pathname ===
        "/api/v1/events/sources/" + sample.source + "/search",
    );
  let next = response();
  await dialog.getByRole("link", { name: "Перейти к событиям" }).click();
  let events = 0,
    seen = 0,
    pages = 0;
  const observed: string[][] = [];
  while (true) {
    const result = await next;
    expect(result.ok()).toBe(true);
    expect(result.request().postDataJSON().finding_id).toBe(sample.id);
    const data = (await result.json()) as {
      items: { participation: string; id: string }[];
      has_more: boolean;
    };
    expect(data.items.length).toBeGreaterThan(0);
    expect(
      data.items.every((item) => item.participation === "participant"),
    ).toBe(true);
    seen += data.items.length;
    if (sample.verifyOrder) {
      observed.push(data.items.map((item) => item.id));
    }
    pages++;
    await expect(
      page.getByText("Страница " + pages, { exact: true }),
    ).toBeVisible();
    await expect(
      page.getByText("В расчёте", { exact: true }).first(),
    ).toBeVisible();
    if (pages === 1) events = performance.now() - before;
    expect(data.has_more).toBe(seen < sample.count);
    const forward = page.getByRole("button", { name: "Вперёд", exact: true });
    if (!data.has_more) {
      await expect(forward).toBeDisabled();
      break;
    }
    next = response();
    await forward.click();
  }
  expect(seen).toBe(sample.count);
  if (sample.verifyOrder) {
    expect(observed.map((ids) => ids.length)).toEqual(
      Array.from({ length: Math.ceil(sample.count / 50) }, (_, index) =>
        Math.min(50, sample.count - 50 * index),
      ),
    );
    writeFileSync(
      test.info().outputPath("participants-" + sample.id + ".json"),
      JSON.stringify(observed),
      { flag: "wx" },
    );
  }
  return { list, scale, card, events, pages, all: performance.now() - before };
}

if (cases.length)
  test("complete timeline, saved finding, bounded statistics and original events", async ({
    page,
  }) => {
    test.setTimeout(1100000);
    await page.setViewportSize({ width: 1540, height: 1120 });
    await loginFindings(page, config.username);
    let requests = 0;
    page.on("request", (r) => {
      if (new URL(r.url()).pathname.startsWith("/api/v1/")) requests++;
    });
    for (const sample of cases) {
      const series = [];
      for (let i = 0; i < sample.repeat; i++) {
        requests = 0;
        const row = await open(page, sample);
        series.push({ ...row, requests });
      }
      console.log(
        "pipeline browser",
        JSON.stringify([sample.id, sample.total, sample.filtered, series]),
      );
      if (series.length === 21) {
        for (const key of ["list", "scale", "card", "events"] as const) {
          const times = series
            .slice(1)
            .map((row) => row[key])
            .sort((a, b) => a - b);
          expect
            .soft(times[Math.ceil(0.95 * times.length) - 1], key)
            .toBeLessThanOrEqual(
              key === "list" || key === "scale" ? 5000 : 3000,
            );
        }
      }
    }
  });
