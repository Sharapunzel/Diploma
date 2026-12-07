import { expect, test } from "@playwright/test";

const rule = {
  format_version: 1,
  variants: [
    {
      key: "event",
      priority: 1,
      when: { kind: "contains", value: "sample" },
      blocks: [
        {
          key: "message",
          kind: "map_ecs",
          target: "message",
          source: { ref: "log" },
          required: true,
        },
      ],
    },
  ],
};
const templates = Array.from({ length: 102 }, (_, index) => {
  const number = index + 1;
  return {
    id: `00000000-0000-4000-8000-${String(number).padStart(12, "0")}`,
    name: `Шаблон ${number}`,
    description: `Описание ${number}`,
    rule,
    created_by_user_id: null,
    created_at: "2026-12-01T00:00:00Z",
    updated_at: "2026-12-01T00:00:00Z",
  };
});

test("successful template page retry clears the previous load error", async ({
  page,
}) => {
  await page.route("**/api/v1/**", async (route) => {
    const url = new URL(route.request().url());
    const path = url.pathname.replace("/api/v1", "");
    if (path === "/auth/session")
      return route.fulfill({
        json: {
          authenticated: true,
          user: {
            id: "00000000-0000-4000-8000-000000000001",
            username: "fixture",
            display_name: "Fixture",
            email: null,
          },
          role: "fixture",
          permissions: ["normalizers.read", "normalizers.write"],
          authentication_method: "local",
          csrf_token: "fixture",
        },
      });
    if (path === "/normalizer-templates") {
      const offset = Number(url.searchParams.get("offset") || "0");
      if (offset === 50)
        return route.fulfill({
          status: 503,
          json: {
            code: "fixture_unavailable",
            message: "fixture load failure",
            request_id: "template-retry",
          },
        });
      return route.fulfill({
        json: {
          items: templates.slice(offset, offset + 50),
          total: templates.length,
          limit: 50,
          offset,
        },
      });
    }
    if (path === "/normalizers/block-types") return route.fulfill({ json: [] });
    return route.fulfill({
      json: { items: [], total: 0, limit: 50, offset: 0 },
    });
  });
  await page.goto("/normalizers/new");
  const pages = page.locator(".ant-pagination").first();
  await expect(pages).toBeVisible();
  await pages.locator(".ant-pagination-item-2").click();
  await expect(page.getByText("Сервер временно недоступен.")).toBeVisible();
  await pages.locator(".ant-pagination-item-3").click();
  await expect(page.getByText("Сервер временно недоступен.")).toHaveCount(0);
  await page
    .getByRole("combobox", { name: "Основа правила" })
    .locator("xpath=ancestor::div[contains(@class,'ant-select-selector')]")
    .click();
  await expect(
    page.getByText("Мой шаблон: Шаблон 102", { exact: true }),
  ).toBeVisible();
});

test("selects a saved template beyond page one without mixing late pages", async ({
  page,
}) => {
  let releaseSecondPage!: () => void;
  const secondPageGate = new Promise<void>((resolve) => {
    releaseSecondPage = resolve;
  });
  let secondPageRequested!: () => void;
  const secondPageStarted = new Promise<void>((resolve) => {
    secondPageRequested = resolve;
  });
  let delaySecondPage = true;
  await page.route("**/api/v1/**", async (route) => {
    const url = new URL(route.request().url());
    const path = url.pathname.replace("/api/v1", "");
    if (path === "/auth/session")
      return route.fulfill({
        json: {
          authenticated: true,
          user: {
            id: "00000000-0000-4000-8000-000000000001",
            username: "fixture",
            display_name: "Fixture",
            email: null,
          },
          role: "fixture",
          permissions: ["normalizers.read", "normalizers.write"],
          authentication_method: "local",
          csrf_token: "fixture",
        },
      });
    if (path === "/normalizer-templates") {
      const offset = Number(url.searchParams.get("offset") || "0");
      if (offset === 50 && delaySecondPage) {
        secondPageRequested();
        await secondPageGate;
      }
      return route.fulfill({
        json: {
          items: templates.slice(offset, offset + 50),
          total: templates.length,
          limit: 50,
          offset,
        },
      });
    }
    const selected = templates.find(
      (item) => path === `/normalizer-templates/${item.id}`,
    );
    if (selected) return route.fulfill({ json: selected });
    if (path === "/normalizers/block-types") return route.fulfill({ json: [] });
    return route.fulfill({
      json: { items: [], total: 0, limit: 50, offset: 0 },
    });
  });

  await page.goto("/normalizers/new");
  const pages = page.locator(".ant-pagination").first();
  await expect(pages).toBeVisible();
  await pages.locator(".ant-pagination-item-2").click();
  await secondPageStarted;
  await pages.locator(".ant-pagination-item-3").click();
  await expect(pages.locator(".ant-pagination-item-active")).toHaveText("3");
  const basis = page
    .getByRole("combobox", { name: "Основа правила" })
    .locator("xpath=ancestor::div[contains(@class,'ant-select-selector')]");
  await basis.click();
  await expect(
    page.getByText("Мой шаблон: Шаблон 102", { exact: true }),
  ).toBeVisible();
  releaseSecondPage();
  delaySecondPage = false;
  await expect(
    page.getByText("Мой шаблон: Шаблон 51", { exact: true }),
  ).toHaveCount(0);
  await page.getByText("Мой шаблон: Шаблон 102", { exact: true }).click();
  const secondPageReload = page.waitForResponse((response) =>
    response.url().includes("/normalizer-templates?limit=50&offset=50"),
  );
  await pages.locator(".ant-pagination-item-2").click();
  await secondPageReload;
  await expect(pages.locator(".ant-pagination-item-active")).toHaveText("2");
  await basis.click();
  await page.getByText("Мой шаблон: Шаблон 51", { exact: true }).click();
  await page.getByRole("button", { name: "Применить основу" }).click();
  await expect(page.getByRole("textbox", { name: "Имя" })).toHaveValue(
    "Шаблон 51 (копия)",
  );
  await expect(page.getByRole("textbox", { name: "Описание" })).toHaveValue(
    "Описание 51",
  );
});
