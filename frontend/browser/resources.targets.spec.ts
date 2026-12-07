import { expect, test } from "@playwright/test";

import { targetLabel } from "../src/app/api/resources";

const connection = {
  id: "00000000-0000-4000-8000-000000000112",
  name: "Target fixture indexer",
  base_url: "https://indexer.example.test",
  username: "reader",
  has_password: true,
  has_ca: true,
  created_at: "2026-10-01T00:00:00Z",
  updated_at: "2026-10-01T00:00:00Z",
};
const targets = [
  { type: "index", field: "index_name", value: "task15-index" },
  { type: "index_pattern", field: "index_pattern", value: "task15-index-*" },
  { type: "data_stream", field: "data_stream_name", value: "task15-stream" },
  {
    type: "data_stream_pattern",
    field: "data_stream_pattern",
    value: "task15-stream-*",
  },
] as const;
const session = {
  authenticated: true,
  user: {
    id: "00000000-0000-4000-8000-000000000201",
    username: "fixture",
    email: null,
    display_name: "Fixture",
  },
  role: "fixture",
  permissions: [
    "connections.read",
    "connections.write",
    "sources.read",
    "sources.write",
    "normalizers.read",
  ],
  authentication_method: "local",
  csrf_token: "csrf",
};
const pageData = (items: unknown[]) => ({
  items,
  total: items.length,
  limit: 50,
  offset: 0,
});

test("later index page wins and closing inspection invalidates pending discovery", async ({
  page,
}) => {
  let releaseOlder!: () => void;
  const olderGate = new Promise<void>((resolve) => {
    releaseOlder = resolve;
  });
  let olderStarted!: () => void;
  const olderRequest = new Promise<void>((resolve) => {
    olderStarted = resolve;
  });
  let delayed = true;
  await page.route("**/api/v1/**", async (route) => {
    const url = new URL(route.request().url());
    const path = url.pathname.replace("/api/v1", "");
    if (path === "/auth/session") return route.fulfill({ json: session });
    if (path === "/external-connections")
      return route.fulfill({ json: pageData([connection]) });
    if (path === "/external-sources")
      return route.fulfill({ json: pageData([]) });
    if (path.endsWith("/indices") || path.endsWith("/data-streams")) {
      const offset = Number(url.searchParams.get("offset") || "0");
      if (path.endsWith("/indices") && offset === 50 && delayed) {
        olderStarted();
        await olderGate;
      }
      return route.fulfill({
        json: {
          items: [
            path.endsWith("/indices")
              ? `index-page-${offset}`
              : `stream-page-${offset}`,
          ],
          total: 150,
          offset,
          limit: 50,
        },
      });
    }
    return route.fulfill({ json: pageData([]) });
  });
  try {
    await page.goto("/external-connections");
    await page.getByRole("button", { name: "Индексы и потоки" }).click();
    const dialog = page.getByRole("dialog", {
      name: `Доступные цели: ${connection.name}`,
    });
    await expect(dialog.getByText("index-page-0")).toBeVisible();
    const pages = dialog.locator(".ant-pagination").first();
    await pages.locator(".ant-pagination-item-2").click();
    await olderRequest;
    await pages.locator(".ant-pagination-item-3").click();
    await expect(dialog.getByText("index-page-100")).toBeVisible();
    releaseOlder();
    delayed = false;
    await expect(dialog.getByText("index-page-50")).toHaveCount(0);
    await dialog.getByRole("button", { name: "Закрыть" }).click();
    await expect(dialog).toHaveCount(0);
  } finally {
    releaseOlder();
  }
});
test("external target form creates all four target contracts", async ({
  page,
}) => {
  const created: unknown[] = [];
  const sources: Record<string, unknown>[] = [];
  await page.route("**/api/v1/**", async (route) => {
    const url = new URL(route.request().url());
    const path = url.pathname.replace("/api/v1", "");
    const method = route.request().method();
    let status = 200;
    let body: unknown = pageData([]);
    if (path === "/auth/session") body = session;
    else if (path === "/external-connections") body = pageData([connection]);
    else if (path === "/external-sources" && method === "GET")
      body = pageData(sources);
    else if (path === `/external-connections/${connection.id}/indices`)
      body = pageData(["task15-index"]);
    else if (path === `/external-connections/${connection.id}/data-streams`)
      body = pageData(["task15-stream"]);
    else if (method === "POST" && path === "/external-sources") {
      const payload = route.request().postDataJSON() as Record<string, unknown>;
      created.push(payload);
      const target = targets.find((item) => item.type === payload.target_type)!;
      const source = {
        id: `source-${sources.length}`,
        source_type: "external",
        name: payload.name,
        external_connection_id: connection.id,
        target_type: target.type,
        index_name: null,
        index_pattern: null,
        data_stream_name: null,
        data_stream_pattern: null,
        [target.field]: payload[target.field],
        is_enabled: false,
        created_at: "2026-10-01T00:00:00Z",
        updated_at: "2026-10-01T00:00:00Z",
      };
      sources.push(source);
      status = 201;
      body = source;
    }
    await route.fulfill({
      status,
      contentType: "application/json",
      body: JSON.stringify(body),
    });
  });

  await page.goto("/external-sources");
  for (const [index, target] of targets.entries()) {
    await page.getByRole("button", { name: "Добавить источник" }).click();
    const dialog = page.getByRole("dialog", { name: "Новый внешний источник" });
    await dialog
      .getByRole("textbox", { name: "Название" })
      .fill(`target-${target.type}`);
    await dialog.getByRole("combobox", { name: "Подключение" }).click();
    await page.getByText(connection.name).last().click();
    if (index > 0) {
      await dialog
        .locator("#targetType")
        .locator("xpath=ancestor::div[contains(@class,'ant-select-selector')]")
        .click();
      await page
        .getByText(targetLabel[target.type], { exact: true })
        .last()
        .click();
    }
    await dialog
      .getByRole("textbox", { name: "Индекс, маска или поток" })
      .fill(target.value);
    await dialog.getByRole("button", { name: "Сохранить" }).click();
    await expect.poll(() => created.length).toBe(index + 1);
    expect(created[index]).toEqual({
      name: `target-${target.type}`,
      external_connection_id: connection.id,
      target_type: target.type,
      [target.field]: target.value,
    });
    await expect(dialog).toBeHidden();
  }
});

test("duplicate external target conflict stays in the form and does not show success", async ({
  page,
}) => {
  let creates = 0;
  await page.route("**/api/v1/**", async (route) => {
    const path = new URL(route.request().url()).pathname.replace("/api/v1", "");
    if (route.request().method() === "POST" && path === "/external-sources") {
      creates++;
      return route.fulfill({
        status: 409,
        json: {
          code: "external_source_conflict",
          message: "Conflict",
          request_id: "target-conflict",
        },
      });
    }
    const body =
      path === "/auth/session"
        ? session
        : path === "/external-connections"
          ? pageData([connection])
          : path === `/external-connections/${connection.id}/indices`
            ? pageData(["task15-index"])
            : pageData([]);
    return route.fulfill({ json: body });
  });
  await page.goto("/external-sources");
  await page.getByRole("button", { name: "Добавить источник" }).click();
  const dialog = page.getByRole("dialog", { name: "Новый внешний источник" });
  await dialog
    .getByRole("textbox", { name: "Название" })
    .fill("Duplicate target");
  await dialog.getByRole("combobox", { name: "Подключение" }).click();
  await page.getByText(connection.name).last().click();
  await dialog
    .getByRole("textbox", { name: "Индекс, маска или поток" })
    .fill("task15-index");
  await dialog.getByRole("button", { name: "Сохранить" }).click();
  await expect.poll(() => creates).toBe(1);
  await expect(dialog).toBeVisible();
  await expect(page.getByRole("alert")).toBeVisible();
});

test("switching an external target type requires a fresh target name", async ({
  page,
}) => {
  const source = {
    id: "00000000-0000-4000-8000-000000000221",
    source_type: "external",
    name: "Changing target",
    external_connection_id: connection.id,
    target_type: "index",
    index_name: "old-index",
    index_pattern: null,
    data_stream_name: null,
    data_stream_pattern: null,
    is_enabled: false,
    is_archived: false,
  };
  const payloads: unknown[] = [];
  await page.route("**/api/v1/**", async (route) => {
    const path = new URL(route.request().url()).pathname.replace("/api/v1", "");
    const method = route.request().method();
    if (method === "PATCH" && path === `/external-sources/${source.id}`) {
      const payload = route.request().postDataJSON();
      payloads.push(payload);
      return route.fulfill({ json: { ...source, ...payload } });
    }
    const body =
      path === "/auth/session"
        ? session
        : path === "/external-connections"
          ? pageData([connection])
          : path === "/external-sources"
            ? pageData([source])
            : pageData([]);
    return route.fulfill({ json: body });
  });
  await page.goto("/external-sources");
  await page
    .getByRole("row")
    .filter({ hasText: source.name })
    .getByRole("button", { name: "Изменить" })
    .click();
  const dialog = page.getByRole("dialog", {
    name: "Изменить внешний источник",
  });
  await expect(
    dialog.getByRole("textbox", { name: "Индекс, маска или поток" }),
  ).toHaveValue("old-index");
  await dialog
    .locator("#targetType")
    .locator("xpath=ancestor::div[contains(@class,'ant-select-selector')]")
    .click();
  await page.getByText(targetLabel.data_stream, { exact: true }).last().click();
  await expect(
    dialog.getByRole("textbox", { name: "Индекс, маска или поток" }),
  ).toBeEmpty();
  await dialog.getByRole("button", { name: "Сохранить" }).click();
  expect(payloads).toEqual([]);
  await dialog
    .getByRole("textbox", { name: "Индекс, маска или поток" })
    .fill("new-stream");
  await dialog.getByRole("button", { name: "Сохранить" }).click();
  await expect.poll(() => payloads.length).toBe(1);
  expect(payloads[0]).toEqual({
    name: source.name,
    external_connection_id: connection.id,
    target_type: "data_stream",
    data_stream_name: "new-stream",
  });
});
