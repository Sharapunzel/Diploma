import { expect, test } from "@playwright/test";

const id = "00000000-0000-4000-8000-000000000012";
const connection = {
  id,
  name: "Тестовый индексер",
  base_url: "https://indexer.example.test",
  username: "analyst",
  has_password: true,
  has_ca: false,
  ca_pending: false,
  created_at: "2026-10-01T00:00:00Z",
  updated_at: "2026-10-01T00:00:00Z",
};
const source = {
  id: "00000000-0000-4000-8000-000000000021",
  source_type: "external",
  name: "Связанный источник",
  external_connection_id: id,
  target_type: "index",
  index_name: "fixture-index",
  index_pattern: null,
  data_stream_name: null,
  data_stream_pattern: null,
  normalizer_id: null,
  is_enabled: true,
  is_archived: false,
  created_at: "2026-10-01T00:00:00Z",
  updated_at: "2026-10-01T00:00:00Z",
};
const session = (permissions: string[]) => ({
  authenticated: true,
  user: {
    id: "fixture",
    username: "fixture",
    email: null,
    display_name: "Fixture",
  },
  role: "fixture",
  permissions,
  authentication_method: "local",
  csrf_token: "csrf",
});
const rights = [
  "connections.read",
  "connections.write",
  "sources.read",
  "sources.write",
];
const listing = <T>(items: T[], total = items.length, offset = 0) => ({
  items,
  total,
  limit: 50,
  offset,
});

test("external connection verifies, discovers both target kinds and deletes only after confirmation", async ({
  page,
}) => {
  let saved = [connection];
  const mutations: string[] = [];
  await page.route("**/api/v1/**", async (route) => {
    const path = new URL(route.request().url()).pathname.replace("/api/v1", "");
    const method = route.request().method();
    if (method !== "GET") mutations.push(`${method} ${path}`);
    if (path === `/external-connections/${id}` && method === "DELETE") {
      saved = [];
      return route.fulfill({ status: 204, body: "" });
    }
    const body =
      path === "/auth/session"
        ? session(rights)
        : path === "/external-connections"
          ? listing(saved)
          : path === "/external-sources"
            ? listing([])
            : path === `/external-connections/${id}/indices`
              ? listing(["fixture-index"])
              : path === `/external-connections/${id}/data-streams`
                ? listing(["fixture-stream"])
                : path === `/external-connections/${id}/test`
                  ? { status: "ok" }
                  : listing([]);
    return route.fulfill({ json: body });
  });
  await page.goto("/external-connections");
  const row = page.getByRole("row").filter({ hasText: connection.name });
  await expect(row).toBeVisible();
  await row.getByRole("button", { name: "Индексы и потоки" }).click();
  const targets = page.getByRole("dialog", {
    name: `Доступные цели: ${connection.name}`,
  });
  await expect(targets.getByText("fixture-index")).toBeVisible();
  await expect(targets.getByText("fixture-stream")).toBeVisible();
  expect(mutations).toEqual([]);
  await targets.getByRole("button", { name: "Закрыть" }).click();
  await row.getByRole("button", { name: "Проверить" }).click();
  await expect(
    page.getByText(`Соединение «${connection.name}» доступно.`),
  ).toBeVisible();
  await row.getByRole("button", { name: "Удалить" }).click();
  const confirm = page.getByRole("dialog", {
    name: "Удалить внешнее подключение?",
  });
  expect(mutations).toEqual([`POST /external-connections/${id}/test`]);
  await confirm.getByRole("button", { name: "Отмена" }).click();
  expect(mutations).toEqual([`POST /external-connections/${id}/test`]);
  await row.getByRole("button", { name: "Удалить" }).click();
  await confirm.getByRole("button", { name: "Удалить" }).click();
  await expect(row).toHaveCount(0);
  expect(mutations).toEqual([
    `POST /external-connections/${id}/test`,
    `DELETE /external-connections/${id}`,
  ]);
});

test("late discovery page cannot leak into a reopened connection dialog", async ({
  page,
}) => {
  let release!: () => void;
  let started!: () => void;
  const waiting = new Promise<void>((resolve) => (release = resolve));
  const requested = new Promise<void>((resolve) => (started = resolve));
  await page.route("**/api/v1/**", async (route) => {
    const url = new URL(route.request().url());
    const path = url.pathname.replace("/api/v1", "");
    let body: unknown = listing([]);
    if (path === "/auth/session") body = session(rights);
    else if (path === "/external-connections") body = listing([connection]);
    else if (path === `/external-connections/${id}/indices`) {
      if (url.searchParams.get("offset") === "50") {
        started();
        await waiting;
        body = listing(["STALE-INDEX"], 51, 50);
      } else
        body = listing(
          Array.from({ length: 50 }, (_, index) => `index-${index}`),
          51,
        );
    } else if (path === `/external-connections/${id}/data-streams`)
      body = listing(["current-stream"]);
    return route.fulfill({ json: body });
  });
  await page.goto("/external-connections");
  await page.getByRole("button", { name: "Индексы и потоки" }).click();
  const targets = page.getByRole("dialog", {
    name: `Доступные цели: ${connection.name}`,
  });
  await expect(targets.getByText("current-stream")).toBeVisible();
  await targets.locator(".ant-pagination-item-2").click();
  await requested;
  await expect(
    targets.getByText("Загрузка или проверка доступа…"),
  ).toBeVisible();
  await targets.getByRole("button", { name: "Закрыть" }).click();
  await page.getByRole("button", { name: "Индексы и потоки" }).click();
  await expect(targets.getByText("index-0")).toBeVisible();
  release();
  await expect(targets.getByText("STALE-INDEX")).toHaveCount(0);
});

test("all linked sources beyond page two count and tables fit narrow screens", async ({
  page,
}) => {
  const sources = Array.from({ length: 120 }, (_, index) => ({
    ...source,
    id: `source-${index}`,
    name: `Источник ${index}`,
    is_enabled: false,
  }));
  await page.route("**/api/v1/**", async (route) => {
    const url = new URL(route.request().url());
    const path = url.pathname.replace("/api/v1", "");
    const offset = Number(url.searchParams.get("offset") || 0);
    const body =
      path === "/auth/session"
        ? session(rights)
        : path === "/external-connections"
          ? listing([connection])
          : path === "/external-sources"
            ? listing(sources.slice(offset, offset + 50), 120, offset)
            : listing([]);
    return route.fulfill({ json: body });
  });
  for (const width of [320, 768, 1280]) {
    await page.setViewportSize({ width, height: 800 });
    await page.goto("/external-connections");
    const row = page.getByRole("row").filter({ hasText: connection.name });
    await expect(row.getByRole("link", { name: "120" })).toBeVisible();
    await expect(row.getByRole("button", { name: "Удалить" })).toBeDisabled();
    expect(
      await page.evaluate(() => document.documentElement.scrollWidth),
    ).toBeLessThanOrEqual(width);
    await row.getByRole("link", { name: "120" }).click();
    await expect(page).toHaveURL(
      new RegExp(`/external-sources\\?connection=${id}`),
    );
    expect(
      await page.evaluate(() => document.documentElement.scrollWidth),
    ).toBeLessThanOrEqual(width);
  }
});

test("read-only connection view omits live operations and mutations", async ({
  page,
}) => {
  const mutations: string[] = [];
  await page.route("**/api/v1/**", async (route) => {
    const path = new URL(route.request().url()).pathname.replace("/api/v1", "");
    if (route.request().method() !== "GET") mutations.push(path);
    const body =
      path === "/auth/session"
        ? session(["connections.read", "sources.read"])
        : path === "/external-connections"
          ? listing([connection])
          : listing([]);
    return route.fulfill({ json: body });
  });
  await page.goto("/external-connections");
  await expect(page.getByText(connection.name)).toBeVisible();
  await expect(page.getByText(connection.base_url)).toBeVisible();
  await expect(
    page.getByRole("button", { name: "Добавить подключение" }),
  ).toHaveCount(0);
  await expect(
    page.getByRole("button", { name: "Индексы и потоки" }),
  ).toHaveCount(0);
  await expect(page.getByRole("button", { name: "Изменить" })).toHaveCount(0);
  expect(mutations).toEqual([]);
});

test("CA update lists linked sources before sending the raw PEM", async ({
  page,
}) => {
  const pem =
    "-----BEGIN CERTIFICATE-----\nfixture\n-----END CERTIFICATE-----\n";
  const calls: {
    method: string;
    path: string;
    body: string | null;
    contentType?: string;
  }[] = [];
  await page.route("**/api/v1/**", async (route) => {
    const path = new URL(route.request().url()).pathname.replace("/api/v1", "");
    const method = route.request().method();
    if (method !== "GET")
      calls.push({
        method,
        path,
        body: route.request().postData(),
        contentType: route.request().headers()["content-type"],
      });
    const body =
      path === "/auth/session"
        ? session(rights)
        : path === "/external-connections"
          ? listing([connection])
          : path === "/external-sources"
            ? listing([source])
            : path === `/external-connections/${id}` && method === "PATCH"
              ? { ...connection, ca_pending: true }
              : listing([]);
    if (method === "PUT") return route.fulfill({ status: 204, body: "" });
    return route.fulfill({ json: body });
  });
  await page.goto("/external-connections");
  await page
    .getByRole("row")
    .filter({ hasText: connection.name })
    .getByRole("button", { name: "Изменить" })
    .click();
  const edit = page.getByRole("dialog", { name: "Изменить подключение" });
  await edit.locator('input[type="file"]').setInputFiles({
    name: "ca.pem",
    mimeType: "application/x-pem-file",
    buffer: Buffer.from(pem),
  });
  await edit.getByRole("button", { name: "Сохранить" }).click();
  const impact = page.getByRole("dialog", {
    name: "Изменить общее подключение?",
  });
  await expect(impact.getByText(source.name)).toBeVisible();
  expect(calls).toEqual([]);
  await impact.getByRole("button", { name: "Отмена" }).click();
  expect(calls).toEqual([]);
  await edit.getByRole("button", { name: "Сохранить" }).click();
  await impact.getByRole("button", { name: "Изменить" }).click();
  await expect.poll(() => calls.length).toBe(2);
  expect(calls.map((call) => `${call.method} ${call.path}`)).toEqual([
    `PATCH /external-connections/${id}`,
    `PUT /external-connections/${id}/ca`,
  ]);
  expect(calls[1]).toMatchObject({
    body: pem,
    contentType: "application/x-pem-file",
  });
});
