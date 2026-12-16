import { MemoryRouter } from "react-router-dom";
import { afterEach, expect, it, vi } from "vitest";
import {
  act,
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { StoresProvider } from "../../app/providers/StoresProvider";
import { AppStores } from "../../app/stores/AppStores";
import { ApiError } from "../../app/api/client";
import { EventsPage, inputValue } from "./EventsPage";

function renderSearchPage(
  search: (
    call: number,
    options?: RequestInit,
  ) => Promise<unknown> = async () => ({
    items: [],
    has_more: false,
    next_cursor: null,
  }),
) {
  const stores = new AppStores();
  stores.session.data = {
    authenticated: true,
    user: {
      id: "reader",
      username: "reader",
      email: null,
      display_name: "Reader",
    },
    role: "reader",
    permissions: ["events.read", "sources.read"],
    authentication_method: "local",
    csrf_token: "csrf",
  };
  stores.session.state = "authenticated";
  let searchCalls = 0;
  const request = vi.fn(async (path: string, options?: RequestInit) => {
    if (path.startsWith("/sources?"))
      return {
        items: [
          {
            id: "local",
            name: "Synthetic local",
            source_type: "kafka",
            is_enabled: false,
          },
        ],
        total: 1,
        limit: 50,
        offset: 0,
      };
    if (path.startsWith("/external-sources?"))
      return { items: [], total: 0, limit: 50, offset: 0 };
    if (path.includes("/fields"))
      return {
        items: [{ name: "message", type: "text", operators: ["contains"] }],
        total: 1,
        limit: 100,
        offset: 0,
      };
    if (path.endsWith("/search")) return search(++searchCalls, options);
    throw new Error(`Unexpected request ${path}`);
  });
  stores.api.request = request as typeof stores.api.request;
  render(
    <StoresProvider stores={stores}>
      <EventsPage />
    </StoresProvider>,
  );
  return { stores, request, user: userEvent.setup() };
}

async function chooseLocalSource(user: ReturnType<typeof userEvent.setup>) {
  await user.click(await screen.findByRole("combobox", { name: "Источник" }));
  await user.click(await screen.findByText(/Synthetic local/));
  await screen.findByRole("table");
}

async function selectOption(combobox: HTMLElement, label: string | RegExp) {
  fireEvent.mouseDown(combobox);
  fireEvent.click(
    await screen.findByText(label, {
      selector: ".ant-select-item-option-content",
      exact: true,
    }),
  );
}

async function selectLocalFixtureSource() {
  await selectOption(
    await screen.findByRole("combobox", { name: "Источник" }),
    /Synthetic local/,
  );
  return screen.findByRole("table");
}

it("names an own source without exposing the ingestion transport", async () => {
  const { stores } = renderSearchPage();
  fireEvent.mouseDown(
    await screen.findByRole("combobox", { name: "Источник" }),
  );
  expect(
    await screen.findByText("Synthetic local · собственный · выключен"),
  ).not.toBeNull();
  expect(
    screen.getByRole("button", { name: "Ещё собственные источники" }),
  ).not.toBeNull();
  stores.dispose();
});

it("applies a search only after the server responds successfully", async () => {
  const { stores, user, request } = renderSearchPage();
  await chooseLocalSource(user);
  await waitFor(() =>
    expect(
      request.mock.calls.filter(([path]) => path.endsWith("/search")),
    ).toHaveLength(1),
  );
  await user.click(screen.getByRole("button", { name: "Фильтры и поля" }));
  const dialog = screen.getByRole("dialog", { name: "Фильтры и поля" });
  await user.click(within(dialog).getByText("Новые сначала"));
  await user.click(await screen.findByText("Старые сначала", { exact: true }));
  await user.click(within(dialog).getByRole("button", { name: "Искать" }));
  await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  expect(screen.getByText("Порядок: Старые сначала")).not.toBeNull();
  expect(
    request.mock.calls.filter(([path]) => path.endsWith("/search")),
  ).toHaveLength(2);
  stores.dispose();
});

it("keeps the filter draft and previous results after an indexed server rejection", async () => {
  const { stores } = renderSearchPage(async (call, options) => {
    if (call === 1)
      return {
        items: [
          {
            id: "previous",
            source_id: "local",
            source_type: "kafka",
            event_timestamp: "2026-01-01T00:00:00Z",
            fields: { message: "previous result" },
          },
        ],
        has_more: false,
        next_cursor: null,
      };
    expect(JSON.parse(String(options?.body)).filters).toEqual([
      { field: "message", operator: "contains", value: "short" },
    ]);
    throw new ApiError(422, "event_filter_invalid", null, null, { index: 0 });
  });
  const table = await selectLocalFixtureSource();
  await within(table).findByText("previous result");
  fireEvent.click(screen.getByRole("button", { name: "Фильтры и поля" }));
  const dialog = within(
    await screen.findByRole("dialog", { name: "Фильтры и поля" }),
  );
  const addCondition = dialog.getByRole("button", { name: "Добавить условие" });
  await waitFor(() => expect(addCondition).toHaveProperty("disabled", false));
  fireEvent.click(addCondition);
  await selectOption(
    dialog.getByRole("combobox", { name: "Поле условия" }),
    "message",
  );
  await selectOption(
    dialog.getByRole("combobox", { name: "Оператор условия" }),
    "Содержит",
  );
  const value = dialog.getByPlaceholderText("Значение");
  fireEvent.change(value, { target: { value: "short" } });
  fireEvent.click(dialog.getByRole("button", { name: "Искать" }));
  const condition = dialog.getByRole("button", {
    name: "Убрать",
  }).parentElement!;
  expect(
    await within(condition).findByText(/Источник отклонил это условие/),
  ).not.toBeNull();
  expect(value).toHaveProperty("value", "short");
  expect(within(table).getByText("previous result")).not.toBeNull();
  expect(screen.getByText("Условий: 0")).not.toBeNull();
  stores.dispose();
});

it("shows safe operation feedback for a search error without an index", async () => {
  const { stores, user } = renderSearchPage(async (call) => {
    if (call === 1) return { items: [], has_more: false, next_cursor: null };
    throw new ApiError(0, "network_error");
  });
  await chooseLocalSource(user);
  await user.click(screen.getByRole("button", { name: "Фильтры и поля" }));
  const dialog = screen.getByRole("dialog", { name: "Фильтры и поля" });
  await waitFor(() =>
    expect(
      within(dialog).getByRole("button", { name: "Искать" }),
    ).toHaveProperty("disabled", false),
  );
  await user.click(within(dialog).getByRole("button", { name: "Искать" }));
  expect(await within(dialog).findByText(/Поиск не применён/)).not.toBeNull();
  expect(screen.queryByText(/network_error/)).toBeNull();
  stores.dispose();
});

it("keeps the applied search when the filter dialog closes without applying", async () => {
  const { stores, user, request } = renderSearchPage();
  await chooseLocalSource(user);
  const searchCount = request.mock.calls.filter(([path]) =>
    path.endsWith("/search"),
  ).length;
  await user.click(screen.getByRole("button", { name: "Фильтры и поля" }));
  const dialog = screen.getByRole("dialog", { name: "Фильтры и поля" });
  await waitFor(() =>
    expect(
      within(dialog).getByRole("button", { name: "Искать" }),
    ).toHaveProperty("disabled", false),
  );
  await user.click(within(dialog).getByText("Новые сначала"));
  await user.click(await screen.findByText("Старые сначала", { exact: true }));
  await user.click(within(dialog).getByRole("button", { name: "Close" }));
  await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  expect(screen.getByText("Порядок: Новые сначала")).not.toBeNull();
  expect(
    request.mock.calls.filter(([path]) => path.endsWith("/search")),
  ).toHaveLength(searchCount);
  stores.dispose();
});

async function mountDeletionPage(failure?: "network" | "invalid") {
  const stores = new AppStores();
  stores.session.data = {
    authenticated: true,
    user: {
      id: "admin",
      username: "admin",
      email: null,
      display_name: "Admin",
    },
    role: "admin",
    permissions: ["events.read", "events.delete", "sources.read"],
    authentication_method: "local",
    csrf_token: "csrf",
  };
  stores.session.state = "authenticated";
  const mutations: { path: string; method?: string; body: unknown }[] = [];
  const searches: { timestamp_from: string; timestamp_to: string }[] = [];
  const request = vi.fn(async (path: string, options?: RequestInit) => {
    if (path.startsWith("/sources?"))
      return {
        items: [
          {
            id: "local",
            name: "Synthetic local",
            source_type: "kafka",
            is_enabled: false,
          },
        ],
        total: 1,
        limit: 50,
        offset: 0,
      };
    if (path.startsWith("/external-sources?"))
      return { items: [], total: 0, limit: 50, offset: 0 };
    if (path.includes("/fields"))
      return { items: [], total: 0, limit: 100, offset: 0 };
    if (path.endsWith("/search")) {
      const { timestamp_from, timestamp_to } = JSON.parse(
        String(options?.body),
      );
      searches.push({ timestamp_from, timestamp_to });
      return {
        items: [
          {
            id: "opaque-id",
            source_id: "local",
            source_type: "kafka",
            event_timestamp: "2026-01-01T00:00:00Z",
            fields: {},
            normalization_status: "complete",
          },
        ],
        has_more: false,
        next_cursor: null,
      };
    }
    if (
      path === "/events/sources/local/events/opaque-id" ||
      path === "/parsed-logs/actions/delete"
    ) {
      mutations.push({
        path,
        method: options?.method,
        body: options?.body ? JSON.parse(String(options.body)) : undefined,
      });
      if (failure === "network") throw new ApiError(0, "network_error");
      if (failure === "invalid") return {};
      return path === "/parsed-logs/actions/delete"
        ? { deleted_count: 2 }
        : undefined;
    }
    throw new Error(`Unexpected ${path}`);
  });
  stores.api.request = request as typeof stores.api.request;
  render(
    <StoresProvider stores={stores}>
      <EventsPage />
    </StoresProvider>,
  );
  const table = await selectLocalFixtureSource();
  await waitFor(() => expect(searches).toHaveLength(1));
  return { stores, mutations, searches, table };
}

async function openDeletionPanel() {
  fireEvent.click(screen.getByRole("button", { name: "Удаление событий" }));
  return within(
    await screen.findByRole("region", { name: "Область удаления" }),
  );
}

async function confirmDeletion(title: string) {
  const dialog = await screen.findByRole("dialog", { name: title });
  fireEvent.click(within(dialog).getByRole("button", { name: "Удалить" }));
}

it("confirms exact deletion of one event and never sends on cancellation", async () => {
  const { stores, mutations, table } = await mountDeletionPage();
  const remove = await within(table).findByRole("button", { name: "Удалить" });
  fireEvent.click(remove);
  const confirmation = within(
    await screen.findByRole("dialog", { name: "Удалить событие" }),
  );
  expect(mutations).toHaveLength(0);
  fireEvent.click(confirmation.getByRole("button", { name: "Отмена" }));
  await waitFor(() =>
    expect(
      screen.queryByRole("dialog", { name: "Удалить событие" }),
    ).toBeNull(),
  );
  expect(mutations).toHaveLength(0);
  fireEvent.click(remove);
  await confirmDeletion("Удалить событие");
  await waitFor(() =>
    expect(mutations).toEqual([
      {
        path: "/events/sources/local/events/opaque-id",
        method: "DELETE",
        body: undefined,
      },
    ]),
  );
  stores.dispose();
}, 60_000);

it.each(["network", "invalid"] as const)(
  "checks a known archive operation by GET after a %s status response",
  async (failure) => {
    const { stores, table } = await mountDeletionPage();
    const original = stores.api.request.bind(stores.api);
    const requests: { path: string; method?: string }[] = [];
    let statusReads = 0;
    stores.api.request = vi.fn(async (path: string, options?: RequestInit) => {
      if (path === "/events/sources/local/events/opaque-id") {
        requests.push({ path, method: options?.method });
        return {
          operation_id: "operation",
          source_identity: "local",
          status: "pending",
          failure_code: null,
        };
      }
      if (path === "/events/sources/local/deletions/operation") {
        requests.push({ path, method: options?.method });
        statusReads += 1;
        if (statusReads === 1) {
          if (failure === "network") throw new ApiError(0, "network_error");
          return {};
        }
        return {
          operation_id: "operation",
          source_identity: "local",
          status: "completed",
          failure_code: null,
        };
      }
      return original(path, options);
    }) as typeof stores.api.request;
    fireEvent.click(
      await within(table).findByRole("button", { name: "Удалить" }),
    );
    await confirmDeletion("Удалить событие");
    const dialog = within(
      await screen.findByRole("dialog", { name: "Удалить событие" }),
    );
    fireEvent.click(
      await dialog.findByRole("button", { name: "Проверить результат" }),
    );
    expect(await screen.findByText("Событие удалено.")).not.toBeNull();
    expect(requests.filter((item) => item.method === "DELETE")).toHaveLength(1);
    expect(
      requests.filter((item) => item.path.endsWith("/deletions/operation")),
    ).toHaveLength(2);
    stores.dispose();
  },
  60_000,
);

it("requires an explicit retry after a failed archive operation", async () => {
  const { stores, table } = await mountDeletionPage();
  const original = stores.api.request.bind(stores.api);
  const methods: string[] = [];
  let statusReads = 0;
  stores.api.request = vi.fn(async (path: string, options?: RequestInit) => {
    if (path === "/events/sources/local/events/opaque-id") {
      methods.push("DELETE");
      return {
        operation_id: "operation",
        source_identity: "local",
        status: "pending",
        failure_code: null,
      };
    }
    if (path === "/events/sources/local/deletions/operation") {
      methods.push("GET");
      statusReads += 1;
      return {
        operation_id: "operation",
        source_identity: "local",
        status: statusReads === 1 ? "failed" : "completed",
        failure_code: statusReads === 1 ? "archive_file_missing" : null,
      };
    }
    return original(path, options);
  }) as typeof stores.api.request;
  fireEvent.click(
    await within(table).findByRole("button", { name: "Удалить" }),
  );
  await confirmDeletion("Удалить событие");
  const dialog = within(
    await screen.findByRole("dialog", { name: "Удалить событие" }),
  );
  const retry = await dialog.findByRole("button", {
    name: "Повторить удаление",
  });
  expect(methods).toEqual(["DELETE", "GET"]);
  fireEvent.click(retry);
  expect(await screen.findByText("Событие удалено.")).not.toBeNull();
  expect(methods).toEqual(["DELETE", "GET", "DELETE", "GET"]);
  stores.dispose();
}, 60_000);

it.each([
  {
    scope: "whole source",
    action: "Удалить события источника",
    title: "Удалить источник целиком",
    source: true,
    period: false,
  },
  {
    scope: "source period",
    action: "Удалить источник за период",
    title: "Удалить события за период",
    source: true,
    period: true,
  },
  {
    scope: "all local in period",
    action: "Удалить все локальные за период",
    title: "Удалить события за период",
    source: false,
    period: true,
  },
])(
  "confirms exact deletion of $scope",
  async ({ action, title, source, period }) => {
    const { stores, mutations, searches } = await mountDeletionPage();
    const panel = await openDeletionPanel();
    if (period) {
      fireEvent.click(
        panel.getByRole("button", { name: "Взять период применённого поиска" }),
      );
    }
    const expected = {
      ...(source ? { source_id: "local" } : {}),
      ...(period ? searches[0] : {}),
    };
    fireEvent.click(panel.getByRole("button", { name: action }));
    await confirmDeletion(title);
    expect(await screen.findByText("Удалено событий: 2.")).not.toBeNull();
    expect(mutations).toEqual([
      { path: "/parsed-logs/actions/delete", method: "POST", body: expected },
    ]);
    stores.dispose();
  },
  60_000,
);

it.each(["network", "invalid"] as const)(
  "keeps deletion fenced after a %s response until an explicit read",
  async (failure) => {
    const { stores, mutations, searches } = await mountDeletionPage(failure);
    const name = "Удалить события источника";
    const panel = await openDeletionPanel();
    fireEvent.click(panel.getByRole("button", { name }));
    await confirmDeletion("Удалить источник целиком");
    const feedback = await screen.findByText("Результат удаления неизвестен");
    await waitFor(() =>
      expect(
        screen.queryByRole("dialog", { name: "Удалить источник целиком" }),
      ).toBeNull(),
    );
    const opened = await openDeletionPanel();
    const remove = opened.getByRole("button", { name });
    expect(remove).toHaveProperty("disabled", true);
    expect(mutations).toEqual([
      {
        path: "/parsed-logs/actions/delete",
        method: "POST",
        body: { source_id: "local" },
      },
    ]);
    const previousReads = searches.length;
    const alert = feedback.closest<HTMLElement>('[role="alert"]')!;
    fireEvent.click(
      within(alert).getByRole("button", { name: "Обновить события" }),
    );
    await waitFor(() => expect(remove).toHaveProperty("disabled", false));
    expect(searches).toHaveLength(previousReads + 1);
    expect(mutations).toHaveLength(1);
    stores.dispose();
  },
  60_000,
);

it("validates numeric precision, list limits and external date formats", () => {
  const integer = { name: "event.code", type: "long", operators: ["eq", "in"] };
  expect(inputValue("12", integer, "eq")).toBe(12);
  expect(() => inputValue("1.5", integer, "eq")).toThrow();
  expect(() => inputValue("9007199254740993", integer, "eq")).toThrow();
  expect(() => inputValue("nonsense", integer, "eq")).toThrow();
  expect(() =>
    inputValue(
      Array.from({ length: 21 }, (_, i) => String(i)).join(","),
      integer,
      "in",
    ),
  ).toThrow();
  const date = {
    name: "event.created",
    type: "date",
    operators: ["eq"],
    date_formats: ["epoch_millis"],
  };
  expect(inputValue("2026-01-01T00:00", date, "eq")).toBe(
    new Date("2026-01-01T00:00").getTime(),
  );
  expect(() =>
    inputValue(
      "2026-01-01T00:00",
      { ...date, date_formats: ["basic_date"] },
      "eq",
    ),
  ).toThrow();
});

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

it("lets a reader inspect a disabled local source without delete actions", async () => {
  const stores = new AppStores();
  stores.session.data = {
    authenticated: true,
    user: {
      id: "reader",
      username: "reader",
      email: null,
      display_name: "Reader",
    },
    role: "guest",
    permissions: ["events.read", "sources.read"],
    authentication_method: "local",
    csrf_token: "csrf",
  };
  stores.session.state = "authenticated";
  const source = {
    id: "local",
    source_type: "kafka",
    name: "Synthetic local",
    is_enabled: false,
  };
  const external = {
    id: "external",
    source_type: "external",
    name: "Synthetic external",
    is_enabled: false,
  };
  const longMessage = "Длинное значение ".repeat(12);
  const request = vi.fn((path: string) => {
    if (path.startsWith("/sources?"))
      return Promise.resolve({
        items: [source],
        total: 1,
        limit: 50,
        offset: 0,
      });
    if (path.startsWith("/external-sources?"))
      return Promise.resolve({
        items: [external],
        total: 1,
        limit: 50,
        offset: 0,
      });
    if (path.includes("/fields"))
      return Promise.resolve({
        items: [
          { name: "message", type: "text", operators: ["eq", "contains"] },
        ],
        total: 1,
        limit: 100,
        offset: 0,
      });
    if (path.endsWith("/events/opaque"))
      return Promise.resolve({
        id: "opaque",
        source_id: "local",
        source_type: "kafka",
        event_timestamp: null,
        fields: { message: longMessage },
        details: {
          raw: longMessage,
          metadata: { backend_processed_at: "2026-10-12T10:05:00Z" },
        },
      });
    if (path.endsWith("/search"))
      return Promise.resolve({
        items: [
          {
            id: "opaque",
            source_id: "local",
            source_type: "kafka",
            event_timestamp: "2026-10-12T10:00:00Z",
            fields: { message: longMessage },
            normalization_status: "partial",
          },
        ],
        has_more: false,
        next_cursor: null,
      });
    return Promise.reject(new Error(`Unexpected request ${path}`));
  });
  stores.api.request = request as typeof stores.api.request;
  render(
    <StoresProvider stores={stores}>
      <EventsPage />
    </StoresProvider>,
  );
  const user = userEvent.setup();
  await user.click(await screen.findByRole("combobox", { name: "Источник" }));
  expect(await screen.findByText(/Synthetic local/)).not.toBeNull();
  expect(screen.queryByText(/Synthetic external/)).toBeNull();
  await user.click(screen.getByText(/Synthetic local/));
  const table = await screen.findByRole("table");
  expect(within(table).getByText(/Длинное значение/)).not.toBeNull();
  expect(within(table).getByText("partial")).not.toBeNull();
  expect(screen.queryByRole("button", { name: /Удалить/ })).toBeNull();
  expect(
    within(table).getByRole("button", { name: "Развернуть" }),
  ).not.toBeNull();
  await user.click(within(table).getByRole("button", { name: "Развернуть" }));
  expect(
    within(table).getByRole("button", { name: "Свернуть" }),
  ).not.toBeNull();
  const searches = request.mock.calls.filter(([path]) =>
    path.endsWith("/search"),
  ).length;
  await user.click(screen.getByRole("button", { name: "Фильтры и поля" }));
  expect(screen.getByRole("dialog", { name: "Фильтры и поля" })).not.toBeNull();
  await user.click(
    within(screen.getByRole("dialog", { name: "Фильтры и поля" })).getByRole(
      "button",
      { name: "Close" },
    ),
  );
  await waitFor(() =>
    expect(screen.queryByRole("dialog", { name: "Фильтры и поля" })).toBeNull(),
  );
  expect(
    request.mock.calls.filter(([path]) => path.endsWith("/search")),
  ).toHaveLength(searches);
  await user.click(within(table).getByRole("button", { name: "Открыть" }));
  const card = await screen.findByRole("dialog", { name: "Событие" });
  expect(within(card).getByText("Исходная запись")).not.toBeNull();
  expect(within(card).getByText("Время события неизвестно")).not.toBeNull();
  expect(within(card).getByText(/Время обработки:/)).not.toBeNull();
  expect(within(card).queryByText(/Исходное время \/ UTC:/)).toBeNull();
  expect(
    within(card).getAllByRole("button", { name: "Развернуть" }).length,
  ).toBeGreaterThan(0);
  await user.click(within(card).getByRole("button", { name: "Close" }));
  await waitFor(() =>
    expect(screen.queryByRole("dialog", { name: "Событие" })).toBeNull(),
  );
  await waitFor(() =>
    expect(request.mock.calls.some(([path]) => path.endsWith("/search"))).toBe(
      true,
    ),
  );
  stores.dispose();
});

function renderPinnedSearch(
  statistics: (signal?: AbortSignal | null) => Promise<unknown>,
  search: () => Promise<unknown>,
  canRead = true,
) {
  const stores = new AppStores();
  stores.session.accept(
    {
      authenticated: true,
      user: {
        id: "reader",
        username: "reader",
        email: null,
        display_name: "Reader",
      },
      role: "reader",
      permissions: [
        "events.read",
        "sources.read",
        ...(canRead ? ["findings.read"] : []),
      ],
      authentication_method: "local",
      csrf_token: "synthetic",
    },
    0,
  );
  const sourceId = "00000000-0000-4000-8000-000000000022";
  const findingId = "00000000-0000-4000-8000-000000000023";
  const finding = {
    sourceId,
    findingId,
    from: "2026-01-01T00:00:00Z",
    to: "2026-01-01T00:01:00Z",
  };
  const request = vi
    .spyOn(stores.api, "request")
    .mockImplementation(async (path, options) => {
      if (path === "/sources/" + sourceId)
        return {
          id: sourceId,
          source_type: "kafka",
          name: "Synthetic",
        } as never;
      if (path.includes("/fields")) return { items: [], total: 0 } as never;
      if (path === "/findings/" + findingId)
        return {
          kind: "entity",
          entity_field: "user.name",
          entity_value_type: "string",
          entity_value_json: '"42"',
          event_count: 2,
        } as never;
      if (path === "/findings/" + findingId + "/statistics")
        return statistics(options?.signal);
      if (path.endsWith("/search")) return search();
      throw new Error("Unexpected request " + path);
    });
  const result = render(
    <StoresProvider stores={stores}>
      <MemoryRouter>
        <EventsPage finding={finding} />
      </MemoryRouter>
    </StoresProvider>,
  );

  return { stores, request, result };
}

it.each([
  ["complete", "Состав подтверждён полностью · 2"],
  ["partial", "Подтверждена часть событий · 1 из 2"],
  ["unavailable", "Состав недоступен или его нельзя подтвердить."],
  ["error", "Не удалось загрузить события"],
] as const)(
  "distinguishes %s from a source range deletion in a pinned entity search",
  async (status, description) => {
    const { stores, request, result } = renderPinnedSearch(
      async () => ({
        status,
        count: status === "complete" ? 2 : status === "partial" ? 1 : null,
        deleted: true,
      }),
      async () => {
        if (status === "error") throw new ApiError(503, "service_unavailable");
        return {
          items: [],
          history_deleted: true,
          has_more: false,
          next_cursor: null,
        };
      },
    );
    try {
      expect(await screen.findByText(/user.name = 42 \(string\)/)).toBeTruthy();
      await waitFor(() =>
        expect(result.container.textContent).toContain(description),
      );
      expect(
        result.container.textContent?.includes(
          "В диапазоне источника удалялись события",
        ),
      ).toBe(status !== "error");
      expect(
        request.mock.calls.some(([path]) => path.endsWith("/statistics")),
      ).toBe(status !== "error");
    } finally {
      result.unmount();
      stores.dispose();
    }
  },
);

async function repeatSearch(narrow = false) {
  fireEvent.click(screen.getByRole("button", { name: "Фильтры и поля" }));
  const dialog = within(
    await screen.findByRole("dialog", { name: "Фильтры и поля" }),
  );
  if (narrow)
    fireEvent.change(dialog.getByLabelText(/^До \(исключительно/), {
      target: {
        value: new Date("2026-01-01T00:00:30Z")
          .toLocaleString("sv-SE")
          .replace(" ", "T"),
      },
    });
  fireEvent.click(dialog.getByRole("button", { name: "Искать" }));
  await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
}

const complete = { status: "complete", count: 2 };
const partial = { status: "partial", count: 1, deleted: true };
const emptyResults = { items: [], has_more: false, next_cursor: null };

it("checks the whole finding after narrowing, a neighbour deletion and a participant deletion", async () => {
  const stats = vi
    .fn()
    .mockResolvedValueOnce(complete)
    .mockResolvedValueOnce(complete)
    .mockResolvedValue(partial);
  const search = vi
    .fn()
    .mockResolvedValueOnce(emptyResults)
    .mockResolvedValue({ ...emptyResults, history_deleted: true });
  const { stores, request } = renderPinnedSearch(stats, search);
  try {
    expect(
      await screen.findByText(/Состав подтверждён полностью · 2/),
    ).toBeTruthy();
    await repeatSearch(true);
    expect(stats).toHaveBeenCalledTimes(2);
    expect(
      screen.getByText(/В диапазоне источника удалялись события/),
    ).toBeTruthy();
    expect(screen.getByText(/Состав подтверждён полностью · 2/)).toBeTruthy();
    await repeatSearch();
    expect(
      await screen.findByText(/Подтверждена часть событий · 1 из 2/),
    ).toBeTruthy();
    expect(screen.queryByText(/Состав подтверждён полностью/)).toBeNull();
    expect(stats).toHaveBeenCalledTimes(3);
    const searches = request.mock.calls.filter(([path]) =>
      path.endsWith("/search"),
    );
    expect(searches).toHaveLength(3);
    expect(searches[1][1]?.body).not.toEqual(searches[0][1]?.body);
    expect(searches[2][1]?.body).toEqual(searches[1][1]?.body);
  } finally {
    stores.dispose();
  }
});

it("discards late membership, hides stale totals on loading and error and retries only statistics", async () => {
  let finish!: () => void;
  const late = new Promise((resolve) => {
    finish = () => resolve(complete);
  });
  const stats = vi
    .fn()
    .mockResolvedValueOnce(complete)
    .mockReturnValueOnce(late)
    .mockRejectedValueOnce(new ApiError(503, "service_unavailable"))
    .mockResolvedValueOnce(partial);
  const search = vi.fn().mockImplementation(async () => ({ ...emptyResults }));
  const { stores } = renderPinnedSearch(stats, search);
  try {
    await screen.findByText(/Состав подтверждён полностью/);
    await repeatSearch();
    expect(screen.getByText("Проверяем состав находки…")).toBeTruthy();
    expect(screen.queryByText(/Состав подтверждён полностью/)).toBeNull();
    await repeatSearch();
    expect(stats.mock.calls[1][0].aborted).toBe(true);
    expect(screen.queryByText(/Состав подтверждён полностью/)).toBeNull();
    fireEvent.click(await screen.findByRole("button", { name: "Повторить" }));
    await screen.findByText(/Подтверждена часть событий · 1 из 2/);
    await act(async () => finish());
    expect(stats).toHaveBeenCalledTimes(4);
    expect(search).toHaveBeenCalledTimes(3);
    expect(
      screen.getByText(/Подтверждена часть событий · 1 из 2/),
    ).toBeTruthy();
    expect(screen.queryByText(/Состав подтверждён полностью/)).toBeNull();
  } finally {
    stores.dispose();
  }
});

it("never loads finding details or membership without findings.read", async () => {
  const stats = vi.fn();
  const search = vi.fn().mockResolvedValue(emptyResults);
  const { stores, request } = renderPinnedSearch(stats, search, false);
  try {
    await waitFor(() => expect(search).toHaveBeenCalledTimes(1));
    await repeatSearch();
    expect(search).toHaveBeenCalledTimes(2);
    expect(stats).not.toHaveBeenCalled();
    expect(
      request.mock.calls.some(([path]) => path.startsWith("/findings/")),
    ).toBe(false);
  } finally {
    stores.dispose();
  }
});
