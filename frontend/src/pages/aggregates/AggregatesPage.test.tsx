import { fireEvent } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import { cleanup, render, screen, within } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { runInAction } from "mobx";
import { AppStores } from "../../app/stores/AppStores";
import { StoresProvider } from "../../app/providers/StoresProvider";
import {
  aggregateFixture,
  executionFixture,
} from "../../app/api/aggregateTestData";
import { ListStore } from "../../features/aggregates/ListStore";
import { AggregatesApi } from "../../app/api/aggregates";
import { AggregatesPage } from "./AggregatesPage";

const owned: AppStores[] = [];
afterEach(() => {
  cleanup();
  owned.splice(0).forEach((store) => store.dispose());
});

it.each(["computed", "uncomputed"] as const)(
  "keeps lifecycle and window outcome separate for %s in the aggregate list",
  async (status) => {
    const stores = new AppStores();
    owned.push(stores);
    const item = aggregateFixture({
      last_execution: executionFixture({
        origin: "online",
        window_index: 0,
        calculation_status: status,
        calculation_reason:
          status === "uncomputed" ? "execution_budget_exceeded" : null,
        measured_through:
          status === "uncomputed" ? "finalization" : "before_commit",
      }),
    });
    runInAction(() => {
      stores.session.data = {
        authenticated: true,
        user: { id: "u", username: "u", email: null, display_name: "U" },
        role: "admin",
        permissions: ["aggregates.read"],
        authentication_method: "local",
        csrf_token: "csrf",
      };
      stores.session.state = "authenticated";
      stores.api.request = vi
        .fn()
        .mockResolvedValue({ items: [item], total: 1 });
    });
    render(
      <StoresProvider stores={stores}>
        <MemoryRouter>
          <AggregatesPage />
        </MemoryRouter>
      </StoresProvider>,
    );
    const link = await screen.findByRole("link", { name: item.name });
    const row = within(link.closest("tr")!);
    expect(row.getByText("Активен", { exact: true })).toBeTruthy();
    expect(link.getAttribute("href")).toBe(`/aggregates/${item.id}`);
    if (status === "uncomputed") {
      expect(row.getByText("Последнее окно не рассчитано")).toBeTruthy();
      expect(row.getByText(/исчерпан бюджет времени/)).toBeTruthy();
    } else expect(row.queryByText("Последнее окно не рассчитано")).toBeNull();
  },
);

it("keeps the entity list on its own route and server kind", async () => {
  const stores = new AppStores();
  owned.push(stores);
  const item = aggregateFixture({
    kind: "entity",
    entity_field: "user.name",
    name: "По пользователям",
  });
  const request = vi.fn().mockResolvedValue({ items: [item], total: 1 });
  runInAction(() => {
    stores.session.data = {
      authenticated: true,
      user: { id: "u", username: "u", email: null, display_name: "U" },
      role: "admin",
      permissions: ["aggregates.read", "aggregates.write"],
      authentication_method: "local",
      csrf_token: "csrf",
    };
    stores.session.state = "authenticated";
    stores.api.request = request as typeof stores.api.request;
  });
  render(
    <StoresProvider stores={stores}>
      <MemoryRouter initialEntries={["/aggregates/entities"]}>
        <AggregatesPage />
      </MemoryRouter>
    </StoresProvider>,
  );
  expect(await screen.findByRole("link", { name: item.name })).toBeTruthy();
  fireEvent.click(screen.getByRole("button", { name: /Создать агрегат/ }));
  expect(
    (await screen.findByRole("link", { name: "Сущностный" })).getAttribute(
      "href",
    ),
  ).toBe("/aggregates/new?kind=entity");
  expect(
    request.mock.calls.some(([path]) => String(path).includes("kind=entity")),
  ).toBe(true);
});

it("restores the aggregate page and filters only for the same session", async () => {
  const stores = new AppStores();
  owned.push(stores);
  const api = new AggregatesApi(stores.api);
  const list = vi
    .spyOn(api, "list")
    .mockResolvedValue({ items: [], total: 70 });
  const first = new ListStore(api);
  first.bindScope(stores.api, "admin");
  const filters = { q: "за сутки", kind: "entity", state: "paused" } as const;
  expect(await first.load(50, filters)).toBe(true);
  first.dispose();
  const restored = new ListStore(api);
  restored.bindScope(stores.api, "admin");
  await restored.load();
  expect(list).toHaveBeenLastCalledWith(50, expect.any(AbortSignal), filters);
  restored.dispose();
  const guest = new ListStore(api);
  guest.bindScope(stores.api, "guest");
  await guest.load();
  expect(list).toHaveBeenLastCalledWith(0, expect.any(AbortSignal), { q: "" });
  guest.dispose();
});
