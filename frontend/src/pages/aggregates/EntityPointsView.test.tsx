import { afterEach, expect, it, vi } from "vitest";
import {
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
} from "@testing-library/react";
import { runInAction } from "mobx";
import type { EntitySeriesWindow } from "../../app/api/aggregates";
import {
  aggregateFixture,
  aggregateId,
  pointFixture,
} from "../../app/api/aggregateTestData";
import { AppStores } from "../../app/stores/AppStores";
import { StoresProvider } from "../../app/providers/StoresProvider";
import { EntityPointsView } from "./EntityPointsView";

const entityKey = "a".repeat(64);
const storesToDispose: AppStores[] = [];
afterEach(() => {
  cleanup();
  storesToDispose.splice(0).forEach((store) => store.dispose());
});

function windowRow(
  index: number,
  state: EntitySeriesWindow["state"],
): EntitySeriesWindow {
  const start = `2026-01-01T00:${String(index).padStart(2, "0")}:00Z`;
  const end = `2026-01-01T00:${String(index + 1).padStart(2, "0")}:00Z`;
  const pointId = `00000000-0000-4000-8000-${String(index + 10).padStart(12, "0")}`;
  return {
    closure_id: `00000000-0000-4000-8000-${String(index + 20).padStart(12, "0")}`,
    point_id: state === "computed" || state === "cleared" ? pointId : null,
    aggregate_id: aggregateId,
    entity_key: entityKey,
    window_index: index,
    start_utc: start,
    end_utc: end,
    origin: "online",
    state,
    calculation_reason:
      state === "uncomputed" ? "execution_budget_exceeded" : null,
    completeness: state === "uncomputed" ? null : "complete",
    completeness_reason: null,
    cleared_at: state === "cleared" ? end : null,
    clear_reason: state === "cleared" ? "manual" : null,
    point:
      state === "computed"
        ? {
            ...pointFixture({
              id: pointId,
              window_index: index,
              start_utc: start,
              end_utc: end,
            }),
            entity_key: entityKey,
            entity_field: "user.name",
            value_type: "string",
            value_json: '"alice"',
          }
        : null,
  };
}

function setup(rows: EntitySeriesWindow[], firstFailure = false) {
  const stores = new AppStores();
  storesToDispose.push(stores);
  const request = vi.fn(async (path: string) => {
    const url = new URL(path, "https://test.invalid");
    const offset = Number(url.searchParams.get("offset"));
    const limit = Number(url.searchParams.get("limit"));
    const visible = url.searchParams.has("hide_absent")
      ? rows.filter(
          (row) =>
            row.state !== "absent" ||
            !["complete", "interrupted"].includes(row.completeness ?? ""),
        )
      : rows;
    return {
      items: visible.slice(offset, offset + limit),
      total: visible.length,
    };
  });
  if (firstFailure)
    request.mockRejectedValueOnce(new Error("synthetic read failure"));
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
    stores.api.request = request as typeof stores.api.request;
  });
  const aggregate = aggregateFixture({
    kind: "entity",
    entity_field: "user.name",
  });
  const draw = (
    refresh: number,
    clearedVersion: number,
    clearVersion: number,
  ) => (
    <StoresProvider stores={stores}>
      <EntityPointsView
        aggregate={aggregate}
        entityKey={entityKey}
        zone="UTC"
        refresh={refresh}
        clearedVersion={clearedVersion}
        clearVersion={clearVersion}
        historicalPoint={null}
      />
    </StoresProvider>
  );
  const view = render(draw(0, 0, 0));
  return {
    request,
    rerender: (refresh: number, clearedVersion = 0, clearVersion = 0) =>
      view.rerender(draw(refresh, clearedVersion, clearVersion)),
  };
}

it("does not present a failed first read as an empty history and confirms emptiness only after retry", async () => {
  const { request } = setup([], true);
  await screen.findByText("Не удалось выполнить запрос.");
  expect(screen.queryByText("Закрытых окон на этой странице нет.")).toBeNull();
  expect(
    screen.queryByText(/Показаны только окна загруженной страницы/),
  ).toBeNull();
  expect(screen.queryByLabelText("Таблица точек")).toBeNull();
  fireEvent.click(screen.getByRole("button", { name: /Повторить/ }));
  await screen.findByText("Закрытых окон на этой странице нет.");
  expect(request).toHaveBeenLastCalledWith(
    `/aggregates/${aggregateId}/points?limit=3&offset=0&entity_key=${entityKey}&hide_absent=true`,
    expect.anything(),
  );
});

it("removes a confirmed-cleared page before a failed replacement read", async () => {
  const { request, rerender } = setup([windowRow(0, "computed")]);
  await screen.findByRole("button", { name: "Выбрать окно 0" });
  request.mockRejectedValueOnce(new Error("replacement failure"));
  rerender(0, 1, 1);
  await screen.findByText("Не удалось выполнить запрос.");
  expect(screen.queryByRole("button", { name: "Выбрать окно 0" })).toBeNull();
  expect(screen.queryByText("Закрытых окон на этой странице нет.")).toBeNull();
  expect(screen.queryByLabelText("Таблица точек")).toBeNull();
});

it("labels old rows during failed page and refresh reads, then retries the requested page", async () => {
  const rows = [
    windowRow(0, "computed"),
    windowRow(1, "cleared"),
    windowRow(2, "absent"),
    windowRow(3, "uncomputed"),
  ];
  const { request, rerender } = setup(rows);
  await screen.findByRole("button", { name: "Выбрать окно 0" });
  const checkbox = screen.getByRole<HTMLInputElement>("checkbox", {
    name: "Скрыть пустые окна",
  });
  expect(checkbox.checked).toBe(true);
  expect(
    screen.queryByText("Сущность отсутствовала в закрытом окне"),
  ).toBeNull();
  const table = screen.getByLabelText("Таблица точек");
  fireEvent.click(checkbox);
  expect(screen.getByLabelText("Таблица точек")).toBe(table);
  await screen.findByText("Сущность отсутствовала в закрытом окне");
  expect(screen.getByRole("checkbox")).toBe(checkbox);
  expect(screen.getByLabelText("Таблица точек")).toBe(table);
  expect(screen.getByText("Точка рассчитана")).toBeTruthy();
  expect(screen.getByText("Точка этой сущности очищена")).toBeTruthy();
  expect(
    screen.getByText("Сущность отсутствовала в закрытом окне"),
  ).toBeTruthy();

  request.mockRejectedValueOnce(new Error("page failure"));
  fireEvent.click(screen.getByTitle("2"));
  await waitFor(() =>
    expect(
      screen
        .getAllByRole("status")
        .some((item) =>
          item.textContent?.includes(
            "Запрошенную страницу не удалось загрузить.",
          ),
        ),
    ).toBe(true),
  );
  expect(screen.getByText("Окна 1–3 из 4.")).toBeTruthy();
  expect(screen.queryByRole("button", { name: "Выбрать окно 3" })).toBeNull();
  expect(screen.getByRole("button", { name: "Выбрать окно 0" })).toBeTruthy();
  fireEvent.click(screen.getByRole("button", { name: /Повторить/ }));
  await screen.findByRole("button", { name: "Выбрать окно 3" });
  expect(screen.getByText("Окно не рассчитано")).toBeTruthy();
  expect(request).toHaveBeenLastCalledWith(
    `/aggregates/${aggregateId}/points?limit=3&offset=3&entity_key=${entityKey}`,
    expect.anything(),
  );

  request.mockRejectedValueOnce(new Error("refresh failure"));
  rerender(1);
  await waitFor(() =>
    expect(
      screen
        .getAllByRole("status")
        .some((item) =>
          item.textContent?.includes(
            "Запрошенную страницу не удалось загрузить.",
          ),
        ),
    ).toBe(true),
  );
  expect(screen.getByRole("button", { name: "Выбрать окно 3" })).toBeTruthy();
  expect(screen.queryByText("Закрытых окон на этой странице нет.")).toBeNull();
  await waitFor(() =>
    expect(request).toHaveBeenLastCalledWith(
      `/aggregates/${aggregateId}/points?limit=3&offset=3&entity_key=${entityKey}`,
      expect.anything(),
    ),
  );
});
