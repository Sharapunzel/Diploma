import {
  act,
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import { MemoryRouter } from "react-router-dom";
import { AppStores } from "../../app/stores/AppStores";
import { StoresProvider } from "../../app/providers/StoresProvider";
import { ApiError } from "../../app/api/client";
import { fixture, id } from "../../features/detectors/testData";
import { DetectorsPage } from "./DetectorsPage";

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});
it("edits filter drafts locally, retains failed drafts, applies at offset zero and resets explicitly", async () => {
  const stores = new AppStores();
  stores.session.accept(
    {
      authenticated: true,
      user: { id, username: "admin", email: null, display_name: "Admin" },
      role: "admin",
      permissions: ["detectors.read", "detectors.write"],
      authentication_method: "local",
      csrf_token: "synthetic",
    },
    0,
  );
  const queries: URLSearchParams[] = [];
  let fail = true;
  vi.spyOn(stores.api, "request").mockImplementation(async (path) => {
    const query = new URL(path, "https://example.test").searchParams;
    queries.push(query);
    if (query.get("aggregate_id") && fail)
      throw new ApiError(503, "http_error");
    return {
      items: [
        {
          ...fixture(),
          name: query.has("aggregate_id")
            ? "Отфильтрованный детектор"
            : "Начальный детектор",
        },
      ],
      total: 1,
      limit: 25,
      offset: Number(query.get("offset")),
    } as never;
  });
  try {
    const { container } = render(
      <StoresProvider stores={stores}>
        <MemoryRouter>
          <DetectorsPage />
        </MemoryRouter>
      </StoresProvider>,
    );
    const page = within(container);
    const toolbar = page
      .getByText("Создать детектор")
      .closest("button")!.parentElement!;
    const filters = within(toolbar).getByRole("button", { name: "Фильтры" });
    const list = within(page.getByLabelText("Список детекторов"));
    async function openFilters() {
      fireEvent.click(filters);
      return within(
        await screen.findByRole("dialog", { name: "Фильтры детекторов" }),
      );
    }
    await list.findByRole("link", { name: "Начальный детектор" });
    let dialog = await openFilters();
    fireEvent.change(dialog.getByRole("textbox", { name: "UUID агрегата" }), {
      target: { value: id },
    });
    fireEvent.click(dialog.getByRole("button", { name: "Отмена" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(queries).toHaveLength(1);
    expect(stores.detectors.list.aggregate).toBe("");
    dialog = await openFilters();
    const draft = dialog.getByRole<HTMLInputElement>("textbox", {
      name: "UUID агрегата",
    });
    const apply = dialog.getByRole<HTMLButtonElement>("button", {
      name: "Применить",
    });
    expect(draft.value).toBe("");
    fireEvent.change(draft, { target: { value: id } });
    await act(async () => {
      fireEvent.click(apply);
    });
    await waitFor(() =>
      expect(stores.detectors.list.error).toBeInstanceOf(ApiError),
    );
    expect(list.queryByRole("link", { name: "Начальный детектор" })).toBeNull();
    expect(
      screen
        .getByRole("dialog", { name: "Фильтры детекторов" })
        .contains(draft),
    ).toBe(true);
    expect(draft.value).toBe(id);
    expect(stores.detectors.list.aggregate).toBe("");
    fail = false;
    await waitFor(() => expect(apply.disabled).toBe(false));
    await act(async () => {
      fireEvent.click(apply);
    });
    await list.findByRole("link", { name: "Отфильтрованный детектор" });
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(queries.at(-1)?.get("offset")).toBe("0");
    expect(stores.detectors.list.aggregate).toBe(id);
    dialog = await openFilters();
    fireEvent.click(dialog.getByRole("button", { name: "Сбросить" }));
    expect(stores.detectors.list.aggregate).toBe(id);
    expect(queries).toHaveLength(3);
    await act(async () => {
      fireEvent.click(dialog.getByRole("button", { name: "Применить" }));
    });
    await list.findByRole("link", { name: "Начальный детектор" });
    expect(queries.at(-1)?.has("aggregate_id")).toBe(false);
  } finally {
    stores.dispose();
  }
});
