import { afterEach, expect, it, vi } from "vitest";
import {
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
} from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { StoresProvider } from "../../app/providers/StoresProvider";
import { AppStores } from "../../app/stores/AppStores";
import { ApiError } from "../../app/api/client";
import { SourceDeletion } from "./SourceDeletion";

const preview = {
  source_identity: "source-1",
  event_from: "2026-12-01T10:00:00.000Z",
  event_to: "2026-12-01T11:00:00.000Z",
  selection_sha256: "a".repeat(64),
  event_count: 3,
  hot_count: 2,
  archive_only_count: 1,
  duplicate_count: 0,
  hot_bytes: 20,
  archive_uncompressed_bytes: 10,
  affected_parts: 1,
  actual_first: null,
  actual_last: null,
  estimated_freed_file_bytes: 8,
};

afterEach(() => {
  cleanup();
  sessionStorage.clear();
  vi.restoreAllMocks();
});

function mount(
  request: AppStores["api"]["request"],
  permissions = ["events.delete"],
) {
  const stores = new AppStores();
  stores.session.accept(
    {
      authenticated: true,
      user: {
        id: "1",
        username: "operator",
        email: null,
        display_name: "Operator",
      },
      role: "custom",
      permissions,
      authentication_method: "local",
      csrf_token: "csrf",
    },
    stores.session.version,
  );
  vi.spyOn(stores.api, "request").mockImplementation(request);
  return render(
    <StoresProvider stores={stores}>
      <SourceDeletion sourceId="source-1" sourceName="Журнал" />
    </StoresProvider>,
  );
}

async function selectRange() {
  fireEvent.change(screen.getByLabelText("От"), {
    target: { value: "2026-12-01T10:00" },
  });
  fireEvent.change(screen.getByLabelText("До (не включая)"), {
    target: { value: "2026-12-01T11:00" },
  });
  await userEvent.click(
    screen.getByRole("button", { name: "Показать состав" }),
  );
  await screen.findByText("Выбрано 3 событий");
}

it("keeps preview invalid after the range changes and never confirms a cancelled deletion", async () => {
  const request = vi.fn(async () => preview) as AppStores["api"]["request"];
  mount(request);
  await selectRange();
  await userEvent.click(
    screen.getByRole("button", { name: "Подтвердить удаление" }),
  );
  await userEvent.click(screen.getByRole("button", { name: "Отмена" }));
  expect(request).toHaveBeenCalledTimes(1);
  fireEvent.change(screen.getByLabelText("До (не включая)"), {
    target: { value: "2026-12-01T12:00" },
  });
  expect(
    screen.queryByRole("button", { name: "Подтвердить удаление" }),
  ).toBeNull();
});

it("retries an uncertain confirmation with the same idempotency key and restores status", async () => {
  const requests: { path: string; key: string | null }[] = [];
  let confirms = 0;
  const request = vi.fn(async (path: string, options?: RequestInit) => {
    requests.push({
      path,
      key: new Headers(options?.headers).get("Idempotency-Key"),
    });
    if (path.endsWith("/preview")) return preview;
    if (path.endsWith("/deletions")) {
      confirms += 1;
      if (confirms === 1) throw new ApiError(0, "network_error");
      return {
        operation_id: "operation-1",
        status: "pending",
        selected_count: 3,
        deleted_hot_count: 0,
        freed_file_bytes: 0,
        failure_code: null,
      };
    }
    return {
      operation_id: "operation-1",
      status: "completed",
      selected_count: 3,
      deleted_hot_count: 2,
      freed_file_bytes: 8,
      failure_code: null,
    };
  }) as AppStores["api"]["request"];
  const view = mount(request);
  await selectRange();
  await userEvent.click(
    screen.getByRole("button", { name: "Подтвердить удаление" }),
  );
  await userEvent.click(
    screen.getByRole("button", { name: "Удалить события" }),
  );
  await screen.findByText("Исход подтверждения неизвестен");
  await waitFor(() =>
    expect(
      (
        screen.getByRole("button", {
          name: "Повторить с тем же ключом",
        }) as HTMLButtonElement
      ).disabled,
    ).toBe(false),
  );
  expect(
    sessionStorage.getItem("diploma:deletion-pending:source-1"),
  ).toBeTruthy();
  view.unmount();
  const restored = mount(request);
  expect(
    (
      screen.getByRole("button", {
        name: "Показать состав",
      }) as HTMLButtonElement
    ).disabled,
  ).toBe(true);
  await userEvent.click(
    screen.getByRole("button", { name: "Повторить с тем же ключом" }),
  );
  await waitFor(() =>
    expect(sessionStorage.getItem("diploma:deletion:source-1")).toBe(
      "operation-1",
    ),
  );
  const confirmsSent = requests.filter((item) =>
    item.path.endsWith("/deletions"),
  );
  expect(confirmsSent).toHaveLength(2);
  expect(confirmsSent[0].key).toBeTruthy();
  expect(confirmsSent[1].key).toBe(confirmsSent[0].key);
  expect(
    sessionStorage.getItem("diploma:deletion-pending:source-1"),
  ).toBeNull();
  restored.unmount();
  mount(request);
  await screen.findByText(/Статус: Завершено/);
  expect(
    requests.some((item) => item.path.endsWith("/deletions/operation-1")),
  ).toBe(true);
});

it("requires a fresh preview when the selected archive composition changes", async () => {
  const request = vi.fn(async (path: string) => {
    if (path.endsWith("/preview")) return preview;
    throw new ApiError(409, "selection_changed");
  }) as AppStores["api"]["request"];
  mount(request);
  await selectRange();
  await userEvent.click(
    screen.getByRole("button", { name: "Подтвердить удаление" }),
  );
  await userEvent.click(
    screen.getByRole("button", { name: "Удалить события" }),
  );
  await waitFor(() =>
    expect(
      screen.queryByRole("button", { name: "Подтвердить удаление" }),
    ).toBeNull(),
  );
  expect(sessionStorage.getItem("diploma:deletion:source-1")).toBeNull();
  expect(request).toHaveBeenCalledTimes(2);
});

it("does not expose deletion controls without events.delete", () => {
  const request = vi.fn() as AppStores["api"]["request"];
  mount(request, ["events.read"]);
  expect(
    screen.queryByRole("heading", { name: "Ручное удаление событий" }),
  ).toBeNull();
  expect(request).not.toHaveBeenCalled();
});
