import { afterEach, expect, it, vi } from "vitest";
import {
  cleanup,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { runInAction } from "mobx";
import {
  DiagnosticsApi,
  type ProcessingError,
} from "../../app/api/diagnostics";
import { StoresProvider } from "../../app/providers/StoresProvider";
import { AppStores } from "../../app/stores/AppStores";
import { SourceErrorsDialog } from "./SourceErrorsDialog";

const sourceId = "00000000-0000-4000-8000-000000000101";
const now = "2026-12-09T12:00:00Z";
const failure: ProcessingError = {
  id: "00000000-0000-4000-8000-000000000102",
  source_id: sourceId,
  connection_id: null,
  normalizer_id: null,
  stage: "normalization",
  diagnostics: [
    { code: "optional_mapping_missing" },
    { code: "conversion_failed" },
    { code: "required_mapping_missing" },
  ],
  source_name: "Источник",
  connection_name: "Соединение",
  normalizer_name: "Правило",
  normalizer_version: 1,
  kafka_topic: "test-topic",
  kafka_partition: 0,
  kafka_offset: 1,
  fluent_bit_collected_at: now,
  backend_received_at: now,
  backend_processed_at: now,
};

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

it("explains the required failure after an optional warning and filters by its code", async () => {
  const errors = vi
    .spyOn(DiagnosticsApi.prototype, "errors")
    .mockImplementation(async (filters) => ({
      items: filters.reason === "no_variant_matched" ? [] : [failure],
      total: filters.reason === "no_variant_matched" ? 0 : 1,
      limit: 20,
      offset: filters.offset,
    }));
  const stores = new AppStores();
  runInAction(() => {
    stores.session.data = {
      authenticated: true,
      user: {
        id: "user",
        username: "admin",
        display_name: "Admin",
        email: null,
      },
      role: "admin",
      permissions: ["events.read"],
      authentication_method: "local",
      csrf_token: "csrf",
    };
    stores.session.state = "authenticated";
  });
  render(
    <StoresProvider stores={stores}>
      <SourceErrorsDialog
        open
        onClose={() => undefined}
        sourceId={sourceId}
        sourceName="Источник"
        reasons={{ conversion_failed: 1 }}
        inputWarning={null}
      />
    </StoresProvider>,
  );
  const dialog = await screen.findByRole("dialog");
  const row = await within(dialog).findByRole("button", {
    name: /Значение не удалось преобразовать.*Правилу не хватило обязательного значения/,
  });
  expect(row.textContent).not.toContain("optional_mapping_missing");
  await userEvent.setup().click(row);
  expect(
    within(dialog).getByText(
      /Этап: Применение правила.*Значение не удалось преобразовать.*Правилу не хватило обязательного значения/,
    ),
  ).toBeTruthy();
  const user = userEvent.setup();
  await user.click(
    within(dialog).getByRole("combobox", { name: "Причина ошибки" }),
  );
  await user.click(
    await screen.findByText("Значение не удалось преобразовать.", {
      exact: true,
    }),
  );
  await waitFor(() =>
    expect(errors).toHaveBeenLastCalledWith(
      expect.objectContaining({
        sourceId,
        reason: "conversion_failed",
        offset: 0,
      }),
      expect.any(AbortSignal),
    ),
  );
  await user.click(
    within(dialog).getByRole("combobox", { name: "Причина ошибки" }),
  );
  await user.click(
    await screen.findByText("Ни один вариант правила не подошёл к записи.", {
      exact: true,
    }),
  );
  await waitFor(() =>
    expect(
      within(dialog).getByText(/Найдено записей об ошибках: 0/),
    ).toBeTruthy(),
  );
  stores.dispose();
});
