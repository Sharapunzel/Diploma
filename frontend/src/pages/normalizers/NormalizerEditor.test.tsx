import { afterEach, expect, it, vi } from "vitest";
import {
  act,
  cleanup,
  fireEvent,
  render,
  screen,
} from "@testing-library/react";
import { runInAction } from "mobx";
import { MemoryRouter } from "react-router-dom";
import type { Normalizer } from "../../app/api/resources";
import { StoresProvider } from "../../app/providers/StoresProvider";
import { AppStores } from "../../app/stores/AppStores";
import { emptyRule } from "../../features/normalizers/rules";
import { NormalizerEditor } from "../../widgets/normalizers/NormalizerEditor";

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

it("keeps embedded cancellation disabled and reports a pending save until POST settles", async () => {
  const stores = new AppStores();
  runInAction(() => {
    stores.session.data = {
      authenticated: true,
      user: {
        id: "user",
        username: "demo",
        display_name: "Demo",
        email: null,
      },
      role: "demo",
      permissions: ["normalizers.write"],
      authentication_method: "local",
      csrf_token: "csrf",
    };
    stores.session.state = "authenticated";
  });
  const rule = emptyRule();
  rule.variants[0].when.value = "entry";
  const saved: Normalizer = {
    id: "normalizer-1",
    name: "Rule",
    description: null,
    rule,
    version: 1,
    rule_status: "ready",
    created_by_user_id: "user",
    updated_by_user_id: "user",
    created_at: "2026-01-01T00:00:00Z",
    updated_at: "2026-01-01T00:00:00Z",
  };
  let resolveSave!: (value: Normalizer) => void;
  const pendingSave = new Promise<Normalizer>((resolve) => {
    resolveSave = resolve;
  });
  const request = vi.fn((path: string, options?: RequestInit) => {
    if (path === "/normalizers" && options?.method === "POST")
      return pendingSave;
    if (path === "/normalizers/block-types") return Promise.resolve([]);
    return Promise.resolve(null);
  });
  stores.api.request = request as typeof stores.api.request;
  const onSaved = vi.fn();
  const onCancel = vi.fn();
  const onSavingChange = vi.fn();
  render(
    <StoresProvider stores={stores}>
      <MemoryRouter>
        <NormalizerEditor
          embedded={{
            sample: { timestamp: "2026-01-01T00:00:00Z", log: "entry" },
            onSaved,
            onCancel,
            onSavingChange,
          }}
        />
      </MemoryRouter>
    </StoresProvider>,
  );

  fireEvent.change(screen.getByRole("textbox", { name: "Имя" }), {
    target: { value: "Rule" },
  });
  fireEvent.click(screen.getByRole("button", { name: "JSON" }));
  fireEvent.change(
    screen.getByRole("textbox", { name: "Полный JSON RuleV1" }),
    {
      target: { value: JSON.stringify(rule) },
    },
  );
  fireEvent.click(screen.getByRole("button", { name: "Создать" }));

  expect(onSavingChange).toHaveBeenCalledWith(true);
  expect(request).toHaveBeenCalledWith(
    "/normalizers",
    expect.objectContaining({ method: "POST" }),
  );
  const cancel = screen.getByRole("button", { name: "Отмена" });
  expect((cancel as HTMLButtonElement).disabled).toBe(true);
  fireEvent.click(cancel);
  expect(onCancel).not.toHaveBeenCalled();
  expect(onSaved).not.toHaveBeenCalled();

  await act(async () => resolveSave(saved));
  expect(onSaved).toHaveBeenCalledWith(saved);
  expect(onSavingChange.mock.calls.map(([busy]) => busy)).toEqual([
    true,
    false,
  ]);
  expect((cancel as HTMLButtonElement).disabled).toBe(false);
  stores.dispose();
});
