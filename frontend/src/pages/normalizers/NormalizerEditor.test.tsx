import { afterEach, expect, it, vi } from "vitest";
import {
  act,
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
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
  vi.unstubAllGlobals();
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

it("imports a formatted large rule and previews its unsaved draft on a custom log", async () => {
  const stores = new AppStores();
  runInAction(() => {
    stores.session.data = {
      authenticated: true,
      user: { id: "user", username: "demo", display_name: "Demo", email: null },
      role: "demo",
      permissions: ["normalizers.write"],
      authentication_method: "local",
      csrf_token: "csrf",
    };
    stores.session.state = "authenticated";
  });
  const candidate = {
    extract: { message: "Message" },
    set: Object.fromEntries(
      Array.from({ length: 32 }, (_, index) => [
        `padding_${index}`,
        "x".repeat(500),
      ]),
    ),
  };
  const rule = {
    format_version: 1,
    variants: [
      {
        key: "security",
        priority: 10,
        when: { kind: "contains", value: "Message" },
        blocks: [
          {
            key: "event",
            kind: "json",
            candidates: Array.from({ length: 8 }, () => candidate),
          },
          {
            key: "message",
            kind: "map_ecs",
            target: "message",
            source: { ref: "event.message" },
            required: true,
          },
        ],
      },
    ],
  };
  const exportedBlobs: Blob[] = [];
  const NativeURL = URL;
  vi.stubGlobal(
    "URL",
    class extends NativeURL {
      static createObjectURL(blob: Blob) {
        exportedBlobs.push(blob);
        return "blob:task62-rule";
      }
      static revokeObjectURL() {}
    },
  );
  vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});
  const request = vi.fn((path: string) => {
    if (path === "/normalizers/block-types") return Promise.resolve([]);
    if (path === "/normalizers/preview")
      return Promise.resolve({
        status: "partial",
        variant_key: "security",
        ecs_data: { message: "hello" },
        fluent_bit_collected_at: null,
        diagnostics: [],
        trace: [],
      });
    return Promise.resolve(null);
  });
  stores.api.request = request as typeof stores.api.request;
  const { container } = render(
    <StoresProvider stores={stores}>
      <MemoryRouter initialEntries={["/normalizers/new"]}>
        <NormalizerEditor />
      </MemoryRouter>
    </StoresProvider>,
  );
  fireEvent.click(screen.getByRole("button", { name: "JSON" }));
  fireEvent.change(
    screen.getByRole("textbox", { name: "Полный JSON RuleV1" }),
    {
      target: { value: JSON.stringify(rule) },
    },
  );
  fireEvent.click(screen.getByRole("button", { name: "Скачать .json" }));
  expect(exportedBlobs).toHaveLength(1);
  const exportedText = await new Promise<string>((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve(String(reader.result));
    reader.onerror = () => reject(reader.error);
    reader.readAsText(exportedBlobs[0]);
  });
  expect(JSON.parse(exportedText)).toEqual(rule);
  expect(new TextEncoder().encode(exportedText).length).toBeGreaterThan(65_536);
  const file = new File([exportedText], "normalizer-rule.json", {
    type: "application/json",
  });
  Object.defineProperty(file, "text", {
    value: () => Promise.resolve(exportedText),
  });
  fireEvent.change(container.querySelector('input[type="file"]')!, {
    target: { files: [file] },
  });
  fireEvent.click(await screen.findByRole("button", { name: "Продолжить" }));
  await waitFor(() =>
    expect(
      (
        screen.getByRole("textbox", {
          name: "Полный JSON RuleV1",
        }) as HTMLTextAreaElement
      ).value,
    ).toContain('"padding_0"'),
  );
  fireEvent.change(
    screen.getByRole("textbox", { name: "log — одна сырая строка" }),
    {
      target: { value: '{"Message":"hello"}' },
    },
  );
  fireEvent.click(screen.getByRole("button", { name: "Проверить черновик" }));
  await waitFor(() =>
    expect(
      request.mock.calls.some(([path]) => path === "/normalizers/preview"),
    ).toBe(true),
  );
  expect(screen.getByText('"message": "hello"', { exact: false })).toBeTruthy();
  stores.dispose();
});
