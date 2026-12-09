import { useState } from "react";
import { afterEach, expect, it, vi } from "vitest";
import {
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
} from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { runInAction } from "mobx";
import { MemoryRouter, Route, Routes, useLocation } from "react-router-dom";
import { StoresProvider } from "../../app/providers/StoresProvider";
import { AppStores } from "../../app/stores/AppStores";
import { ApiError } from "../../app/api/client";
import { ManagedAgentsPage } from "./ManagedAgentsPage";

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  sessionStorage.clear();
});

function sessionWith(permissions: string[]) {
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
      permissions,
      authentication_method: "local",
      csrf_token: "csrf",
    };
    stores.session.state = "authenticated";
  });
  return stores;
}

function input(sourceId: string | null = null) {
  return {
    input_id: "input",
    agent_id: "agent",
    source_id: sourceId,
    draft_id: "draft",
    desired_revision: 1,
    applied_revision: 1,
    desired_settings: {
      kind: "file",
      selector: "/protected/app.log",
      read_from_head: true,
    },
    applied_settings: {},
    sample_run_id: null,
    sample_ready: false,
    frozen: !!sourceId,
    state: sourceId ? "active" : "prepared",
    warning: null,
    drain_warning: null,
    uncertain_delivery_risk_accepted_at: null,
  };
}

function agent(inputs: unknown[]) {
  return {
    agent_id: "agent",
    name: "Agent",
    host_name: null,
    os_kind: "linux",
    registered: true,
    revoked: false,
    deleted: false,
    revoke_pending: false,
    desired_revision: 0,
    applied_revision: 0,
    terminal_revision: 0,
    last_seen_at: null,
    observations: {},
    inputs,
  };
}

it("keeps a removed free input out of the active card after agent confirmation", async () => {
  const stores = sessionWith(["agents.read", "agents.write"]);
  let cancelled = false;
  const requests = vi.fn((path: string, options?: { method?: string }) => {
    if (path === "/managed-agents/agent")
      return Promise.resolve(
        agent(cancelled ? [{ ...input(), state: "removed" }] : [input()]),
      );
    if (
      path === "/managed-agents/inputs/input/cancel" &&
      options?.method === "POST"
    ) {
      cancelled = true;
      return Promise.resolve({ state: "cancelled" });
    }
    return Promise.resolve(null);
  });
  stores.api.request = requests as typeof stores.api.request;
  const user = userEvent.setup();
  render(
    <StoresProvider stores={stores}>
      <MemoryRouter initialEntries={["/agents/agent"]}>
        <Routes>
          <Route path="/agents/:id" element={<ManagedAgentsPage />} />
        </Routes>
      </MemoryRouter>
    </StoresProvider>,
  );
  await screen.findByRole("button", { name: "Удалить вход" });
  await user.click(screen.getByRole("button", { name: "Удалить вход" }));
  expect(
    requests.mock.calls.filter(
      ([path]) => path === "/managed-agents/inputs/input/cancel",
    ),
  ).toHaveLength(0);
  await user.click(screen.getByRole("button", { name: "Отмена" }));
  expect(screen.getByRole("button", { name: "Удалить вход" })).toBeTruthy();
  await user.click(screen.getByRole("button", { name: "Удалить вход" }));
  await user.click(screen.getByRole("button", { name: "Отменить черновик" }));
  await waitFor(() =>
    expect(
      requests.mock.calls.filter(
        ([path, options]) =>
          path === "/managed-agents/inputs/input/cancel" &&
          options?.method === "POST",
      ),
    ).toHaveLength(1),
  );
  await screen.findByText(
    "Входов пока нет. Агент остаётся доступен для новых источников.",
  );
  stores.dispose();
});

it("keeps an uncertain draft cancellation blocked until the input is read", async () => {
  const stores = sessionWith(["agents.read", "agents.write"]);
  let cancelCalls = 0;
  const requests = vi.fn((path: string, options?: { method?: string }) => {
    if (path === "/managed-agents/agent")
      return Promise.resolve(agent([input()]));
    if (
      path === "/managed-agents/inputs/input/cancel" &&
      options?.method === "POST"
    ) {
      cancelCalls += 1;
      return Promise.reject(new ApiError(0, "network_error"));
    }
    if (path === "/managed-agents/inputs/input")
      return Promise.resolve(input());
    return Promise.resolve(null);
  });
  stores.api.request = requests as typeof stores.api.request;
  const user = userEvent.setup();
  render(
    <StoresProvider stores={stores}>
      <MemoryRouter initialEntries={["/agents/agent"]}>
        <Routes>
          <Route path="/agents/:id" element={<ManagedAgentsPage />} />
        </Routes>
      </MemoryRouter>
    </StoresProvider>,
  );
  await user.click(await screen.findByRole("button", { name: "Удалить вход" }));
  await user.click(screen.getByRole("button", { name: "Отменить черновик" }));
  await screen.findByText("Результат отмены неизвестен");
  await user.click(screen.getByRole("button", { name: "Отмена" }));
  await user.click(screen.getByRole("button", { name: "Удалить вход" }));
  expect(
    (
      screen.getByRole("button", {
        name: "Отменить черновик",
      }) as HTMLButtonElement
    ).disabled,
  ).toBe(true);
  expect(cancelCalls).toBe(1);
  await user.click(
    screen.getByRole("button", { name: "Прочитать состояние входа" }),
  );
  await waitFor(() =>
    expect(
      (
        screen.getByRole("button", {
          name: "Отменить черновик",
        }) as HTMLButtonElement
      ).disabled,
    ).toBe(false),
  );
  expect(cancelCalls).toBe(1);
  stores.dispose();
});

it("accepts confirmed removal after a lost draft cancellation response", async () => {
  const stores = sessionWith(["agents.read", "agents.write"]);
  let cancelCalls = 0;
  let removed = false;
  const requests = vi.fn((path: string, options?: { method?: string }) => {
    if (path === "/managed-agents/agent")
      return Promise.resolve(
        agent([removed ? { ...input(), state: "removed" } : input()]),
      );
    if (
      path === "/managed-agents/inputs/input/cancel" &&
      options?.method === "POST"
    ) {
      cancelCalls += 1;
      removed = true;
      return Promise.reject(new ApiError(0, "network_error"));
    }
    if (path === "/managed-agents/inputs/input")
      return Promise.resolve({ ...input(), state: "removed" });
    return Promise.resolve(null);
  });
  stores.api.request = requests as typeof stores.api.request;
  const user = userEvent.setup();
  render(
    <StoresProvider stores={stores}>
      <MemoryRouter initialEntries={["/agents/agent"]}>
        <Routes>
          <Route path="/agents/:id" element={<ManagedAgentsPage />} />
        </Routes>
      </MemoryRouter>
    </StoresProvider>,
  );
  await user.click(await screen.findByRole("button", { name: "Удалить вход" }));
  await user.click(screen.getByRole("button", { name: "Отменить черновик" }));
  await screen.findByText("Результат отмены неизвестен");
  await user.click(screen.getByRole("button", { name: "Отмена" }));
  await user.click(screen.getByRole("button", { name: "Удалить вход" }));
  await user.click(
    screen.getByRole("button", { name: "Прочитать состояние входа" }),
  );
  await screen.findByText(
    "Входов пока нет. Агент остаётся доступен для новых источников.",
  );
  expect(
    screen.queryByRole("button", { name: "Отменить черновик" }),
  ).toBeNull();
  expect(cancelCalls).toBe(1);
  stores.dispose();
});

it("keeps a sample with a lost POST response locked until an input read", async () => {
  const stores = sessionWith(["agents.read", "agents.write"]);
  let sampleCalls = 0;
  let lateSampleVisible = false;
  const requests = vi.fn((path: string, options?: { method?: string }) => {
    if (path === "/managed-agents/agent")
      return Promise.resolve(agent([input()]));
    if (path === "/managed-agents/inputs/input") {
      return Promise.resolve(
        lateSampleVisible
          ? {
              ...input(),
              sample_run_id: "late-run",
              sample_ready: true,
              sample_result: {
                draft_id: "draft",
                sample_run_id: "late-run",
                state: "applied",
                reason: null,
                count: 1,
                matches: ["/protected/app.log"],
                matches_truncated: false,
              },
              samples: [],
            }
          : { ...input(), sample_result: null, samples: [] },
      );
    }
    if (
      path === "/managed-agents/inputs/input/sample" &&
      options?.method === "POST"
    ) {
      sampleCalls += 1;
      return Promise.reject(new ApiError(0, "network_error"));
    }
    return Promise.resolve(null);
  });
  stores.api.request = requests as typeof stores.api.request;
  const user = userEvent.setup();
  render(
    <StoresProvider stores={stores}>
      <MemoryRouter initialEntries={["/agents/agent"]}>
        <Routes>
          <Route path="/agents/:id" element={<ManagedAgentsPage />} />
        </Routes>
      </MemoryRouter>
    </StoresProvider>,
  );
  await user.click(await screen.findByRole("button", { name: "Проба входа" }));
  await user.click(await screen.findByRole("button", { name: "Новая проба" }));
  await screen.findByText("Результат отправки пробы неизвестен");
  expect(
    (screen.getByRole("button", { name: "Новая проба" }) as HTMLButtonElement)
      .disabled,
  ).toBe(true);
  expect(sampleCalls).toBe(1);
  await waitFor(() =>
    expect(
      screen.getByRole("button", { name: "Прочитать состояние входа" })
        .className,
    ).not.toContain("ant-btn-loading"),
  );
  await user.click(
    screen.getByRole("button", { name: "Прочитать состояние входа" }),
  );
  expect(
    (screen.getByRole("button", { name: "Новая проба" }) as HTMLButtonElement)
      .disabled,
  ).toBe(true);
  expect(sampleCalls).toBe(1);
  await screen.findByText(/Новая проба пока не подтверждена/);
  lateSampleVisible = true;
  await waitFor(() =>
    expect(
      screen.getByRole("button", { name: "Прочитать состояние входа" })
        .className,
    ).not.toContain("ant-btn-loading"),
  );
  await user.click(
    screen.getByRole("button", { name: "Прочитать состояние входа" }),
  );
  await waitFor(() =>
    expect(
      (screen.getByRole("button", { name: "Новая проба" }) as HTMLButtonElement)
        .disabled,
    ).toBe(false),
  );
  expect(sampleCalls).toBe(1);
  stores.dispose();
});

it("reads the current draft settings before retrying an uncertain update", async () => {
  const stores = sessionWith(["agents.read", "agents.write"]);
  let updateCalls = 0;
  let lateUpdateVisible = false;
  const requests = vi.fn((path: string, options?: { method?: string }) => {
    if (path === "/managed-agents/agent")
      return Promise.resolve(agent([input()]));
    if (
      path === "/managed-agents/inputs/input" &&
      options?.method === "PATCH"
    ) {
      updateCalls += 1;
      return Promise.reject(new ApiError(0, "network_error"));
    }
    if (path === "/managed-agents/inputs/input") {
      return Promise.resolve(
        lateUpdateVisible
          ? { ...input(), desired_revision: 2, draft_id: "late-draft" }
          : input(),
      );
    }
    return Promise.resolve(null);
  });
  stores.api.request = requests as typeof stores.api.request;
  const user = userEvent.setup();
  render(
    <StoresProvider stores={stores}>
      <MemoryRouter initialEntries={["/agents/agent"]}>
        <Routes>
          <Route path="/agents/:id" element={<ManagedAgentsPage />} />
        </Routes>
      </MemoryRouter>
    </StoresProvider>,
  );
  await user.click(
    await screen.findByRole("button", { name: "Изменить черновик" }),
  );
  await user.click(screen.getByRole("button", { name: "Сохранить" }));
  await screen.findByText("Результат изменения входа неизвестен");
  expect(
    (screen.getByRole("button", { name: "Сохранить" }) as HTMLButtonElement)
      .disabled,
  ).toBe(true);
  expect(updateCalls).toBe(1);
  await waitFor(() =>
    expect(
      screen.getByRole("button", { name: "Прочитать состояние входа" })
        .className,
    ).not.toContain("ant-btn-loading"),
  );
  await user.click(
    screen.getByRole("button", { name: "Прочитать состояние входа" }),
  );
  expect(
    (screen.getByRole("button", { name: "Сохранить" }) as HTMLButtonElement)
      .disabled,
  ).toBe(true);
  expect(updateCalls).toBe(1);
  await screen.findByText(/Отправленное изменение не подтверждено/);
  lateUpdateVisible = true;
  await waitFor(() =>
    expect(
      screen.getByRole("button", { name: "Прочитать состояние входа" })
        .className,
    ).not.toContain("ant-btn-loading"),
  );
  await user.click(
    screen.getByRole("button", { name: "Прочитать состояние входа" }),
  );
  await waitFor(() =>
    expect(
      (screen.getByRole("button", { name: "Сохранить" }) as HTMLButtonElement)
        .disabled,
    ).toBe(false),
  );
  expect(updateCalls).toBe(1);
  stores.dispose();
}, 45_000);

it("routes a linked input to the source removal flow without bypassing its lifecycle", async () => {
  const stores = sessionWith([
    "agents.read",
    "agents.write",
    "sources.read",
    "sources.write",
  ]);
  const requests = vi.fn((path: string) => {
    if (path === "/managed-agents/agent")
      return Promise.resolve(agent([input("source")]));
    if (path === "/managed-agents/inputs/input/source")
      return Promise.resolve({ source_id: "source", name: "Source A" });
    if (path.startsWith("/ingest-telemetry/agents/agent"))
      return Promise.resolve({
        agent_id: "agent",
        service: { state: "unknown", value: null },
        sources: [],
        total_inputs: 0,
        limit: 50,
        command: null,
      });
    return Promise.resolve(null);
  });
  stores.api.request = requests as typeof stores.api.request;
  function SourceProbe() {
    const location = useLocation();
    return <p>Удаление входа: {location.state?.requestedInputRemoval}</p>;
  }
  const user = userEvent.setup();
  render(
    <StoresProvider stores={stores}>
      <MemoryRouter initialEntries={["/agents/agent"]}>
        <Routes>
          <Route path="/agents/:id" element={<ManagedAgentsPage />} />
          <Route path="/sources/:id" element={<SourceProbe />} />
        </Routes>
      </MemoryRouter>
    </StoresProvider>,
  );
  await user.click(await screen.findByRole("button", { name: "Удалить вход" }));
  expect(screen.getByText(/сначала останавливается чтение/)).toBeTruthy();
  await user.click(
    screen.getByRole("button", { name: "К удалению источника" }),
  );
  await screen.findByText("Удаление входа: input");
  expect(
    requests.mock.calls.some(
      ([path]) => path.endsWith("/remove") || path.endsWith("/stop"),
    ),
  ).toBe(false);
  stores.dispose();
});

it("observes a sample to completion without reposting it or offering manual result refresh", async () => {
  const stores = sessionWith(["agents.read", "agents.write"]);
  let sampleStarted = false;
  let sampleReads = 0;
  const requests = vi.fn((path: string, options?: { method?: string }) => {
    if (path === "/managed-agents/agent")
      return Promise.resolve(agent([input()]));
    if (
      path === "/managed-agents/inputs/input/sample" &&
      options?.method === "POST"
    ) {
      sampleStarted = true;
      return Promise.resolve({ sample_run_id: "run", status: "pending" });
    }
    if (path === "/managed-agents/inputs/input") {
      const current = input();
      if (!sampleStarted)
        return Promise.resolve({
          ...current,
          sample_result: null,
          samples: [],
        });
      sampleReads += 1;
      const applied = sampleReads > 1;
      return Promise.resolve({
        ...current,
        sample_run_id: "run",
        sample_ready: applied,
        sample_result: {
          draft_id: "draft",
          sample_run_id: "run",
          state: applied ? "applied" : "pending",
          reason: null,
          count: applied ? 1 : null,
          matches: ["/protected/app.log"],
          matches_truncated: false,
        },
        samples: applied
          ? [
              {
                timestamp: "2026-01-01T00:00:00Z",
                log: "sample",
                delivery_id: "delivery",
              },
            ]
          : [],
      });
    }
    return Promise.resolve(null);
  });
  stores.api.request = requests as typeof stores.api.request;
  const user = userEvent.setup();
  render(
    <StoresProvider stores={stores}>
      <MemoryRouter initialEntries={["/agents/agent"]}>
        <Routes>
          <Route path="/agents/:id" element={<ManagedAgentsPage />} />
        </Routes>
      </MemoryRouter>
    </StoresProvider>,
  );
  await user.click(await screen.findByRole("button", { name: "Проба входа" }));
  await user.click(await screen.findByRole("button", { name: "Новая проба" }));
  expect(
    (screen.getByRole("button", { name: "Новая проба" }) as HTMLButtonElement)
      .disabled,
  ).toBe(true);
  expect(
    screen.queryByRole("button", { name: "Обновить результат" }),
  ).toBeNull();
  await screen.findByText(/Проба: Проба выполнена/, {}, { timeout: 8000 });
  expect(
    (screen.getByRole("button", { name: "Новая проба" }) as HTMLButtonElement)
      .disabled,
  ).toBe(false);
  expect(
    requests.mock.calls.filter(
      ([path, options]) =>
        path === "/managed-agents/inputs/input/sample" &&
        options?.method === "POST",
    ),
  ).toHaveLength(1);
  stores.dispose();
});

it("creates a free input beside an existing input without linking or starting work", async () => {
  const stores = sessionWith(["agents.read", "agents.write"]);
  let entries = [input()];
  let finishCreate!: (value: unknown) => void;
  const createRequest = new Promise((resolve) => {
    finishCreate = resolve;
  });
  const requests = vi.fn(
    (path: string, options?: { method?: string; body?: string }) => {
      if (path === "/managed-agents/agent")
        return Promise.resolve(agent(entries));
      if (path === "/managed-agents/agent/inputs" && options?.method === "POST")
        return createRequest;
      return Promise.resolve(null);
    },
  );
  stores.api.request = requests as typeof stores.api.request;
  const user = userEvent.setup();
  render(
    <StoresProvider stores={stores}>
      <MemoryRouter initialEntries={["/agents/agent"]}>
        <Routes>
          <Route path="/agents/:id" element={<ManagedAgentsPage />} />
        </Routes>
      </MemoryRouter>
    </StoresProvider>,
  );
  await user.click(
    await screen.findByRole("button", { name: "Добавить вход" }),
  );
  expect(screen.getByText("Вид входа")).toBeTruthy();
  expect(screen.queryByText("Сначала уточните исход пробы")).toBeNull();
  expect(
    screen.getByRole("button", { name: "Справка: Путь или канал" }),
  ).toBeTruthy();
  fireEvent.change(screen.getByRole("textbox", { name: "Путь к файлу" }), {
    target: { value: "/protected/second.log" },
  });
  await user.click(screen.getByRole("button", { name: "Создать черновик" }));
  await screen.findByText("Создаётся свободный черновик входа…");
  expect(
    (screen.getByRole("button", { name: "Удалить вход" }) as HTMLButtonElement)
      .disabled,
  ).toBe(false);
  const next = {
    ...input(),
    input_id: "second",
    source_id: null,
    desired_settings: {
      ...input().desired_settings,
      selector: "/protected/second.log",
    },
  };
  entries = [input(), next];
  finishCreate(next);
  await screen.findByText(/Свободный черновик входа создан/);
  await screen.findByText("Файл: /protected/second.log");
  const creations = requests.mock.calls.filter(
    ([path, options]) =>
      path === "/managed-agents/agent/inputs" && options?.method === "POST",
  );
  expect(creations).toHaveLength(1);
  expect(JSON.parse(creations[0][1]?.body || "{}").selector).toBe(
    "/protected/second.log",
  );
  expect(
    requests.mock.calls.some(
      ([path]) => path.includes("/activate") || path.includes("/sample"),
    ),
  ).toBe(false);
  stores.dispose();
}, 40_000);

it("retries an uncertain access rotation with its original operation ID after an old read", async () => {
  const stores = sessionWith(["agents.read", "agents.write"]);
  let rotateCalls = 0;
  const requests = vi.fn(
    (path: string, options?: { method?: string; body?: string }) => {
      if (path === "/managed-agents/agent") return Promise.resolve(agent([]));
      if (
        path === "/managed-agents/agent/rotate-access" &&
        options?.method === "POST"
      ) {
        rotateCalls += 1;
        return rotateCalls === 1
          ? Promise.reject(new ApiError(0, "network_error"))
          : Promise.resolve({
              operation_id: JSON.parse(options.body || "{}").operation_id,
              state: "pending",
              ingest: "pending",
              control: "not_started",
            });
      }
      return Promise.resolve(null);
    },
  );
  stores.api.request = requests as typeof stores.api.request;
  const user = userEvent.setup();
  render(
    <StoresProvider stores={stores}>
      <MemoryRouter initialEntries={["/agents/agent"]}>
        <Routes>
          <Route path="/agents/:id" element={<ManagedAgentsPage />} />
        </Routes>
      </MemoryRouter>
    </StoresProvider>,
  );
  await user.click(
    await screen.findByRole("button", {
      name: "Обновить доступ к данным и управлению",
    }),
  );
  await user.click(screen.getByRole("button", { name: "Обновить доступ" }));
  await screen.findByText("Результат запроса неизвестен");
  await user.click(screen.getByRole("button", { name: "Обновить состояние" }));
  await screen.findByText(/Операция обновления доступа пока не видна/);
  await user.click(
    screen.getByRole("button", { name: "Повторить с тем же идентификатором" }),
  );
  await waitFor(() => expect(rotateCalls).toBe(2));
  const operations = requests.mock.calls
    .filter(
      ([path, options]) =>
        path === "/managed-agents/agent/rotate-access" &&
        options?.method === "POST",
    )
    .map(([, options]) => JSON.parse(options?.body || "{}").operation_id);
  expect(operations[0]).toBe(operations[1]);
  stores.dispose();
});

it("keeps an invalid create response locked after the agent card remounts", async () => {
  const stores = sessionWith(["agents.read", "agents.write"]);
  let creates = 0;
  const requests = vi.fn((path: string, options?: { method?: string }) => {
    if (path === "/managed-agents/agent")
      return Promise.resolve(agent([input()]));
    if (path === "/managed-agents/agent/inputs" && options?.method === "POST") {
      creates += 1;
      return Promise.reject(new ApiError(201, "invalid_response"));
    }
    return Promise.resolve(null);
  });
  stores.api.request = requests as typeof stores.api.request;
  function Harness() {
    const [version, setVersion] = useState(0);
    return (
      <StoresProvider stores={stores}>
        <button onClick={() => setVersion((value) => value + 1)}>
          Пересоздать карточку
        </button>
        <MemoryRouter initialEntries={["/agents/agent"]}>
          <Routes>
            <Route
              path="/agents/:id"
              element={<ManagedAgentsPage key={version} />}
            />
          </Routes>
        </MemoryRouter>
      </StoresProvider>
    );
  }
  const user = userEvent.setup();
  render(<Harness />);
  await user.click(
    await screen.findByRole("button", { name: "Добавить вход" }),
  );
  await user.type(
    screen.getByRole("textbox", { name: "Путь к файлу" }),
    "/protected/later.log",
  );
  await user.click(screen.getByRole("button", { name: "Создать черновик" }));
  await screen.findByText("Результат создания входа неизвестен");
  expect(creates).toBe(1);
  await user.click(
    screen.getByRole("button", { name: "Пересоздать карточку" }),
  );
  await user.click(
    await screen.findByRole("button", { name: "Добавить вход" }),
  );
  await screen.findByText("Результат создания входа неизвестен");
  await user.type(
    screen.getByRole("textbox", { name: "Путь к файлу" }),
    "/protected/later.log",
  );
  expect(
    (
      screen.getByRole("button", {
        name: "Создать черновик",
      }) as HTMLButtonElement
    ).disabled,
  ).toBe(true);
  expect(creates).toBe(1);
  stores.dispose();
}, 45_000);

it("keeps an invalid sample response locked after the agent card remounts", async () => {
  const stores = sessionWith(["agents.read", "agents.write"]);
  let samples = 0;
  const requests = vi.fn((path: string, options?: { method?: string }) => {
    if (path === "/managed-agents/agent")
      return Promise.resolve(agent([input()]));
    if (path === "/managed-agents/inputs/input")
      return Promise.resolve(input());
    if (
      path === "/managed-agents/inputs/input/sample" &&
      options?.method === "POST"
    ) {
      samples += 1;
      return Promise.reject(new ApiError(202, "invalid_response"));
    }
    return Promise.resolve(null);
  });
  stores.api.request = requests as typeof stores.api.request;
  function Harness() {
    const [version, setVersion] = useState(0);
    return (
      <StoresProvider stores={stores}>
        <button onClick={() => setVersion((value) => value + 1)}>
          Пересоздать карточку
        </button>
        <MemoryRouter initialEntries={["/agents/agent"]}>
          <Routes>
            <Route
              path="/agents/:id"
              element={<ManagedAgentsPage key={version} />}
            />
          </Routes>
        </MemoryRouter>
      </StoresProvider>
    );
  }
  const user = userEvent.setup();
  render(<Harness />);
  await user.click(await screen.findByRole("button", { name: "Проба входа" }));
  await user.click(screen.getByRole("button", { name: "Новая проба" }));
  await screen.findByText("Результат отправки пробы неизвестен");
  await user.click(
    screen.getByRole("button", { name: "Пересоздать карточку" }),
  );
  await user.click(await screen.findByRole("button", { name: "Проба входа" }));
  await screen.findByText("Результат отправки пробы неизвестен");
  expect(
    (screen.getByRole("button", { name: "Новая проба" }) as HTMLButtonElement)
      .disabled,
  ).toBe(true);
  expect(samples).toBe(1);
  stores.dispose();
}, 45_000);
