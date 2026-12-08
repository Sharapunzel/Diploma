import { useState } from "react";
import { afterEach, expect, it, vi } from "vitest";
import { cleanup, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { ApiError } from "../../app/api/client";
import { StoresProvider } from "../../app/providers/StoresProvider";
import { AppStores } from "../../app/stores/AppStores";
import { ManagedSourceWizard } from "./ManagedSourceWizard";

const settings = {
  kind: "file",
  selector: "/protected/source.log",
  read_from_head: true,
  refresh_interval: 1,
  rotate_wait: 5,
};
const input = {
  input_id: "input",
  agent_id: "agent",
  source_id: null,
  draft_id: "draft",
  desired_revision: 1,
  applied_revision: 1,
  desired_settings: settings,
  applied_settings: settings,
  sample_run_id: null,
  sample_ready: false,
  frozen: false,
  state: "prepared",
  warning: null,
  drain_warning: null,
  uncertain_delivery_risk_accepted_at: null,
};
const agent = {
  agent_id: "agent",
  name: "Synthetic host",
  host_name: "fixture",
  os_kind: "linux",
  registered: true,
  revoked: false,
  deleted: false,
  revoke_pending: false,
  desired_revision: 1,
  applied_revision: 1,
  terminal_revision: 1,
  last_seen_at: null,
  observations: {},
  inputs: [input],
};

afterEach(() => {
  cleanup();
  sessionStorage.removeItem("diploma:source-wizard");
  vi.restoreAllMocks();
});

function renderWizard(
  requests: (path: string, options?: { method?: string }) => Promise<unknown>,
  inputId = "input",
) {
  sessionStorage.setItem(
    "diploma:source-wizard",
    JSON.stringify({
      name: "Synthetic source",
      description: "",
      agentId: "agent",
      inputId,
      step: 1,
    }),
  );
  const stores = new AppStores();
  stores.api.request = requests as typeof stores.api.request;
  render(
    <StoresProvider stores={stores}>
      <ManagedSourceWizard
        open
        onClose={() => undefined}
        onCreated={() => undefined}
      />
    </StoresProvider>,
  );
  return stores;
}

it("observes a source-wizard sample without a second POST or manual result refresh", async () => {
  let sampleStarts = 0;
  let sampleReads = 0;
  const requests = vi.fn((path: string, options?: { method?: string }) => {
    if (path === "/managed-agents") return Promise.resolve([agent]);
    if (path === "/managed-agents/agent") return Promise.resolve(agent);
    if (
      path === "/managed-agents/inputs/input/sample" &&
      options?.method === "POST"
    ) {
      sampleStarts += 1;
      return Promise.resolve({ sample_run_id: "run", status: "pending" });
    }
    if (path === "/managed-agents/inputs/input") {
      if (sampleStarts) sampleReads += 1;
      const applied = sampleReads > 1;
      return Promise.resolve({
        ...input,
        sample_run_id: sampleStarts ? "run" : null,
        sample_ready: sampleStarts > 0 && applied,
        sample_result: sampleStarts
          ? {
              draft_id: "draft",
              sample_run_id: "run",
              state: applied ? "applied" : "pending",
              reason: null,
              count: applied ? 1 : null,
              matches: [settings.selector],
              matches_truncated: false,
            }
          : null,
        samples: applied
          ? [
              {
                timestamp: "2026-12-08T10:00:00Z",
                log: "sample",
                delivery_id: "delivery",
              },
            ]
          : [],
      });
    }
    return Promise.resolve(null);
  });
  const stores = renderWizard(requests);
  const user = userEvent.setup();
  const sampleButton = await screen.findByRole("button", {
    name: "Проверить вход",
  });
  await waitFor(() =>
    expect((sampleButton as HTMLButtonElement).disabled).toBe(false),
  );
  await user.click(sampleButton);
  expect(
    (
      screen.getByRole("button", {
        name: "Проверить вход",
      }) as HTMLButtonElement
    ).disabled,
  ).toBe(true);
  expect(
    screen.queryByRole("button", { name: "Обновить результат" }),
  ).toBeNull();
  await screen.findByText(/Проба: Проба выполнена/, {}, { timeout: 8000 });
  expect(sampleStarts).toBe(1);
  stores.dispose();
});

it("keeps an uncertain sample locked while an old GET cannot see its POST", async () => {
  let sampleStarts = 0;
  let readsAfterFailure = 0;
  const requests = vi.fn((path: string, options?: { method?: string }) => {
    if (path === "/managed-agents") return Promise.resolve([agent]);
    if (path === "/managed-agents/agent") return Promise.resolve(agent);
    if (
      path === "/managed-agents/inputs/input/sample" &&
      options?.method === "POST"
    ) {
      sampleStarts += 1;
      return Promise.reject(new ApiError(0, "network_error"));
    }
    if (path === "/managed-agents/inputs/input") {
      if (sampleStarts) readsAfterFailure += 1;
      return Promise.resolve(
        readsAfterFailure > 2
          ? {
              ...input,
              sample_run_id: "run-after-delay",
              sample_result: {
                draft_id: "draft",
                sample_run_id: "run-after-delay",
                state: "applied",
                reason: "no_matching_files",
                count: 0,
                matches: [],
                matches_truncated: false,
              },
              samples: [],
            }
          : { ...input, sample_result: null, samples: [] },
      );
    }
    return Promise.resolve(null);
  });
  const stores = renderWizard(requests);
  const user = userEvent.setup();
  const sampleButton = await screen.findByRole("button", {
    name: "Проверить вход",
  });
  await waitFor(() =>
    expect((sampleButton as HTMLButtonElement).disabled).toBe(false),
  );
  await user.click(sampleButton);
  await screen.findByText("Результат отправки пробы неизвестен");
  expect(
    (
      screen.getByRole("button", {
        name: "Проверить вход",
      }) as HTMLButtonElement
    ).disabled,
  ).toBe(true);
  expect(sampleStarts).toBe(1);
  await user.click(
    screen.getByRole("button", { name: "Прочитать состояние пробы" }),
  );
  await screen.findByText(/Проба пока не видна/);
  expect(
    (
      screen.getByRole("button", {
        name: "Проверить вход",
      }) as HTMLButtonElement
    ).disabled,
  ).toBe(true);
  expect(sampleStarts).toBe(1);
  await user.click(
    screen.getByRole("button", { name: "Прочитать состояние пробы" }),
  );
  await waitFor(() =>
    expect(
      (
        screen.getByRole("button", {
          name: "Проверить вход",
        }) as HTMLButtonElement
      ).disabled,
    ).toBe(false),
  );
  expect(sampleStarts).toBe(1);
  stores.dispose();
}, 40_000);

it("does not claim ownership of a matching draft after a lost create response", async () => {
  let detailReads = 0;
  let createCalls = 0;
  let cancelled = 0;
  const requests = vi.fn((path: string, options?: { method?: string }) => {
    if (path === "/managed-agents") return Promise.resolve([agent]);
    if (path === "/managed-agents/agent") {
      detailReads += 1;
      return Promise.resolve({
        ...agent,
        inputs: detailReads > 2 ? [input] : [],
      });
    }
    if (path === "/managed-agents/agent/inputs" && options?.method === "POST") {
      createCalls += 1;
      return Promise.reject(new ApiError(0, "network_error"));
    }
    if (path === "/managed-agents/inputs/input")
      return Promise.resolve({ ...input, sample_result: null, samples: [] });
    if (path === "/managed-agents/inputs/input/cancel") {
      cancelled += 1;
      return Promise.resolve(input);
    }
    return Promise.resolve(null);
  });
  const stores = renderWizard(requests, "");
  const user = userEvent.setup();
  await user.type(
    await screen.findByRole("textbox", { name: "Абсолютный путь или шаблон" }),
    settings.selector,
  );
  const saveButton = screen.getByRole("button", {
    name: "Сохранить настройки входа",
  });
  await waitFor(() =>
    expect((saveButton as HTMLButtonElement).disabled).toBe(false),
  );
  await user.click(saveButton);
  await screen.findByText("Результат сохранения входа неизвестен");
  expect((saveButton as HTMLButtonElement).disabled).toBe(true);
  expect(createCalls).toBe(1);
  await user.click(
    screen.getByRole("button", { name: "Прочитать состояние входов" }),
  );
  await screen.findByText(/Найден возможный вход input/);
  expect((saveButton as HTMLButtonElement).disabled).toBe(true);
  expect(createCalls).toBe(1);
  await user.click(screen.getByRole("button", { name: "Закрыть" }));
  expect(cancelled).toBe(0);
  stores.dispose();
});

it("keeps a lost draft creation locked when one read still shows no input", async () => {
  let createCalls = 0;
  const requests = vi.fn((path: string, options?: { method?: string }) => {
    if (path === "/managed-agents") return Promise.resolve([agent]);
    if (path === "/managed-agents/agent")
      return Promise.resolve({ ...agent, inputs: [] });
    if (path === "/managed-agents/agent/inputs" && options?.method === "POST") {
      createCalls += 1;
      return Promise.reject(new ApiError(0, "network_error"));
    }
    return Promise.resolve(null);
  });
  const stores = renderWizard(requests, "");
  const user = userEvent.setup();
  await user.type(
    await screen.findByRole("textbox", { name: "Абсолютный путь или шаблон" }),
    settings.selector,
  );
  const saveButton = screen.getByRole("button", {
    name: "Сохранить настройки входа",
  });
  await user.click(saveButton);
  await screen.findByText("Результат сохранения входа неизвестен");
  await user.click(
    screen.getByRole("button", { name: "Прочитать состояние входов" }),
  );
  await screen.findByText(/Новый вход пока не виден/);
  expect((saveButton as HTMLButtonElement).disabled).toBe(true);
  expect(createCalls).toBe(1);
  stores.dispose();
});

it("keeps an uncertain draft update locked until its new revision is observed", async () => {
  let updateCalls = 0;
  let readsAfterFailure = 0;
  const requests = vi.fn((path: string, options?: { method?: string }) => {
    if (path === "/managed-agents") return Promise.resolve([agent]);
    if (path === "/managed-agents/agent") return Promise.resolve(agent);
    if (
      path === "/managed-agents/inputs/input" &&
      options?.method === "PATCH"
    ) {
      updateCalls += 1;
      return Promise.reject(new ApiError(0, "network_error"));
    }
    if (path === "/managed-agents/inputs/input") {
      if (updateCalls) readsAfterFailure += 1;
      return Promise.resolve({
        ...input,
        desired_revision: readsAfterFailure > 1 ? 2 : 1,
        draft_id: readsAfterFailure > 1 ? "draft-after-delay" : "draft",
        sample_result: null,
        samples: [],
      });
    }
    return Promise.resolve(null);
  });
  const stores = renderWizard(requests);
  const user = userEvent.setup();
  const saveButton = await screen.findByRole("button", {
    name: "Сохранить настройки входа",
  });
  await waitFor(() =>
    expect((saveButton as HTMLButtonElement).disabled).toBe(false),
  );
  await user.click(saveButton);
  await screen.findByText("Результат сохранения входа неизвестен");
  expect((saveButton as HTMLButtonElement).disabled).toBe(true);
  expect(updateCalls).toBe(1);
  await user.click(
    screen.getByRole("button", { name: "Прочитать состояние входов" }),
  );
  await screen.findByText(/Запрошенная редакция пока не подтверждена/);
  expect((saveButton as HTMLButtonElement).disabled).toBe(true);
  expect(updateCalls).toBe(1);
  await user.click(
    screen.getByRole("button", { name: "Прочитать состояние входов" }),
  );
  await waitFor(() =>
    expect((saveButton as HTMLButtonElement).disabled).toBe(false),
  );
  expect(updateCalls).toBe(1);
  stores.dispose();
});

it("restores an invalid input update outcome after the source wizard remounts", async () => {
  sessionStorage.setItem(
    "diploma:source-wizard",
    JSON.stringify({
      name: "Synthetic source",
      description: "",
      agentId: "agent",
      inputId: "input",
      step: 1,
    }),
  );
  const stores = new AppStores();
  let updates = 0;
  const requests = vi.fn((path: string, options?: { method?: string }) => {
    if (path === "/managed-agents") return Promise.resolve([agent]);
    if (path === "/managed-agents/agent") return Promise.resolve(agent);
    if (
      path === "/managed-agents/inputs/input" &&
      options?.method === "PATCH"
    ) {
      updates += 1;
      return Promise.reject(new ApiError(200, "invalid_response"));
    }
    if (path === "/managed-agents/inputs/input") return Promise.resolve(input);
    return Promise.resolve(null);
  });
  stores.api.request = requests as typeof stores.api.request;
  function Harness() {
    const [version, setVersion] = useState(0);
    return (
      <StoresProvider stores={stores}>
        <button onClick={() => setVersion((value) => value + 1)}>
          Пересоздать мастер
        </button>
        <ManagedSourceWizard
          key={version}
          open
          onClose={() => undefined}
          onCreated={() => undefined}
        />
      </StoresProvider>
    );
  }
  const user = userEvent.setup();
  render(<Harness />);
  const save = await screen.findByRole("button", {
    name: "Сохранить настройки входа",
  });
  await waitFor(() => expect((save as HTMLButtonElement).disabled).toBe(false));
  await user.click(save);
  await screen.findByText("Результат сохранения входа неизвестен");
  await user.click(screen.getByRole("button", { name: "Пересоздать мастер" }));
  await screen.findByText("Результат сохранения входа неизвестен");
  expect(
    (
      screen.getByRole("button", {
        name: "Сохранить настройки входа",
      }) as HTMLButtonElement
    ).disabled,
  ).toBe(true);
  expect(updates).toBe(1);
  stores.dispose();
}, 45_000);

it("restores an invalid input create outcome after the source wizard remounts", async () => {
  sessionStorage.setItem(
    "diploma:source-wizard",
    JSON.stringify({
      name: "Synthetic source",
      description: "",
      agentId: "agent",
      inputId: "",
      step: 1,
    }),
  );
  const stores = new AppStores();
  let creates = 0;
  const requests = vi.fn((path: string, options?: { method?: string }) => {
    if (path === "/managed-agents") return Promise.resolve([agent]);
    if (path === "/managed-agents/agent")
      return Promise.resolve({ ...agent, inputs: [] });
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
          Пересоздать мастер
        </button>
        <ManagedSourceWizard
          key={version}
          open
          onClose={() => undefined}
          onCreated={() => undefined}
        />
      </StoresProvider>
    );
  }
  const user = userEvent.setup();
  render(<Harness />);
  await user.type(
    await screen.findByRole("textbox", { name: "Абсолютный путь или шаблон" }),
    settings.selector,
  );
  const save = screen.getByRole("button", {
    name: "Сохранить настройки входа",
  });
  await waitFor(() => expect((save as HTMLButtonElement).disabled).toBe(false));
  await user.click(save);
  await screen.findByText("Результат сохранения входа неизвестен");
  await user.click(screen.getByRole("button", { name: "Пересоздать мастер" }));
  await screen.findByText("Результат сохранения входа неизвестен");
  expect(
    (
      screen.getByRole("button", {
        name: "Сохранить настройки входа",
      }) as HTMLButtonElement
    ).disabled,
  ).toBe(true);
  expect(creates).toBe(1);
  stores.dispose();
}, 45_000);

it("restores an invalid sample outcome after the source wizard remounts", async () => {
  sessionStorage.setItem(
    "diploma:source-wizard",
    JSON.stringify({
      name: "Synthetic source",
      description: "",
      agentId: "agent",
      inputId: "input",
      step: 1,
    }),
  );
  const stores = new AppStores();
  let samples = 0;
  const requests = vi.fn((path: string, options?: { method?: string }) => {
    if (path === "/managed-agents") return Promise.resolve([agent]);
    if (path === "/managed-agents/agent") return Promise.resolve(agent);
    if (
      path === "/managed-agents/inputs/input/sample" &&
      options?.method === "POST"
    ) {
      samples += 1;
      return Promise.reject(new ApiError(202, "invalid_response"));
    }
    if (path === "/managed-agents/inputs/input") return Promise.resolve(input);
    return Promise.resolve(null);
  });
  stores.api.request = requests as typeof stores.api.request;
  function Harness() {
    const [version, setVersion] = useState(0);
    return (
      <StoresProvider stores={stores}>
        <button onClick={() => setVersion((value) => value + 1)}>
          Пересоздать мастер
        </button>
        <ManagedSourceWizard
          key={version}
          open
          onClose={() => undefined}
          onCreated={() => undefined}
        />
      </StoresProvider>
    );
  }
  const user = userEvent.setup();
  render(<Harness />);
  const sample = await screen.findByRole("button", { name: "Проверить вход" });
  await waitFor(() =>
    expect((sample as HTMLButtonElement).disabled).toBe(false),
  );
  await user.click(sample);
  await screen.findByText("Результат отправки пробы неизвестен");
  await user.click(screen.getByRole("button", { name: "Пересоздать мастер" }));
  await screen.findByText("Результат отправки пробы неизвестен");
  expect(
    (
      screen.getByRole("button", {
        name: "Проверить вход",
      }) as HTMLButtonElement
    ).disabled,
  ).toBe(true);
  expect(samples).toBe(1);
  stores.dispose();
}, 45_000);
