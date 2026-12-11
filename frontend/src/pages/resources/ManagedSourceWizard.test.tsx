import { useState } from "react";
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
import { runInAction } from "mobx";
import { MemoryRouter } from "react-router-dom";
import { ApiError } from "../../app/api/client";
import { emptyRule } from "../../features/normalizers/rules";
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
  inputMode: "new" | "existing" = inputId ? "existing" : "new",
  step = 1,
) {
  sessionStorage.setItem(
    "diploma:source-wizard",
    JSON.stringify({
      name: "Synthetic source",
      description: "",
      agentId: "agent",
      inputId,
      inputMode,
      step,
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
                ordinal: 0,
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
  await screen.findByText(
    /Проверка входа: Проба выполнена/,
    {},
    { timeout: 8000 },
  );
  expect(sampleStarts).toBe(1);
  stores.dispose();
});

it.each([
  ["sample delivery unconfirmed", "Получение пробы не подтверждено"],
  ["sample_batch_rejected", "Проба отклонена сервером"],
])(
  "explains a failed delivery after reading 100 records: %s",
  async (reason, label) => {
    const failed = {
      ...input,
      sample_run_id: "run",
      command: {
        kind: "sample_source",
        state: "failed",
        revision: 1,
        transition_at: null,
        reason: "sample_source_failed",
      },
      sample_result: {
        draft_id: "draft",
        sample_run_id: "run",
        state: "failed",
        reason,
        count: 100,
        matches: [settings.selector],
        matches_truncated: false,
      },
      samples: [],
    };
    const requests = vi.fn((path: string) => {
      if (path === "/managed-agents") return Promise.resolve([agent]);
      if (path === "/managed-agents/agent") return Promise.resolve(agent);
      if (path === "/managed-agents/inputs/input")
        return Promise.resolve(failed);
      return Promise.resolve(null);
    });
    const stores = renderWizard(requests);
    const heading = await screen.findByText(`Проверка входа: ${label}`);
    const alert = heading.closest(".ant-alert");
    expect(alert?.textContent).toContain("Агент прочитал записи");
    expect(alert?.textContent).toContain("Прочитано записей агентом: 100");
    expect(alert?.textContent).not.toMatch(/путь|права чтения/i);
    expect(screen.queryByText(/затем сохраните настройки повторно/)).toBeNull();
    stores.dispose();
  },
);

it("shows file permissions only for a confirmed sample access denial", async () => {
  const failed = {
    ...input,
    sample_run_id: "run",
    sample_result: {
      draft_id: "draft",
      sample_run_id: "run",
      state: "failed",
      reason: "source_access_denied",
      count: 0,
      matches: [settings.selector],
      matches_truncated: false,
    },
    samples: [],
  };
  const requests = vi.fn((path: string) => {
    if (path === "/managed-agents") return Promise.resolve([agent]);
    if (path === "/managed-agents/agent") return Promise.resolve(agent);
    if (path === "/managed-agents/inputs/input") return Promise.resolve(failed);
    return Promise.resolve(null);
  });
  const stores = renderWizard(requests);
  const heading = await screen.findByText(
    "Проверка входа: Нет доступа к файлу",
  );
  const alert = heading.closest(".ant-alert");
  expect(alert?.textContent).toContain("Проверьте права чтения на хосте");
  expect(alert?.textContent).toContain("Прочитано записей агентом: 0");
  stores.dispose();
});

it("does not show the count or reason from an older sample run", async () => {
  const stale = {
    ...input,
    sample_run_id: "new-run",
    sample_result: {
      draft_id: "draft",
      sample_run_id: "old-run",
      state: "failed",
      reason: "sample_batch_rejected",
      count: 100,
      matches: [settings.selector],
      matches_truncated: false,
    },
    samples: [],
  };
  const requests = vi.fn((path: string) => {
    if (path === "/managed-agents") return Promise.resolve([agent]);
    if (path === "/managed-agents/agent") return Promise.resolve(agent);
    if (path === "/managed-agents/inputs/input") return Promise.resolve(stale);
    return Promise.resolve(null);
  });
  const stores = renderWizard(requests);
  const heading = await screen.findByText(
    "Проверка входа: Результат неизвестен",
  );
  const alert = heading.closest(".ant-alert");
  expect(alert?.textContent).toContain(
    "Число прочитанных записей пока неизвестно",
  );
  expect(alert?.textContent).not.toContain("100");
  expect(alert?.textContent).not.toContain("сервер отклонил данные пробы");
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
  await screen.findByText(/Проверка входа пока не видна/);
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
  fireEvent.change(
    await screen.findByRole("textbox", { name: "Путь к файлу" }),
    {
      target: { value: settings.selector },
    },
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
  await screen.findByText(
    /Найден возможный вход «Файл — \/protected\/source.log»/,
  );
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
  fireEvent.change(
    await screen.findByRole("textbox", { name: "Путь к файлу" }),
    { target: { value: settings.selector } },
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
  const stores = renderWizard(requests, "input", "new");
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
      inputMode: "new",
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
    await screen.findByRole("textbox", { name: "Путь к файлу" }),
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

it.each([0, 1, 3])(
  "creates a new input with %i earlier inputs instead of changing them",
  async (count) => {
    const earlier = Array.from({ length: count }, (_, index) => ({
      ...input,
      input_id: `earlier-${index}`,
      desired_settings: {
        ...settings,
        selector: `/protected/earlier-${index}.log`,
      },
    }));
    const requests = vi.fn((path: string, options?: { method?: string }) => {
      if (path === "/managed-agents") return Promise.resolve([agent]);
      if (path === "/managed-agents/agent")
        return Promise.resolve({ ...agent, inputs: earlier });
      if (path === "/managed-agents/agent/inputs" && options?.method === "POST")
        return Promise.resolve({ ...input, input_id: "new-input" });
      if (path === "/managed-agents/inputs/new-input")
        return Promise.resolve({ ...input, input_id: "new-input" });
      return Promise.resolve(null);
    });
    const stores = renderWizard(requests, "");
    const user = userEvent.setup();
    await user.type(
      await screen.findByRole("textbox", { name: "Путь к файлу" }),
      settings.selector,
    );
    await user.click(
      screen.getByRole("button", { name: "Сохранить настройки входа" }),
    );
    await screen.findByText(/Черновик входа сохранён/);
    expect(
      requests.mock.calls.filter(
        ([path, options]) =>
          path === "/managed-agents/agent/inputs" && options?.method === "POST",
      ),
    ).toHaveLength(1);
    expect(
      requests.mock.calls.filter(([, options]) => options?.method === "PATCH"),
    ).toHaveLength(0);
    stores.dispose();
  },
  40_000,
);

it("keeps existing input settings read-only and excludes occupied inputs", async () => {
  const occupied = {
    ...input,
    input_id: "occupied",
    source_id: "another-source",
    desired_settings: { ...settings, selector: "/protected/occupied.log" },
  };
  const requests = vi.fn((path: string) => {
    if (path === "/managed-agents") return Promise.resolve([agent]);
    if (path === "/managed-agents/agent")
      return Promise.resolve({ ...agent, inputs: [input, occupied] });
    if (path === "/managed-agents/inputs/input") return Promise.resolve(input);
    return Promise.resolve(null);
  });
  const stores = renderWizard(requests, "", "existing");
  const user = userEvent.setup();
  const chooser = await screen.findByRole("combobox", {
    name: "Свободный вход агента",
  });
  await user.click(chooser);
  expect(
    await screen.findByText(/Файл — \/protected\/source.log/),
  ).toBeTruthy();
  expect(screen.queryByText(/occupied.log/)).toBeNull();
  expect(screen.queryByRole("textbox", { name: "Путь к файлу" })).toBeNull();
  stores.dispose();
});

it("shows the first 50 ordered records from the current run and changes the selected sample", async () => {
  const records = Array.from({ length: 60 }, (_, ordinal) => ({
    timestamp: "2026-12-08T10:00:00Z",
    log: `sample-${ordinal + 1}`,
    delivery_id: `delivery-${ordinal}`,
    ordinal,
  }));
  const ready = {
    ...input,
    sample_run_id: "run",
    sample_ready: true,
    samples: records,
    sample_result: {
      draft_id: "draft",
      sample_run_id: "run",
      state: "applied",
      reason: "content_limit",
      count: 60,
      matches: [settings.selector],
      matches_truncated: false,
    },
  };
  const requests = vi.fn((path: string) => {
    if (path === "/managed-agents") return Promise.resolve([agent]);
    if (path === "/managed-agents/agent") return Promise.resolve(agent);
    if (path === "/managed-agents/inputs/input") return Promise.resolve(ready);
    return Promise.resolve(null);
  });
  const stores = renderWizard(requests);
  const user = userEvent.setup();
  expect(
    await screen.findByText(/Доступно 50 из первых 50 записей/),
  ).toBeTruthy();
  const chooser = screen.getByRole("combobox", {
    name: "Запись для проверки правила",
  });
  await user.click(chooser);
  await user.click(await screen.findByText(/Запись 2: sample-2/));
  expect(screen.getByText("sample-2", { selector: "pre" })).toBeTruthy();
  expect(screen.getByText("Время записи: 2026-12-08T10:00:00Z")).toBeTruthy();
  expect(screen.queryByText(/Запись 51: sample-51/)).toBeNull();
  stores.dispose();
});

it("requires a preview of the currently selected rule before activation", async () => {
  let resolvePreview!: (value: unknown) => void;
  const deferredPreview = new Promise<unknown>((resolve) => {
    resolvePreview = resolve;
  });
  const ready = {
    ...input,
    sample_run_id: "run",
    sample_ready: true,
    samples: [
      {
        timestamp: "2026-12-08T10:00:00Z",
        log: '{"Channel":"Security","EventID":4799}',
        delivery_id: "delivery",
        ordinal: 0,
      },
    ],
    sample_result: {
      draft_id: "draft",
      sample_run_id: "run",
      state: "applied",
      reason: "record_limit",
      count: 1,
      matches: [settings.selector],
      matches_truncated: false,
    },
  };
  const rules = [
    {
      id: "rule-a",
      name: "Rule A",
      version: 1,
      rule: {},
      rule_status: "ready",
    },
    {
      id: "rule-b",
      name: "Rule B",
      version: 1,
      rule: {},
      rule_status: "ready",
    },
  ];
  const requests = vi.fn((path: string, options?: { method?: string }) => {
    if (path === "/managed-agents") return Promise.resolve([agent]);
    if (path === "/managed-agents/agent") return Promise.resolve(agent);
    if (path === "/managed-agents/inputs/input") return Promise.resolve(ready);
    if (path.startsWith("/normalizers?"))
      return Promise.resolve({ items: rules, total: rules.length });
    if (path.startsWith("/sources?"))
      return Promise.resolve({ items: [], total: 0 });
    if (path === "/normalizers/preview" && options?.method === "POST")
      return deferredPreview;
    if (path.startsWith("/managed-agents/inputs/input/activate"))
      return Promise.resolve({ source_id: "source" });
    return Promise.resolve(null);
  });
  const stores = renderWizard(requests, "input", "existing", 2);
  const user = userEvent.setup();
  const chooser = await screen.findByRole("combobox", {
    name: "Свободный нормализатор",
  });
  expect(
    await screen.findByRole("checkbox", { name: "Форматировать JSON" }),
  ).toBeTruthy();
  expect(screen.getByText(/"EventID": 4799/, { selector: "pre" })).toBeTruthy();
  await waitFor(() =>
    expect(screen.queryByText("Загружаем доступные нормализаторы.")).toBeNull(),
  );
  await user.click(chooser);
  await user.click(await screen.findByText("Rule A"));
  await user.click(
    screen.getByRole("button", { name: "Проверить нормализацию записи" }),
  );
  await user.click(chooser);
  await user.click(await screen.findByText("Rule B"));
  await act(async () => {
    resolvePreview({
      status: "complete",
      variant_key: "variant",
      ecs_data: { message: "sample" },
      fluent_bit_collected_at: null,
      diagnostics: [],
      trace: [],
    });
    await deferredPreview;
  });
  expect(
    (
      screen.getByRole("button", {
        name: "Добавить и активировать источник",
      }) as HTMLButtonElement
    ).disabled,
  ).toBe(true);
  expect(screen.queryByText("Нормализация прошла успешно")).toBeNull();
  expect(
    requests.mock.calls.some(([path]) =>
      path.startsWith("/managed-agents/inputs/input/activate"),
    ),
  ).toBe(false);
  stores.dispose();
});

it.each([
  ["failed", "Нормализация не удалась", null, "no_variant_matched"],
  [
    "partial",
    "Нормализация сработала частично",
    { message: "second" },
    "optional_mapping_missing",
  ],
  ["complete", "Нормализация прошла успешно", { message: "second" }, null],
])(
  "checks the selected probe record and explains %s normalization",
  async (status, heading, ecsData, diagnosticCode) => {
    const ready = {
      ...input,
      sample_run_id: "run",
      sample_ready: true,
      samples: ["first", "second"].map((log, ordinal) => ({
        timestamp: "2026-12-08T10:00:00Z",
        log,
        delivery_id: `delivery-${ordinal}`,
        ordinal,
      })),
      sample_result: {
        draft_id: "draft",
        sample_run_id: "run",
        state: "applied",
        reason: "end_of_available_history",
        count: 2,
        matches: [settings.selector],
        matches_truncated: false,
      },
    };
    const rule = {
      id: "rule-a",
      name: "Rule A",
      version: 1,
      rule: {},
      rule_status: "ready",
    };
    let resolvePreview!: (value: unknown) => void;
    const deferredPreview = new Promise<unknown>((resolve) => {
      resolvePreview = resolve;
    });
    const requests = vi.fn(
      (path: string, options?: { method?: string; body?: string }) => {
        if (path === "/managed-agents") return Promise.resolve([agent]);
        if (path === "/managed-agents/agent") return Promise.resolve(agent);
        if (path === "/managed-agents/inputs/input")
          return Promise.resolve(ready);
        if (path.startsWith("/normalizers?"))
          return Promise.resolve({ items: [rule], total: 1 });
        if (path.startsWith("/sources?"))
          return Promise.resolve({ items: [], total: 0 });
        if (path === "/normalizers/preview" && options?.method === "POST")
          return deferredPreview;
        if (path === "/managed-agents/inputs/input/activate")
          return Promise.resolve({ source_id: "source", status: "pending" });
        return Promise.resolve(null);
      },
    );
    const stores = renderWizard(requests, "input", "existing", 2);
    const user = userEvent.setup();
    const record = await screen.findByRole(
      "combobox",
      { name: "Запись для проверки нормализации" },
      { timeout: 8000 },
    );
    expect(
      screen.getByRole("heading", { name: "Нормализатор и проверка" }),
    ).toBeTruthy();
    expect(
      requests.mock.calls.some(
        ([path]) => path === "/managed-agents/inputs/input",
      ),
    ).toBe(true);
    expect(screen.getByText(/Выбрана запись №1 из 2/)).toBeTruthy();
    expect(screen.getByText(/в текущей пробе, в порядке чтения/)).toBeTruthy();
    await user.click(record);
    await user.click(await screen.findByText(/Запись 2 из 2: second/));
    expect(screen.getByText(/Выбрана запись №2 из 2/)).toBeTruthy();
    expect(screen.getByText("second", { selector: "pre" })).toBeTruthy();

    const normalizer = screen.getByRole("combobox", {
      name: "Свободный нормализатор",
    });
    await waitFor(() =>
      expect(
        screen.queryByText("Загружаем доступные нормализаторы."),
      ).toBeNull(),
    );
    await user.click(normalizer);
    await user.click(await screen.findByText("Rule A"));
    const activate = screen.getByRole("button", {
      name: "Добавить и активировать источник",
    }) as HTMLButtonElement;
    expect(activate.disabled).toBe(true);
    await user.click(
      screen.getByRole("button", { name: "Проверить нормализацию записи" }),
    );
    expect(screen.getByText("Проверяем нормализацию записи №2.")).toBeTruthy();
    const previewRequest = requests.mock.calls.find(
      ([path, options]) =>
        path === "/normalizers/preview" && options?.method === "POST",
    );
    expect(JSON.parse(previewRequest?.[1]?.body || "{}")?.sample?.log).toBe(
      "second",
    );
    await act(async () => {
      resolvePreview({
        status,
        variant_key: status === "failed" ? null : "main",
        ecs_data: ecsData,
        fluent_bit_collected_at: null,
        diagnostics: diagnosticCode
          ? [{ code: diagnosticCode, variant: null, block: null, field: null }]
          : [],
        trace: [],
      });
      await deferredPreview;
    });
    expect(await screen.findByRole("heading", { name: heading })).toBeTruthy();
    if (status === "failed") {
      expect(
        screen.getByText(/Ни одно условие варианта не подошло/),
      ).toBeTruthy();
      expect(screen.queryByText("null")).toBeNull();
      expect(
        screen.getByText(/Для этой записи нормализованные поля не получены/),
      ).toBeTruthy();
      expect(
        screen.getByText(/Если нормализация других записей также не удастся/),
      ).toBeTruthy();
    } else {
      expect(
        screen.getByRole("heading", { name: "Полученные поля события" }),
      ).toBeTruthy();
    }
    expect(activate.disabled).toBe(false);
    if (status === "failed") {
      await user.click(activate);
      await waitFor(() =>
        expect(
          requests.mock.calls.some(
            ([path]) => path === "/managed-agents/inputs/input/activate",
          ),
        ).toBe(true),
      );
      await waitFor(() =>
        expect(
          screen.queryByRole("button", {
            name: "Добавить и активировать источник",
          }),
        ).toBeNull(),
      );
    }
    stores.dispose();
  },
);

it.each(["hide", "close"] as const)(
  "keeps an embedded normalizer draft until %s is confirmed",
  async (exitKind) => {
    const ready = {
      ...input,
      sample_run_id: "run",
      sample_ready: true,
      samples: ["first", "second"].map((log, ordinal) => ({
        timestamp: "2026-12-08T10:00:00Z",
        log,
        delivery_id: `delivery-${ordinal}`,
        ordinal,
      })),
      sample_result: {
        draft_id: "draft",
        sample_run_id: "run",
        state: "applied",
        reason: "end_of_available_history",
        count: 2,
        matches: [settings.selector],
        matches_truncated: false,
      },
    };
    const requests = vi.fn((path: string) => {
      if (path === "/managed-agents") return Promise.resolve([agent]);
      if (path === "/managed-agents/agent") return Promise.resolve(agent);
      if (path === "/managed-agents/inputs/input")
        return Promise.resolve(ready);
      if (path.startsWith("/normalizers"))
        return Promise.resolve({ items: [], total: 0 });
      if (path.startsWith("/sources?"))
        return Promise.resolve({ items: [], total: 0 });
      return Promise.resolve(null);
    });
    sessionStorage.setItem(
      "diploma:source-wizard",
      JSON.stringify({
        name: "Synthetic source",
        description: "",
        agentId: "agent",
        inputId: "input",
        inputMode: "existing",
        step: 2,
        savedInputDraft: true,
      }),
    );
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
        permissions: ["normalizers.read", "normalizers.write"],
        authentication_method: "local",
        csrf_token: "csrf",
      };
      stores.session.state = "authenticated";
    });
    stores.api.request = requests as typeof stores.api.request;
    function Harness() {
      const [open, setOpen] = useState(true);
      return (
        <MemoryRouter>
          <StoresProvider stores={stores}>
            <button onClick={() => setOpen(true)}>Открыть мастер снова</button>
            <ManagedSourceWizard
              open={open}
              onClose={() => setOpen(false)}
              onCreated={() => undefined}
            />
          </StoresProvider>
        </MemoryRouter>
      );
    }
    render(<Harness />);
    const record = await screen.findByRole(
      "combobox",
      { name: "Запись для проверки нормализации" },
      { timeout: 8000 },
    );
    fireEvent.click(
      screen.getByRole("button", { name: "Создать нормализатор здесь" }),
    );
    const editorName = screen.getByRole("textbox", {
      name: "Имя",
    }) as HTMLInputElement;
    fireEvent.change(editorName, {
      target: { value: "Незавершённое правило" },
    });
    expect(record.closest(".ant-select")?.className).toContain(
      "ant-select-disabled",
    );
    expect(
      (screen.getByRole("button", { name: "Назад" }) as HTMLButtonElement)
        .disabled,
    ).toBe(true);
    expect(
      (
        screen.getByRole("button", {
          name: "Добавить и активировать источник",
        }) as HTMLButtonElement
      ).disabled,
    ).toBe(true);
    expect(screen.getByText(/либо добавить источник/)).toBeTruthy();

    const wizard = screen
      .getByText("Новый собственный источник")
      .closest('[role="dialog"]') as HTMLElement;
    const requestExit = () =>
      fireEvent.click(
        exitKind === "hide"
          ? screen.getByRole("button", { name: "Скрыть создание" })
          : within(wizard).getByRole("button", { name: "Close" }),
      );
    requestExit();
    const confirmation = (
      await screen.findByText("Закрыть создание нормализатора?")
    ).closest('[role="dialog"]') as HTMLElement;
    expect(confirmation).toBeTruthy();
    fireEvent.click(
      within(confirmation).getByRole("button", { name: "Отмена" }),
    );
    expect(editorName.value).toBe("Незавершённое правило");
    requestExit();
    fireEvent.click(
      within(confirmation).getByRole("button", {
        name: exitKind === "hide" ? "Закрыть создание" : "Закрыть мастер",
      }),
    );
    if (exitKind === "hide") {
      expect(screen.queryByRole("textbox", { name: "Имя" })).toBeNull();
      expect(record.closest(".ant-select")?.className).not.toContain(
        "ant-select-disabled",
      );
      stores.dispose();
      return;
    }
    await waitFor(() =>
      expect(
        screen.queryByRole("dialog", { name: "Новый собственный источник" }),
      ).toBeNull(),
    );
    fireEvent.click(
      screen.getByRole("button", { name: "Открыть мастер снова" }),
    );
    await screen.findByRole(
      "combobox",
      { name: "Запись для проверки нормализации" },
      { timeout: 8000 },
    );
    fireEvent.click(
      screen.getByRole("button", { name: "Создать нормализатор здесь" }),
    );
    expect(
      (screen.getByRole("textbox", { name: "Имя" }) as HTMLInputElement).value,
    ).toBe("");
    stores.dispose();
  },
  40_000,
);

it("keeps the embedded editor open while its normalizer save is pending", async () => {
  const ready = {
    ...input,
    sample_run_id: "run",
    sample_ready: true,
    samples: [
      {
        timestamp: "2026-12-08T10:00:00Z",
        log: "entry",
        delivery_id: "delivery",
        ordinal: 0,
      },
    ],
    sample_result: {
      draft_id: "draft",
      sample_run_id: "run",
      state: "applied",
      reason: "record_limit",
      count: 1,
      matches: [settings.selector],
      matches_truncated: false,
    },
  };
  const rule = emptyRule();
  rule.variants[0].when.value = "entry";
  const saved = {
    id: "normalizer-1",
    name: "Saved rule",
    description: null,
    rule,
    version: 1,
    rule_status: "ready",
    created_by_user_id: "user",
    updated_by_user_id: "user",
    created_at: "2026-01-01T00:00:00Z",
    updated_at: "2026-01-01T00:00:00Z",
  };
  let resolveSave!: (value: typeof saved) => void;
  const pendingSave = new Promise<typeof saved>((resolve) => {
    resolveSave = resolve;
  });
  const requests = vi.fn((path: string, options?: { method?: string }) => {
    if (path === "/managed-agents") return Promise.resolve([agent]);
    if (path === "/managed-agents/agent") return Promise.resolve(agent);
    if (path === "/managed-agents/inputs/input") return Promise.resolve(ready);
    if (path === "/normalizers" && options?.method === "POST")
      return pendingSave;
    if (path.startsWith("/normalizers"))
      return Promise.resolve({ items: [], total: 0 });
    if (path.startsWith("/sources?"))
      return Promise.resolve({ items: [], total: 0 });
    return Promise.resolve(null);
  });
  sessionStorage.setItem(
    "diploma:source-wizard",
    JSON.stringify({
      name: "Synthetic source",
      description: "",
      agentId: "agent",
      inputId: "input",
      inputMode: "existing",
      step: 2,
    }),
  );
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
      permissions: ["normalizers.read", "normalizers.write"],
      authentication_method: "local",
      csrf_token: "csrf",
    };
    stores.session.state = "authenticated";
  });
  stores.api.request = requests as typeof stores.api.request;
  render(
    <MemoryRouter>
      <StoresProvider stores={stores}>
        <ManagedSourceWizard
          open
          onClose={() => undefined}
          onCreated={() => undefined}
        />
      </StoresProvider>
    </MemoryRouter>,
  );
  await screen.findByRole(
    "combobox",
    { name: "Запись для проверки нормализации" },
    { timeout: 8000 },
  );
  fireEvent.click(
    screen.getByRole("button", { name: "Создать нормализатор здесь" }),
  );
  fireEvent.change(screen.getByRole("textbox", { name: "Имя" }), {
    target: { value: "Saved rule" },
  });
  fireEvent.click(screen.getByRole("button", { name: "JSON" }));
  fireEvent.change(
    screen.getByRole("textbox", { name: "Полный JSON RuleV1" }),
    { target: { value: JSON.stringify(rule) } },
  );
  fireEvent.click(screen.getByRole("button", { name: "Создать" }));
  await waitFor(() =>
    expect(
      requests.mock.calls.some(
        ([path, options]) =>
          path === "/normalizers" && options?.method === "POST",
      ),
    ).toBe(true),
  );
  expect(screen.getByText(/Сохраняем нормализатор/)).toBeTruthy();
  expect(
    (
      screen.getByRole("button", {
        name: "Скрыть создание",
      }) as HTMLButtonElement
    ).disabled,
  ).toBe(true);
  const wizard = screen
    .getByText("Новый собственный источник")
    .closest('[role="dialog"]') as HTMLElement;
  fireEvent.click(within(wizard).getByRole("button", { name: "Close" }));
  expect(screen.queryByRole("button", { name: "Закрыть мастер" })).toBeNull();
  expect(screen.getByRole("textbox", { name: "Имя" })).toBeTruthy();
  await act(async () => {
    resolveSave(saved);
    await pendingSave;
  });
  await waitFor(() =>
    expect(screen.queryByRole("textbox", { name: "Имя" })).toBeNull(),
  );
  stores.dispose();
});

it("asks for a fresh probe when legacy sample order cannot be verified", async () => {
  const ready = {
    ...input,
    sample_run_id: "old-run",
    sample_ready: true,
    samples: [
      {
        timestamp: "2026-12-08T10:00:00Z",
        log: "old sample",
        delivery_id: "old-delivery",
        ordinal: null,
      },
    ],
    sample_result: {
      draft_id: "draft",
      sample_run_id: "old-run",
      state: "applied",
      reason: null,
      count: 1,
      matches: [settings.selector],
      matches_truncated: false,
    },
  };
  const requests = vi.fn((path: string) => {
    if (path === "/managed-agents") return Promise.resolve([agent]);
    if (path === "/managed-agents/agent") return Promise.resolve(agent);
    if (path === "/managed-agents/inputs/input") return Promise.resolve(ready);
    return Promise.resolve(null);
  });
  const stores = renderWizard(requests);
  expect(
    await screen.findByText(/Порядок записей прежней проверки неизвестен/),
  ).toBeTruthy();
  expect(screen.queryByText("old sample")).toBeNull();
  expect(
    (screen.getByRole("button", { name: "Далее" }) as HTMLButtonElement)
      .disabled,
  ).toBe(true);
  stores.dispose();
});

it("keeps the first step when an empty name is submitted with Enter", async () => {
  const requests = vi.fn((path: string) => {
    if (path === "/managed-agents") return Promise.resolve([agent]);
    return Promise.resolve(null);
  });
  const stores = renderWizard(requests, "", "new", 0);
  const user = userEvent.setup();
  const name = await screen.findByRole("textbox", { name: "Название" });
  await user.clear(name);
  await user.type(name, "{Enter}");
  expect(screen.getByRole("heading", { name: "Общие сведения" })).toBeTruthy();
  expect(
    screen.queryByRole("heading", { name: "Агент и отдельный вход" }),
  ).toBeNull();
  stores.dispose();
});

it("restores an older selected input without enabling its settings editor", async () => {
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
  const requests = vi.fn((path: string) => {
    if (path === "/managed-agents") return Promise.resolve([agent]);
    if (path === "/managed-agents/agent") return Promise.resolve(agent);
    if (path === "/managed-agents/inputs/input") return Promise.resolve(input);
    return Promise.resolve(null);
  });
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
  expect(
    await screen.findByRole("combobox", { name: "Свободный вход агента" }),
  ).toBeTruthy();
  expect(screen.queryByRole("textbox", { name: "Путь к файлу" })).toBeNull();
  stores.dispose();
});
