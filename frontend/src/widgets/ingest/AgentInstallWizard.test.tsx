import { useState } from "react";
import { afterEach, expect, it, vi } from "vitest";
import { cleanup, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { runInAction } from "mobx";
import { StoresProvider } from "../../app/providers/StoresProvider";
import { AppStores } from "../../app/stores/AppStores";
import { ApiError } from "../../app/api/client";
import { AgentInstallWizard } from "./AgentInstallWizard";

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  sessionStorage.clear();
});

function agentRecord(
  id: string,
  name: string,
  registered: boolean,
  os_kind: "linux" | "windows" = "linux",
) {
  return {
    agent_id: id,
    name,
    os_kind,
    registered,
    revoked: false,
    deleted: false,
    last_seen_at: null,
    inputs: [],
  };
}

it("keeps HTTPS trust and the code in host setup and observes registration without another mutation", async () => {
  const stores = new AppStores();
  let detailReads = 0;
  const requests = vi.fn(
    (
      path: string,
      options?: {
        method?: string;
        body?: string;
        headers?: Record<string, string>;
      },
    ) => {
      if (path === "/managed-agents" && options?.method !== "POST")
        return Promise.resolve([]);
      if (path === "/managed-agents" && options?.method === "POST")
        return Promise.resolve({
          agent_id: "agent",
          registration_code: "one-time-code",
          expires_at: "2027-01-01T00:00:00Z",
        });
      if (path === "/managed-agents/agent") {
        detailReads += 1;
        return Promise.resolve({
          agent_id: "agent",
          name: "Host A",
          os_kind: "linux",
          registered: detailReads > 1,
          revoked: false,
          deleted: false,
          last_seen_at: null,
          inputs: [],
        });
      }
      return Promise.resolve(null);
    },
  );
  stores.api.request = requests as typeof stores.api.request;
  const onCreated = vi.fn();
  const user = userEvent.setup();
  render(
    <StoresProvider stores={stores}>
      <AgentInstallWizard
        open
        onClose={() => undefined}
        onCreated={onCreated}
      />
    </StoresProvider>,
  );
  await user.type(screen.getByRole("textbox"), "Host A");
  await user.click(screen.getByRole("button", { name: "Создать регистрацию" }));
  await screen.findByText("one-time-code");
  expect(
    screen.getByText("sudo /opt/diploma-managed-agent/managed-agent setup"),
  ).toBeTruthy();
  expect(screen.queryByRole("textbox", { name: /HTTPS/i })).toBeNull();
  expect(
    screen.queryByRole("button", { name: "Проверить регистрацию" }),
  ).toBeNull();
  const creation = requests.mock.calls.filter(
    ([path, options]) =>
      path === "/managed-agents" && options?.method === "POST",
  );
  expect(creation).toHaveLength(1);
  expect(JSON.parse(creation[0][1]?.body || "{}")).toEqual({
    name: "Host A",
    os_kind: "linux",
  });
  expect(creation[0][1]?.headers?.["Idempotency-Key"]).toMatch(
    /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i,
  );
  await waitFor(() => expect(detailReads).toBeGreaterThan(1), {
    timeout: 6000,
  });
  await screen.findByText("Регистрация подтверждена сервером");
  expect(screen.queryByText("one-time-code")).toBeNull();
  expect(creation).toHaveLength(1);
  stores.dispose();
});

it("keeps the same creation key across a lost response, empty read and close", async () => {
  const stores = new AppStores();
  let createCalls = 0;
  const requests = vi.fn(
    (
      path: string,
      options?: { method?: string; headers?: Record<string, string> },
    ) => {
      if (path === "/managed-agents" && options?.method !== "POST")
        return Promise.resolve([]);
      if (path === "/managed-agents" && options?.method === "POST") {
        createCalls += 1;
        return createCalls === 1
          ? Promise.reject(new ApiError(0, "network_error"))
          : Promise.resolve({
              agent_id: "new-agent",
              registration_code: "recovered-code",
              expires_at: "2027-01-01T00:00:00Z",
            });
      }
      if (path === "/managed-agents/new-agent")
        return Promise.resolve(agentRecord("new-agent", "Host B", false));
      return Promise.resolve(null);
    },
  );
  stores.api.request = requests as typeof stores.api.request;
  const onCreated = vi.fn();
  function Harness() {
    const [open, setOpen] = useState(true);
    return (
      <StoresProvider stores={stores}>
        <button onClick={() => setOpen(true)}>Открыть мастер</button>
        <AgentInstallWizard
          open={open}
          onClose={() => setOpen(false)}
          onCreated={onCreated}
        />
      </StoresProvider>
    );
  }
  const user = userEvent.setup();
  render(<Harness />);
  await user.type(screen.getByRole("textbox"), "Host B");
  await user.click(screen.getByRole("button", { name: "Создать регистрацию" }));
  await screen.findByText("Результат создания регистрации неизвестен");
  expect(
    (
      screen.getByRole("button", {
        name: "Создать регистрацию",
      }) as HTMLButtonElement
    ).disabled,
  ).toBe(true);
  expect(createCalls).toBe(1);
  await user.click(screen.getByRole("button", { name: "Закрыть" }));
  await user.click(screen.getByRole("button", { name: "Открыть мастер" }));
  await screen.findByText("Результат создания регистрации неизвестен");
  expect(
    (
      screen.getByRole("button", {
        name: "Создать регистрацию",
      }) as HTMLButtonElement
    ).disabled,
  ).toBe(true);
  await user.click(
    screen.getByRole("button", { name: "Прочитать список агентов" }),
  );
  await screen.findByText(/Новая запись пока не видна/);
  expect(
    (
      screen.getByRole("button", {
        name: "Создать регистрацию",
      }) as HTMLButtonElement
    ).disabled,
  ).toBe(true);
  await user.click(
    screen.getByRole("button", { name: "Повторить с тем же ключом" }),
  );
  await screen.findByText("recovered-code");
  expect(createCalls).toBe(2);
  const posts = requests.mock.calls.filter(
    ([path, options]) =>
      path === "/managed-agents" && options?.method === "POST",
  );
  expect(posts[0][1]?.headers?.["Idempotency-Key"]).toBe(
    posts[1][1]?.headers?.["Idempotency-Key"],
  );
  expect(
    sessionStorage.getItem("diploma:managed-agent-create-intent"),
  ).toBeNull();
  expect(onCreated).toHaveBeenCalledTimes(1);
  stores.dispose();
});

it("reads a possible registered agent after the one-time code becomes unavailable", async () => {
  const stores = new AppStores();
  let createCalls = 0;
  const requests = vi.fn(
    (
      path: string,
      options?: { method?: string; headers?: Record<string, string> },
    ) => {
      if (path === "/managed-agents" && options?.method !== "POST")
        return Promise.resolve(
          createCalls === 0 ? [] : [agentRecord("new-agent", "Host C", true)],
        );
      if (path === "/managed-agents" && options?.method === "POST") {
        createCalls += 1;
        if (createCalls === 1)
          return Promise.reject(new ApiError(0, "network_error"));
        if (createCalls === 2)
          return Promise.reject(
            new ApiError(409, "registration_code_unavailable"),
          );
        return Promise.resolve({
          agent_id: "replacement-agent",
          registration_code: "replacement-code",
          expires_at: "2027-01-01T00:00:00Z",
        });
      }
      if (path === "/managed-agents/new-agent")
        return Promise.resolve(agentRecord("new-agent", "Host C", true));
      if (path === "/managed-agents/replacement-agent")
        return Promise.resolve(
          agentRecord("replacement-agent", "Host C", false),
        );
      return Promise.resolve(null);
    },
  );
  stores.api.request = requests as typeof stores.api.request;
  const user = userEvent.setup();
  render(
    <StoresProvider stores={stores}>
      <AgentInstallWizard
        open
        onClose={() => undefined}
        onCreated={() => undefined}
      />
    </StoresProvider>,
  );
  await user.type(screen.getByRole("textbox"), "Host C");
  await user.click(screen.getByRole("button", { name: "Создать регистрацию" }));
  await screen.findByText("Результат создания регистрации неизвестен");
  expect(createCalls).toBe(1);
  await user.click(
    screen.getByRole("button", { name: "Повторить с тем же ключом" }),
  );
  await screen.findByText(/Код этой операции использован или истёк/);
  await user.click(
    screen.getByRole("button", { name: "Прочитать список агентов" }),
  );
  expect(
    await screen.findByRole("link", {
      name: "Открыть карточку возможного агента",
    }),
  ).toHaveProperty("href", "http://localhost:3000/agents/new-agent");
  const createButton = await screen.findByRole("button", {
    name: "Создать регистрацию",
  });
  expect((createButton as HTMLButtonElement).disabled).toBe(true);
  expect(createCalls).toBe(2);
  expect(screen.queryByText(/one-time-code|recovered-code/)).toBeNull();
  expect(
    (
      screen.getByRole("button", {
        name: "Начать новую регистрацию после проверки",
      }) as HTMLButtonElement
    ).disabled,
  ).toBe(true);
  await user.click(screen.getByRole("checkbox"));
  await user.click(
    screen.getByRole("button", {
      name: "Начать новую регистрацию после проверки",
    }),
  );
  expect(
    (
      screen.getByRole("button", {
        name: "Создать регистрацию",
      }) as HTMLButtonElement
    ).disabled,
  ).toBe(false);
  await user.click(screen.getByRole("button", { name: "Создать регистрацию" }));
  await screen.findByText("replacement-code");
  expect(createCalls).toBe(3);
  const keys = requests.mock.calls
    .filter(
      ([path, options]) =>
        path === "/managed-agents" && options?.method === "POST",
    )
    .map(([, options]) => options?.headers?.["Idempotency-Key"]);
  expect(keys[0]).toBe(keys[1]);
  expect(keys[2]).not.toBe(keys[0]);
  stores.dispose();
});

it("keeps the original key after an inconclusive retry error and wizard remount", async () => {
  const stores = new AppStores();
  runInAction(() => {
    stores.session.state = "anonymous";
  });
  let posts = 0;
  const requests = vi.fn(
    (
      path: string,
      options?: { method?: string; headers?: Record<string, string> },
    ) => {
      if (path === "/managed-agents" && options?.method !== "POST")
        return Promise.resolve([]);
      if (path === "/managed-agents" && options?.method === "POST") {
        posts += 1;
        if (posts === 1)
          return Promise.reject(new ApiError(0, "network_error"));
        if (posts === 2)
          return Promise.reject(new ApiError(429, "rate_limited"));
        return Promise.resolve({
          agent_id: "agent-after-retry",
          registration_code: "same-intent-code",
          expires_at: "2027-01-01T00:00:00Z",
        });
      }
      if (path === "/managed-agents/agent-after-retry")
        return Promise.resolve(
          agentRecord("agent-after-retry", "Host E", false),
        );
      return Promise.resolve(null);
    },
  );
  stores.api.request = requests as typeof stores.api.request;
  function Harness() {
    const [version, setVersion] = useState(0);
    return (
      <StoresProvider stores={stores}>
        <button onClick={() => setVersion((value) => value + 1)}>
          Пересоздать мастер
        </button>
        <AgentInstallWizard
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
  await user.type(screen.getByRole("textbox"), "Host E");
  await user.click(screen.getByRole("button", { name: "Создать регистрацию" }));
  await screen.findByText("Результат создания регистрации неизвестен");
  await user.click(
    screen.getByRole("button", { name: "Повторить с тем же ключом" }),
  );
  await screen.findByText("Результат создания регистрации неизвестен");
  await user.click(screen.getByRole("button", { name: "Пересоздать мастер" }));
  expect(
    screen.getByRole("button", { name: "Создать регистрацию" }),
  ).toHaveProperty("disabled", true);
  await user.click(
    screen.getByRole("button", { name: "Повторить с тем же ключом" }),
  );
  await screen.findByText("same-intent-code");
  const keys = requests.mock.calls
    .filter(
      ([path, options]) =>
        path === "/managed-agents" && options?.method === "POST",
    )
    .map(([, options]) => options?.headers?.["Idempotency-Key"]);
  expect(new Set(keys).size).toBe(1);
  expect(keys).toHaveLength(3);
  stores.dispose();
});

it("hides an expired one-time code while continuing to observe registration", async () => {
  const stores = new AppStores();
  let detailReads = 0;
  const requests = vi.fn((path: string, options?: { method?: string }) => {
    if (path === "/managed-agents" && options?.method !== "POST")
      return Promise.resolve([]);
    if (path === "/managed-agents" && options?.method === "POST")
      return Promise.resolve({
        agent_id: "expired-agent",
        registration_code: "expired-code",
        expires_at: "2000-01-01T00:00:00Z",
      });
    if (path === "/managed-agents/expired-agent") {
      detailReads += 1;
      return Promise.resolve(agentRecord("expired-agent", "Host D", false));
    }
    return Promise.resolve(null);
  });
  stores.api.request = requests as typeof stores.api.request;
  const user = userEvent.setup();
  render(
    <StoresProvider stores={stores}>
      <AgentInstallWizard
        open
        onClose={() => undefined}
        onCreated={() => undefined}
      />
    </StoresProvider>,
  );
  await user.type(screen.getByRole("textbox"), "Host D");
  await user.click(screen.getByRole("button", { name: "Создать регистрацию" }));
  await screen.findByText("Срок одноразового кода истёк");
  expect(screen.queryByText("expired-code")).toBeNull();
  await waitFor(() => expect(detailReads).toBeGreaterThan(1), {
    timeout: 6000,
  });
  stores.dispose();
});

const rockyRpm = {
  file: "diploma-managed-agent-0.1.11-1.x86_64.rpm",
  sha256: "78108379097e34292032ac98e3a524d16765bc97f083de966c440044328f43e4",
  install: "sudo rpm -ivh <пакет.rpm>",
};

it.each([
  {
    label: "Ubuntu 24.04 x64",
    file: "diploma-managed-agent_0.1.11+ubuntu2404_amd64.deb",
    sha256: "d2d5c46c62e032f0c3c5442e6dbb5f32c404b45a783f17bdd8743b43f462fed9",
    install: "sudo dpkg -i <пакет.deb>",
  },
  {
    label: "Ubuntu 26.04 x64",
    file: "diploma-managed-agent_0.1.11+ubuntu2604_amd64.deb",
    sha256: "367aeae92e789200d85cd40f932893bbcc1dc86298ade988ca331fdbfc578af4",
    install: "sudo dpkg -i <пакет.deb>",
  },
  {
    label: "Debian 13 x64",
    file: "diploma-managed-agent_0.1.11+debian13_amd64.deb",
    sha256: "4019f9150175c3226e8da7f2b2629250c21b20c1fc527b2f4407efc8b91dc2fd",
    install: "sudo dpkg -i <пакет.deb>",
  },
  { label: "Rocky Linux 9.5 x64", ...rockyRpm },
  { label: "Rocky Linux 10.3 x64", ...rockyRpm },
  {
    label: "Windows 11 x64",
    file: "diploma-managed-agent_0.1.11_windows11_x64.msi",
    sha256: "b8f64ae5a18e60f5f8da0097e91c3c0d2ba982a5912a8b058918be4c81a1da40",
    install: "Установите MSI с правами администратора",
  },
])(
  "shows the release package and checksum for $label",
  async ({ label, file, sha256, install }) => {
    const stores = new AppStores();
    const osKind = file.endsWith(".msi") ? "windows" : "linux";
    const requests = vi.fn(
      (path: string, options?: { method?: string; body?: string }) => {
        if (path === "/managed-agents" && options?.method === "POST")
          return Promise.resolve({
            agent_id: "agent",
            registration_code: "setup-code",
            expires_at: new Date(Date.now() + 60_000).toISOString(),
          });
        if (path === "/managed-agents/agent")
          return Promise.resolve(agentRecord("agent", "Host", true, osKind));
        return Promise.resolve([]);
      },
    );
    stores.api.request = requests as typeof stores.api.request;
    const user = userEvent.setup();
    render(
      <StoresProvider stores={stores}>
        <AgentInstallWizard
          open
          onClose={() => undefined}
          onCreated={() => undefined}
        />
      </StoresProvider>,
    );
    const initial = screen.getByText("Ubuntu 24.04 x64");
    if (label !== "Ubuntu 24.04 x64") {
      await user.click(initial);
      await user.click(await screen.findByText(label));
    }
    expect(screen.getByText("SHA256SUMS-0.1.11.txt")).toBeTruthy();
    expect(screen.getByText(file)).toBeTruthy();
    expect(screen.getByText(sha256)).toBeTruthy();
    await user.type(screen.getByRole("textbox"), "Host");
    await user.click(
      screen.getByRole("button", { name: "Создать регистрацию" }),
    );
    await screen.findByText("Регистрация подтверждена сервером");
    const posts = requests.mock.calls.filter(
      ([path, options]) =>
        path === "/managed-agents" && options?.method === "POST",
    );
    expect(posts).toHaveLength(1);
    expect(JSON.parse(posts[0][1]?.body || "{}").os_kind).toBe(osKind);
    expect(screen.getByText(file)).toBeTruthy();
    expect(screen.getByText(sha256)).toBeTruthy();
    expect(screen.getByText(install)).toBeTruthy();
    stores.dispose();
  },
);

it("resets the package choice after closing and reopening the wizard", async () => {
  const stores = new AppStores();
  function Harness() {
    const [open, setOpen] = useState(true);
    return (
      <StoresProvider stores={stores}>
        <button onClick={() => setOpen(true)}>Открыть мастер</button>
        <AgentInstallWizard
          open={open}
          onClose={() => setOpen(false)}
          onCreated={() => undefined}
        />
      </StoresProvider>
    );
  }
  const user = userEvent.setup();
  render(<Harness />);
  expect(screen.getByText("SHA256SUMS-0.1.11.txt")).toBeTruthy();
  expect(
    screen.getByText("diploma-managed-agent_0.1.11+ubuntu2404_amd64.deb"),
  ).toBeTruthy();
  await user.click(screen.getByText("Ubuntu 24.04 x64"));
  await user.click(await screen.findByText("Windows 11 x64"));
  await screen.findByText("diploma-managed-agent_0.1.11_windows11_x64.msi");
  await user.click(screen.getByRole("button", { name: "Закрыть" }));
  await user.click(screen.getByRole("button", { name: "Открыть мастер" }));
  await screen.findByText(/ubuntu2404_amd64\.deb/);
  expect(screen.queryByText(/windows11_x64\.msi/)).toBeNull();
  stores.dispose();
});
