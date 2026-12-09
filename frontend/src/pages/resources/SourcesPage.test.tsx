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
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { ApiError } from "../../app/api/client";
import {
  ManagedApi,
  type ManagedInput,
  type SourceTelemetry,
} from "../../app/api/managed";
import { ResourcesApi } from "../../app/api/resources";
import { StoresProvider } from "../../app/providers/StoresProvider";
import { AppStores } from "../../app/stores/AppStores";
import { SourcesPage } from "./SourcesPage";

const sourceId = "00000000-0000-4000-8000-000000000101";
const inputId = "00000000-0000-4000-8000-000000000102";
const agentId = "00000000-0000-4000-8000-000000000103";

vi.mock("./SourceTelemetryView", () => ({ SourceTelemetryView: () => null }));

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function mount(initial: "active" | "paused", card = false) {
  let state: string = initial;
  let revision = 4;
  let command: ManagedInput["command"] = null;
  const source = {
    id: sourceId,
    name: "Проверочный источник",
    source_type: "kafka",
    topic_name: "test-topic",
    connection_id: null,
    normalizer_id: null,
    is_enabled: true,
    is_archived: false,
    removal_state: null,
    removal_unknown_checked_at: null,
    removal_risk_accepted: false,
    removal_risk_accepted_by_user_id: null,
    removal_risk_accepted_at: null,
    removal_risk_reason: null,
    created_at: new Date().toISOString(),
    updated_at: new Date().toISOString(),
  };
  const input = () =>
    ({
      input_id: inputId,
      agent_id: agentId,
      source_id: sourceId,
      draft_id: "draft",
      desired_revision: 4,
      applied_revision: 4,
      desired_settings: {
        kind: "file",
        selector: "/tmp/check.log",
        read_from_head: true,
      },
      applied_settings: {},
      sample_run_id: null,
      sample_ready: true,
      frozen: true,
      state,
      command,
      warning: null,
      drain_warning: null,
      uncertain_delivery_risk_accepted_at: null,
    }) as ManagedInput;
  const agent = () => ({
    agent_id: agentId,
    name: "Проверочный агент",
    host_name: null,
    os_kind: "linux" as const,
    registered: true,
    revoked: false,
    deleted: false,
    revoke_pending: false,
    desired_revision: revision,
    applied_revision: revision,
    terminal_revision: revision,
    last_seen_at: null,
    observations: {},
  });
  vi.spyOn(ResourcesApi.prototype, "kafkaSources").mockImplementation(
    async () => ({
      items: [source] as never,
      total: 1,
      limit: 20,
      offset: 0,
    }),
  );
  vi.spyOn(ResourcesApi.prototype, "kafkaSource").mockImplementation(
    async () => source as never,
  );
  vi.spyOn(ResourcesApi.prototype, "legacySourceLinks").mockResolvedValue([]);
  vi.spyOn(ManagedApi.prototype, "sourceLinks").mockImplementation(async () => [
    { source_id: sourceId, agent: agent(), input: input() },
  ]);
  vi.spyOn(ManagedApi.prototype, "sourceTelemetry").mockRejectedValue(
    new Error("telemetry unavailable"),
  );
  const readInput = vi
    .spyOn(ManagedApi.prototype, "input")
    .mockImplementation(async () => input());
  vi.spyOn(ManagedApi.prototype, "agent").mockImplementation(async () =>
    agent(),
  );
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
      permissions: ["sources.read", "sources.write", "agents.read"],
      authentication_method: "local",
      csrf_token: "csrf",
    };
    stores.session.state = "authenticated";
  });
  const view = render(
    <StoresProvider stores={stores}>
      <MemoryRouter
        initialEntries={[card ? `/sources/${sourceId}` : "/sources"]}
      >
        <Routes>
          <Route path="/sources" element={<SourcesPage />} />
          <Route path="/sources/:id" element={<SourcesPage />} />
        </Routes>
      </MemoryRouter>
    </StoresProvider>,
  );
  return {
    ...view,
    setState(next: string) {
      state = next;
    },
    setRevision(next: number) {
      revision = next;
    },
    setCommand(kind: string, commandRevision: number) {
      command = {
        kind,
        revision: commandRevision,
        state: "accepted",
        transition_at: new Date().toISOString(),
        reason: null,
      };
    },
    readInput,
  };
}

it("shows the command in progress after POST and follows it through drain to pause", async () => {
  const fixture = mount("active");
  const user = userEvent.setup();
  await user.click(await screen.findByRole("button", { name: "Остановить" }));
  let accept!: (input: ManagedInput) => void;
  vi.spyOn(ManagedApi.prototype, "inputAction").mockImplementation(
    () =>
      new Promise<ManagedInput>((resolve) => {
        accept = resolve;
      }),
  );
  await user.click(
    within(screen.getByRole("dialog")).getByRole("button", {
      name: /Остановить/,
    }),
  );
  expect(
    within(screen.getByRole("dialog")).getByRole<HTMLButtonElement>("button", {
      name: /Остановить/,
    }).disabled,
  ).toBe(true);
  fixture.setState("stopping");
  fixture.setRevision(5);
  accept({
    input_id: inputId,
    source_id: sourceId,
    state: "stopping",
  } as ManagedInput);
  await waitFor(() =>
    expect(
      screen.getAllByText(/Остановка и обработка остатка/).length,
    ).toBeGreaterThan(0),
  );
  fixture.setState("draining");
  await waitFor(
    () =>
      expect(
        screen.getAllByText("Ожидается обработка остатка").length,
      ).toBeGreaterThan(0),
    { timeout: 8000 },
  );
  fixture.setState("paused");
  await waitFor(
    () =>
      expect(screen.getByRole("button", { name: "Возобновить" })).toBeTruthy(),
    { timeout: 8000 },
  );
  fixture.unmount();
}, 40_000);

it.each([
  ["active", "stop", "paused", "Остановить"],
  ["paused", "resume", "active", "Возобновить"],
] as const)(
  "resolves an unknown %s response from the observed target",
  async (initial, action, target, label) => {
    const fixture = mount(initial);
    const user = userEvent.setup();
    await user.click(await screen.findByRole("button", { name: label }));
    vi.spyOn(ManagedApi.prototype, "inputAction").mockRejectedValue(
      new ApiError(0, "lost response"),
    );
    await user.click(
      within(screen.getByRole("dialog")).getByRole("button", { name: label }),
    );
    await screen.findByText("Результат команды неизвестен");
    fixture.setState(target);
    fixture.setRevision(5);
    fixture.setCommand(action === "stop" ? "stop_source" : "resume_source", 5);
    await user.click(
      screen.getByRole("button", { name: "Обновить состояние" }),
    );
    await waitFor(() => expect(fixture.readInput).toHaveBeenCalled());
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull(), {
      timeout: 5000,
    });
    expect(
      screen.queryByRole("button", { name: "Обновить состояние" }),
    ).toBeNull();
  },
  30_000,
);

it.each([
  ["active", "Остановить"],
  ["paused", "Возобновить"],
] as const)(
  "allows retry from %s only after GET proves the original state and unchanged revision",
  async (initial, label) => {
    const fixture = mount(initial);
    const user = userEvent.setup();
    await user.click(await screen.findByRole("button", { name: label }));
    const action = vi
      .spyOn(ManagedApi.prototype, "inputAction")
      .mockRejectedValue(new ApiError(0, "lost response"));
    await user.click(
      within(screen.getByRole("dialog")).getByRole("button", { name: label }),
    );
    await screen.findByText("Результат команды неизвестен");
    await user.click(
      screen.getByRole("button", { name: "Обновить состояние" }),
    );
    await waitFor(() =>
      expect(
        within(screen.getByRole("dialog")).queryByText(
          "Результат команды неизвестен",
        ),
      ).toBeNull(),
    );
    expect(action).toHaveBeenCalledTimes(1);
    expect(
      within(screen.getByRole("dialog")).getByRole<HTMLButtonElement>(
        "button",
        { name: label },
      ).disabled,
    ).toBe(false);
    fixture.unmount();
  },
  30_000,
);

it("keeps the newer command check when two GET responses arrive in reverse order", async () => {
  const fixture = mount("active");
  const user = userEvent.setup();
  await user.click(await screen.findByRole("button", { name: "Остановить" }));
  const post = vi
    .spyOn(ManagedApi.prototype, "inputAction")
    .mockRejectedValue(new ApiError(0, "lost response"));
  await user.click(
    within(screen.getByRole("dialog")).getByRole("button", {
      name: "Остановить",
    }),
  );
  await screen.findByText("Результат команды неизвестен");
  const replies: ((value: ManagedInput) => void)[] = [];
  const reads = vi
    .spyOn(ManagedApi.prototype, "input")
    .mockImplementation(
      () => new Promise<ManagedInput>((resolve) => replies.push(resolve)),
    );
  await user.click(screen.getByRole("button", { name: "Обновить состояние" }));
  expect(
    screen.getByRole("status", { name: "Проверка состояния" }),
  ).toBeTruthy();
  const stale = {
    input_id: inputId,
    source_id: sourceId,
    state: "active",
    desired_revision: 4,
  } as ManagedInput;
  fixture.setState("stopping");
  fixture.setRevision(5);
  fixture.setCommand("stop_source", 5);
  await user.click(screen.getByRole("button", { name: "Обновить состояние" }));
  expect(reads).toHaveBeenCalledTimes(2);
  expect(reads.mock.calls[0][1]?.aborted).toBe(true);
  replies[1]({
    ...stale,
    state: "stopping",
    command: {
      kind: "stop_source",
      revision: 5,
      state: "accepted",
      transition_at: new Date().toISOString(),
      reason: null,
    },
  });
  await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  replies[0](stale);
  await waitFor(() =>
    expect(
      screen.getAllByText(/Остановка и обработка остатка/).length,
    ).toBeGreaterThan(0),
  );
  expect(screen.queryByRole("dialog")).toBeNull();
  expect(post).toHaveBeenCalledTimes(1);
  fixture.unmount();
}, 30_000);

it.each(["close", "leave"] as const)(
  "ignores a command check after %s",
  async (exit) => {
    const fixture = mount("active");
    const user = userEvent.setup();
    await user.click(await screen.findByRole("button", { name: "Остановить" }));
    const post = vi
      .spyOn(ManagedApi.prototype, "inputAction")
      .mockRejectedValue(new ApiError(0, "lost response"));
    await user.click(
      within(screen.getByRole("dialog")).getByRole("button", {
        name: "Остановить",
      }),
    );
    await screen.findByText("Результат команды неизвестен");
    let reply!: (value: ManagedInput) => void;
    vi.spyOn(ManagedApi.prototype, "input").mockImplementation(
      () =>
        new Promise<ManagedInput>((resolve) => {
          reply = resolve;
        }),
    );
    await user.click(
      screen.getByRole("button", { name: "Обновить состояние" }),
    );
    if (exit === "close")
      await user.click(
        within(screen.getByRole("dialog")).getByRole("button", {
          name: "Отмена",
        }),
      );
    else fixture.unmount();
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    reply({
      input_id: inputId,
      source_id: sourceId,
      state: "active",
      desired_revision: 4,
    } as ManagedInput);
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(post).toHaveBeenCalledTimes(1);
    if (exit === "close") fixture.unmount();
  },
  30_000,
);

it.each([
  ["active", "stopping", "Остановить"],
  ["paused", "resuming", "Возобновить"],
] as const)(
  "observes an in-flight command from %s after a lost response without repeating POST",
  async (initial, transition, label) => {
    const fixture = mount(initial);
    const user = userEvent.setup();
    await user.click(await screen.findByRole("button", { name: label }));
    const action = vi
      .spyOn(ManagedApi.prototype, "inputAction")
      .mockRejectedValue(new ApiError(0, "lost response"));
    await user.click(
      within(screen.getByRole("dialog")).getByRole("button", { name: label }),
    );
    await screen.findByText("Результат команды неизвестен");
    fixture.setState(transition);
    fixture.setRevision(5);
    fixture.setCommand(
      initial === "active" ? "stop_source" : "resume_source",
      5,
    );
    await user.click(
      screen.getByRole("button", { name: "Обновить состояние" }),
    );
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(action).toHaveBeenCalledTimes(1);
    await waitFor(() =>
      expect(
        screen.getAllByText(/Остановка и обработка остатка|Возобновление:/)
          .length,
      ).toBeGreaterThan(0),
    );
    fixture.unmount();
  },
  30_000,
);

it.each([
  ["active", "stop", "resuming", "active", "Остановить", "Работает"],
  [
    "paused",
    "resume",
    "stopping",
    "paused",
    "Возобновить",
    "Приостановлен после обработки",
  ],
] as const)(
  "does not attribute an opposing transition to a lost %s command",
  async (initial, action, opposing, final, label, finalLabel) => {
    const fixture = mount(initial);
    const user = userEvent.setup();
    await user.click(await screen.findByRole("button", { name: label }));
    const post = vi
      .spyOn(ManagedApi.prototype, "inputAction")
      .mockRejectedValue(new ApiError(0, "lost response"));
    await user.click(
      within(screen.getByRole("dialog")).getByRole("button", { name: label }),
    );
    await screen.findByText("Результат команды неизвестен");
    fixture.setState(opposing);
    fixture.setRevision(6);
    fixture.setCommand(action === "stop" ? "resume_source" : "stop_source", 6);
    await user.click(
      screen.getByRole("button", { name: "Обновить состояние" }),
    );
    await waitFor(() =>
      expect(screen.getByText("Результат команды неизвестен")).toBeTruthy(),
    );
    expect(
      within(screen.getByRole("dialog")).getByRole<HTMLButtonElement>(
        "button",
        { name: label },
      ).disabled,
    ).toBe(true);
    expect(post).toHaveBeenCalledTimes(1);
    fixture.setState(final);
    await user.click(
      screen.getByRole("button", { name: "Обновить состояние" }),
    );
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(
      screen.getByText(
        new RegExp(
          `Сейчас источник: ${finalLabel}.*Исход вашей команды не подтверждён`,
        ),
      ),
    ).toBeTruthy();
    const links = vi.mocked(ManagedApi.prototype.sourceLinks);
    const calls = links.mock.calls.length;
    await new Promise((resolve) => window.setTimeout(resolve, 2700));
    expect(links).toHaveBeenCalledTimes(calls);
    expect(post).toHaveBeenCalledTimes(1);
    fixture.unmount();
  },
  40_000,
);

it("keeps an ambiguous transition unresolved and stops polling after leaving", async () => {
  const fixture = mount("active");
  const user = userEvent.setup();
  await user.click(await screen.findByRole("button", { name: "Остановить" }));
  const post = vi
    .spyOn(ManagedApi.prototype, "inputAction")
    .mockRejectedValue(new ApiError(0, "lost response"));
  await user.click(
    within(screen.getByRole("dialog")).getByRole("button", {
      name: "Остановить",
    }),
  );
  await screen.findByText("Результат команды неизвестен");
  fixture.setState("stopping");
  fixture.setRevision(6);
  fixture.setCommand("stop_source", 6);
  await user.click(screen.getByRole("button", { name: "Обновить состояние" }));
  await waitFor(() =>
    expect(screen.getByText("Результат команды неизвестен")).toBeTruthy(),
  );
  expect(
    within(screen.getByRole("dialog")).getByRole<HTMLButtonElement>("button", {
      name: "Остановить",
    }).disabled,
  ).toBe(true);
  fixture.unmount();
  const links = vi.mocked(ManagedApi.prototype.sourceLinks);
  const calls = links.mock.calls.length;
  await new Promise((resolve) => window.setTimeout(resolve, 2700));
  expect(links).toHaveBeenCalledTimes(calls);
  expect(post).toHaveBeenCalledTimes(1);
}, 30_000);

it("marks telemetry retry as loading until its result arrives", async () => {
  const fixture = mount("active");
  const user = userEvent.setup();
  await screen.findByText("Ошибка телеметрии.");
  let finish!: (value: SourceTelemetry) => void;
  vi.spyOn(ManagedApi.prototype, "sourceTelemetry").mockImplementation(
    () =>
      new Promise<SourceTelemetry>((resolve) => {
        finish = resolve;
      }),
  );
  await user.click(screen.getByRole("button", { name: "Повторить" }));
  await waitFor(() =>
    expect(
      screen.getByRole<HTMLButtonElement>("button", { name: /Повторить/ })
        .className,
    ).toContain("ant-btn-loading"),
  );
  finish({ source_id: sourceId, agent: { state: "known" } } as SourceTelemetry);
  await waitFor(() =>
    expect(screen.queryByText("Ошибка телеметрии.")).toBeNull(),
  );
  fixture.unmount();
}, 20_000);

it("shows the ongoing command in the source card", async () => {
  const fixture = mount("active", true);
  const user = userEvent.setup();
  await user.click(await screen.findByRole("button", { name: "Остановить" }));
  fixture.setState("stopping");
  fixture.setRevision(5);
  vi.spyOn(ManagedApi.prototype, "inputAction").mockResolvedValue({
    input_id: inputId,
    source_id: sourceId,
    state: "stopping",
  } as ManagedInput);
  await user.click(
    within(screen.getByRole("dialog")).getByRole("button", {
      name: "Остановить",
    }),
  );
  await waitFor(() =>
    expect(
      screen.getAllByText(/Остановка и обработка остатка/).length,
    ).toBeGreaterThan(0),
  );
  const heading = screen.getByRole("heading", { name: "Проверочный источник" });
  const header = heading.closest("header");
  expect(header).not.toBeNull();
  expect(within(header as HTMLElement).getByRole("status")).toBeTruthy();
  fixture.unmount();
}, 20_000);

it("stops observing an in-flight command after leaving the page", async () => {
  const fixture = mount("active");
  const user = userEvent.setup();
  await user.click(await screen.findByRole("button", { name: "Остановить" }));
  fixture.setState("stopping");
  const action = vi
    .spyOn(ManagedApi.prototype, "inputAction")
    .mockResolvedValue({
      input_id: inputId,
      source_id: sourceId,
      state: "stopping",
    } as ManagedInput);
  await user.click(
    within(screen.getByRole("dialog")).getByRole("button", {
      name: "Остановить",
    }),
  );
  await waitFor(() => expect(action).toHaveBeenCalledTimes(1));
  await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  const links = vi.mocked(ManagedApi.prototype.sourceLinks);
  fixture.unmount();
  const calls = links.mock.calls.length;
  await new Promise((resolve) => window.setTimeout(resolve, 2700));
  expect(links).toHaveBeenCalledTimes(calls);
}, 20_000);
