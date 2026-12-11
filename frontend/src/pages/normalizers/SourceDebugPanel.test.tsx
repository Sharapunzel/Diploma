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
import { ApiError } from "../../app/api/client";
import type { ManagedAgent, ManagedInput } from "../../app/api/managed";
import type { NormalizersApi, RuleV1 } from "../../app/api/normalizers";
import { StoresProvider } from "../../app/providers/StoresProvider";
import { AppStores } from "../../app/stores/AppStores";
import { SourceDebugPanel } from "../../widgets/normalizers/SourceDebugPanel";

const rule: RuleV1 = { format_version: 1, variants: [] };

function makeAgent(id: string, inputs: ManagedInput[]): ManagedAgent {
  return {
    agent_id: id,
    name: `Агент ${id}`,
    host_name: `host-${id}`,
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
    inputs,
  };
}

function makeInput(
  id: string,
  agentId: string,
  state = "prepared",
): ManagedInput {
  return {
    input_id: id,
    agent_id: agentId,
    source_id: state === "prepared" ? null : `source-${id}`,
    draft_id: `draft-${id}`,
    desired_revision: 1,
    applied_revision: 1,
    desired_settings: {
      kind: "file",
      selector: `/var/log/${id}.log`,
      read_from_head: true,
    },
    applied_settings: {
      kind: "file",
      selector: `/var/log/${id}.log`,
      read_from_head: true,
    },
    sample_run_id: null,
    sample_ready: false,
    frozen: state !== "prepared",
    state,
    command: null,
    warning: null,
    drain_warning: null,
    uncertain_delivery_risk_accepted_at: null,
    samples: [],
    sample_result: null,
  };
}

function ready(input: ManagedInput, runId: string, rows: number): ManagedInput {
  return {
    ...input,
    sample_run_id: runId,
    sample_ready: rows > 0,
    samples: Array.from({ length: rows }, (_, ordinal) => ({
      ordinal,
      timestamp: "2024-01-01T00:00:00Z",
      log: `record ${ordinal}`,
      delivery_id: `delivery-${ordinal}`,
    })).reverse(),
    sample_result: {
      draft_id: input.draft_id,
      sample_run_id: runId,
      state: "applied",
      reason: rows === 100 ? "record_limit" : "end_of_available_history",
      count: rows,
      matches: [input.desired_settings.selector],
      matches_truncated: false,
    },
  };
}

function setup(
  request: (path: string, options?: RequestInit) => Promise<unknown>,
) {
  const stores = new AppStores();
  runInAction(() => {
    stores.session.data = {
      authenticated: true,
      user: { id: "u", username: "admin", display_name: "Admin", email: null },
      role: "demo",
      permissions: ["agents.read", "agents.write", "normalizers.write"],
      authentication_method: "local",
      csrf_token: "csrf",
    };
    stores.session.state = "authenticated";
  });
  stores.api.request = vi.fn(request) as typeof stores.api.request;
  const preview = vi.fn().mockResolvedValue({
    status: "complete",
    variant_key: "v",
    ecs_data: { message: "ok" },
    fluent_bit_collected_at: null,
    diagnostics: [],
    trace: [],
  });
  const service = { preview } as unknown as NormalizersApi;
  let activeRule = rule;
  const panel = () => (
    <StoresProvider stores={stores}>
      <SourceDebugPanel
        service={service}
        currentRule={() => activeRule}
        ruleText={JSON.stringify(activeRule)}
        onSessionChange={() => {}}
      />
    </StoresProvider>
  );
  const view = render(panel());
  return {
    stores,
    preview,
    view,
    changeRule(next: RuleV1) {
      activeRule = next;
      view.rerender(panel());
    },
  };
}

async function chooseAgent(id: string) {
  fireEvent.mouseDown(
    screen.getByRole("combobox", { name: "Агент для проверки" }),
  );
  fireEvent.click(await screen.findByText(`Агент ${id} · host-${id}`));
  await screen.findByRole("combobox", { name: "Вход агента для проверки" });
}

async function chooseInput(id: string, state = "готов к проверке") {
  fireEvent.mouseDown(
    screen.getByRole("combobox", { name: "Вход агента для проверки" }),
  );
  fireEvent.click(
    await screen.findByText(`Файл · /var/log/${id}.log · ${state}`),
  );
  await screen.findByText(`/var/log/${id}.log`);
}

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

it("keeps the agent list in a visible loading state until the request finishes", async () => {
  let resolveAgents!: (items: ManagedAgent[]) => void;
  const pending = new Promise<ManagedAgent[]>((resolve) => {
    resolveAgents = resolve;
  });
  setup(async (path) => {
    if (path === "/managed-agents") return pending;
    throw new Error(`unexpected ${path}`);
  });
  const loading = screen.getByText("Загрузка списка агентов…");
  expect(
    loading.closest('[role="status"]')?.querySelector(".ant-spin"),
  ).toBeTruthy();
  expect(screen.queryByText("Доступных агентов пока нет.")).toBeNull();
  await act(async () => resolveAgents([]));
  expect(await screen.findByText("Доступных агентов пока нет.")).toBeTruthy();
});

it("samples a free input, keeps ordinal order and previews any of the first 100 records", async () => {
  const input = makeInput("free", "one");
  const agent = makeAgent("one", [input]);
  let started = false;
  const { preview } = setup(async (path) => {
    if (path === "/managed-agents") return [agent];
    if (path === "/managed-agents/one") return agent;
    if (path === "/managed-agents/inputs/free")
      return started ? ready(input, "run-1", 100) : input;
    if (path === "/managed-agents/inputs/free/sample") {
      started = true;
      return { sample_run_id: "run-1", status: "pending" };
    }
    throw new Error(`unexpected ${path}`);
  });
  await chooseAgent("one");
  await chooseInput("free");
  fireEvent.click(screen.getByRole("button", { name: "Запустить пробу" }));
  await screen.findByText("Проба запущена. Результат появится автоматически.");
  expect(
    screen
      .getByText("Отправлена, ожидает агента")
      .closest(".ant-alert")
      ?.querySelector(".ant-spin"),
  ).toBeTruthy();
  await screen.findByText(
    "Доступно записей: 100 из 100.",
    {},
    { timeout: 5000 },
  );
  fireEvent.mouseDown(screen.getByRole("combobox", { name: "Запись пробы" }));
  fireEvent.click(screen.getByText("Запись 100: record 99"));
  expect(
    screen.getByRole("heading", {
      name: /Выбранная запись 100 из 100 в текущей пробе/,
    }),
  ).toBeTruthy();
  expect(
    screen.getByText("Номер показывает порядок чтения в текущей пробе."),
  ).toBeTruthy();
  expect(screen.getByText("record 99")).toBeTruthy();
  expect(screen.getByText("Время записи: 2024-01-01T00:00:00Z")).toBeTruthy();
  fireEvent.click(screen.getByRole("button", { name: "Тест" }));
  await act(async () => Promise.resolve());
  expect(preview).toHaveBeenCalledWith(rule, {
    timestamp: "2024-01-01T00:00:00Z",
    log: "record 99",
  });
  expect(screen.getByText("Проверено: 1")).toBeTruthy();
  expect(
    screen.getAllByText("Нормализация прошла успешно").length,
  ).toBeGreaterThan(0);
});

it("previews the original JSON log while its readable formatting is enabled", async () => {
  const input = makeInput("free", "one");
  const agent = makeAgent("one", [input]);
  const log = '{"Channel":"Security","EventID":4799}';
  const sampled = ready(input, "run", 1);
  sampled.samples = (sampled.samples ?? []).map((item) => ({ ...item, log }));
  let started = false;
  const { preview } = setup(async (path) => {
    if (path === "/managed-agents") return [agent];
    if (path === "/managed-agents/one") return agent;
    if (path === "/managed-agents/inputs/free")
      return started ? sampled : input;
    if (path === "/managed-agents/inputs/free/sample") {
      started = true;
      return { sample_run_id: "run", status: "pending" };
    }
    throw new Error(`unexpected ${path}`);
  });

  await chooseAgent("one");
  await chooseInput("free");
  fireEvent.click(screen.getByRole("button", { name: "Запустить пробу" }));
  await screen.findByText("Доступно записей: 1 из 100.", {}, { timeout: 5000 });
  expect(
    screen.getByRole("checkbox", { name: "Форматировать JSON" }),
  ).toBeTruthy();
  expect(screen.getByText(/"EventID": 4799/, { selector: "pre" })).toBeTruthy();

  fireEvent.click(screen.getByRole("button", { name: "Тест" }));
  await act(async () => Promise.resolve());
  expect(preview).toHaveBeenCalledWith(rule, {
    timestamp: "2024-01-01T00:00:00Z",
    log,
  });
});

it("clears the previous rule result without losing the selected probe", async () => {
  const input = makeInput("free", "one");
  const agent = makeAgent("one", [input]);
  const sampled = ready(input, "run", 1);
  let started = false;
  const { preview, changeRule } = setup(async (path) => {
    if (path === "/managed-agents") return [agent];
    if (path === "/managed-agents/one") return agent;
    if (path === "/managed-agents/inputs/free")
      return started ? sampled : input;
    if (path === "/managed-agents/inputs/free/sample") {
      started = true;
      return { sample_run_id: "run", status: "pending" };
    }
    throw new Error(`unexpected ${path}`);
  });

  await chooseAgent("one");
  await chooseInput("free");
  fireEvent.click(screen.getByRole("button", { name: "Запустить пробу" }));
  await screen.findByText("Доступно записей: 1 из 100.", {}, { timeout: 5000 });
  fireEvent.click(screen.getByRole("button", { name: "Тест" }));
  await screen.findByText("Проверено: 1");
  expect(
    screen.getByRole("button", { name: "Скачать безопасный отчёт" }),
  ).toBeTruthy();

  const nextRule: RuleV1 = {
    format_version: 1,
    variants: [
      {
        key: "changed",
        priority: 10,
        when: { kind: "contains", value: "record" },
        blocks: [
          {
            key: "message",
            kind: "map_ecs",
            target: "message",
            source: { ref: "log" },
            required: true,
          },
        ],
      },
    ],
  };
  act(() => changeRule(nextRule));
  expect(screen.queryByText("Проверено: 1")).toBeNull();
  expect(
    (
      screen.getByRole("button", {
        name: "Скачать безопасный отчёт",
      }) as HTMLButtonElement
    ).disabled,
  ).toBe(true);
  expect(screen.getByRole("combobox", { name: "Запись пробы" })).toBeTruthy();
  expect(screen.getByText("record 0")).toBeTruthy();

  fireEvent.click(screen.getByRole("button", { name: "Тест" }));
  await screen.findByText("Проверено: 1");
  expect(preview).toHaveBeenLastCalledWith(nextRule, {
    timestamp: "2024-01-01T00:00:00Z",
    log: "record 0",
  });
});

it("discards an in-flight preview after the rule changes", async () => {
  const input = makeInput("free", "one");
  const agent = makeAgent("one", [input]);
  const sampled = ready(input, "run", 1);
  let started = false;
  const { preview, changeRule } = setup(async (path) => {
    if (path === "/managed-agents") return [agent];
    if (path === "/managed-agents/one") return agent;
    if (path === "/managed-agents/inputs/free")
      return started ? sampled : input;
    if (path === "/managed-agents/inputs/free/sample") {
      started = true;
      return { sample_run_id: "run", status: "pending" };
    }
    throw new Error(`unexpected ${path}`);
  });
  let finish!: (value: unknown) => void;
  preview.mockImplementationOnce(
    () =>
      new Promise((resolve) => {
        finish = resolve;
      }),
  );
  await chooseAgent("one");
  await chooseInput("free");
  fireEvent.click(screen.getByRole("button", { name: "Запустить пробу" }));
  await screen.findByText("Доступно записей: 1 из 100.", {}, { timeout: 5000 });
  fireEvent.click(screen.getByRole("button", { name: "Тест" }));
  await waitFor(() => expect(preview).toHaveBeenCalledTimes(1));

  const changed: RuleV1 = {
    ...rule,
    variants: [
      {
        key: "changed",
        priority: 1,
        when: { kind: "contains", value: "record" },
        blocks: [
          {
            key: "message",
            kind: "map_ecs",
            target: "message",
            source: { ref: "log" },
            required: true,
          },
        ],
      },
    ],
  };
  act(() => changeRule(changed));
  await act(async () =>
    finish({
      status: "complete",
      variant_key: "old",
      ecs_data: { message: "stale" },
      fluent_bit_collected_at: null,
      diagnostics: [],
      trace: [],
    }),
  );
  expect(screen.queryByText("stale")).toBeNull();
  expect(screen.getByText("Проверено: 0")).toBeTruthy();
  expect(screen.getByRole("combobox", { name: "Запись пробы" })).toBeTruthy();
});

it.each([
  ["failed", null, "Нормализация не удалась", "no_variant_matched"],
  [
    "partial",
    { message: "partial" },
    "Нормализация сработала частично",
    "event_time_fallback",
  ],
] as const)(
  "explains a %s preview for the selected sample without showing null ECS",
  async (status, ecsData, label, code) => {
    const input = makeInput("free", "one");
    const agent = makeAgent("one", [input]);
    let started = false;
    const { preview } = setup(async (path) => {
      if (path === "/managed-agents") return [agent];
      if (path === "/managed-agents/one") return agent;
      if (path === "/managed-agents/inputs/free")
        return started ? ready(input, "run", 2) : input;
      if (path === "/managed-agents/inputs/free/sample") {
        started = true;
        return { sample_run_id: "run", status: "pending" };
      }
      throw new Error(`unexpected ${path}`);
    });
    preview.mockResolvedValue({
      status,
      variant_key: null,
      ecs_data: ecsData,
      fluent_bit_collected_at: null,
      diagnostics: [{ code, variant: null, block: null, field: null }],
      trace: [],
    });
    await chooseAgent("one");
    await chooseInput("free");
    fireEvent.click(screen.getByRole("button", { name: "Запустить пробу" }));
    await screen.findByText(
      "Доступно записей: 2 из 100.",
      {},
      { timeout: 5000 },
    );
    fireEvent.click(screen.getByRole("button", { name: "Тест" }));
    await screen.findByText("Проверено: 1");
    expect(screen.getAllByText(label).length).toBeGreaterThan(0);
    if (status === "failed") {
      expect(
        screen.getByRole("heading", { name: "Результаты ECS: 0" })
          .nextElementSibling?.textContent,
      ).toBe("Ошибки нормализации: 1");
    }
    expect(
      screen.getByRole("heading", { name: "Результат записи 1 из пробы" }),
    ).toBeTruthy();
    if (status === "failed") {
      expect(
        screen.getByText("Поля ECS для этой записи не получены."),
      ).toBeTruthy();
      expect(screen.queryByText("null", { selector: "pre" })).toBeNull();
    }
    expect(screen.getByRole("combobox", { name: "Запись пробы" })).toBeTruthy();
  },
);

it("allows a working input and clears the old sample when another input is selected", async () => {
  const active = makeInput("work", "one", "active");
  const free = makeInput("free", "one");
  const agent = makeAgent("one", [active, free]);
  let started = false;
  const { preview, stores } = setup(async (path) => {
    if (path === "/managed-agents") return [agent];
    if (path === "/managed-agents/one") return agent;
    if (path === "/managed-agents/inputs/work")
      return started ? ready(active, "run-work", 2) : active;
    if (path === "/managed-agents/inputs/free") return free;
    if (path === "/managed-agents/inputs/work/sample") {
      started = true;
      return { sample_run_id: "run-work", status: "pending" };
    }
    throw new Error(`unexpected ${path}`);
  });
  await chooseAgent("one");
  await chooseInput("work", "работает");
  fireEvent.click(screen.getByRole("button", { name: "Запустить пробу" }));
  await screen.findByText("Проба запущена. Результат появится автоматически.");
  await screen.findByText("Доступно записей: 2 из 100.", {}, { timeout: 5000 });
  await chooseInput("free");
  expect(screen.queryByRole("combobox", { name: "Запись пробы" })).toBeNull();
  expect(preview).not.toHaveBeenCalled();
  expect(stores.api.request).not.toHaveBeenCalledWith(
    "/managed-agents/inputs/work/activate",
    expect.anything(),
  );
});

it("does not repeat a sample request after an unknown network outcome", async () => {
  const input = makeInput("free", "one");
  const agent = makeAgent("one", [input]);
  let attempts = 0;
  setup(async (path) => {
    if (path === "/managed-agents") return [agent];
    if (path === "/managed-agents/one") return agent;
    if (path === "/managed-agents/inputs/free") return input;
    if (path === "/managed-agents/inputs/free/sample") {
      attempts++;
      throw new ApiError(0, "network_error", "req-1");
    }
    throw new Error(`unexpected ${path}`);
  });
  await chooseAgent("one");
  await chooseInput("free");
  fireEvent.click(screen.getByRole("button", { name: "Запустить пробу" }));
  await screen.findByText(/Исход запуска пробы неизвестен/);
  expect(
    screen
      .getByRole("button", { name: "Запустить пробу" })
      .hasAttribute("disabled"),
  ).toBe(true);
  fireEvent.click(
    screen.getByRole("button", { name: "Проверить состояние входа" }),
  );
  await screen.findByText(/Запуск пробы пока не подтверждён/);
  expect(attempts).toBe(1);
});

it("waits for a draft input to be applied before offering a probe", async () => {
  const prepared = makeInput("draft", "one");
  const pending: ManagedInput = {
    ...prepared,
    state: "draft",
    desired_revision: 2,
    command: {
      state: "pending",
      kind: "prepare_source",
      revision: 2,
      transition_at: null,
      reason: null,
    },
  };
  const agent = makeAgent("one", [pending]);
  let reads = 0;
  setup(async (path) => {
    if (path === "/managed-agents") return [agent];
    if (path === "/managed-agents/one") return agent;
    if (path === "/managed-agents/inputs/draft")
      return ++reads === 1 ? pending : prepared;
    throw new Error(`unexpected ${path}`);
  });
  await chooseAgent("one");
  await chooseInput("draft", "настройка применяется");
  expect(
    screen.getByText(
      "Настройка ещё применяется агентом. Дождитесь подтверждения.",
    ),
  ).toBeTruthy();
  expect(
    screen
      .getByRole("button", { name: "Запустить пробу" })
      .hasAttribute("disabled"),
  ).toBe(true);
  await screen.findByText("готов к проверке", {}, { timeout: 5000 });
  expect(
    screen
      .getByRole("button", { name: "Запустить пробу" })
      .hasAttribute("disabled"),
  ).toBe(false);
});

it("keeps a paused input with a gap unavailable for sampling", async () => {
  const input = makeInput("gap", "one", "paused_with_gap");
  const agent = makeAgent("one", [input]);
  const { stores } = setup(async (path) => {
    if (path === "/managed-agents") return [agent];
    if (path === "/managed-agents/one") return agent;
    if (path === "/managed-agents/inputs/gap") return input;
    throw new Error(`unexpected ${path}`);
  });
  await chooseAgent("one");
  await chooseInput("gap", "приостановлен с пропуском");
  expect(
    screen.getByText(
      "Вход приостановлен с пропуском. Возобновите его в карточке агента перед пробой.",
    ),
  ).toBeTruthy();
  expect(
    screen
      .getByRole("button", { name: "Запустить пробу" })
      .hasAttribute("disabled"),
  ).toBe(true);
  expect(stores.api.request).not.toHaveBeenCalledWith(
    "/managed-agents/inputs/gap/sample",
    expect.anything(),
  );
});

it("rejects sample rows without a verified read order", async () => {
  const input = makeInput("free", "one");
  const agent = makeAgent("one", [input]);
  let started = false;
  setup(async (path) => {
    if (path === "/managed-agents") return [agent];
    if (path === "/managed-agents/one") return agent;
    if (path === "/managed-agents/inputs/free") {
      if (!started) return input;
      const sample = ready(input, "run-legacy", 2);
      sample.samples![0].ordinal = null;
      return sample;
    }
    if (path === "/managed-agents/inputs/free/sample") {
      started = true;
      return { sample_run_id: "run-legacy", status: "pending" };
    }
    throw new Error(`unexpected ${path}`);
  });
  await chooseAgent("one");
  await chooseInput("free");
  fireEvent.click(screen.getByRole("button", { name: "Запустить пробу" }));
  await screen.findByText(
    "Порядок записей пробы не подтверждён. Запустите новую пробу перед проверкой.",
    {},
    { timeout: 5000 },
  );
  expect(screen.queryByRole("combobox", { name: "Запись пробы" })).toBeNull();
});

it("discards a stale sample run returned after another run replaces it", async () => {
  const input = makeInput("free", "one");
  const agent = makeAgent("one", [input]);
  let started = false;
  let attempts = 0;
  setup(async (path) => {
    if (path === "/managed-agents") return [agent];
    if (path === "/managed-agents/one") return agent;
    if (path === "/managed-agents/inputs/free")
      return started ? ready(input, "another-run", 1) : input;
    if (path === "/managed-agents/inputs/free/sample") {
      attempts++;
      started = true;
      return { sample_run_id: "our-run", status: "pending" };
    }
    throw new Error(`unexpected ${path}`);
  });
  await chooseAgent("one");
  await chooseInput("free");
  fireEvent.click(screen.getByRole("button", { name: "Запустить пробу" }));
  await screen.findByText("Проба запущена. Результат появится автоматически.");
  await screen.findByText(/Вход или проба изменились/, {}, { timeout: 5000 });
  expect(screen.queryByRole("combobox", { name: "Запись пробы" })).toBeNull();
  expect(attempts).toBe(1);
});
