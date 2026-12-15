import {
  act,
  render,
  screen,
  fireEvent,
  waitFor,
  cleanup,
  within,
} from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import { runInAction } from "mobx";
import { MemoryRouter } from "react-router-dom";
import { AppStores } from "../../app/stores/AppStores";
import { StoresProvider } from "../../app/providers/StoresProvider";
import {
  aggregateFixture,
  previewFixture,
} from "../../app/api/aggregateTestData";
import { ApiError } from "../../app/api/client";
import { AggregateCreatePage } from "./AggregateCreatePage";

afterEach(cleanup);
it("exposes an enabled explicit retry after an unknown create result without changing body or key", async () => {
  const stores = new AppStores();
  runInAction(() => {
    stores.session.data = {
      authenticated: true,
      user: { id: "u", username: "u", email: null, display_name: "U" },
      role: "admin",
      permissions: ["aggregates.read", "aggregates.write"],
      authentication_method: "local",
      csrf_token: "csrf",
    };
    stores.session.state = "authenticated";
  });
  const hash = "a".repeat(64);
  const moment = "2026-01-01T00:00:00Z";
  const result = previewFixture({
    budget: { ...previewFixture().budget, estimated_rows: 22 },
  });
  const id = result.execution.attempt_id;
  const attempts: { body: unknown; key: unknown }[] = [];
  let releaseValidation!: () => void;
  const validationGate = new Promise<void>((resolve) => {
    releaseValidation = resolve;
  });
  const request = vi.fn(
    async (
      path: string,
      options?: {
        method?: string;
        decodeResponse?: (payload: string) => unknown;
        body?: unknown;
        headers?: Record<string, string>;
      },
    ) => {
      if (path.startsWith("/sources?"))
        return {
          items: [
            {
              id: "s",
              name: "Source",
              source_type: "kafka",
              is_archived: false,
            },
          ],
          total: 1,
        };
      if (path.includes("/operators?include_extended=true"))
        return [
          {
            name: "count",
            kind: "feature",
            inputs: [],
            parameters: [],
            parameter_types: {},
            compatible_fields: [],
            arity: null,
            weight: 1,
            weight_formula: "weight",
            result_nullable: true,
            result: "number",
          },
        ];
      if (path.endsWith("/validate")) {
        await validationGate;
        return {
          rule_hash: hash,
          anchor_utc: moment,
          duration_seconds: 300,
          feature_keys: ["events"],
          budget: { estimated_rows: 11 },
        };
      }
      if (path === "/aggregates/previews" && options?.method === "POST")
        return options.decodeResponse!(
          JSON.stringify({
            id,
            state: "queued",
            processed_events: 0,
            total_events: null,
            result: null,
            error: null,
          }),
        );
      if (
        path.startsWith(`/aggregates/previews/${id}?`) &&
        options?.method === "GET"
      )
        return options.decodeResponse!(
          JSON.stringify({
            id,
            state: "complete",
            processed_events: 1,
            total_events: 1,
            result,
            error: null,
          }),
        );
      if (path === "/aggregates") {
        attempts.push({
          body: options?.body,
          key: options?.headers?.["Idempotency-Key"],
        });
        throw new ApiError(0, "network_error");
      }
      throw new Error(path);
    },
  );
  runInAction(() => {
    stores.api.request = request as typeof stores.api.request;
  });
  render(
    <StoresProvider stores={stores}>
      <MemoryRouter initialEntries={["/aggregates/new"]}>
        <AggregateCreatePage />
      </MemoryRouter>
    </StoresProvider>,
  );
  const process = within(screen.getByLabelText("Параметры процесса"));
  const diagnosticsBlock = screen.getByLabelText("Проверка и диагностика");
  const ruleBlock = screen.getByLabelText("Выходной вектор и полное правило");
  const diagnostics = within(diagnosticsBlock);
  expect((ruleBlock as HTMLFieldSetElement).disabled).toBe(true);
  expect((diagnosticsBlock as HTMLFieldSetElement).disabled).toBe(true);
  expect(ruleBlock.hasAttribute("inert")).toBe(true);
  expect(
    process
      .getByLabelText("Имя агрегата", { exact: true })
      .getAttribute("aria-required"),
  ).toBe("true");
  expect(
    process
      .getByLabelText("Начало истории и сетка окон", { exact: true })
      .getAttribute("aria-required"),
  ).toBe("true");
  const validate = diagnostics.getByRole("button", {
    name: "Проверить правило",
  });
  const preview = diagnostics.getByRole("button", {
    name: "Предварительный расчёт",
  });
  const create = diagnostics.getByRole("button", { name: "Создать агрегат" });
  fireEvent.change(process.getByLabelText("Имя агрегата", { exact: true }), {
    target: { value: "Тест" },
  });
  fireEvent.mouseDown(
    process.getByRole("combobox", { name: "Собственный источник" }),
  );
  fireEvent.click(await screen.findByText(/Source ·/));
  fireEvent.change(
    process.getByLabelText("Начало истории и сетка окон", { exact: true }),
    {
      target: { value: moment.slice(0, 19) },
    },
  );
  expect((ruleBlock as HTMLFieldSetElement).disabled).toBe(false);
  expect((diagnosticsBlock as HTMLFieldSetElement).disabled).toBe(false);
  fireEvent.click(within(ruleBlock).getByRole("radio", { name: "JSON" }));
  const ruleText = within(ruleBlock).getByLabelText(
    "Полное правило JSON",
  ) as HTMLTextAreaElement;
  const editedRule =
    '{"features":[{"key":"custom_events","name":"Количество","op":"count"}]}';
  fireEvent.change(ruleText, { target: { value: editedRule } });
  fireEvent.change(process.getByLabelText("Имя агрегата", { exact: true }), {
    target: { value: "" },
  });
  expect((ruleBlock as HTMLFieldSetElement).disabled).toBe(true);
  expect((diagnosticsBlock as HTMLFieldSetElement).disabled).toBe(true);
  expect(ruleText.value).toBe(editedRule);
  fireEvent.change(process.getByLabelText("Имя агрегата", { exact: true }), {
    target: { value: "Тест" },
  });
  expect((ruleBlock as HTMLFieldSetElement).disabled).toBe(false);
  expect(ruleText.value).toBe(editedRule);
  expect((preview as HTMLButtonElement).disabled).toBe(true);
  fireEvent.change(
    diagnostics.getByLabelText("Начало окна для расчёта", { exact: true }),
    { target: { value: moment.slice(0, 19) } },
  );
  fireEvent.click(validate);
  await within(validate).findByRole("img", { name: "loading" });
  expect((validate as HTMLButtonElement).disabled).toBe(true);
  releaseValidation();
  await diagnostics.findByText("Правило и расписание проверены сервером.");
  expect(
    diagnostics.getAllByRole("list", { name: "Ресурсы расчёта" }),
  ).toHaveLength(1);
  expect(diagnostics.getByRole("listitem").textContent).toBe(
    "Записей в окне: 11",
  );
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  try {
    await act(async () => {
      fireEvent.click(preview);
    });
    expect(diagnostics.getByText(/Ожидает свободного процесса/)).toBeTruthy();
    expect((create as HTMLButtonElement).disabled).toBe(true);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(600);
    });
  } finally {
    vi.useRealTimers();
  }
  await diagnostics.findByRole("region", { name: "Предварительный результат" });
  expect(
    diagnostics.getAllByRole("list", { name: "Ресурсы расчёта" }),
  ).toHaveLength(1);
  expect(diagnostics.getByRole("listitem").textContent).toBe(
    "Записей в окне: 22",
  );
  const zone = process.getByLabelText("Пояс отображения", { exact: true });
  fireEvent.change(zone, { target: { value: "Missing/Zone" } });
  expect((ruleBlock as HTMLFieldSetElement).disabled).toBe(true);
  expect((diagnosticsBlock as HTMLFieldSetElement).disabled).toBe(true);
  fireEvent.change(zone, { target: { value: "UTC" } });
  expect((diagnosticsBlock as HTMLFieldSetElement).disabled).toBe(false);
  expect(diagnostics.getByRole("listitem").textContent).toBe(
    "Записей в окне: 22",
  );
  expect(
    request.mock.calls.filter(([path]) => path === "/aggregates/previews"),
  ).toHaveLength(1);
  fireEvent.click(create);
  const retry = await screen.findByRole("button", {
    name: "Повторить создание с тем же ключом",
  });
  await waitFor(() =>
    expect((retry as HTMLButtonElement).disabled).toBe(false),
  );
  fireEvent.change(process.getByLabelText("Имя агрегата", { exact: true }), {
    target: { value: "" },
  });
  expect((diagnosticsBlock as HTMLFieldSetElement).disabled).toBe(true);
  expect((retry as HTMLButtonElement).disabled).toBe(false);
  fireEvent.click(retry);
  await waitFor(() => expect(attempts).toHaveLength(2));
  expect(attempts[1]).toEqual(attempts[0]);
  expect(JSON.parse(String(attempts[0].body)).preview_id).toBe(id);
  expect(
    request.mock.calls.filter(
      ([path, options]) =>
        path === "/aggregates/previews" && options?.method === "POST",
    ),
  ).toHaveLength(1);
  expect(
    request.mock.calls.filter(([path]) =>
      path.startsWith(`/aggregates/previews/${id}?`),
    ),
  ).toHaveLength(1);
  expect(ruleText.value).toBe(editedRule);

  // The original creation is still unresolved. A paused second trial needs
  // one status read after a lost resume reply, even across a creation replay.
  const secondId = "00000000-0000-4000-8000-000000000057";
  const paused = {
    id: secondId,
    state: "paused",
    result: null,
    processed_events: 0,
    total_events: null,
    error: null,
  };
  const saved = aggregateFixture();
  const paths: string[] = [];
  request.mockImplementation(async (path, options) => {
    paths.push(path);
    if (path.endsWith("/validate"))
      return {
        rule_hash: hash,
        anchor_utc: moment,
        duration_seconds: 600,
        feature_keys: ["events"],
        budget: { estimated_rows: 11 },
      };
    if (path === "/aggregates/previews") return { ...paused, state: "queued" };
    if (path.endsWith("/pause")) return paused;
    if (path.endsWith("/resume"))
      throw new ApiError(503, "preview_command_unknown");
    if (path === "/aggregates") {
      expect({
        body: options?.body,
        key: options?.headers?.["Idempotency-Key"],
      }).toEqual(attempts[0]);
      return saved;
    }
    if (path.startsWith(`/aggregates/previews/${secondId}?`)) return paused;
    throw new Error(path);
  });
  fireEvent.change(process.getByLabelText("Имя агрегата", { exact: true }), {
    target: { value: "Проба B" },
  });
  fireEvent.change(
    process.getByLabelText("Длительность, секунды", { exact: true }),
    { target: { value: "600" } },
  );
  fireEvent.change(
    diagnostics.getByLabelText("Начало окна для расчёта", { exact: true }),
    { target: { value: moment.slice(0, 19) } },
  );
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  try {
    const click = async (target: HTMLElement) =>
      act(async () => {
        fireEvent.click(target);
      });
    await click(validate);
    await click(preview);
    const trial = within(diagnostics.getByRole("group", { name: "Проба" }));
    await click(trial.getByRole("button", { name: "Пауза" }));
    await click(trial.getByRole("button", { name: "Продолжить" }));
    expect(trial.getByText(/Уточняем состояние пробы/)).toBeTruthy();
    await click(retry);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1500);
    });
    expect(diagnostics.getByText(new RegExp(saved.id))).toBeTruthy();
    expect(trial.getByText(/Проба на паузе/)).toBeTruthy();
    for (const name of ["Продолжить", "Отменить"])
      expect(
        (trial.getByRole("button", { name }) as HTMLButtonElement).disabled,
      ).toBe(false);
    expect(paths.filter((path) => path.endsWith("/resume"))).toHaveLength(1);
    expect(
      paths.filter((path) =>
        path.startsWith(`/aggregates/previews/${secondId}?`),
      ),
    ).toHaveLength(1);
  } finally {
    vi.useRealTimers();
  }
});
