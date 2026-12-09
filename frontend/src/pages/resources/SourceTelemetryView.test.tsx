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
import { StoresProvider } from "../../app/providers/StoresProvider";
import { AppStores } from "../../app/stores/AppStores";
import { SourceTelemetryView } from "./SourceTelemetryView";

const sourceId = "00000000-0000-4000-8000-000000000101";
const observedAt = new Date().toISOString();
const known = (value: unknown) => ({
  state: "known",
  value,
  observed_at: observedAt,
  received_at: observedAt,
  reason: null,
  action: null,
});
const telemetry = (failed: number) => ({
  source_id: sourceId,
  agent_id: "agent",
  normalizer_id: "normalizer",
  measured_at: observedAt,
  agent: known({
    process_uptime_seconds: known(20),
    queue_bytes: known(4),
    selector: known("/var/log/app.log"),
    read_state: known({ status: "reading" }),
    read_boundary: known({ files: [{ path: "/var/log/app.log", offset: 12 }] }),
  }),
  pending: known(2),
  processing: known({
    totals: { complete: 10, failed },
    reasons: { no_variant_matched: failed },
  }),
  storage: known({
    unique_available_events: 10,
    hot_copies: 2,
    archived_copies: 8,
    unarchived_events: 2,
  }),
  history: {
    applicability: "applicable",
    code: "processing",
    reason: "reading_initial_files",
    initial_boundary: null,
    files: [],
  },
  input_state: "active",
  input_warning: null,
  drain_warning: null,
  desired_agent_revision: 1,
  applied_agent_revision: 1,
  desired_input_revision: 1,
  applied_input_revision: 1,
  agent_report_stale_after_seconds: 30,
  last_read_progress_at: observedAt,
  last_delivery_received_at: observedAt,
  command: null,
});

class StreamStub {
  static instances: StreamStub[] = [];
  url: string;
  closed = false;
  onerror: ((event: Event) => void) | null = null;
  listeners = new Map<string, Set<(event: Event) => void>>();
  constructor(url: string) {
    this.url = url;
    StreamStub.instances.push(this);
  }
  addEventListener(name: string, callback: EventListenerOrEventListenerObject) {
    const listeners = this.listeners.get(name) ?? new Set();
    listeners.add(callback as (event: Event) => void);
    this.listeners.set(name, listeners);
  }
  removeEventListener(
    name: string,
    callback: EventListenerOrEventListenerObject,
  ) {
    this.listeners.get(name)?.delete(callback as (event: Event) => void);
  }
  close() {
    this.closed = true;
  }
  emit(name: string, payload: unknown) {
    for (const listener of this.listeners.get(name) ?? [])
      listener(new MessageEvent(name, { data: JSON.stringify(payload) }));
  }
}

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  StreamStub.instances = [];
});

function mount(
  permissions: string[],
  options?: {
    rawDeferred?: Promise<unknown>;
    onGone?: () => void;
    seriesPoints?: Record<string, unknown>[];
  },
) {
  vi.stubGlobal("EventSource", StreamStub);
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
  const requests = vi.fn((path: string) => {
    if (path === "/auth/session") return Promise.resolve(stores.session.data);
    if (path === `/ingest-telemetry/sources/${sourceId}`)
      return Promise.resolve(telemetry(1));
    if (path.startsWith(`/ingest-telemetry/sources/${sourceId}/series?`)) {
      if (options?.seriesPoints) {
        const query = new URLSearchParams(path.split("?")[1]);
        const start = Date.parse(query.get("start") || "");
        const end = Date.parse(query.get("end") || "");
        const matches = options.seriesPoints.filter((point) => {
          const at = Date.parse(String(point.at));
          return at >= start && at < end;
        });
        const offset = Number(query.get("after") || "0");
        const page = matches.slice(offset, offset + 500);
        return Promise.resolve({
          source_id: sourceId,
          granularity: query.get("granularity"),
          interval_seconds: query.get("granularity") === "minute" ? 60 : 3600,
          points: page,
          next_cursor:
            offset + 500 < matches.length ? String(offset + 500) : null,
        });
      }
      return Promise.resolve({
        source_id: sourceId,
        granularity: "minute",
        interval_seconds: 60,
        points: [
          { at: observedAt, pending: known(2), delta: { complete: 10 } },
        ],
        next_cursor: null,
      });
    }
    if (path.startsWith("/diagnostics/processing-errors?"))
      return Promise.resolve({
        items: [
          {
            id: "error-1",
            source_id: sourceId,
            connection_id: null,
            normalizer_id: "normalizer",
            stage: "normalization",
            diagnostics: [{ code: "no_variant_matched" }],
            source_name: "Source",
            connection_name: "",
            normalizer_name: "Rule",
            normalizer_version: 1,
            kafka_topic: "topic",
            kafka_partition: 0,
            kafka_offset: 1,
            fluent_bit_collected_at: observedAt,
            backend_received_at: observedAt,
            backend_processed_at: observedAt,
          },
          ...(options?.rawDeferred
            ? [
                {
                  id: "error-2",
                  source_id: sourceId,
                  connection_id: null,
                  normalizer_id: "normalizer",
                  stage: "normalization",
                  diagnostics: [{ code: "conversion_failed" }],
                  source_name: "Source",
                  connection_name: "",
                  normalizer_name: "Rule",
                  normalizer_version: 1,
                  kafka_topic: "topic",
                  kafka_partition: 0,
                  kafka_offset: 2,
                  fluent_bit_collected_at: observedAt,
                  backend_received_at: observedAt,
                  backend_processed_at: observedAt,
                },
              ]
            : []),
        ],
        total: options?.rawDeferred ? 2 : 1,
        limit: 20,
        offset: 0,
      });
    if (path === "/diagnostics/processing-errors/error-1/raw")
      return (
        options?.rawDeferred ??
        Promise.resolve({
          data: btoa("raw sample"),
          original_size: 10,
          returned_size: 10,
          truncated: false,
        })
      );
    if (path === "/diagnostics/processing-errors/error-2/raw")
      return Promise.resolve({
        data: btoa("second raw"),
        original_size: 10,
        returned_size: 10,
        truncated: false,
      });
    return Promise.resolve(null);
  });
  stores.api.request = requests as typeof stores.api.request;
  const view = render(
    <StoresProvider stores={stores}>
      <MemoryRouter>
        <SourceTelemetryView
          sourceId={sourceId}
          sourceName="Source"
          onGone={options?.onGone}
        />
      </MemoryRouter>
    </StoresProvider>,
  );
  return { ...view, stores, requests };
}

it("updates the current source through one stream and closes it on leave", async () => {
  const { unmount, stores } = mount(["events.read", "sources.read"]);
  await screen.findByText(
    "История на момент запуска ещё не подтверждена полностью",
  );
  expect(StreamStub.instances).toHaveLength(1);
  const stream = StreamStub.instances[0];
  expect(stream.url).toContain(sourceId);
  stream.emit("update", {
    telemetry: telemetry(3),
    minute_point: {
      at: observedAt,
      pending: known(3),
      delta: { complete: 11 },
    },
    hour_point: null,
  });
  await waitFor(() =>
    expect(
      screen.getByRole("button", {
        name: "Открыть ошибки обработки этого источника",
      }).textContent,
    ).toContain("3"),
  );
  expect(await screen.findByText("Поступают обновления")).toBeTruthy();
  stream.onerror?.(new Event("error"));
  await waitFor(() =>
    expect(screen.getByText(/Связь с показателями потеряна/)).toBeTruthy(),
  );
  unmount();
  expect(stream.closed).toBe(true);
  stores.dispose();
});

it("keeps early and late minute measurements across seven days and period changes", async () => {
  const end = Date.now();
  const points = Array.from({ length: 10_080 }, (_, index) => ({
    at: new Date(end - (10_080 - index) * 60_000 + 30_000).toISOString(),
    pending: known(index + 1),
    delta: { complete: index + 1 },
  }));
  const { stores, requests } = mount(["events.read", "sources.read"], {
    seriesPoints: points,
  });
  const user = userEvent.setup();
  const period = screen.getByRole("combobox", { name: "Период телеметрии" });
  await user.click(period);
  await user.click(await screen.findByText("7 суток"));
  const chart = await screen.findByRole(
    "img",
    { name: /Остаток обработки: 10080 измерений/ },
    { timeout: 15_000 },
  );
  const slider = screen.getByRole("slider", {
    name: "Точка графика «Остаток обработки»",
  }) as HTMLInputElement;
  const chartSection = chart.closest("section") as HTMLElement;
  expect(slider.max).toBe("10079");
  fireEvent.change(slider, { target: { value: "0" } });
  expect(within(chartSection).getByText(/: 1 записей/)).toBeTruthy();
  fireEvent.change(slider, { target: { value: "10079" } });
  expect(within(chartSection).getByText(/: 10\s?080 записей/)).toBeTruthy();
  expect(chart.querySelector("path")?.getAttribute("d")).toContain("M");
  const stream = StreamStub.instances.at(-1)!;
  stream.emit("update", {
    telemetry: telemetry(1),
    minute_point: {
      at: new Date(end + 30_000).toISOString(),
      pending: known(10_081),
      delta: { complete: 10_081 },
    },
  });
  await waitFor(() => expect(slider.max).toBe("10080"));
  await user.click(period);
  await user.click(await screen.findByText("Час", { exact: true }));
  await waitFor(() =>
    expect(screen.getByText("Подключение к показателям…")).toBeTruthy(),
  );
  await user.click(period);
  await user.click(await screen.findByText("Сутки", { exact: true }));
  await user.click(period);
  await user.click(await screen.findByText("30 суток", { exact: true }));
  await user.click(period);
  await user.click(await screen.findByText("90 суток", { exact: true }));
  expect(
    requests.mock.calls.some(([path]) => path.includes("granularity=hour")),
  ).toBe(true);
  stores.dispose();
}, 30_000);

it("opens only source-bound saved errors and reads raw content with permission", async () => {
  const { stores, requests } = mount([
    "events.read",
    "sources.read",
    "processing_errors.raw.read",
  ]);
  const user = userEvent.setup();
  await user.click(
    await screen.findByRole("button", {
      name: "Открыть ошибки обработки этого источника",
    }),
  );
  await screen.findByText(
    "Найдено записей об ошибках: 1. Поиск читает сохранённые строки сразу и может включать более новые записи, чем число на карточке. Фильтры сужают список.",
  );
  expect(
    requests.mock.calls.some(
      ([path]) =>
        path.startsWith("/diagnostics/processing-errors?") &&
        path.includes(`source_id=${sourceId}`),
    ),
  ).toBe(true);
  await user.click(
    screen.getByRole("button", { name: /Применение правила.*Ни один вариант/ }),
  );
  await user.click(
    screen.getByRole("button", {
      name: "Показать сохранённую исходную запись",
    }),
  );
  expect(await screen.findByText("raw sample")).toBeTruthy();
  stores.dispose();
});

it("closes the live channel when source access is revoked", async () => {
  const { stores } = mount(["events.read", "sources.read"]);
  const stream = StreamStub.instances[0];
  stream.emit("access_lost", {});
  await screen.findByText("Недостаточно прав для действия.");
  expect(stream.closed).toBe(true);
  expect(
    screen.queryByRole("button", {
      name: "Открыть ошибки обработки этого источника",
    }),
  ).toBeNull();
  stores.dispose();
});

it("stops the card and refreshes the source on a terminal gone event", async () => {
  const onGone = vi.fn();
  const { stores } = mount(["events.read", "sources.read"], { onGone });
  const stream = StreamStub.instances[0];
  stream.emit("gone", {});
  expect(stream.closed).toBe(true);
  expect(onGone).toHaveBeenCalledOnce();
  expect(await screen.findByText("Источник больше не доступен")).toBeTruthy();
  expect(
    screen.queryByRole("button", {
      name: "Открыть ошибки обработки этого источника",
    }),
  ).toBeNull();
  stores.dispose();
});

it("does not show a late raw response under another error", async () => {
  let resolveFirst!: (value: unknown) => void;
  const rawDeferred = new Promise<unknown>((resolve) => {
    resolveFirst = resolve;
  });
  const { stores } = mount(
    ["events.read", "sources.read", "processing_errors.raw.read"],
    { rawDeferred },
  );
  const user = userEvent.setup();
  await user.click(
    await screen.findByRole("button", {
      name: "Открыть ошибки обработки этого источника",
    }),
  );
  await user.click(
    await screen.findByRole("button", {
      name: /Применение правила.*Ни один вариант/,
    }),
  );
  await user.click(
    screen.getByRole("button", {
      name: "Показать сохранённую исходную запись",
    }),
  );
  await user.click(
    screen.getByRole("button", {
      name: /Применение правила.*Значение не удалось преобразовать/,
    }),
  );
  await act(async () => {
    resolveFirst({
      data: btoa("wrong raw"),
      original_size: 9,
      returned_size: 9,
      truncated: false,
    });
    await rawDeferred;
  });
  expect(screen.queryByText("wrong raw")).toBeNull();
  await user.click(
    screen.getByRole("button", {
      name: "Показать сохранённую исходную запись",
    }),
  );
  expect(await screen.findByText("second raw")).toBeTruthy();
  stores.dispose();
});
