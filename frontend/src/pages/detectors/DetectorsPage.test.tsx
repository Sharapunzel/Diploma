import {
  act,
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
} from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import {
  MemoryRouter,
  Route,
  Routes,
  useNavigate,
  useParams,
} from "react-router-dom";
import type { DetectorKind, DetectorSummary } from "../../app/api/detectors";
import { StoresProvider, useStores } from "../../app/providers/StoresProvider";
import { AppStores } from "../../app/stores/AppStores";
import { fixture, id, receipt } from "../../features/detectors/testData";
import { DetectorsPage } from "./DetectorsPage";

const createdId = "00000000-0000-4000-8000-000000000124";
const kinds = ["general", "entity"] as const;

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function listPath(kind: DetectorKind) {
  return kind === "entity" ? "/detectors?kind=entity" : "/detectors";
}

function CreateRoute({ kind }: { kind: DetectorKind }) {
  const { detectors } = useStores();
  const navigate = useNavigate();
  return (
    <button
      onClick={() =>
        void detectors.draft.command.send("create", {}).then(() => {
          if (detectors.draft.command.outcome === "confirmed")
            navigate(listPath(kind));
        })
      }
    >
      Подтвердить создание
    </button>
  );
}

function DeleteRoute({ kind }: { kind: DetectorKind }) {
  const { detectors } = useStores();
  const navigate = useNavigate();
  const { detectorId } = useParams();
  return (
    <>
      <button onClick={() => navigate("/detectors")}>К списку</button>
      <button
        onClick={() =>
          void detectors
            .card(detectorId!)
            .send("delete")
            .then(() => {
              if (detectors.card(detectorId!).outcome === "confirmed")
                navigate(listPath(kind));
            })
        }
      >
        Подтвердить удаление
      </button>
    </>
  );
}

function mountList(kind: DetectorKind, started = true) {
  const stores = new AppStores();
  stores.session.accept(
    {
      authenticated: true,
      user: { id, username: "admin", email: null, display_name: "Admin" },
      role: "admin",
      permissions: ["detectors.read", "detectors.write"],
      authentication_method: "local",
      csrf_token: "synthetic",
    },
    0,
  );
  const existing = {
    ...fixture(),
    id,
    kind,
    name: "Исходный детектор",
    aggregate_started: started,
    reason: started
      ? null
      : {
          code: "aggregate_not_started",
          message: "Сначала запустите агрегат.",
          factor: null,
        },
  } as DetectorSummary;
  const created = {
    ...fixture(),
    id: createdId,
    kind,
    name: "Новый детектор",
  } as DetectorSummary;
  const rows = [existing];
  const queries: URLSearchParams[] = [];
  vi.spyOn(stores.api, "request").mockImplementation(async (path, options) => {
    const method = options?.method ?? "GET";
    if (path.startsWith("/detectors?")) {
      const query = new URLSearchParams(path.split("?")[1]);
      queries.push(query);
      const selected = rows.filter(
        (row) => !query.has("kind") || row.kind === query.get("kind"),
      );
      const offset = Number(query.get("offset"));
      const limit = Number(query.get("limit"));
      return {
        items: selected.slice(offset, offset + limit),
        total: selected.length,
        limit,
        offset,
      } as never;
    }
    if (path === "/detectors" && method === "POST") {
      rows.push(created);
      return { ...receipt(), detector_id: createdId } as never;
    }
    if (path === `/detectors/${createdId}` && method === "GET")
      return { ...fixture(), ...created } as never;
    if (path === `/detectors/${id}` && method === "DELETE") {
      rows.splice(
        rows.findIndex((row) => row.id === id),
        1,
      );
      return "" as never;
    }
    throw new Error(`Unexpected request: ${method} ${path}`);
  });
  render(
    <StoresProvider stores={stores}>
      <MemoryRouter initialEntries={[listPath(kind)]}>
        <Routes>
          <Route path="/detectors" element={<DetectorsPage />} />
          <Route path="/detectors/new" element={<CreateRoute kind={kind} />} />
          <Route
            path="/detectors/:detectorId"
            element={<DeleteRoute kind={kind} />}
          />
        </Routes>
      </MemoryRouter>
    </StoresProvider>,
  );
  return { stores, queries, rows };
}

it.each(kinds)(
  "explains the required first aggregate start in the %s table",
  async (kind) => {
    const { stores, rows } = mountList(kind, false);
    try {
      await screen.findByText(/Агрегат не запущен/);
      expect(screen.queryByRole("button", { name: "Запустить" })).toBeNull();
      const refresh = screen.getByRole("button", { name: "Обновить" });
      expect(refresh.closest("section")?.querySelector("table")).toBeTruthy();
      // A failure saved before the first-start guard must keep its own reason.
      rows[0] = {
        ...rows[0],
        execution_state: "failed",
        reason: {
          code: "history_insufficient",
          message: "Недостаточно истории",
          factor: null,
        },
      };
      await act(async () => {
        await stores.detectors.list.load();
      });
      await screen.findByText("Запуск не состоялся");
      expect(screen.getByText(/Агрегат не запущен/)).toBeTruthy();
      expect(screen.queryByRole("button", { name: "Запустить" })).toBeNull();
      rows[0] = { ...rows[0], aggregate_started: true, reason: null };
      fireEvent.click(refresh);
      await screen.findByRole("button", { name: "Запустить" });
    } finally {
      cleanup();
      stores.dispose();
    }
  },
);

it.each(kinds)(
  "shows a newly created %s detector after returning to a populated list",
  async (kind) => {
    const { stores, queries } = mountList(kind);
    await screen.findByRole("link", { name: "Исходный детектор" });
    expect(queries).toHaveLength(1);
    fireEvent.click(screen.getByRole("button", { name: /Создать детектор/ }));
    fireEvent.click(
      await screen.findByRole("link", {
        name: kind === "entity" ? "Сущностный" : "Обычный",
      }),
    );
    expect(stores.detectors.list.items.map((row) => row.name)).toEqual([
      "Исходный детектор",
    ]);
    await act(async () => {
      fireEvent.click(
        screen.getByRole("button", { name: "Подтвердить создание" }),
      );
    });
    await screen.findByRole("link", { name: "Новый детектор" });
    expect(
      screen.getByRole("link", { name: "Исходный детектор" }),
    ).toBeTruthy();
    expect(queries).toHaveLength(2);
    expect(queries[1].get("kind")).toBe(kind === "entity" ? kind : null);
    expect(queries[1].get("offset")).toBe("0");
  },
);

it.each(kinds)(
  "removes a deleted %s detector after returning to a populated list",
  async (kind) => {
    const { stores, queries } = mountList(kind);
    fireEvent.click(
      await screen.findByRole("link", { name: "Исходный детектор" }),
    );
    expect(stores.detectors.list.items.map((row) => row.name)).toEqual([
      "Исходный детектор",
    ]);
    await act(async () => {
      fireEvent.click(
        screen.getByRole("button", { name: "Подтвердить удаление" }),
      );
    });
    await waitFor(() => expect(queries).toHaveLength(2));
    expect(
      screen.queryByRole("link", { name: "Исходный детектор" }),
    ).toBeNull();
    expect(queries[1].get("kind")).toBe(kind === "entity" ? kind : null);
    expect(queries[1].get("offset")).toBe("0");
  },
);

it("restores the detector type, applied filters and page on return to the common list", async () => {
  const { stores, queries, rows } = mountList("general");
  await screen.findByRole("link", { name: "Исходный детектор" });
  rows.push(
    ...Array.from({ length: 25 }, (_, i) => ({
      ...rows[0],
      id: "00000000-0000-4000-8000-" + String(500 + i).padStart(12, "0"),
      name: "Детектор " + i,
    })),
  );
  await act(async () => {
    await stores.detectors.list.load(25, {
      kind: "general",
      aggregate: id,
      execution: "stopped",
    });
  });
  fireEvent.click(await screen.findByRole("link", { name: "Детектор 24" }));
  fireEvent.click(await screen.findByRole("button", { name: "К списку" }));
  await waitFor(() => expect(queries).toHaveLength(3));
  expect(Object.fromEntries(queries[2])).toMatchObject({
    offset: "25",
    kind: "general",
    execution_state: "stopped",
    aggregate_id: id,
  });
  expect(await screen.findByRole("link", { name: "Детектор 24" })).toBeTruthy();
});
