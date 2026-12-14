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
  );
}

function mountList(kind: DetectorKind) {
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
      const selected = rows.filter((row) => row.kind === query.get("kind"));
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
  return { stores, queries };
}

it.each(kinds)(
  "shows a newly created %s detector after returning to a populated list",
  async (kind) => {
    const { stores, queries } = mountList(kind);
    await screen.findByRole("link", { name: "Исходный детектор" });
    expect(queries).toHaveLength(1);
    const createLabel =
      kind === "entity" ? "Создать детектор сущностей" : "Создать детектор";
    fireEvent.click(screen.getByRole("link", { name: createLabel }));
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
    expect(queries[1].get("kind")).toBe(kind);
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
    expect(queries[1].get("kind")).toBe(kind);
    expect(queries[1].get("offset")).toBe("0");
  },
);
