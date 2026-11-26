import {
  act,
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import { MemoryRouter, Route, Routes, useNavigate } from "react-router-dom";
import { runInAction } from "mobx";
import { AppStores } from "../../app/stores/AppStores";
import { StoresProvider } from "../../app/providers/StoresProvider";
import { ApiError } from "../../app/api/client";
import type { DetectorsApi } from "../../app/api/detectors";
import { CommandStore } from "../../features/detectors/Workspace";
import { fixture, id, receipt } from "../../features/detectors/testData";
import { DetectorCardPage } from "./DetectorCardPage";
import { DetectorsPage } from "./DetectorsPage";
import { CommandFeedback } from "./Parts";

const disposers: (() => void)[] = [];
afterEach(() => {
  cleanup();
  disposers.splice(0).forEach((dispose) => dispose());
  vi.restoreAllMocks();
});
function admin(stores: AppStores, userId = id) {
  stores.session.accept(
    {
      authenticated: true,
      user: {
        id: userId,
        username: "admin",
        email: null,
        display_name: "Admin",
      },
      role: "admin",
      permissions: ["detectors.read", "detectors.write"],
      authentication_method: "local",
      csrf_token: "synthetic",
    },
    stores.session.version,
  );
}
function Navigation() {
  const navigate = useNavigate();
  return (
    <nav aria-label="История карточек">
      <button onClick={() => void navigate(-1)}>Назад в истории</button>
      <button onClick={() => void navigate(1)}>Вперёд в истории</button>
    </nav>
  );
}

const detectorA = { id, name: "Детектор A" };
const detectorB = {
  id: "00000000-0000-4000-8000-000000000456",
  name: "Детектор B",
};

function renderStopConfirmation() {
  const stores = new AppStores();
  disposers.push(() => stores.dispose());
  admin(stores);
  const posts: string[] = [];
  const stopped = new Set<string>();
  vi.spyOn(stores.api, "request").mockImplementation(async (path, options) => {
    const target = path.split("/")[2];
    if (options?.method === "POST") {
      posts.push(path);
      stopped.add(target);
      return { ...receipt("stop"), detector_id: target } as never;
    }
    return {
      ...fixture(),
      id: target,
      name: target === detectorA.id ? detectorA.name : detectorB.name,
      execution_state: stopped.has(target) ? "stopped" : "running",
      model_state: "ready",
    } as never;
  });
  const { container } = render(
    <StoresProvider stores={stores}>
      <MemoryRouter
        initialEntries={[
          `/detectors/${detectorB.id}`,
          `/detectors/${detectorA.id}`,
        ]}
        initialIndex={1}
      >
        <Navigation />
        <section aria-label="Карточка детектора">
          <Routes>
            <Route path="/detectors/:id" element={<DetectorCardPage />} />
          </Routes>
        </section>
      </MemoryRouter>
    </StoresProvider>,
  );
  const page = within(container);
  return {
    stores,
    posts,
    card: within(page.getByLabelText("Карточка детектора")),
    history: within(page.getByLabelText("История карточек")),
  };
}

async function openStopConfirmation(
  card: ReturnType<typeof within>,
  detector: typeof detectorA,
) {
  const heading = await card.findByText(detector.name, { selector: "h2" });
  const header = within(heading.parentElement!);
  fireEvent.click(header.getByRole("button", { name: "Остановить" }));
  const dialog = await screen.findByRole("dialog", {
    name: "Остановить детектор?",
  });
  expect(dialog.textContent).toContain(
    `Детектор «${detector.name}» (${detector.id})`,
  );
  return within(dialog);
}

it("invalidates a stop confirmation on back and requires a new explicit target", async () => {
  const { posts, card, history } = renderStopConfirmation();
  const back = history.getByRole("button", { name: "Назад в истории" });
  const forward = history.getByRole("button", { name: "Вперёд в истории" });
  await openStopConfirmation(card, detectorA);
  fireEvent.click(back);
  await card.findByText(detectorB.name, { selector: "h2" });
  await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  expect(posts).toEqual([]);

  fireEvent.click(forward);
  await card.findByText(detectorA.name, { selector: "h2" });
  expect(screen.queryByRole("dialog")).toBeNull();
  expect(posts).toEqual([]);

  fireEvent.click(back);
  const cancelled = await openStopConfirmation(card, detectorB);
  fireEvent.click(cancelled.getByRole("button", { name: "Отмена" }));
  await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  expect(posts).toEqual([]);

  const confirmed = await openStopConfirmation(card, detectorB);
  expect(posts).toEqual([]);
  fireEvent.click(confirmed.getByRole("button", { name: "Остановить" }));
  await waitFor(() =>
    expect(posts).toEqual([`/detectors/${detectorB.id}/stop`]),
  );
});

it.each(["actor", "permission"])(
  "invalidates a stop confirmation on %s change without posting",
  async (change) => {
    const { stores, posts, card } = renderStopConfirmation();
    await openStopConfirmation(card, detectorA);
    await act(async () => {
      if (change === "actor")
        admin(stores, "00000000-0000-4000-8000-000000000789");
      else
        runInAction(() => {
          stores.session.data!.permissions = ["detectors.read"];
        });
    });
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(posts).toEqual([]);
  },
);

it.each([503, 409])(
  "does not confirm a new refused/unknown command with an old receipt (%i)",
  async (status) => {
    const api = {
      command: vi
        .fn()
        .mockResolvedValueOnce(receipt("start"))
        .mockRejectedValueOnce(new ApiError(status, "http_error"))
        .mockResolvedValueOnce(receipt("stop")),
      card: vi
        .fn()
        .mockResolvedValueOnce(fixture())
        .mockRejectedValue(new ApiError(503, "http_error")),
    };
    const store = new CommandStore(api as unknown as DetectorsApi, id);
    disposers.push(() => store.dispose());
    await store.send("start");
    render(<CommandFeedback store={store} />);
    await act(async () => {
      await store.send("stop");
      await store.load();
    });
    expect(screen.queryByText(/Команда подтверждена\. Детектор/)).toBeNull();
    expect(screen.queryByText(/Команда запуска подтверждена/)).toBeNull();
    expect(store.receipt).toBeNull();
    if (status === 503) {
      expect(screen.getByText(/Результат команды неизвестен:/)).not.toBeNull();
      const before = api.command.mock.calls[1];
      fireEvent.click(
        screen.getByRole("button", { name: "Повторить исходную команду" }),
      );
      await screen.findByText(/Команда подтверждена\. Детектор/);
      expect(api.command.mock.calls[2].slice(0, 4)).toEqual(before.slice(0, 4));
      expect(store.receipt?.action).toBe("stop");
      expect(api.command).toHaveBeenCalledTimes(3);
    } else
      expect(
        screen.queryByRole("button", { name: "Повторить исходную команду" }),
      ).toBeNull();
  },
);

it("shows the current command's valid receipt with failed GET and retries only reading", async () => {
  const api = {
    command: vi.fn().mockResolvedValue(receipt("stop")),
    card: vi.fn().mockRejectedValue(new ApiError(503, "http_error")),
  };
  const store = new CommandStore(api as unknown as DetectorsApi, id);
  disposers.push(() => store.dispose());
  render(<CommandFeedback store={store} />);
  await act(async () => {
    await store.send("stop");
  });
  expect(screen.getByText(/Команда подтверждена\. Детектор/)).not.toBeNull();
  expect(screen.queryByText(/Результат команды неизвестен:/)).toBeNull();
  await act(async () => {
    await store.load();
  });
  expect(api.command).toHaveBeenCalledTimes(1);
});

it("stops and resumes the named detector from its list row", async () => {
  const stores = new AppStores();
  disposers.push(() => stores.dispose());
  admin(stores);
  let state = "running";
  const requests: string[] = [];
  vi.spyOn(stores.api, "request").mockImplementation(async (path, options) => {
    if (options?.method === "POST") {
      requests.push(path);
      const action = path.endsWith("/stop") ? "stop" : "start";
      state = action === "stop" ? "stopped" : "running";
      return receipt(action) as never;
    }
    const item = { ...fixture(), execution_state: state, model_state: "ready" };
    return (
      path.startsWith("/detectors?")
        ? { items: [item], total: 1, limit: 25, offset: 0 }
        : item
    ) as never;
  });
  render(
    <StoresProvider stores={stores}>
      <MemoryRouter>
        <DetectorsPage />
      </MemoryRouter>
    </StoresProvider>,
  );
  const list = within(screen.getByLabelText("Список детекторов"));
  const link = await list.findByRole("link", { name: "RCF" });
  const row = within(link.closest("tr")!);
  const stop = row.getByRole("button", { name: "Остановить" });
  fireEvent.click(stop);
  let dialog = await screen.findByRole("dialog", {
    name: "Остановить детектор?",
  });
  expect(dialog.textContent).toContain(`Детектор «RCF» (${id})`);
  fireEvent.click(within(dialog).getByRole("button", { name: "Отмена" }));
  await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  expect(requests).toEqual([]);
  fireEvent.click(stop);
  dialog = await screen.findByRole("dialog", { name: "Остановить детектор?" });
  expect(dialog.textContent).toContain(`Детектор «RCF» (${id})`);
  fireEvent.click(within(dialog).getByRole("button", { name: "Остановить" }));
  const resume = await row.findByRole("button", { name: "Возобновить" });
  expect(requests).toEqual([`/detectors/${id}/stop`]);
  fireEvent.click(resume);
  await row.findByRole("button", { name: "Остановить" });
  expect(requests).toEqual([`/detectors/${id}/stop`, `/detectors/${id}/start`]);
});

it("keeps a lost deletion result retryable for the same detector and returns to the list after confirmation", async () => {
  const stores = new AppStores();
  disposers.push(() => stores.dispose());
  admin(stores);
  const deletes: string[] = [];
  let finishFirst!: () => void;
  const first = new Promise<void>((resolve) => {
    finishFirst = resolve;
  });
  vi.spyOn(stores.api, "request").mockImplementation(async (path, options) => {
    if (options?.method === "DELETE") {
      deletes.push(path);
      if (deletes.length === 1) {
        await first;
        throw new ApiError(503, "detector_deletion_unconfirmed");
      }
      return undefined as never;
    }
    return (
      path.startsWith("/detectors?")
        ? { items: [], total: 0, limit: 25, offset: 0 }
        : fixture()
    ) as never;
  });
  render(
    <StoresProvider stores={stores}>
      <MemoryRouter initialEntries={[`/detectors/${id}`]}>
        <Routes>
          <Route path="/detectors/:id" element={<DetectorCardPage />} />
          <Route path="/detectors" element={<DetectorsPage />} />
        </Routes>
      </MemoryRouter>
    </StoresProvider>,
  );
  const heading = await screen.findByText("RCF", { selector: "h2" });
  const header = within(heading.parentElement!);
  const remove = header.getByRole("button", { name: "Удалить детектор" });
  fireEvent.click(remove);
  let dialog = await screen.findByRole("dialog", { name: "Удалить детектор?" });
  expect(dialog.textContent).toContain("Детектор «RCF»");
  expect(dialog.textContent).toContain("без возможности восстановления");
  expect(dialog.textContent).toContain(
    "аномалии останутся в разделе «Находки»",
  );
  expect(deletes).toEqual([]);
  fireEvent.click(within(dialog).getByRole("button", { name: "Отмена" }));
  await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  expect(deletes).toEqual([]);

  fireEvent.click(remove);
  dialog = await screen.findByRole("dialog", { name: "Удалить детектор?" });
  const confirm = within(dialog).getByRole<HTMLButtonElement>("button", {
    name: "Удалить",
  });
  fireEvent.click(confirm);
  expect(confirm.disabled).toBe(true);
  fireEvent.click(confirm);
  expect(deletes).toEqual([`/detectors/${id}`]);
  expect(
    screen.queryByText("Детектор удалён. Его находки сохранены."),
  ).toBeNull();
  await act(async () => finishFirst());
  const message = await screen.findByText(/Результат команды неизвестен:/);
  const feedback = within(message.closest('[role="alert"]')!);
  expect(
    feedback.queryByRole("button", { name: "Прочитать текущее состояние" }),
  ).toBeNull();
  fireEvent.click(
    feedback.getByRole("button", { name: "Повторить исходную команду" }),
  );
  const list = within(await screen.findByLabelText("Список детекторов"));
  expect(
    screen.getByText("Детектор удалён. Его находки сохранены."),
  ).toBeTruthy();
  expect(list.queryByRole("link", { name: "RCF" })).toBeNull();
  expect(deletes).toEqual([`/detectors/${id}`, `/detectors/${id}`]);
});
