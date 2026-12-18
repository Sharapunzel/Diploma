import { expect, test } from "@playwright/test";
import { isAbsolute, join, relative, resolve, sep } from "node:path";

const agentId = "00000000-0000-4000-8000-000000000581";
const linkedId = "00000000-0000-4000-8000-000000000582";
const draftId = "00000000-0000-4000-8000-000000000583";
const sourceId = "00000000-0000-4000-8000-000000000584";
const pendingAgentId = "00000000-0000-4000-8000-000000000585";
const newInputId = "00000000-0000-4000-8000-000000000586";
const now = "2026-12-08T10:00:00Z";
const longPath =
  "/var/log/synthetic/very-long-application-directory/another-directory/agent-task-58-protected-access-example.log";
const newInputPath = `${longPath}.new`;

const linked = {
  input_id: linkedId,
  agent_id: agentId,
  source_id: sourceId,
  draft_id: "linked-draft",
  desired_revision: 3,
  applied_revision: 3,
  desired_settings: {
    kind: "file",
    selector: longPath,
    read_from_head: true,
    refresh_interval: 1,
    rotate_wait: 5,
  },
  applied_settings: {},
  sample_run_id: null,
  sample_ready: false,
  frozen: true,
  state: "active",
  warning: null,
  drain_warning: null,
  uncertain_delivery_risk_accepted_at: null,
  command: {
    kind: "activate_source",
    state: "applied",
    transition_at: now,
    reason: null,
  },
};
const draft = {
  ...linked,
  input_id: draftId,
  source_id: null,
  draft_id: "free-draft",
  desired_revision: 2,
  applied_revision: 2,
  desired_settings: {
    ...linked.desired_settings,
    selector: "/var/log/synthetic/new-file-*.log",
  },
  frozen: false,
  state: "prepared",
  command: {
    kind: "prepare_source",
    state: "applied",
    transition_at: now,
    reason: null,
  },
};
const agent = {
  agent_id: agentId,
  name: "Синтетический агент с очень длинным отображаемым именем для проверки таблицы",
  host_name: "fixture-task58-host",
  os_kind: "linux",
  registered: true,
  revoked: false,
  deleted: false,
  revoke_pending: false,
  desired_revision: 3,
  applied_revision: 3,
  terminal_revision: 3,
  last_seen_at: now,
  observations: {},
  access_rotation: null,
};

test("agent setup, input lifecycle and layouts are readable across viewport and theme", async ({
  page,
}) => {
  test.setTimeout(150_000);
  let draftCancelled = false;
  let newInput: typeof draft | null = null;
  let createdInputs = 0;
  let activationCalls = 0;
  let sampleStarts = 0;
  let sampleReads = 0;
  let registrationCreates = 0;
  let registrationReads = 0;
  let unavailableRegistration = false;
  const unavailableKeys: string[] = [];
  let linkedState = "active";
  let stopCalls = 0;
  let stopReads = 0;
  let removeCalls = 0;
  const review = process.env.AGENT58_REVIEW_DIR;
  if (review) {
    const relativeReview = relative(
      resolve(process.cwd(), "../.test_runs/runs"),
      resolve(review),
    );
    if (
      relativeReview.startsWith("..") ||
      isAbsolute(relativeReview) ||
      relativeReview.split(sep).length < 2
    )
      throw new Error("Review screenshots must start inside one task run.");
  }
  await page.context().route("**/api/v1/**", async (route) => {
    const url = new URL(route.request().url());
    const path = url.pathname.replace("/api/v1", "");
    const method = route.request().method();
    let body: unknown = null;
    let status = 200;
    if (path === "/auth/session")
      body = {
        authenticated: true,
        user: {
          id: "00000000-0000-4000-8000-000000000580",
          username: "fixture",
          display_name: "Fixture",
          email: null,
        },
        role: "fixture",
        permissions: [
          "agents.read",
          "agents.write",
          "sources.read",
          "sources.write",
          "normalizers.read",
        ],
        authentication_method: "local",
        csrf_token: "fixture",
      };
    else if (path === "/managed-agents" && method === "POST") {
      registrationCreates++;
      const creationKey = route.request().headers()["idempotency-key"];
      expect(creationKey).toMatch(
        /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i,
      );
      if (unavailableRegistration) {
        unavailableKeys.push(creationKey);
        if (unavailableKeys.length === 1) {
          status = 409;
          body = {
            code: "registration_code_unavailable",
            message: "Registration code unavailable",
            request_id: "fixture-expired-code",
            details: null,
          };
        }
      }
      if (status === 200)
        body = {
          agent_id: pendingAgentId,
          registration_code: "synthetic-one-time-code",
          expires_at: "2027-01-01T00:00:00Z",
        };
    } else if (path === "/managed-agents") body = [agent];
    else if (path === "/ingest-telemetry/agents/summary")
      body = {
        total: 1,
        confirmed_running: 1,
        confirmed_stopped_or_faulted: 0,
        unknown: 0,
        report_stale_after_seconds: 30,
        measured_at: now,
      };
    else if (path === `/managed-agents/${agentId}`)
      body = {
        ...agent,
        inputs: draftCancelled
          ? [{ ...linked, state: linkedState }, ...(newInput ? [newInput] : [])]
          : [
              { ...linked, state: linkedState },
              draft,
              ...(newInput ? [newInput] : []),
            ],
      };
    else if (
      path === `/managed-agents/${agentId}/inputs` &&
      method === "POST"
    ) {
      createdInputs++;
      const settings = JSON.parse(route.request().postData() || "{}");
      expect(settings).toMatchObject({
        kind: "file",
        selector: newInputPath,
        read_from_head: true,
      });
      newInput = {
        ...draft,
        input_id: newInputId,
        source_id: null,
        draft_id: "new-free-draft",
        desired_revision: 1,
        applied_revision: 0,
        desired_settings: settings,
        frozen: false,
        state: "draft",
        command: {
          kind: "prepare_source",
          state: "pending",
          transition_at: now,
          reason: null,
        },
      };
      status = 201;
      body = newInput;
    } else if (path.endsWith("/activate") && method === "POST") {
      activationCalls++;
      status = 404;
      body = { code: "fixture_unexpected_activation" };
    } else if (path === `/managed-agents/${pendingAgentId}`) {
      registrationReads++;
      body = {
        ...agent,
        agent_id: pendingAgentId,
        name: "Новый синтетический агент",
        registered: registrationReads > 1,
        last_seen_at: null,
        inputs: [],
      };
    } else if (path.startsWith(`/ingest-telemetry/agents/${agentId}`))
      body = {
        agent_id: agentId,
        name: agent.name,
        host_name: agent.host_name,
        os_kind: "linux",
        last_report_received_at: now,
        service: {
          state: "known",
          value: "running",
          observed_at: now,
          received_at: now,
          reason: null,
          action: null,
        },
        sources: [],
        total_inputs: 0,
        limit: 50,
        offset: 0,
        desired_revision: 3,
        applied_revision: 3,
        command: null,
      };
    else if (path === `/managed-agents/inputs/${linkedId}/source`)
      body = { source_id: sourceId, name: "Синтетический источник" };
    else if (
      path === `/managed-agents/inputs/${linkedId}/stop` &&
      method === "POST"
    ) {
      stopCalls++;
      linkedState = "stopping";
      body = { ...linked, state: linkedState };
    } else if (
      path === `/managed-agents/inputs/${linkedId}/remove` &&
      method === "POST"
    ) {
      removeCalls++;
      linkedState = "removing";
      body = { ...linked, state: linkedState };
    } else if (path === "/managed-agents/source-links") {
      if (stopCalls && !removeCalls) {
        stopReads++;
        if (stopReads === 1) {
          status = 503;
          body = { code: "synthetic_link_read_failure" };
        }
        if (stopReads === 2) linkedState = "draining";
        if (stopReads > 2) linkedState = "paused";
      }
      if (status === 200)
        body = [
          {
            source_id: sourceId,
            agent: { ...agent, inputs: [] },
            input: { ...linked, state: linkedState },
          },
        ];
    } else if (path === "/sources/legacy-links")
      body = [{ source_id: sourceId, assigned: false, managed: true }];
    else if (path === `/sources/${sourceId}`)
      body = {
        id: sourceId,
        source_type: "kafka",
        name: "Синтетический источник",
        connection_id: null,
        topic_name: "internal-source",
        normalizer_id: null,
        is_enabled: true,
        is_archived: false,
        removal_unknown_checked_at: null,
        removal_risk_accepted: false,
        removal_risk_accepted_by_user_id: null,
        removal_risk_accepted_at: null,
        removal_risk_reason: null,
        created_at: now,
        updated_at: now,
      };
    else if (path === "/sources")
      body = { items: [], total: 0, limit: 20, offset: 0 };
    else if (path === "/normalizers")
      body = { items: [], total: 0, limit: 50, offset: 0 };
    else if (
      path === `/managed-agents/inputs/${draftId}/sample` &&
      method === "POST"
    ) {
      sampleStarts++;
      body = { sample_run_id: "sample-run", status: "pending" };
    } else if (
      path === `/managed-agents/inputs/${draftId}/cancel` &&
      method === "POST"
    ) {
      draftCancelled = true;
      body = { ...draft, state: "cancelled" };
    } else if (path === `/managed-agents/inputs/${draftId}`) {
      if (sampleStarts) sampleReads++;
      const applied = sampleReads > 1;
      body = {
        ...draft,
        sample_run_id: sampleStarts ? "sample-run" : null,
        sample_ready: sampleStarts > 0 && applied,
        sample_result: sampleStarts
          ? {
              draft_id: "free-draft",
              sample_run_id: "sample-run",
              state: applied ? "applied" : "pending",
              reason: null,
              count: applied ? 1 : null,
              matches: ["/var/log/synthetic/new-file-1.log"],
              matches_truncated: false,
            }
          : null,
        samples: applied
          ? [
              {
                timestamp: now,
                log: "synthetic sample",
                delivery_id: "delivery",
              },
            ]
          : [],
      };
    } else {
      status = 404;
      body = { code: "fixture_not_found" };
    }
    await route.fulfill({
      status,
      contentType: "application/json",
      body: JSON.stringify(body),
    });
  });

  for (const [width, theme] of [
    [360, "light"],
    [360, "dark"],
    [1280, "light"],
    [1280, "dark"],
  ] as const) {
    newInput = null;
    await page.setViewportSize({ width, height: 900 });
    await page.goto("/agents");
    await page.evaluate(
      (choice) => localStorage.setItem("theme", choice),
      theme,
    );
    await page.reload();
    await expect(page.locator("html")).toHaveAttribute("data-theme", theme);
    await expect(page.getByRole("link", { name: agent.name })).toBeVisible();
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    ).toBe(true);
    if (review)
      await page.screenshot({
        path: join(review, `task58-agents-list-${width}-${theme}.png`),
        fullPage: true,
      });
    await page.goto(`/agents/${agentId}`);
    await expect(
      page.getByRole("heading", { name: "Входы и источники" }),
    ).toBeVisible();
    await expect(page.getByText(longPath)).toBeVisible();
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    ).toBe(true);
    if (review)
      await page.screenshot({
        path: join(review, `task58-agent-card-${width}-${theme}.png`),
        fullPage: true,
      });
    if (review) {
      const inputs = page
        .getByRole("heading", { name: "Входы и источники" })
        .locator("..")
        .locator("..");
      await inputs.screenshot({
        path: join(review, `task58-agent-inputs-${width}-${theme}.png`),
      });
    }
    await page.getByRole("button", { name: "Добавить вход" }).focus();
    await page.keyboard.press("Enter");
    const newInputDialog = page.getByRole("dialog", {
      name: "Новый свободный вход",
    });
    await expect(
      newInputDialog.getByText("Сначала уточните исход пробы"),
    ).toHaveCount(0);
    await expect(newInputDialog.getByText("Вид входа")).toBeVisible();
    await expect(
      newInputDialog.getByRole("textbox", { name: "Путь к файлу" }),
    ).toBeVisible();
    await newInputDialog
      .getByRole("button", { name: "Справка: Путь или канал" })
      .focus();
    await page.keyboard.press("Enter");
    await expect(
      page.getByText(/абсолютный путь к одному файлу/),
    ).toBeVisible();
    await page.keyboard.press("Escape");
    await newInputDialog
      .getByRole("textbox", { name: "Путь к файлу" })
      .fill(newInputPath);
    expect(
      await newInputDialog.evaluate(
        (element) => element.scrollWidth <= element.clientWidth + 1,
      ),
    ).toBe(true);
    if (review)
      await newInputDialog.screenshot({
        path: join(review, `task58-agent-add-input-form-${width}-${theme}.png`),
      });
    await newInputDialog
      .getByRole("button", { name: "Создать черновик" })
      .click();
    await expect(newInputDialog).toBeHidden();
    const addedRow = page.getByRole("row", {
      name: /agent-task-58-protected-access-example\.log\.new/,
    });
    await expect(addedRow).toBeVisible();
    await expect(addedRow.getByText("Свободный черновик")).toBeVisible();
    await expect(
      addedRow.getByRole("button", { name: "Изменить черновик" }),
    ).toBeVisible();
    await expect(
      addedRow.getByRole("button", { name: "Проба входа" }),
    ).toBeVisible();
    await expect(
      addedRow.getByRole("button", { name: "Удалить вход" }),
    ).toBeVisible();
    expect(createdInputs).toBeGreaterThan(0);
    expect(activationCalls).toBe(0);
    expect(sampleStarts).toBe(0);
    if (review)
      await page.screenshot({
        path: join(review, `task58-agent-added-input-${width}-${theme}.png`),
        fullPage: true,
      });
    await page.goto("/agents");
    await page.getByRole("button", { name: "Установить агента" }).click();
    const install = page.getByRole("dialog", { name: "Установка агента" });
    await expect(install.getByText(/SHA-256/)).toBeVisible();
    await expect(
      install.getByText("diploma-managed-agent_0.1.11+ubuntu2404_amd64.deb"),
    ).toBeVisible();
    await expect(install.getByText("SHA256SUMS-0.1.11.txt")).toBeVisible();
    await expect(
      install.getByText(
        "d2d5c46c62e032f0c3c5442e6dbb5f32c404b45a783f17bdd8743b43f462fed9",
      ),
    ).toBeVisible();
    expect(
      await install.evaluate(
        (element) => element.scrollWidth <= element.clientWidth + 1,
      ),
    ).toBe(true);
    if (review)
      await install.screenshot({
        path: join(review, `task58-install-wizard-${width}-${theme}.png`),
      });
    await install.getByRole("button", { name: "Закрыть" }).click();
    await page.goto("/sources");
    await page.getByRole("button", { name: "Добавить источник" }).click();
    const sourceWizard = page.getByRole("dialog", {
      name: "Новый собственный источник",
    });
    await sourceWizard
      .getByRole("textbox", { name: "Название" })
      .fill("Синтетический новый источник");
    await sourceWizard.getByRole("button", { name: "Далее" }).click();
    await expect(
      sourceWizard.getByRole("heading", { name: "Агент и отдельный вход" }),
    ).toBeVisible();
    expect(
      await sourceWizard.evaluate(
        (element) => element.scrollWidth <= element.clientWidth + 1,
      ),
    ).toBe(true);
    if (review)
      await sourceWizard.screenshot({
        path: join(review, `task58-source-wizard-${width}-${theme}.png`),
      });
    await sourceWizard
      .getByRole("button", { name: "Установить нового агента" })
      .focus();
    await page.keyboard.press("Enter");
    await expect(install).toBeVisible();
    await expect(install.getByRole("textbox", { name: /HTTPS/i })).toHaveCount(
      0,
    );
    if (review && width === 1280 && theme === "light")
      await install.screenshot({
        path: join(review, "task58-source-nested-install-1280-light.png"),
      });
    await install.getByRole("button", { name: "Закрыть" }).click();
    await sourceWizard
      .getByRole("button", { name: "Закрыть", exact: true })
      .click();
  }

  expect(createdInputs).toBe(4);
  newInput = null;

  await page.setViewportSize({ width: 1280, height: 900 });
  await page.goto("/agents");
  await page.getByRole("button", { name: "Установить агента" }).focus();
  await page.keyboard.press("Enter");
  const install = page.getByRole("dialog", { name: "Установка агента" });
  await expect(install).toBeVisible();
  await expect(install.getByRole("textbox", { name: /HTTPS/i })).toHaveCount(0);
  await install.getByRole("textbox").fill("Новый синтетический агент");
  await install.getByRole("button", { name: "Создать регистрацию" }).click();
  await expect(
    install.getByText("sudo /opt/diploma-managed-agent/managed-agent setup"),
  ).toBeVisible();
  await expect(install.getByText("synthetic-one-time-code")).toBeVisible();
  await expect(
    install.getByRole("button", { name: "Проверить регистрацию" }),
  ).toHaveCount(0);
  await expect(
    install.getByText("Регистрация подтверждена сервером"),
  ).toBeVisible({ timeout: 8000 });
  expect(registrationCreates).toBe(1);
  await install.getByRole("button", { name: "Закрыть" }).focus();
  await expect(install.getByRole("button", { name: "Закрыть" })).toBeEnabled();
  await page.keyboard.press("Escape");
  await expect(install).toHaveCount(0);

  await page.evaluate(() => localStorage.setItem("theme", "light"));
  await page.reload();
  await expect(page.locator("html")).toHaveAttribute("data-theme", "light");
  await page.getByRole("button", { name: "Установить агента" }).click();
  const rockyRpm = {
    file: "diploma-managed-agent-0.1.11-1.x86_64.rpm",
    sha256: "78108379097e34292032ac98e3a524d16765bc97f083de966c440044328f43e4",
  };
  for (const { label, file, sha256, shot } of [
    {
      label: "Ubuntu 26.04 x64",
      file: "diploma-managed-agent_0.1.11+ubuntu2604_amd64.deb",
      sha256:
        "367aeae92e789200d85cd40f932893bbcc1dc86298ade988ca331fdbfc578af4",
      shot: "ubuntu2604",
    },
    {
      label: "Debian 13 x64",
      file: "diploma-managed-agent_0.1.11+debian13_amd64.deb",
      sha256:
        "4019f9150175c3226e8da7f2b2629250c21b20c1fc527b2f4407efc8b91dc2fd",
      shot: "debian13",
    },
    { label: "Rocky Linux 9.5 x64", shot: "rocky-9.5", ...rockyRpm },
    { label: "Rocky Linux 10.3 x64", shot: "rocky-10.3", ...rockyRpm },
  ]) {
    await install.locator(".ant-select").click();
    await page.getByText(label, { exact: true }).last().click();
    await expect(page.locator(".ant-select-dropdown:visible")).toHaveCount(0);
    await expect(install.getByText(file)).toBeVisible();
    await expect(install.getByText(sha256)).toBeVisible();
    if (review)
      await install.screenshot({
        path: join(review, `task66-install-${shot}.png`),
      });
  }
  await install.locator(".ant-select").click();
  await page.getByText("Windows 11 x64", { exact: true }).last().click();
  await expect(page.locator(".ant-select-dropdown:visible")).toHaveCount(0);
  await expect(
    install.getByText("diploma-managed-agent_0.1.11_windows11_x64.msi"),
  ).toBeVisible();
  await expect(install.getByText("SHA256SUMS-0.1.11.txt")).toBeVisible();
  await expect(
    install.getByText(
      "b8f64ae5a18e60f5f8da0097e91c3c0d2ba982a5912a8b058918be4c81a1da40",
    ),
  ).toBeVisible();
  await page.setViewportSize({ width: 360, height: 900 });
  expect(
    await install.evaluate(
      (element) => element.scrollWidth <= element.clientWidth + 1,
    ),
  ).toBe(true);
  if (review)
    await install.screenshot({
      path: join(review, "task58-install-windows-360-light.png"),
    });
  await page.setViewportSize({ width: 1280, height: 900 });
  await install.getByRole("textbox").fill("Синтетический агент Windows");
  await install.getByRole("button", { name: "Создать регистрацию" }).click();
  await expect(
    install.getByText(/Выберите новую папку внутри 64-битного Program Files/),
  ).toBeVisible();
  await expect(install.getByText(/managed-agent\.exe' setup/)).toBeVisible();
  await expect(
    install.getByText("Регистрация подтверждена сервером"),
  ).toBeVisible({ timeout: 8000 });
  if (review)
    await install.screenshot({
      path: join(review, "task58-install-windows-1280-light.png"),
    });
  await install.getByRole("button", { name: "Закрыть" }).click();
  await page.getByRole("button", { name: "Установить агента" }).click();
  await expect(install.getByText(/ubuntu2404_amd64\.deb/)).toBeVisible();
  await expect(install.getByText(/windows11_x64\.msi/)).toHaveCount(0);
  await install.getByRole("button", { name: "Закрыть" }).click();

  await page.goto(`/agents/${agentId}`);
  await page.getByRole("button", { name: "Проба входа" }).click();
  const sample = page.getByRole("dialog", { name: "Проверка черновика входа" });
  await sample.getByRole("button", { name: "Новая проба" }).click();
  await expect(
    sample.getByRole("button", { name: "Новая проба" }),
  ).toBeDisabled();
  await expect(
    sample.getByRole("button", { name: "Обновить результат" }),
  ).toHaveCount(0);
  await expect(sample.getByText(/Проба: Проба выполнена/)).toBeVisible({
    timeout: 8000,
  });
  await expect(
    sample.getByRole("button", { name: "Новая проба" }),
  ).toBeEnabled();
  expect(sampleStarts).toBe(1);
  await sample.getByRole("button", { name: "Close" }).click();
  const draftRow = page.getByRole("row", { name: /new-file-\*\.log/ });
  await draftRow.getByRole("button", { name: "Удалить вход" }).click();
  const confirmation = page.getByRole("dialog", {
    name: "Отменить свободный черновик входа?",
  });
  await confirmation.getByRole("button", { name: "Отмена" }).click();
  expect(draftCancelled).toBe(false);
  await draftRow.getByRole("button", { name: "Удалить вход" }).click();
  await confirmation.getByRole("button", { name: "Отменить черновик" }).click();
  await expect(draftRow).toHaveCount(0);
  expect(draftCancelled).toBe(true);
  const linkedRow = page.getByRole("row", {
    name: /agent-task-58-protected-access-example/,
  });
  await linkedRow.getByRole("button", { name: "Удалить вход" }).click();
  await page
    .getByRole("dialog", { name: "Перейти к удалению входа и источника?" })
    .getByRole("button", { name: "К удалению источника" })
    .click();
  const sourceRemoval = page.getByRole("dialog", { name: "Удалить источник?" });
  await expect(sourceRemoval).toBeVisible();
  expect(stopCalls).toBe(0);
  expect(removeCalls).toBe(0);
  await sourceRemoval.getByRole("button", { name: "Удалить" }).click();
  await expect(page.getByText(/Остановка запрошена/).first()).toBeVisible();
  expect(stopCalls).toBe(1);
  expect(removeCalls).toBe(0);
  await expect(
    page
      .getByRole("status")
      .filter({ hasText: "Остановка и обработка остатка" }),
  ).toBeVisible({ timeout: 8000 });
  expect(removeCalls).toBe(0);
  await expect(
    page.getByRole("button", { name: "Удалить", exact: true }),
  ).toBeVisible({ timeout: 9000 });
  await page.getByRole("button", { name: "Удалить", exact: true }).click();
  await sourceRemoval.getByRole("button", { name: "Удалить" }).click();
  expect(removeCalls).toBe(1);

  unavailableRegistration = true;
  await page.goto("/agents");
  await page.getByRole("button", { name: "Установить агента" }).click();
  const unavailableWizard = page.getByRole("dialog", {
    name: "Установка агента",
  });
  await unavailableWizard
    .getByRole("textbox")
    .fill("Синтетический агент после истечения кода");
  await unavailableWizard
    .getByRole("button", { name: "Создать регистрацию" })
    .click();
  await expect(
    unavailableWizard.getByText(/Код этой операции использован или истёк/),
  ).toBeVisible();
  await expect(
    unavailableWizard.getByRole("button", { name: "Создать регистрацию" }),
  ).toBeDisabled();
  await unavailableWizard
    .getByRole("button", { name: "Прочитать список агентов" })
    .click();
  await expect(
    unavailableWizard.getByText(/Код этой операции уже недоступен/),
  ).toBeVisible();
  await expect(
    unavailableWizard.getByRole("button", {
      name: "Начать новую регистрацию после проверки",
    }),
  ).toBeDisabled();
  if (review)
    await unavailableWizard.screenshot({
      path: join(review, "task58-registration-code-unavailable-1280-light.png"),
    });
  await unavailableWizard.getByRole("checkbox").check();
  await unavailableWizard
    .getByRole("button", { name: "Начать новую регистрацию после проверки" })
    .click();
  await expect(
    unavailableWizard.getByRole("button", { name: "Создать регистрацию" }),
  ).toBeEnabled();
  await unavailableWizard
    .getByRole("button", { name: "Создать регистрацию" })
    .click();
  await expect(
    unavailableWizard.getByText("Регистрация подтверждена сервером"),
  ).toBeVisible();
  expect(unavailableKeys).toHaveLength(2);
  expect(unavailableKeys[0]).not.toBe(unavailableKeys[1]);
});
