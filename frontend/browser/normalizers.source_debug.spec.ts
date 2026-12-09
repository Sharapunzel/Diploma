import { expect, test } from "@playwright/test";
import { join } from "node:path";

const id = "00000000-0000-4000-8000-000000000090";
const sourceId = "00000000-0000-4000-8000-000000000091";
const agentId = "00000000-0000-4000-8000-000000000092";
const inputId = "00000000-0000-4000-8000-000000000093";
const runId = "00000000-0000-4000-8000-000000000094";
const rule = {
  format_version: 1,
  variants: [
    {
      key: "event",
      priority: 1,
      when: { kind: "contains", value: "hello" },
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

for (const [width, theme] of [
  [320, "light"],
  [1280, "dark"],
  [2560, "light"],
] as const) {
  test(`source debug at ${width}px in ${theme} theme`, async ({ page }) => {
    const pageErrors: string[] = [];
    page.on("pageerror", (error) => pageErrors.push(error.message));
    await page.setViewportSize({ width, height: 900 });
    await page.addInitScript(
      (choice) => localStorage.setItem("theme", choice),
      theme,
    );
    let previewSample: unknown = null;
    let previewOutcome: "complete" | "partial" | "failed" = "failed";
    const sampleGate: { hold: boolean; release?: () => void } = { hold: false };
    const previewGate: { hold: boolean; release?: () => void } = {
      hold: false,
    };
    const review = process.env.INGEST_REVIEW_DIR;
    let sampled = false;
    const input = {
      input_id: inputId,
      agent_id: agentId,
      source_id: sourceId,
      draft_id: "00000000-0000-4000-8000-000000000095",
      desired_revision: 1,
      applied_revision: 1,
      desired_settings: {
        kind: "file",
        selector: "/var/log/demo.log",
        read_from_head: true,
      },
      applied_settings: {
        kind: "file",
        selector: "/var/log/demo.log",
        read_from_head: true,
      },
      sample_run_id: sampled ? runId : null,
      sample_ready: sampled,
      frozen: true,
      state: "active",
      command: null,
      warning: null,
      drain_warning: null,
      uncertain_delivery_risk_accepted_at: null,
    };
    const agent = {
      agent_id: agentId,
      name: "Synthetic agent",
      host_name: "demo-host",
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
    };
    await page.route("**/api/v1/**", async (route) => {
      const path = new URL(route.request().url()).pathname.replace(
        "/api/v1",
        "",
      );
      let body: unknown = {};
      if (path === "/auth/session")
        body = {
          authenticated: true,
          user: {
            id: "u",
            username: "demo",
            email: null,
            display_name: "Demo",
          },
          role: "demo",
          permissions: [
            "normalizers.read",
            "normalizers.write",
            "sources.read",
            "agents.read",
            "agents.write",
          ],
          authentication_method: "local",
          csrf_token: "csrf",
        };
      else if (path === `/normalizers/${id}`)
        body = {
          id,
          name: "Synthetic rule",
          description: null,
          rule,
          version: 1,
          rule_status: "ready",
          created_by_user_id: null,
          updated_by_user_id: null,
          created_at: "2026-01-01T00:00:00Z",
          updated_at: "2026-01-01T00:00:00Z",
        };
      else if (path === "/normalizers/block-types") body = [];
      else if (path === "/normalizer-templates")
        body = { items: [], total: 0, limit: 50, offset: 0 };
      else if (path === "/managed-agents") body = [agent];
      else if (path === `/managed-agents/${agentId}`)
        body = { ...agent, inputs: [input] };
      else if (path === `/managed-agents/inputs/${inputId}/sample`) {
        if (sampleGate.hold)
          await new Promise<void>((resolve) => {
            sampleGate.release = resolve;
          });
        sampled = true;
        body = { sample_run_id: runId, status: "pending" };
      } else if (path === `/managed-agents/inputs/${inputId}`)
        body = {
          ...input,
          sample_run_id: sampled ? runId : null,
          sample_ready: sampled,
          samples: sampled
            ? [
                {
                  ordinal: 0,
                  timestamp: "2024-01-01T00:00:00Z",
                  log: "hello secret-value",
                  delivery_id: "a",
                },
                {
                  ordinal: 1,
                  timestamp: "2024-01-01T00:00:00Z",
                  log: "second log marker",
                  delivery_id: "b",
                },
              ]
            : [],
          sample_result: sampled
            ? {
                draft_id: input.draft_id,
                sample_run_id: runId,
                state: "applied",
                reason: "end_of_available_history",
                count: 2,
                matches: ["/var/log/demo.log"],
                matches_truncated: false,
              }
            : null,
        };
      else if (path === "/sources")
        body = {
          items: [
            {
              id: sourceId,
              source_type: "kafka",
              name: "Synthetic Kafka",
              is_archived: false,
              is_enabled: false,
            },
          ],
          total: 1,
          limit: 50,
          offset: 0,
        };
      else if (path === "/normalizers/preview") {
        previewSample = route.request().postDataJSON().sample;
        if (previewGate.hold)
          await new Promise<void>((resolve) => {
            previewGate.release = resolve;
          });
        body = {
          status: previewOutcome,
          variant_key: previewOutcome === "failed" ? null : "event",
          ecs_data:
            previewOutcome === "failed"
              ? null
              : { message: "hello secret-value" },
          fluent_bit_collected_at: "2024-01-01T00:00:00Z",
          diagnostics:
            previewOutcome === "complete"
              ? []
              : [
                  {
                    code:
                      previewOutcome === "failed"
                        ? "no_variant_matched"
                        : "event_time_fallback",
                    variant: previewOutcome === "failed" ? null : "event",
                    block: null,
                    field: null,
                  },
                ],
          trace: [
            {
              variant: "event",
              block: "message",
              candidate: null,
              result: "mapped",
            },
          ],
        };
      }
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify(body),
      });
    });
    await page.goto(`/normalizers/${id}/edit`);
    await page.getByRole("button", { name: "Проба входа агента" }).click();
    await page.getByRole("combobox", { name: "Агент для проверки" }).click();
    await page.getByText("Synthetic agent · demo-host").last().click();
    await page
      .getByRole("combobox", { name: "Вход агента для проверки" })
      .click();
    await page.getByText("Файл · /var/log/demo.log · работает").last().click();
    sampleGate.hold = true;
    const sampleButton = page.getByRole("button", { name: "Запустить пробу" });
    await sampleButton.click();
    await expect.poll(() => Boolean(sampleGate.release)).toBe(true);
    await expect(sampleButton).toHaveClass(/ant-btn-loading/);
    sampleGate.release?.();
    sampleGate.hold = false;
    delete sampleGate.release;
    await expect(page.getByText(/Доступно записей: 2 из 100/)).toBeVisible();
    await page
      .locator('[aria-label="Запись пробы"] .ant-select-selector')
      .click();
    await page.getByText(/Запись 2: second log marker/).click();
    await page
      .getByText("Номер показывает порядок чтения в текущей пробе.")
      .click();
    await expect(
      page.getByRole("combobox", { name: "Запись пробы" }),
    ).toHaveAttribute("aria-expanded", "false");
    await expect(page.locator(".ant-select-dropdown:visible")).toHaveCount(0);
    await expect(
      page.getByText("second log marker", { exact: true }),
    ).toBeVisible();
    await expect(
      page.getByRole("heading", {
        name: "Выбранная запись 2 из 2 в текущей пробе",
      }),
    ).toBeVisible();
    await expect(
      page.getByText("Номер показывает порядок чтения в текущей пробе."),
    ).toBeVisible();
    if (review && width === 320) {
      await page
        .getByRole("heading", {
          name: "Выбранная запись 2 из 2 в текущей пробе",
        })
        .scrollIntoViewIfNeeded();
      await page.screenshot({
        path: join(review, "normalizer-selected-320-light.png"),
      });
    }
    previewGate.hold = true;
    await page.getByRole("button", { name: "Тест", exact: true }).focus();
    await page.keyboard.press("Enter");
    await expect.poll(() => Boolean(previewGate.release)).toBe(true);
    await expect(
      page.getByRole("status").filter({ hasText: "Проверяем запись 2 из 2" }),
    ).toBeVisible();
    await expect(
      page
        .getByRole("status")
        .filter({ hasText: "Проверяем запись 2 из 2" })
        .locator(".ant-spin-spinning"),
    ).toBeVisible();
    previewGate.release?.();
    previewGate.hold = false;
    delete previewGate.release;
    await expect(
      page.getByText("second log marker", { exact: true }),
    ).toBeVisible();
    expect(previewSample).toEqual({
      timestamp: "2024-01-01T00:00:00Z",
      log: "second log marker",
    });
    await expect(
      page.getByRole("heading", { name: "Результат записи 2 из пробы" }),
    ).toBeVisible();
    await expect(
      page.getByText("Нормализация не удалась").first(),
    ).toBeVisible();
    await expect(
      page
        .getByText(/Ни одно условие варианта не подошло к этой записи/)
        .first(),
    ).toBeVisible();
    await expect(
      page.getByText("Поля ECS для этой записи не получены."),
    ).toBeVisible();
    await expect(page.getByText("null", { exact: true })).toHaveCount(0);
    if (review && width === 320) {
      await page
        .getByRole("heading", { name: "Ошибки нормализации: 1" })
        .evaluate((heading) => heading.scrollIntoView({ block: "start" }));
      await page.screenshot({
        path: join(review, "normalizer-failed-320-light.png"),
      });
    }
    const download = page.waitForEvent("download");
    await page
      .getByRole("button", { name: "Скачать безопасный отчёт" })
      .click();
    expect((await download).suggestedFilename()).toBe(
      "normalizer-debug-report.json",
    );
    await page
      .getByRole("combobox", { name: "Запись пробы" })
      .locator("xpath=../..")
      .click();
    await page.getByText("Запись 1: hello secret-value").last().click();
    await expect(
      page.getByRole("heading", {
        name: "Выбранная запись 1 из 2 в текущей пробе",
      }),
    ).toBeVisible();
    previewOutcome = "partial";
    await page.getByRole("button", { name: "Тест", exact: true }).click();
    await page
      .getByRole("dialog", { name: "Сбросить результаты отладки?" })
      .getByRole("button", { name: "Продолжить" })
      .click();
    await expect(
      page.getByRole("heading", { name: "Результат записи 1 из пробы" }),
    ).toBeVisible();
    await expect(
      page.getByText("Нормализация сработала частично").first(),
    ).toBeVisible();
    await expect(
      page.getByText(/использовано служебное время проверки/).first(),
    ).toBeVisible();
    previewOutcome = "complete";
    await page.getByRole("button", { name: "Тест", exact: true }).click();
    await page
      .getByRole("dialog", { name: "Сбросить результаты отладки?" })
      .getByRole("button", { name: "Продолжить" })
      .click();
    await expect(
      page.getByText("Нормализация прошла успешно").first(),
    ).toBeVisible();
    await page.getByLabel("Имя", { exact: true }).fill("Unsaved draft");
    await page.evaluate(() =>
      window.dispatchEvent(new PopStateEvent("popstate")),
    );
    await expect(
      page.getByRole("dialog", { name: "Покинуть редактор?" }),
    ).toBeVisible();
    await expect(page.getByRole("dialog")).toHaveCount(1);
    const beforeUnloadBlocked = await page.evaluate(() => {
      const event = new Event("beforeunload", { cancelable: true });
      return !window.dispatchEvent(event);
    });
    expect(beforeUnloadBlocked).toBe(true);
    await page
      .getByRole("dialog", { name: "Покинуть редактор?" })
      .getByRole("button", { name: "Отмена" })
      .click();
    await expect(
      page.getByRole("dialog", { name: "Покинуть редактор?" }),
    ).toBeHidden();
    await expect(page.getByText("Проверено: 1")).toBeVisible();
    const dimensions = await page.evaluate(() => ({
      document: document.documentElement.scrollWidth,
      viewport: document.documentElement.clientWidth,
    }));
    expect(dimensions.document).toBeLessThanOrEqual(dimensions.viewport);
    await expect(page.locator("html")).toHaveAttribute("data-theme", theme);
    expect(pageErrors).toEqual([]);
  });
}
