/** Legacy Kafka transport and current ingestion pages in the isolated end-to-end profile. */
import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import { expect, test } from "@playwright/test";
import { fluentBitConfig } from "../src/features/agents/fluentBitConfig";
import type {
  Agent,
  AgentCredentials,
  AgentTransport,
} from "../src/app/api/agents";

const run = process.env.TASK21_RUN_DIR;
const password = process.env.TASK21_ADMIN_PASSWORD;
const topic = process.env.TASK21_TOPIC;
test.skip(!run || !password || !topic, "requires the isolated TASK-21 profile");
test.setTimeout(120_000);
const setupTest = process.env.TASK21_PHASE === "setup" ? test : test.skip;
const configureTest =
  process.env.TASK21_PHASE === "configure" ? test : test.skip;
const verifyTest = process.env.TASK21_PHASE === "verify" ? test : test.skip;

async function login(page: import("@playwright/test").Page) {
  const response = await page.request.post("/api/v1/auth/local/login", {
    data: { username: "task21admin", password },
  });
  expect(response.ok()).toBeTruthy();
  return { "X-CSRF-Token": (await response.json()).csrf_token as string };
}

setupTest(
  "provisions legacy Kafka transport and renders a one-time agent configuration",
  async ({ page }) => {
    const headers = await login(page);
    const createdConnection = await page.request.post(
      "/api/v1/kafka-connections",
      {
        headers,
        data: { name: "Task 21 Kafka", bootstrap_servers: ["kafka:9092"] },
      },
    );
    expect(createdConnection.status()).toBe(201);
    const connectionId = (await createdConnection.json()).id as string;
    const checked = await page.request.post(
      `/api/v1/kafka-connections/${connectionId}/test`,
      { headers },
    );
    expect(checked.ok()).toBeTruthy();
    expect((await checked.json()).status).toBe("ok");
    const createdAgent = await page.request.post("/api/v1/agents", {
      headers: { ...headers, "Idempotency-Key": randomUUID() },
      data: {
        name: "Task 21 agent",
        topics: [
          { connection_id: connectionId, topic_name: topic, action: "create" },
          {
            connection_id: connectionId,
            topic_name: `${topic}-other`,
            action: "create",
          },
        ],
      },
    });
    expect(createdAgent.status()).toBe(202);
    const agentId = (await createdAgent.json()).id as string;
    let agent: Agent | undefined;
    for (let attempt = 0; attempt < 60; attempt++) {
      const response = await page.request.get(`/api/v1/agents/${agentId}`);
      expect(response.ok()).toBeTruthy();
      agent = (await response.json()) as Agent;
      if (agent.state === "ready") break;
      if (agent.state === "error") throw new Error("Agent provisioning failed");
      await new Promise((resolve) => setTimeout(resolve, 1000));
    }
    expect(agent?.state).toBe("ready");
    expect(agent?.topics).toHaveLength(2);
    const primary = agent!.topics.find((item) => item.topic_name === topic);
    expect(primary).toBeDefined();
    const transportResponse = await page.request.get(
      "/api/v1/agents/transport",
    );
    expect(transportResponse.ok()).toBeTruthy();
    const transport = (await transportResponse.json()) as AgentTransport;
    const claimed = await page.request.post(
      `/api/v1/agents/${agentId}/credentials/claim`,
      { headers },
    );
    expect(claimed.ok()).toBeTruthy();
    const credentials = (await claimed.json()) as AgentCredentials;
    const secondClaim = await page.request.post(
      `/api/v1/agents/${agentId}/credentials/claim`,
      { headers },
    );
    expect(secondClaim.status()).toBe(409);
    const config = fluentBitConfig(agent!, credentials, transport);
    expect(config).toContain(`Topics ${topic}`);
    expect(config).toContain(`Topics ${topic}-other`);
    expect(config.match(/\[OUTPUT\]/g)).toHaveLength(2);
    expect(config).toContain(`Brokers ${transport.bootstrap_server}`);
    expect(config).toContain("rdkafka.sasl.password ");
    writeFileSync(join(run!, "fluent-bit.conf"), config, {
      encoding: "utf8",
      mode: 0o600,
    });
    writeFileSync(
      join(run!, "agent.json"),
      JSON.stringify({
        agentId,
        sourceId: primary!.source_id,
        topic,
        connectionId,
      }),
      { encoding: "utf8", mode: 0o600 },
    );

    await page.setViewportSize({ width: 390, height: 844 });
    await page.goto("/agents");
    await expect(page.getByTestId("workspace-title")).toHaveText("Агенты");
    const secret = credentials.password;
    expect(
      await page.evaluate(() => JSON.stringify(localStorage)),
    ).not.toContain(secret);
    expect(
      await page.evaluate(() => JSON.stringify(sessionStorage)),
    ).not.toContain(secret);
  },
);

configureTest(
  "previews a normalizer and enables the legacy source through its API",
  async ({ page }) => {
    const agent = JSON.parse(readFileSync(join(run!, "agent.json"), "utf8"));
    const headers = await login(page);
    const rule = {
      format_version: 1,
      variants: [
        {
          key: "plain",
          priority: 1,
          when: { kind: "contains", value: "task21" },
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
    await page.goto("/normalizers/new");
    await page.getByRole("textbox", { name: "Имя" }).fill("Task 21 normalizer");
    await page.getByRole("button", { name: "JSON", exact: true }).click();
    await page
      .getByRole("textbox", { name: "Полный JSON RuleV1" })
      .fill(JSON.stringify(rule));
    await page
      .getByRole("textbox", { name: "log — одна сырая строка" })
      .fill("task21 smoke event");
    await page.getByRole("button", { name: "Проверить черновик" }).click();
    await expect(page.getByText("task21 smoke event").last()).toBeVisible();
    await page.getByRole("button", { name: "Создать", exact: true }).click();
    await expect(page).toHaveURL(/\/normalizers\/[0-9a-f-]+\/edit$/);
    agent.normalizerId = new URL(page.url()).pathname.split("/").at(-2);
    writeFileSync(join(run!, "agent.json"), JSON.stringify(agent), {
      encoding: "utf8",
      mode: 0o600,
    });
    const assigned = await page.request.put(
      `/api/v1/sources/${agent.sourceId}/normalizer`,
      {
        headers,
        data: { normalizer_id: agent.normalizerId },
      },
    );
    expect(assigned.ok()).toBeTruthy();
    const enabled = await page.request.post(
      `/api/v1/sources/${agent.sourceId}/enable`,
      { headers },
    );
    expect(enabled.ok()).toBeTruthy();
    expect((await enabled.json()).is_enabled).toBe(true);
    await page.goto(`/sources/${agent.sourceId}`);
    await expect(
      page.getByRole("heading", { name: "Собственные источники" }),
    ).toBeVisible();
    await expect(
      page.getByText("Для этого источника нет управляемого входа"),
    ).toBeVisible();
  },
);

verifyTest(
  "shows the stored event and retained topology on current routes",
  async ({ page }) => {
    const { agentId, sourceId, normalizerId } = JSON.parse(
      readFileSync(join(run!, "agent.json"), "utf8"),
    );
    await login(page);
    const source = await page.request.get(`/api/v1/sources/${sourceId}`);
    expect(source.ok()).toBeTruthy();
    const sourceName = (await source.json()).name as string;
    const topology = await page.request.get(
      `/api/v1/diagnostics/sources/${sourceId}/topology`,
    );
    expect(topology.ok()).toBeTruthy();
    const topologyData = await topology.json();
    expect(topologyData.agent_id).toBe(agentId);
    expect(topologyData.normalizer_id).toBe(normalizerId);
    await page.goto("/events");
    await page.getByRole("combobox", { name: "Источник" }).click();
    await page.getByTitle(`${sourceName} · Kafka`, { exact: true }).click();
    await expect(
      page.getByRole("table").getByText("task21 smoke event"),
    ).toBeVisible({ timeout: 30_000 });
    await page.goto(`/sources/${sourceId}`);
    await expect(page.getByRole("heading", { name: sourceName })).toBeVisible();
    await expect(
      page.locator(`a[href="/events?source_id=${sourceId}"]`),
    ).toHaveText("События");
  },
);
