import { expect, test } from "@playwright/test";

const sourceId = process.env.TASK46_BROWSER_SOURCE;
const rid = process.env.TASK46_BROWSER_RID;
const timestamp = process.env.TASK46_BROWSER_EVENT_TIMESTAMP;
const username = process.env.TASK46_BROWSER_USERNAME;
const password = process.env.TASK46_BROWSER_PASSWORD;

test.skip(
  !sourceId || !rid || !timestamp || !username || !password,
  "requires the isolated TASK-46 baseline",
);

test("the measured IIS event is visible on the Events page", async ({
  page,
}) => {
  const login = await page.request.post("/api/v1/auth/local/login", {
    data: { username, password },
  });
  expect(login.ok()).toBe(true);

  const eventTime = new Date(timestamp!);
  expect(Number.isNaN(eventTime.getTime())).toBe(false);
  const query = new URLSearchParams({
    source_id: sourceId!,
    timestamp_from: new Date(eventTime.getTime() - 60_000).toISOString(),
    timestamp_to: new Date(eventTime.getTime() + 60_000).toISOString(),
  });
  await page.goto(`/events?${query}`);
  await expect(
    page.getByRole("table").getByText(rid!, { exact: false }).first(),
  ).toBeVisible({
    timeout: 30_000,
  });
});
