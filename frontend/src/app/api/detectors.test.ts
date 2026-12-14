import { afterEach, describe, expect, it, vi } from "vitest";
import { ApiClient } from "./client";
import { exact } from "./aggregateJson";
import { decodeCard, decodeHistoryCheck, DetectorsApi } from "./detectors";
import { at, fixture } from "../../features/detectors/testData";
const id = "00000000-0000-4000-8000-000000000123";
afterEach(() => vi.unstubAllGlobals());
describe("detector transport", () => {
  const entity = {
    entity_key: "string:alice",
    value_type: "string",
    value_json: '"alice"',
    n: 3,
    k: 3,
    candidates: 2,
    selected: 1,
    share: 0.5,
    status: "selected",
    reason: null,
    learning_windows: [{ start_utc: at, end_utc: "2026-11-10T00:01:00Z" }],
    candidate_windows: [],
    selected_windows: [],
    norms: [
      {
        feature_key: "n",
        feature_name: "События",
        actual: "5",
        initial_median: "4",
        initial_mad: "0",
        initial_scale: "1",
        current_median: "4",
        current_mad: "0",
        current_scale: "1",
        evaluation_current_median: "3",
        evaluation_current_mad: "0",
        evaluation_current_scale: "1",
        deviation_current: "1",
        deviation_initial: "1",
        quality: null,
        period_start_utc: at,
        period_end_utc: "2026-11-10T00:01:00Z",
        evaluation_period_start_utc: at,
        evaluation_period_end_utc: "2026-11-10T00:01:00Z",
      },
    ],
    time_coordinates: { sin: "0", cos: "1", midpoint_utc: at },
    prepared_input: ["0.5", "-1", "0", "1"],
    ml_input: [0.5, -1, 0, 1],
    score: 2.25,
    grade: 0.75,
    confidence: 0.9,
    last_outcome_kind: "evaluated",
    last_outcome_reason: null,
  };
  const entityHistory = {
    k: 3,
    required_inputs: 513,
    selected_inputs: 1,
    candidate_inputs: 2,
    prepared_entities: 1,
    observed_entities: 1,
    actual_end_utc: at,
    coverage_seconds: 60,
    local_hours: [5],
    cohort: [{ entity_key: "string:alice", selected_inputs: 1 }],
    cohort_truncated: false,
    page: { total: 1, limit: 20, offset: 0, items: [entity] },
  };
  it("decodes entity history and card norms with paired deviations and time coordinates", () => {
    const history = decodeHistoryCheck(
      JSON.stringify({
        status: "suitable",
        reason: null,
        evaluation_reason: null,
        checked_at: at,
        anchor_utc: at,
        duration_seconds: 60,
        step_seconds: 60,
        required_windows: 1,
        checked: null,
        planned: null,
        required: null,
        available: [],
        available_truncated: false,
        coverage_ok: true,
        first_evaluation_start_utc: null,
        affected_window: null,
        affected_feature: null,
        entity_history: entityHistory,
      }),
    );
    expect(history.entity_history?.page.items[0].norms?.[0].initial_mad).toBe(
      "0",
    );
    const card = decodeCard(
      JSON.stringify({
        ...fixture(),
        kind: "entity",
        config: { ...fixture().config, dimensions: 4 },
        feature_keys: [
          "entity:current:n",
          "entity:initial:n",
          "entity:time:sin:q6_v1",
          "entity:time:cos:q6_v1",
        ],
        feature_names: [
          "События · текущая норма",
          "События · начальная норма",
          "Время суток · sin",
          "Время суток · cos",
        ],
        history_k: 3,
        include_time_of_day: true,
        entity_field: "user.name",
        timezone: "Asia/Yekaterinburg",
        entity_history: entityHistory,
      }),
      id,
    );
    expect(card.entity_history?.selected_inputs).toBe(1);
    expect(card.entity_history?.page.items[0].ml_input).toEqual([
      0.5, -1, 0, 1,
    ]);
    expect(card.entity_history?.page.items[0].grade).toBe(0.75);
    expect(
      card.entity_history?.page.items[0].norms?.[0].evaluation_current_median,
    ).toBe("3");
    expect(card.history_k).toBe(3);
    expect(exact(card.config.dimensions)).toBe("4");
    expect(() =>
      decodeCard(
        JSON.stringify({ ...card, config: { ...card.config, dimensions: 3 } }),
        id,
      ),
    ).toThrow();
  });
  it("requests a bounded page of entities with the search value", async () => {
    const fetch = vi
      .fn()
      .mockResolvedValue(
        new Response(
          JSON.stringify({ total: 1, limit: 20, offset: 0, items: [entity] }),
          { status: 200 },
        ),
      );
    vi.stubGlobal("fetch", fetch);
    const page = await new DetectorsApi(new ApiClient()).entities(id, {
      search: "alice",
      limit: 20,
      offset: 0,
    });
    expect(page.items[0].entity_key).toBe("string:alice");
    expect(page.items[0].prepared_input).toEqual(["0.5", "-1", "0", "1"]);
    expect(page.items[0].score).toBe(2.25);
    expect(fetch.mock.calls[0][0]).toBe(
      `/api/v1/detectors/${id}/entities?limit=20&offset=0&search=alice`,
    );
  });
  it.each([200, 201, 204, 205])(
    "rejects empty successful %s DTO",
    async (status) => {
      vi.stubGlobal(
        "fetch",
        vi.fn().mockResolvedValue(
          new Response(status === 204 || status === 205 ? null : "", {
            status,
          }),
        ),
      );
      await expect(
        new DetectorsApi(new ApiClient()).command("start", id, {}, "key"),
      ).rejects.toMatchObject({ code: "invalid_response" });
    },
  );
  it("does not automatically replay CSRF-refused mutations", async () => {
    const fetch = vi.fn().mockResolvedValue(
      new Response(
        JSON.stringify({
          code: "csrf_invalid",
          message: "secret",
          request_id: "rid",
          details: {},
        }),
        { status: 403 },
      ),
    );
    vi.stubGlobal("fetch", fetch);
    const client = new ApiClient(),
      refresh = vi.fn().mockResolvedValue(undefined);
    client.setAuthHandlers({ unauthorized: vi.fn(), csrfInvalid: refresh });
    await expect(
      new DetectorsApi(client).command("stop", id, {}, "same"),
    ).rejects.toMatchObject({ status: 403, requestId: "rid" });
    expect(fetch).toHaveBeenCalledTimes(1);
    expect(refresh).toHaveBeenCalledTimes(1);
  });
});
