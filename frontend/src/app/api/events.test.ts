import { expect, it, vi } from "vitest";
import { ApiError, type ApiClient } from "./client";
import { EventsApi } from "./events";

it("waits for physical archive deletion before reporting success", async () => {
  const receipt = {
    operation_id: "operation",
    source_identity: "source",
    status: "pending",
    failure_code: null,
  };
  const request = vi
    .fn()
    .mockResolvedValueOnce(receipt)
    .mockResolvedValueOnce({ ...receipt, status: "cleanup_pending" })
    .mockResolvedValueOnce({ ...receipt, status: "completed" });
  const api = new EventsApi({ request } as unknown as ApiClient);

  await expect(api.deleteOne("source", "event")).resolves.toBeUndefined();
  expect(request.mock.calls.map(([path]) => path)).toEqual([
    "/events/sources/source/events/event",
    "/events/sources/source/deletions/operation",
    "/events/sources/source/deletions/operation",
  ]);
});

it("keeps a failed archive operation distinct from a deleted event", async () => {
  const request = vi.fn().mockResolvedValue({
    operation_id: "operation",
    source_identity: "source",
    status: "failed",
    failure_code: "archive_file_missing",
  });
  const api = new EventsApi({ request } as unknown as ApiClient);

  await expect(api.deleteOne("source", "event")).rejects.toMatchObject({
    status: 503,
    code: "archive_deletion_failed",
    details: {
      operation_id: "operation",
      failure_code: "archive_file_missing",
    },
  } satisfies Partial<ApiError>);
  expect(request).toHaveBeenCalledTimes(1);
});

it("retains a known operation after a lost status response and checks only by GET", async () => {
  const receipt = {
    operation_id: "operation",
    source_identity: "source",
    status: "pending",
    failure_code: null,
  };
  const request = vi
    .fn()
    .mockResolvedValueOnce(receipt)
    .mockRejectedValueOnce(new Error("connection closed"))
    .mockResolvedValueOnce({ ...receipt, status: "completed" });
  const api = new EventsApi({ request } as unknown as ApiClient);
  await expect(api.deleteOne("source", "event")).rejects.toMatchObject({
    code: "network_error",
    details: { operation_id: "operation" },
  });
  await expect(
    api.checkDeletion("source", "operation"),
  ).resolves.toBeUndefined();
  expect(request.mock.calls.map(([path]) => path)).toEqual([
    "/events/sources/source/events/event",
    "/events/sources/source/deletions/operation",
    "/events/sources/source/deletions/operation",
  ]);
});
