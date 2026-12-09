import { describe, expect, it } from "vitest";
import type { ManagedInput } from "../../app/api/managed";
import {
  commandProgress,
  inputNeedsObservation,
  inputProgress,
  sampleProgress,
} from "./managedProgress";

const draft = {
  input_id: "input",
  draft_id: "draft",
  desired_revision: 2,
  applied_revision: 1,
  state: "draft",
  frozen: false,
  sample_run_id: null,
} as ManagedInput;

describe("managed agent progress", () => {
  it("keeps queued and accepted commands in progress until the agent confirms a terminal result", () => {
    expect(commandProgress("pending").terminal).toBe(false);
    expect(commandProgress("accepted").terminal).toBe(false);
    expect(commandProgress("waiting").terminal).toBe(false);
    expect(commandProgress("applied").tone).toBe("success");
    expect(commandProgress("failed").tone).toBe("error");
    expect(commandProgress("unexpected").tone).toBe("warning");
  });

  it("observes a pending input revision and stops on a confirmed refusal", () => {
    expect(inputNeedsObservation(draft)).toBe(true);
    const refused = {
      ...draft,
      command: {
        kind: "prepare_source",
        state: "failed",
        revision: 2,
        transition_at: null,
        reason: "prepare_source_failed",
      },
    } satisfies ManagedInput;
    expect(inputNeedsObservation(refused)).toBe(false);
    expect(inputProgress(refused).detail).toContain("Проверьте путь");
    expect(inputProgress(refused).detail).not.toContain(
      "prepare_source_failed",
    );
    expect(inputProgress({ ...draft, command: null }).label).toContain(
      "ожидает агента",
    );
  });

  it("separates an applied stop command from source draining", () => {
    const draining = {
      ...draft,
      state: "draining",
      command: {
        kind: "stop_source",
        state: "applied",
        revision: 2,
        transition_at: "2026-12-08T10:00:00Z",
        reason: null,
      },
    } satisfies ManagedInput;
    const progress = inputProgress(draining);
    expect(progress.label).toBe("Команда применена агентом");
    expect(progress.detail).toContain(
      "Состояние источника проверяется отдельно",
    );
    expect(inputNeedsObservation(draining)).toBe(true);
  });

  it("does not treat an empty completed sample as a successful source sample", () => {
    const input = {
      ...draft,
      desired_revision: 1,
      sample_run_id: "sample",
      sample_ready: false,
      sample_result: {
        draft_id: "draft",
        sample_run_id: "sample",
        state: "applied",
        reason: "no_matching_files",
        count: 0,
        matches: [],
        matches_truncated: false,
      },
    } satisfies ManagedInput;
    expect(sampleProgress(input)?.tone).toBe("warning");
    expect(inputNeedsObservation(input)).toBe(false);
    expect(
      sampleProgress({
        ...input,
        sample_result: { ...input.sample_result, state: "failed" },
      })?.label,
    ).toBe("Проба не выполнена");
    expect(
      inputProgress({
        ...input,
        command: {
          kind: "sample_source",
          state: "applied",
          revision: 1,
          transition_at: "2026-12-08T10:00:00Z",
          reason: null,
        },
      }).label,
    ).toBe("Проба завершена без образца");
  });

  it.each([
    ["sample delivery unconfirmed", "Получение пробы не подтверждено"],
    ["sample_batch_rejected", "Проба отклонена сервером"],
    ["sample delivery incomplete", "Проба получена не полностью"],
  ])(
    "shows that 100 records were read before a failed sample delivery: %s",
    (reason, label) => {
      const input = {
        ...draft,
        sample_run_id: "sample",
        sample_ready: false,
        sample_result: {
          draft_id: "draft",
          sample_run_id: "sample",
          state: "failed",
          reason,
          count: 100,
          matches: ["/protected/source.log"],
          matches_truncated: false,
        },
      } satisfies ManagedInput;
      const progress = sampleProgress(input);
      expect(progress?.label).toBe(label);
      expect(progress?.detail).toContain("Агент прочитал записи");
      expect(progress?.detail).not.toMatch(/путь|права чтения/i);
      expect(
        inputProgress({
          ...input,
          command: {
            kind: "sample_source",
            state: "failed",
            revision: 2,
            transition_at: null,
            reason: "sample_source_failed",
          },
        }).detail,
      ).toBe(progress?.detail);
    },
  );

  it("reports confirmed file access denial only when the agent returned it", () => {
    const input = {
      ...draft,
      sample_run_id: "sample",
      sample_result: {
        draft_id: "draft",
        sample_run_id: "sample",
        state: "failed",
        reason: "source_access_denied",
        count: 0,
        matches: [],
        matches_truncated: false,
      },
    } satisfies ManagedInput;
    expect(sampleProgress(input)?.detail).toContain("Проверьте права чтения");
    expect(
      sampleProgress({
        ...input,
        sample_result: { ...input.sample_result, reason: null },
      })?.detail,
    ).not.toMatch(/путь|права чтения/i);
  });

  it("rejects a sample from an older draft or run", () => {
    const input = {
      ...draft,
      sample_run_id: "new-sample",
      sample_result: {
        draft_id: "old-draft",
        sample_run_id: "old-sample",
        state: "applied",
        reason: null,
        count: 1,
        matches: [],
        matches_truncated: false,
      },
    } satisfies ManagedInput;
    expect(sampleProgress(input)?.label).toBe("Результат неизвестен");
  });
});
