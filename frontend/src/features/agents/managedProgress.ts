import type { ManagedInput } from "../../app/api/managed";

export type Progress = {
  label: string;
  detail: string;
  tone: "info" | "success" | "warning" | "error";
  terminal: boolean;
};

export function commandProgress(state: string | null | undefined): Progress {
  switch (state) {
    case "pending":
      return {
        label: "Отправлена, ожидает агента",
        detail:
          "Команда сохранена на сервере. Агент получит её при следующей связи.",
        tone: "info",
        terminal: false,
      };
    case "accepted":
      return {
        label: "Выполняется на агенте",
        detail:
          "Агент принял команду; окончательный результат ещё не подтверждён.",
        tone: "info",
        terminal: false,
      };
    case "waiting":
      return {
        label: "Ожидает применения",
        detail:
          "Агент ещё не подтвердил применение. Состояние проверяется автоматически.",
        tone: "info",
        terminal: false,
      };
    case "applied":
      return {
        label: "Команда применена агентом",
        detail:
          "Агент подтвердил свою часть операции. Состояние источника проверяется отдельно.",
        tone: "success",
        terminal: true,
      };
    case "failed":
      return {
        label: "Агент отказал",
        detail: "Команда не применена. Проверьте причину и настройки входа.",
        tone: "error",
        terminal: true,
      };
    default:
      return {
        label: "Результат неизвестен",
        detail:
          "Подтверждения выполнения нет. Проверьте состояние перед повтором.",
        tone: "warning",
        terminal: true,
      };
  }
}

export function sampleProgress(input: ManagedInput): Progress | null {
  if (!input.sample_run_id) return null;
  const result = input.sample_result;
  if (
    result &&
    (result.draft_id !== input.draft_id ||
      result.sample_run_id !== input.sample_run_id)
  )
    return commandProgress(null);
  const progress = commandProgress(result?.state ?? "pending");
  if (result?.state === "failed") {
    const recordsRead = typeof result.count === "number" && result.count > 0;
    let label = "Проба не выполнена";
    let detail = recordsRead
      ? "Агент прочитал записи, но проверка не завершилась. Проверьте состояние агента и системы перед новой пробой."
      : "Проверка не завершилась. Проверьте состояние агента и системы перед новой пробой.";
    if (result.reason === "source_access_denied") {
      label = "Нет доступа к файлу";
      detail =
        "Агенту отказано в чтении файла. Проверьте права чтения на хосте и запустите проверку снова.";
    } else if (result.reason === "sample_batch_rejected") {
      label = "Проба отклонена сервером";
      detail = recordsRead
        ? "Агент прочитал записи, но сервер отклонил данные пробы. Проверьте совместимость версий агента и сервера, затем запустите проверку снова."
        : "Сервер отклонил данные пробы. Проверьте совместимость версий агента и сервера, затем запустите проверку снова.";
    } else if (result.reason === "sample delivery unconfirmed") {
      label = "Получение пробы не подтверждено";
      detail = recordsRead
        ? "Агент прочитал записи, но получение пробы сервером не подтверждено. Проверьте состояние агента и системы перед новой пробой."
        : "Получение пробы сервером не подтверждено. Проверьте состояние агента и системы перед новой пробой.";
    } else if (result.reason === "sample delivery incomplete") {
      label = "Проба получена не полностью";
      detail = recordsRead
        ? "Агент прочитал записи, но сервер подтвердил получение не всех записей пробы. Проверьте состояние системы перед новой пробой."
        : "Сервер подтвердил получение не всех записей пробы. Проверьте состояние системы перед новой пробой.";
    }
    return { label, detail, tone: "error", terminal: true };
  }
  if (result?.state === "applied" && !input.sample_ready)
    return {
      label: "Проба завершена без образца",
      detail:
        result.reason === "no_matching_files"
          ? "Файлы не найдены. Проверьте путь или дождитесь появления файла."
          : "Подходящих записей пока нет. Вход остаётся черновиком.",
      tone: "warning",
      terminal: true,
    };
  if (result?.state === "applied" && input.sample_ready)
    return {
      label: "Проба выполнена",
      detail: "Агент подтвердил чтение и передал образец для проверки.",
      tone: "success",
      terminal: true,
    };
  return progress;
}

export function inputProgress(input: ManagedInput): Progress {
  if (input.command) {
    if (
      input.command.kind === "sample_source" &&
      input.command.state === "applied"
    )
      return input.sample_ready
        ? {
            label: "Проба выполнена",
            detail: "Агент передал образец для проверки.",
            tone: "success",
            terminal: true,
          }
        : {
            label: "Проба завершена без образца",
            detail:
              "Вход остаётся черновиком. Проверьте путь и записи на хосте.",
            tone: "warning",
            terminal: true,
          };
    const progress = commandProgress(input.command.state);
    if (input.command.state !== "failed") return progress;
    const reasons: Record<string, string> = {
      prepare_source:
        "Настройки входа не применены. Проверьте путь и права чтения на хосте.",
      sample_source:
        sampleProgress(input)?.detail ??
        "Проверка входа не завершилась. Проверьте состояние агента и системы.",
      activate_source:
        "Рабочее чтение не запущено. Проверьте состояние агента и источник.",
      stop_source:
        "Остановка чтения не подтверждена. Проверьте связь и состояние агента.",
      resume_source:
        "Возобновление чтения не подтверждено. Проверьте связь и состояние агента.",
      remove_source:
        "Удаление назначения не подтверждено. Проверьте состояние источника перед повтором.",
    };
    return {
      ...progress,
      detail: reasons[input.command.kind] || progress.detail,
    };
  }
  if (input.desired_revision > input.applied_revision)
    return commandProgress("pending");
  if (["prepared", "active", "paused", "paused_with_gap"].includes(input.state))
    return commandProgress("applied");
  return commandProgress(null);
}

export function inputNeedsObservation(input: ManagedInput): boolean {
  if (["stopping", "draining", "resuming", "removing"].includes(input.state)) {
    const command = input.command && commandProgress(input.command.state);
    if (!command || !command.terminal || command.tone === "success")
      return true;
  }
  if (input.command) {
    if (!commandProgress(input.command.state).terminal) return true;
  } else if (input.desired_revision > input.applied_revision && !input.frozen)
    return true;
  const sample =
    input.sample_result === undefined ? null : sampleProgress(input);
  return sample !== null && !sample.terminal;
}
