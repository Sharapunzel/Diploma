import { useEffect, useMemo, useState } from "react";
import { Alert, Button, Input } from "antd";
import { useStores } from "../../app/providers/StoresProvider";
import {
  ArchiveDeletionApi,
  type DeletionOperation,
  type DeletionPreview,
} from "../../app/api/archiveDeletion";
import { ApiError } from "../../app/api/client";
import { AppRequestError } from "../../app/ui/AppRequestError";
import { ConfirmationDialog } from "../../shared/ui/ConfirmationDialog";
import styles from "../../shared/ui/IngestLayout.module.css";

const deletionStatus: Record<string, string> = {
  pending: "Ожидает выполнения",
  cleanup_pending: "Очищаются архивные файлы",
  completed: "Завершено",
  failed: "Не завершено",
};
type PendingConfirmation = { preview: DeletionPreview; key: string };
function readPending(
  key: string,
  sourceId: string,
): PendingConfirmation | "invalid" | null {
  const raw = sessionStorage.getItem(key);
  if (!raw) return null;
  try {
    const value = JSON.parse(raw) as PendingConfirmation;
    if (
      value.preview?.source_identity === sourceId &&
      typeof value.preview.selection_sha256 === "string" &&
      typeof value.preview.event_from === "string" &&
      typeof value.preview.event_to === "string" &&
      typeof value.key === "string" &&
      value.key.length > 0
    )
      return value;
  } catch {
    /* An uncertain earlier request must remain blocked. */
  }
  return "invalid";
}

export function SourceDeletion({
  sourceId,
  sourceName,
}: {
  sourceId: string;
  sourceName: string;
}) {
  const { api, session } = useStores();
  const deletion = useMemo(() => new ArchiveDeletionApi(api), [api]);
  const savedIdKey = `diploma:deletion:${sourceId}`;
  const pendingKey = `diploma:deletion-pending:${sourceId}`;
  const [from, setFrom] = useState("");
  const [to, setTo] = useState("");
  const [preview, setPreview] = useState<DeletionPreview | null>(null);
  const [operation, setOperation] = useState<DeletionOperation | null>(null);
  const [operationId, setOperationId] = useState(() =>
    sessionStorage.getItem(savedIdKey),
  );
  const [requestKey, setRequestKey] = useState("");
  const [unresolved, setUnresolved] = useState<
    PendingConfirmation | "invalid" | null
  >(() => readPending(pendingKey, sourceId));
  const [confirmOpen, setConfirmOpen] = useState(false);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const [unknown, setUnknown] = useState(false);
  const permitted = session.has("events.delete");

  const checkStatus = async (id: string) => {
    setPending(true);
    setError(null);
    try {
      setOperation(await deletion.status(sourceId, id));
    } catch (issue) {
      setError(issue);
    } finally {
      setPending(false);
    }
  };
  useEffect(() => {
    if (!operationId) return;
    let active = true;
    const poll = () => {
      void deletion
        .status(sourceId, operationId)
        .then((value) => {
          if (active) {
            setOperation(value);
            setError(null);
            if (value.status === "completed" || value.status === "failed")
              window.clearInterval(timer);
          }
        })
        .catch((issue) => {
          if (active) setError(issue);
        });
    };
    poll();
    const timer = window.setInterval(poll, 3000);
    return () => {
      active = false;
      window.clearInterval(timer);
    };
  }, [sourceId, operationId, deletion]);
  const previewRange = async () => {
    if (pending || unresolved) return;
    setError(null);
    setPreview(null);
    setUnknown(false);
    const lower = new Date(from);
    const upper = new Date(to);
    if (
      !Number.isFinite(lower.valueOf()) ||
      !Number.isFinite(upper.valueOf()) ||
      lower >= upper
    ) {
      setError(new Error("Укажите диапазон: начало раньше конца."));
      return;
    }
    setPending(true);
    try {
      setPreview(
        await deletion.preview(
          sourceId,
          lower.toISOString(),
          upper.toISOString(),
        ),
      );
      setRequestKey(crypto.randomUUID());
    } catch (issue) {
      setError(issue);
    } finally {
      setPending(false);
    }
  };
  const confirm = async () => {
    if (pending || unresolved === "invalid") return;
    const original =
      unresolved ||
      (preview && requestKey ? { preview, key: requestKey } : null);
    if (!original) return;
    sessionStorage.setItem(pendingKey, JSON.stringify(original));
    setUnresolved(original);
    setPending(true);
    setError(null);
    setUnknown(false);
    try {
      const result = await deletion.confirm(
        sourceId,
        original.preview,
        original.key,
      );
      sessionStorage.removeItem(pendingKey);
      setUnresolved(null);
      setOperation(result);
      setOperationId(result.operation_id);
      sessionStorage.setItem(savedIdKey, result.operation_id);
      setConfirmOpen(false);
      setPreview(null);
    } catch (issue) {
      setError(issue);
      if (
        issue instanceof ApiError &&
        [400, 401, 403, 404, 409, 422].includes(issue.status)
      ) {
        sessionStorage.removeItem(pendingKey);
        setUnresolved(null);
        setPreview(null);
        setConfirmOpen(false);
      } else {
        setUnknown(true);
      }
    } finally {
      setPending(false);
    }
  };

  if (!permitted) return null;
  return (
    <section className={styles.tile}>
      <h3>Ручное удаление событий</h3>
      <p>
        Удаляется только история этого источника в полуоткрытом диапазоне ECS
        времени события [от, до). Сохранённые находки и результаты анализа
        остаются.
      </p>
      {error !== null && (
        <AppRequestError
          error={error}
          onRetry={() => {
            if (operationId) void checkStatus(operationId);
            else if (unresolved && unresolved !== "invalid") void confirm();
            else void previewRange();
          }}
        />
      )}
      {(unknown || unresolved) && (
        <Alert
          type="warning"
          message="Исход подтверждения неизвестен"
          description={
            unresolved === "invalid"
              ? "Данные предыдущей операции повреждены. Новое удаление заблокировано; обратитесь к администратору."
              : "Новый просмотр состава заблокирован. Повторите исходный запрос с тем же ключом: сервер вернёт существующую операцию, если она уже создана."
          }
          action={
            unresolved !== "invalid" && (
              <Button loading={pending} onClick={() => void confirm()}>
                Повторить с тем же ключом
              </Button>
            )
          }
        />
      )}
      <div className={styles.grid}>
        <label>
          От{" "}
          <Input
            disabled={!!unresolved}
            type="datetime-local"
            value={from}
            onChange={(event) => {
              setFrom(event.target.value);
              setPreview(null);
            }}
          />
        </label>
        <label>
          До (не включая){" "}
          <Input
            disabled={!!unresolved}
            type="datetime-local"
            value={to}
            onChange={(event) => {
              setTo(event.target.value);
              setPreview(null);
            }}
          />
        </label>
      </div>
      <div className={styles.actions}>
        <Button
          loading={pending}
          disabled={!!unresolved}
          onClick={() => void previewRange()}
        >
          Показать состав
        </Button>
        {preview && (
          <Button danger onClick={() => setConfirmOpen(true)}>
            Подтвердить удаление
          </Button>
        )}
      </div>
      {preview && (
        <Alert
          type="warning"
          message={`Выбрано ${preview.event_count} событий`}
          description={`Рабочая часть: ${preview.hot_count} записей, ${preview.hot_bytes} байт; только в архиве: ${preview.archive_only_count} записей, ${preview.archive_uncompressed_bytes} логических байт; дублей между частями: ${preview.duplicate_count}. Затронуто архивных частей: ${preview.affected_parts}. Оценка освобождения файлов: ${preview.estimated_freed_file_bytes} байт.`}
        />
      )}
      {operationId && (
        <div className={styles.tile}>
          <h4>Операция удаления</h4>
          <p>
            ID: <code className={styles.value}>{operationId}</code>. Статус:{" "}
            {operation
              ? deletionStatus[operation.status] || "Неизвестно"
              : "проверяется"}
            .
          </p>
          {operation && (
            <p>
              Выбрано: {operation.selected_count}; удалено из рабочей части:{" "}
              {operation.deleted_hot_count}; освобождено файлов:{" "}
              {operation.freed_file_bytes} байт.
            </p>
          )}
          <Button
            loading={pending}
            onClick={() => void checkStatus(operationId)}
          >
            Обновить статус
          </Button>
          {operation?.status === "failed" && (
            <p>
              Удаление не завершилось. Код причины:{" "}
              {operation.failure_code || "неизвестен"}. Проверьте состояние;
              новая команда требует нового просмотра состава.
            </p>
          )}
        </div>
      )}
      <ConfirmationDialog
        open={confirmOpen}
        pending={pending}
        danger
        title={`Удалить события «${sourceName}»?`}
        message={
          preview
            ? `Будет удалено ${preview.event_count} событий по времени их возникновения с ${new Date(preview.event_from).toLocaleString("ru-RU")} до ${new Date(preview.event_to).toLocaleString("ru-RU")} (конец не включён). Рабочая и архивная части затронуты вместе.`
            : ""
        }
        confirmText="Удалить события"
        onCancel={() => setConfirmOpen(false)}
        onConfirm={() => void confirm()}
      />
    </section>
  );
}
