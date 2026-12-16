import { useEffect, useState } from "react";
import { Button } from "antd";
import { observer } from "mobx-react-lite";
import type { DetectorSummary } from "../../app/api/detectors";
import { useStores } from "../../app/providers/StoresProvider";
import type { CommandStore } from "../../features/detectors/Workspace";
import { ConfirmationDialog } from "../../shared/ui/ConfirmationDialog";
import styles from "./DetectorManagement.module.css";

type CriticalAction = "stop" | "delete";

export const DetectorActions = observer(
  ({
    detector,
    store,
    onSettled,
  }: {
    detector: DetectorSummary;
    store: CommandStore;
    onSettled?: () => void;
  }) => {
    const { session } = useStores();
    const [confirmation, setConfirmation] = useState<{
      action: CriticalAction;
      detector: DetectorSummary;
      actor: number;
      store: CommandStore;
    } | null>(null);
    const actor = session.version;
    const canWrite = session.has("detectors.write");
    const canStop = ["requested", "starting", "running"].includes(
      detector.execution_state,
    );
    const canStart =
      detector.aggregate_state === "active" &&
      detector.aggregate_execution_mode === "current" &&
      detector.aggregate_started &&
      !detector.aggregate_paused &&
      ["created", "stopped", "failed"].includes(detector.execution_state);
    const resumes =
      detector.execution_state === "stopped" &&
      detector.model_state === "ready";
    const blocked =
      store.busy || store.outcome === "unknown" || store.needsRead;
    const currentConfirmation =
      canWrite &&
      confirmation?.actor === actor &&
      confirmation.detector.id === detector.id &&
      confirmation.store === store &&
      (confirmation.action === "delete" || canStop)
        ? confirmation
        : null;

    useEffect(() => {
      if (!currentConfirmation) setConfirmation(null);
    }, [currentConfirmation]);

    if (!canWrite || store.deleted) return null;

    const confirm = (action: CriticalAction) =>
      setConfirmation({ action, detector, actor, store });
    const execute = async (action: CriticalAction | "start") => {
      await store.send(action);
      if (session.version === actor && session.has("detectors.write"))
        onSettled?.();
    };
    const deleting = currentConfirmation?.action === "delete";
    const target = currentConfirmation?.detector;

    return (
      <div className={styles.actions}>
        {detector.aggregate_started === false &&
          detector.aggregate_state === "active" &&
          detector.reason?.code !== "aggregate_not_started" && (
            <span>Агрегат не запущен. Сначала запустите агрегат.</span>
          )}
        {canStart && (
          <Button
            type="primary"
            disabled={blocked}
            loading={store.busy && store.intent?.action === "start"}
            onClick={() => void execute("start")}
          >
            {resumes ? "Возобновить" : "Запустить"}
          </Button>
        )}
        {canStop && (
          <Button disabled={blocked} onClick={() => confirm("stop")}>
            Остановить
          </Button>
        )}
        <Button danger disabled={blocked} onClick={() => confirm("delete")}>
          Удалить детектор
        </Button>
        <ConfirmationDialog
          open={currentConfirmation !== null}
          title={deleting ? "Удалить детектор?" : "Остановить детектор?"}
          message={
            deleting
              ? `Детектор «${target?.name}» будет удалён без возможности восстановления. Оценка окон прекратится. Найденные аномалии останутся в разделе «Находки».`
              : `Детектор «${target?.name}» (${target?.id}). Новые оценки прекратятся. Модель и курсор сохранятся. Следующий запуск обработает накопленные окна. Агрегат и другие детекторы продолжат работу.`
          }
          confirmText={deleting ? "Удалить" : "Остановить"}
          danger={deleting}
          pending={store.busy}
          confirmDisabled={blocked}
          onCancel={() => setConfirmation(null)}
          onConfirm={() => {
            if (
              currentConfirmation &&
              !blocked &&
              session.version === actor &&
              session.has("detectors.write")
            )
              void execute(currentConfirmation.action).then(() =>
                setConfirmation(null),
              );
          }}
        />
      </div>
    );
  },
);
