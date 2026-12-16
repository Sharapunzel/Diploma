import { Modal } from "antd";
import { useRef } from "react";
import type { Point } from "../../app/api/aggregates";
import { scheduleTime } from "../../features/aggregates/time";
import { FeatureTable, UncomputedNotice } from "./ResultView";

export function PointDialog({
  point,
  start,
  end,
  id,
  zone,
  onClose,
  message,
}: {
  point?: Point | null;
  start: string;
  end: string;
  id: string | null;
  zone: string;
  onClose: () => void;
  message?: string;
}) {
  const trigger = useRef(document.activeElement);
  return (
    <Modal
      open
      width="min(1100px,95vw)"
      title={
        <span style={{ overflowWrap: "anywhere" }}>
          Точка {id ?? "отсутствует"}
        </span>
      }
      centered
      footer={null}
      onCancel={() => {
        onClose();
        (trigger.current as HTMLElement)?.focus?.({ preventScroll: true });
      }}
      styles={{
        body: { maxHeight: "60dvh", overflowY: "auto", overflowX: "hidden" },
      }}
    >
      <section aria-label="Подробности выбранной точки">
        <p>
          <time title={start} dateTime={start}>
            {scheduleTime(start, zone)}
          </time>{" "}
          —{" "}
          <time title={end} dateTime={end}>
            {scheduleTime(end, zone)}
          </time>
        </p>
        {message ? (
          <p role="status">{message}</p>
        ) : point?.calculation_status === "uncomputed" ? (
          <UncomputedNotice />
        ) : (
          point && <FeatureTable features={point.features} />
        )}
      </section>
    </Modal>
  );
}
