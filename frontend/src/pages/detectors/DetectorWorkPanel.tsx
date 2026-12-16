import { useState, type FormEvent } from "react";
import { Button } from "antd";
import { useNavigate } from "react-router-dom";
import type {
  DetectorActivityPeriod,
  DetectorCard,
} from "../../app/api/detectors";
import { exact } from "../../app/api/aggregateJson";
import { DetectorWorkChart } from "../../features/detectors/DetectorWorkChart";
import { utcSortKey } from "../../shared/time/utc";
import { DetectorDateField } from "./DetectorDateField";
import styles from "./Detectors.module.css";
import createStyles from "./DetectorCreate.module.css";

function latestPeriod(card: DetectorCard): DetectorActivityPeriod | null {
  const last =
    card.last_consumed?.kind === "skipped"
      ? card.last_consumed
      : card.last_evaluated;
  if (!last) return null;
  // A range skip may span many windows. Size the context by a single window.
  const width =
    last.kind === "skipped"
      ? Number(exact(card.duration_seconds)) * 1000
      : Math.max(1, Date.parse(last.end_utc) - Date.parse(last.start_utc));
  return {
    timestamp_from: new Date(
      Math.max(-62135596800000, Date.parse(last.start_utc) - 99 * width),
    ).toISOString(),
    timestamp_to: last.end_utc,
  };
}

export function DetectorWorkPanel({
  card,
  zone,
  canReadFindings,
}: {
  card: DetectorCard;
  zone: string;
  canReadFindings: boolean;
}) {
  const navigate = useNavigate();
  const [applied, setApplied] = useState<{
    period: DetectorActivityPeriod;
    revision: number;
  } | null>(null);
  const [displayedPeriod, setDisplayedPeriod] =
    useState<DetectorActivityPeriod>();
  const [draft, setDraft] = useState<DetectorActivityPeriod | null>(null);
  const [invalid, setInvalid] = useState(false);
  const period = applied?.period ?? latestPeriod(card);
  const fields = draft ??
    displayedPeriod ??
    period ?? { timestamp_from: "", timestamp_to: "" };
  function apply(event: FormEvent) {
    event.preventDefault();
    const from = utcSortKey(fields.timestamp_from);
    const to = utcSortKey(fields.timestamp_to);
    if (!from || !to || from >= to) {
      setInvalid(true);
      return;
    }
    setInvalid(false);
    setApplied((previous) => ({
      period: fields,
      revision: (previous?.revision ?? 0) + 1,
    }));
  }
  return (
    <section className={styles.panel} aria-labelledby="detector-work-title">
      <h3 id="detector-work-title">Работа детектора</h3>
      <p>Сохранённые оценки окон по событийному времени.</p>
      <form
        className={`${createStyles.form} ${styles.workPeriod}`}
        onSubmit={apply}
      >
        <div className={styles.formFields}>
          {(
            [
              [
                "timestamp_from",
                "Начало периода оценок",
                "Включает окна, начавшиеся с этого момента.",
              ],
              [
                "timestamp_to",
                "Конец периода оценок",
                "Граница исключается из периода.",
              ],
            ] as const
          ).map(([key, label, help]) => (
            <DetectorDateField
              key={key}
              field={`work-${key}`}
              label={label}
              help={help}
              zone={zone}
              disabled={false}
              value={fields[key]}
              error={
                invalid && key === "timestamp_to"
                  ? "Начало периода должно быть раньше конца."
                  : undefined
              }
              onChange={(value) => {
                setDraft({ ...fields, [key]: value });
                setInvalid(false);
              }}
            />
          ))}
        </div>
        <Button htmlType="submit" disabled={!draft}>
          Показать период
        </Button>
      </form>
      {period ? (
        <DetectorWorkChart
          detectorId={card.id}
          entity={card.kind === "entity"}
          period={period}
          periodKey={applied?.revision ?? "latest"}
          zone={zone}
          hideEmptyByDefault={card.include_empty_windows === false}
          onDisplayedPeriodChange={setDisplayedPeriod}
          onFindingSelect={
            canReadFindings
              ? (finding, displayedPeriod, feature, entityKey) => {
                  const query = new URLSearchParams({
                    ...displayedPeriod,
                    detector: card.id,
                    finding,
                    feature,
                    ...(entityKey ? { entity: entityKey } : {}),
                  });
                  void navigate(`/findings?${query}`);
                }
              : undefined
          }
        />
      ) : (
        <p>
          Пока нет оценённых окон. Можно выбрать период для проверки истории.
        </p>
      )}
    </section>
  );
}
