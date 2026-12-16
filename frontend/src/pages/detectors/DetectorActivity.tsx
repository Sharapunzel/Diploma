import { exact } from "../../app/api/aggregateJson";
import type { DetectorCard } from "../../app/api/detectors";
import { executions, reasonText } from "../../features/detectors/labels";
import { measurement } from "../../shared/format/measurement";
import { minimumWarmupWindows } from "../../features/detectors/settings";
import { FieldLabel, Time } from "./Parts";
import styles from "./DetectorManagement.module.css";

const stages = [
  "Ожидание запуска",
  "Подготовка окон",
  "Обучение",
  "Модель готова",
  "Оценка окон",
];

function StatusActivity({ detector: d }: { detector: DetectorCard }) {
  const history = d.warmup;
  const state = d.execution_state;
  const personal = d.entity_history;
  const paused =
    d.aggregate_paused &&
    d.aggregate_execution_mode === "current" &&
    ["requested", "starting", "running"].includes(state);
  const terminal =
    state === "failed" || state === "stopped" || state === "terminated";
  const current = paused
    ? "Агрегат на паузе"
    : terminal
      ? executions[state]
      : null;
  const modelReady =
    d.model_state === "ready" ||
    history?.status === "ready" ||
    !!d.last_evaluated;
  const stage =
    state === "running"
      ? 4
      : modelReady
        ? 3
        : history?.status === "prepared"
          ? 2
          : history?.status === "preparing" ||
              state === "requested" ||
              state === "starting"
            ? 1
            : 0;
  const required = history
    ? Math.max(
        Number(exact(history.required_windows)),
        Number(exact(history.planned_windows)),
      )
    : minimumWarmupWindows(
        exact(d.config.sample_size),
        exact(d.config.output_after),
      );
  const eligible = history ? Number(exact(history.eligible_windows)) : 0;
  return (
    <section className={styles.tile} aria-label="Статус">
      <h3>Статус</h3>
      <p className={styles.muted}>
        Подготовка модели и текущее состояние оценки окон.
      </p>
      <ol className={styles.stages} aria-label="Этапы работы детектора">
        {stages.map((caption, index) => (
          <li
            aria-current={!current && index === stage ? "step" : undefined}
            data-complete={
              index < stage ||
              (index === 3 && modelReady && !!current) ||
              (index === 4 && !!d.last_evaluated && !!current) ||
              undefined
            }
            key={caption}
          >
            {caption}
          </li>
        ))}
        {current && (
          <li
            aria-current="step"
            data-state={
              state === "failed" || state === "terminated" ? "error" : "paused"
            }
          >
            {current}
          </li>
        )}
      </ol>
      {d.kind === "entity" && personal && (
        <>
          <FieldLabel
            label="Личные нормы"
            help="Сущности с подготовленной личной нормой среди наблюдавшихся при прогреве."
          />
          <progress
            aria-label="Личные нормы"
            className={styles.progress}
            value={personal.prepared_entities}
            max={Math.max(1, personal.observed_entities)}
          />
          <strong>
            {personal.prepared_entities} из {personal.observed_entities}
          </strong>
          <FieldLabel
            label="Входы общей RCF"
            help="Число выбранных для прогрева отклонений и необходимый минимум."
          />
          <progress
            aria-label="Входы общей RCF"
            className={styles.progress}
            value={Math.min(personal.selected_inputs, personal.required_inputs)}
            max={Math.max(1, personal.required_inputs)}
          />
          <strong>
            {personal.selected_inputs} из {personal.required_inputs}
          </strong>
        </>
      )}
      {d.kind !== "entity" &&
        (history || !modelReady) &&
        required !== null &&
        required > 0 && (
          <>
            <progress
              aria-label="Пригодные окна для прогрева"
              className={styles.progress}
              value={Math.min(eligible, required)}
              max={required}
            />
            <p>
              Пригодных окон: {eligible} из {required}.
            </p>
          </>
        )}
      {d.reason && !d.aggregate_paused && <p>{reasonText(d.reason, state)}</p>}
      {state === "failed" && !d.reason && d.last_failure && (
        <p>{reasonText(d.last_failure.reason, state)}</p>
      )}
      {history?.reason && history.reason !== d.reason && (
        <p>{reasonText(history.reason, "history")}</p>
      )}
      {!history && !personal && !modelReady && (
        <p className={styles.muted}>История ещё не подготовлена.</p>
      )}
      {d.aggregate_execution_mode === "retired" ? (
        <p>
          Прежний расчёт остановлен. Модель и история сохранены для чтения. Для
          новой работы создайте копию агрегата с событийным временем и отдельный
          детектор.
        </p>
      ) : state === "terminated" ? (
        <p>Агрегат удалён: возобновление невозможно.</p>
      ) : d.aggregate_paused ? (
        <p>
          Агрегат на паузе. Модель и позиция сохранены. Остановленный вручную
          детектор после продолжения агрегата сам не запустится.
        </p>
      ) : d.aggregate_state !== "active" ? (
        <p>Для нового запуска нужен активный агрегат.</p>
      ) : null}
    </section>
  );
}

function WindowSpan({
  start,
  end,
  zone,
  caption,
}: {
  start: string;
  end: string;
  zone: string;
  caption: string;
}) {
  return (
    <figure className={styles.span}>
      <div className={styles.line} aria-hidden="true" />
      <div className={styles.bounds}>
        <div className={styles.caption}>
          <span className={styles.muted}>Начало</span>
          <Time value={start} zone={zone} />
        </div>
        <div className={styles.caption}>
          <span className={styles.muted}>Конец</span>
          <Time value={end} zone={zone} />
        </div>
      </div>
      <figcaption>{caption}</figcaption>
    </figure>
  );
}

function queueSpan(detector: DetectorCard, count: number) {
  if (!detector.next_scheduled_at || !Number.isSafeInteger(count) || count < 1)
    return null;
  const endOfFirst = Date.parse(detector.next_scheduled_at);
  const duration = 1000 * Number(exact(detector.duration_seconds));
  const start = new Date(endOfFirst - duration);
  const end = new Date(endOfFirst + (count - 1) * duration);
  return Number.isFinite(start.valueOf()) && Number.isFinite(end.valueOf())
    ? { start: start.toISOString(), end: end.toISOString() }
    : null;
}

export function DetectorActivity({
  detector,
  zone,
}: {
  detector: DetectorCard;
  zone: string;
}) {
  const evaluated =
    detector.last_evaluated?.kind === "evaluated"
      ? detector.last_evaluated
      : null;
  const skipped =
    detector.last_consumed?.kind === "skipped" ? detector.last_consumed : null;
  const count = Number(exact(detector.backlog));
  const queue = queueSpan(detector, count);
  return (
    <div className={styles.activity}>
      <StatusActivity detector={detector} />
      <section className={styles.tile} aria-label="Последнее оценённое окно">
        <h3>Последнее оценённое окно</h3>
        <p className={styles.muted}>
          Границы последнего окна, для которого модель рассчитала оценку.
        </p>
        {evaluated ? (
          <>
            <strong className={styles.current}>
              Окно {exact(evaluated.index)}
            </strong>
            <WindowSpan
              start={evaluated.start_utc}
              end={evaluated.end_utc}
              zone={zone}
              caption={
                evaluated.origin === "initial_history"
                  ? "Архивная история"
                  : evaluated.origin === "online"
                    ? "Текущий поток"
                    : "Прежний расчёт"
              }
            />
          </>
        ) : (
          <p className={styles.muted}>Модель ещё не оценила ни одного окна.</p>
        )}
        {skipped && (
          <div className={styles.caption}>
            <strong>
              {skipped.reason?.code === "personal_warmup"
                ? "Прогрев отдельной сущности"
                : "Последний пропуск"}
            </strong>
            <span>
              <Time value={skipped.start_utc} zone={zone} /> —{" "}
              <Time value={skipped.end_utc} zone={zone} />
            </span>
            <span className={styles.muted}>{reasonText(skipped.reason)}</span>
          </div>
        )}
      </section>
      <section className={styles.tile} aria-label="Очередь оценки">
        <h3>Очередь оценки</h3>
        <p className={styles.muted}>
          Сколько окон ожидает оценки по расписанию.
        </p>
        {detector.backlog === null ||
        (!detector.next_scheduled_at && count !== 0) ? (
          <p className={styles.muted}>
            Очередь станет видна после планирования первой оценки.
          </p>
        ) : count === 0 ? (
          <p>По расписанию очередь пуста.</p>
        ) : (
          <>
            <strong className={styles.current}>
              Окон по расписанию: {exact(detector.backlog)}
            </strong>
            {queue && (
              <WindowSpan
                {...queue}
                zone={zone}
                caption="Расчётный период очереди. Часть окон может быть ещё недоступна в агрегате."
              />
            )}
          </>
        )}
        {detector.lag_seconds !== null && (
          <div className={styles.muted}>
            <FieldLabel
              label={`Отставание от срока · ${measurement(exact(detector.lag_seconds))} с`}
              help="Сколько времени прошло с расчётного срока закрытия первого необработанного окна."
            />
          </div>
        )}
      </section>
    </div>
  );
}
