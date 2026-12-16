import { useEffect, useRef, useState, type CSSProperties } from "react";
import { Button, Tooltip } from "antd";
import { observer } from "mobx-react-lite";
import type {
  HistoryCheck,
  HistoryExclusion,
  HistoryRange,
} from "../../app/api/detectors";
import { AppRequestError } from "../../app/ui/AppRequestError";
import { displayTime } from "../../features/aggregates/time";
import { reasonText } from "../../features/detectors/labels";
import {
  durationText,
  maxWarmupWindows,
  minimumAcceleratedWindows,
  minimumWarmupWindows,
} from "../../features/detectors/settings";
import type { DraftStore } from "../../features/detectors/Workspace";
import { FieldHelp } from "../../shared/ui/FieldHelp";
import { Time, WarmupWarnings } from "./Parts";
import styles from "./DetectorCreate.module.css";

function rangeText(range: HistoryRange, zone: string) {
  return `${displayTime(range.start_utc, zone)} — ${displayTime(range.end_utc, zone)}`;
}

type WindowCell = {
  left: number;
  right: number;
  first: number;
  lastEnd: number;
  count: number;
  exclusions?: string[];
};

function splitWindows(
  left: number,
  right: number,
  first: number,
  count: number,
  duration: number,
  step: number,
  group: number,
) {
  const cells: WindowCell[] = [];
  for (let offset = 0; offset < count; offset += group) {
    const size = Math.min(group, count - offset);
    const start = first + offset * step;
    const lastEnd = start + (size - 1) * step + duration;
    cells.push({
      left: Math.max(left, start),
      right: offset + size === count ? right : start + size * step,
      first: start,
      lastEnd,
      count: size,
    });
  }
  return cells;
}

function selectedCells(
  ranges: HistoryRange[],
  duration: number,
  step: number,
  group: number,
) {
  const runs: { first: number; last: number; count: number }[] = [];
  for (const { start_utc } of ranges) {
    const left = Date.parse(start_utc);
    const run = runs.at(-1);
    if (run && left === run.last + step) {
      run.last = left;
      run.count++;
    } else {
      runs.push({ first: left, last: left, count: 1 });
    }
  }
  return runs.flatMap((run, index) =>
    splitWindows(
      run.first,
      Math.min(run.last + duration, runs[index + 1]?.first ?? Infinity),
      run.first,
      run.count,
      duration,
      step,
      group,
    ),
  );
}

function availableCells(
  ranges: HistoryRange[],
  anchor: number,
  duration: number,
  group: number,
) {
  return ranges.flatMap((range) => {
    const left = Date.parse(range.start_utc);
    const right = Date.parse(range.end_utc);
    const first = anchor + Math.floor((left - anchor) / duration) * duration;
    return splitWindows(
      left,
      right,
      first,
      Math.ceil((right - first) / duration),
      duration,
      duration,
      group,
    );
  });
}

function exclusionCells(
  exclusions: HistoryExclusion[],
  origin: number,
  step: number,
  group: number,
) {
  const cells = new Map<number, WindowCell>();
  for (const window of exclusions) {
    const left = Date.parse(window.start_utc);
    const end = Date.parse(window.end_utc);
    const bucket = Math.floor((left - origin) / (step * group));
    const label = window.feature
      ? `${window.reason.message} Признак «${window.feature}».`
      : window.reason.message;
    const current = cells.get(bucket);
    if (current) {
      current.right = Math.max(current.right, Math.min(left + step, end));
      current.lastEnd = Math.max(current.lastEnd, end);
      current.count++;
      if (
        !current.exclusions!.includes(label) &&
        current.exclusions!.length < 5
      )
        current.exclusions!.push(label);
    } else {
      cells.set(bucket, {
        left,
        right: Math.min(left + step, end),
        first: left,
        lastEnd: end,
        count: 1,
        exclusions: [label],
      });
    }
  }
  return [...cells.values()];
}

function HistoryTrack({
  name,
  cells,
  state,
  position,
  format,
  checked,
}: {
  name: string;
  cells: WindowCell[];
  state: string;
  position: (left: number, right: number) => CSSProperties;
  format: Intl.DateTimeFormat;
  checked?: HistoryRange | null;
}) {
  const [focused, setFocused] = useState(0);
  return (
    <div
      className={styles.track}
      role="group"
      aria-label={name}
      data-state={state}
      onKeyDown={(event) => {
        const windows = event.currentTarget.querySelectorAll("button");
        const index = Array.from(windows).indexOf(
          event.target as HTMLButtonElement,
        );
        if (index < 0) return;
        const destination = {
          ArrowLeft: index - 1,
          ArrowRight: index + 1,
          Home: 0,
          End: windows.length - 1,
        }[event.key];
        if (destination === undefined) return;
        event.preventDefault();
        windows[
          Math.max(0, Math.min(destination, windows.length - 1))
        ]?.focus();
      }}
    >
      {checked && (
        <span
          className={styles.checkedBand}
          aria-hidden="true"
          style={position(
            Date.parse(checked.start_utc),
            Date.parse(checked.end_utc),
          )}
        />
      )}
      {cells.map((cell, index) => {
        const title = `${cell.count === 1 ? "Окно" : `Группа окон (${cell.count})`} · ${format.format(cell.first)} — ${format.format(cell.lastEnd)}${cell.exclusions ? ` · ${cell.exclusions.join(" ")}` : ""}`;
        return (
          <Tooltip
            key={`${cell.first}:${Boolean(cell.exclusions)}`}
            title={title}
            trigger={["hover", "focus"]}
            color="var(--color-surface-solid)"
            styles={{
              body: {
                color: "var(--color-text)",
                border: "1px solid var(--color-border)",
              },
            }}
          >
            <button
              type="button"
              className={styles.windowCell}
              data-excluded={cell.exclusions ? "true" : undefined}
              aria-label={title}
              style={position(cell.left, cell.right)}
              onFocus={() => setFocused(index)}
              tabIndex={index === Math.min(focused, cells.length - 1) ? 0 : -1}
            />
          </Tooltip>
        );
      })}
    </div>
  );
}

const guidance: Record<string, string> = {
  warmup_period_insufficient:
    "Выбранный период слишком короткий. Расширьте его или уменьшите необходимое число окон.",
  warmup_canonical_coverage_missing:
    "В этом периоде есть разрыв или ещё не рассчитанные окна. Дождитесь закрытия и расчёта окон либо выберите другой непрерывный период.",
  warmup_history_pending:
    "Нужные окна ещё не закрыты или не рассчитаны. Дождитесь расчёта и проверьте историю снова.",
  warmup_history_cleaned:
    "Данные нужных окон очищены. Выберите период с сохранёнными точками агрегата.",
  warmup_window_uncomputed:
    "Одно из окон закрыто без числового результата. Проверьте причину в карточке агрегата или выберите другой период.",
  warmup_membership_source_unavailable:
    "Состав перекрывающегося окна недоступен. Выберите участок с сохранёнными исходными событиями или обычный прогрев.",
  constant_history:
    "Во всех проверенных окнах набор значений одинаков. Выберите период с изменениями или проверьте правило и исходные значения признаков.",
  history_insufficient:
    "Дождитесь закрытия новых окон, выберите другой период или уменьшите необходимое число окон.",
  insufficient_actual_coverage:
    "История покрывает меньше восьми длительностей окна. Выберите более длинный период или обычный прогрев.",
};

const historyWaiting: Record<string, string> = {
  warmup_history_pending: "Ожидаем расчёт окна",
  warmup_canonical_coverage_missing: "Ожидаем подтверждение разрыва",
};

function EntityHistoryFigure({
  history,
  draft,
  zone,
}: {
  history: HistoryCheck;
  draft: DraftStore;
  zone: string;
}) {
  const plot = useRef<HTMLDivElement>(null);
  const [plotWidth, setPlotWidth] = useState(640);
  useEffect(() => {
    const element = plot.current;
    if (!element || typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(([entry]) =>
      setPlotWidth(entry.contentRect.width),
    );
    observer.observe(element);
    return () => observer.disconnect();
  }, []);
  const summary = history.entity_history;
  if (!summary) return null;
  const entity =
    summary.page.items.find(
      (item) => item.entity_key === draft.selectedEntityKey,
    ) ?? null;
  const period = history.checked ?? history.required;
  const learningEnd =
    entity && entity.n >= entity.k
      ? entity.learning_windows.at(-1)?.end_utc
      : null;
  const end = summary.actual_end_utc;
  const evaluation = history.first_evaluation_start_utc;
  const ranges = [
    period,
    history.required,
    ...history.available,
    ...(history.exclusions ?? []),
    ...(history.selected ?? []),
    ...(entity?.learning_windows ?? []),
    ...(entity?.candidate_windows ?? []),
    ...(entity?.selected_windows ?? []),
  ];
  const bounds = ranges.flatMap((range) =>
    range ? [Date.parse(range.start_utc), Date.parse(range.end_utc)] : [],
  );
  if (learningEnd) bounds.push(Date.parse(learningEnd));
  if (end) bounds.push(Date.parse(end));
  if (evaluation) bounds.push(Date.parse(evaluation));
  const start = bounds.length ? Math.min(...bounds) : 0;
  const span = bounds.length ? Math.max(1, Math.max(...bounds) - start) : 1;
  const position = (left: number, right: number): CSSProperties => ({
    left: `${((left - start) / span) * 100}%`,
    width: `${((right - left) / span) * 100}%`,
  });
  const at = (instant: string): CSSProperties => ({
    left: `${((Date.parse(instant) - start) / span) * 100}%`,
  });
  const duration = history.duration_seconds * 1000;
  const step = history.step_seconds * 1000;
  const groupFor = (interval: number) =>
    Math.max(1, Math.ceil(span / ((Math.max(1, plotWidth) * interval) / 14)));
  const topCells = availableCells(
    history.available,
    Date.parse(history.anchor_utc),
    duration,
    groupFor(duration),
  );
  const excludedCells = exclusionCells(
    history.exclusions ?? [],
    start,
    step,
    groupFor(step),
  );
  const historyCells = [...topCells, ...excludedCells].sort(
    (left, right) => left.first - right.first,
  );
  const chosenCells = selectedCells(
    history.selected ?? [],
    duration,
    step,
    groupFor(step),
  );
  const phaseCells = (windows: HistoryRange[]) =>
    selectedCells(windows, duration, step, groupFor(step));
  const localized = new Intl.DateTimeFormat("ru-RU", {
    timeZone: zone,
    dateStyle: "short",
    timeStyle: "medium",
  });
  const axisFractions = Array.from({ length: 9 }, (_, index) => index / 8);
  const milestones = [
    period && {
      key: "period-start",
      instant: period.start_utc,
      label: "Начало выбранного периода",
    },
    period && {
      key: "period-end",
      instant: period.end_utc,
      label: "Конец выбранного периода",
    },
    learningEnd && {
      key: "learning-end",
      instant: learningEnd,
      label: "Фактический конец изучения поведения выбранной сущности",
    },
    end && {
      key: "warmup-end",
      instant: end,
      label: "Фактический конец обучения общей модели",
    },
    evaluation && {
      key: "evaluation-start",
      instant: evaluation,
      label: "Начало оценок",
    },
  ].filter((value): value is { key: string; instant: string; label: string } =>
    Boolean(value),
  );
  const skipped = end && evaluation && Date.parse(evaluation) > Date.parse(end);
  const evaluationMode = {
    after_warmup: "после прогрева",
    now: "с момента запуска",
    custom: "заданный момент",
  }[draft.evaluationMode];
  return (
    <figure
      className={styles.timeline}
      aria-label="Доступная история и выборка прогрева сущностей"
    >
      <div className={styles.historyProgress}>
        <span>
          Подготовленных личных значений:{" "}
          {summary.candidate_inputs.toLocaleString("ru-RU")}; готовы начальные
          нормы у {summary.prepared_entities.toLocaleString("ru-RU")} из{" "}
          {summary.observed_entities.toLocaleString("ru-RU")} сущностей.
        </span>
        <label htmlFor="entity-detector-history-progress">
          Выборка общей RCF: T ={" "}
          {summary.selected_inputs.toLocaleString("ru-RU")}; минимум M ={" "}
          {summary.required_inputs.toLocaleString("ru-RU")}.
        </label>
        <progress
          id="entity-detector-history-progress"
          value={Math.min(summary.selected_inputs, summary.required_inputs)}
          max={Math.max(1, summary.required_inputs)}
        />
        {entity && (
          <span>
            Выбранная сущность: изучение {entity.learning_windows.length} окон,
            кандидатов {entity.candidates}, отобрано {entity.selected} входов ·
            доля{" "}
            {(entity.share * 100).toLocaleString("ru-RU", {
              maximumFractionDigits: 2,
            })}
            %.
          </span>
        )}
      </div>
      <div className={`${styles.plot} ${styles.entityPlot}`} ref={plot}>
        {bounds.length > 0 && (
          <div className={styles.gridLines} aria-hidden="true">
            {axisFractions.map((fraction) => (
              <i key={fraction} style={{ left: `${fraction * 100}%` }} />
            ))}
          </div>
        )}
        <div className={styles.helpLabel}>
          <span>Доступная история и пригодность</span>
          <FieldHelp
            name="Доступная история и пригодность"
            text="Каждое окно на общей шкале показано один раз независимо от числа сущностей. Разрыв означает отсутствие пригодного рассчитанного окна. Короткие красные отметки показывают отдельные исключения и раскрывают их причины; цвет основных окон относится к пригодности общего плана."
          />
        </div>
        <HistoryTrack
          name="Окна доступной истории сущностного агрегата"
          cells={historyCells}
          state={history.status}
          position={position}
          format={localized}
          checked={period}
        />
        {entity && (
          <>
            <div className={styles.helpLabel}>
              <span>Изучение поведения · выбранная сущность</span>
            </div>
            <HistoryTrack
              name="Окна изучения поведения выбранной сущности"
              cells={phaseCells(entity.learning_windows)}
              state="suitable"
              position={position}
              format={localized}
            />
          </>
        )}
        <div className={styles.helpLabel}>
          <span>Выборка прогрева</span>
          <FieldHelp
            name="Выборка прогрева"
            text="Зелёные окна — фактически выбранные входы общей RCF. При выборе сущности отдельно показаны её кандидаты и отобранные входы на той же шкале; окна после начала оценок сюда не входят."
          />
        </div>
        <HistoryTrack
          name="Окна выборки общей RCF"
          cells={chosenCells}
          state={history.status === "suitable" ? "covered" : "unsuitable"}
          position={position}
          format={localized}
        />
        {entity && (
          <>
            <div className={styles.helpLabel}>
              <span>Кандидаты · выбранная сущность</span>
            </div>
            <HistoryTrack
              name="Окна кандидатов выбранной сущности"
              cells={phaseCells(entity.candidate_windows)}
              state="accelerated"
              position={position}
              format={localized}
            />
            <div className={styles.helpLabel}>
              <span>Отобранные входы · выбранная сущность</span>
            </div>
            <HistoryTrack
              name="Отобранные окна выбранной сущности"
              cells={phaseCells(entity.selected_windows)}
              state="covered"
              position={position}
              format={localized}
            />
          </>
        )}
        {bounds.length > 0 && (
          <div
            className={styles.entityMilestones}
            role="group"
            aria-label="Границы прогрева и начала оценок"
          >
            {skipped && (
              <span
                className={styles.skippedPeriod}
                role="img"
                aria-label="Пропущенный промежуток между прогревом и оценками"
                style={position(Date.parse(end), Date.parse(evaluation))}
              />
            )}
            {milestones.map(({ key, instant, label }) => (
              <span
                key={key}
                className={styles.entityMilestone}
                data-milestone={key}
                role="img"
                aria-label={`${label}: ${localized.format(Date.parse(instant))}`}
                title={`${label}: ${localized.format(Date.parse(instant))}`}
                style={at(instant)}
              />
            ))}
          </div>
        )}
        {bounds.length > 0 && (
          <div
            className={styles.axis}
            aria-label={`Единая шкала времени, ${zone}`}
          >
            {axisFractions.map((fraction) => {
              const instant = new Date(start + fraction * span);
              return (
                <time
                  key={fraction}
                  dateTime={instant.toISOString()}
                  style={{ left: `${fraction * 100}%` }}
                >
                  {localized.format(instant)}
                </time>
              );
            })}
          </div>
        )}
      </div>
      <figcaption className={styles.legend}>
        <span>
          Общий график показывает окна один раз; личные дорожки выбранной
          сущности используют ту же шкалу времени.
        </span>
        {excludedCells.length > 0 && (
          <span>
            Короткие красные отметки показывают исключённые окна с причиной в
            подсказке; они не входят в выбранные входы модели.
          </span>
        )}
        {period && <span>Выбранный период: {rangeText(period, zone)}.</span>}
        <span>
          {entity
            ? `Конец изучения поведения выбранной сущности: ${learningEnd ? displayTime(learningEnd, zone) : "пока не определён"}.`
            : "Единого конца личного изучения нет: сущности достигают K в разные моменты. Выберите сущность, чтобы увидеть её границу."}
        </span>
        <span>
          Фактический конец обучения общей модели:{" "}
          {end ? displayTime(end, zone) : "пока не определён"}.
        </span>
        <span>
          Начало оценок ({evaluationMode}):{" "}
          {evaluation ? displayTime(evaluation, zone) : "пока не определено"}.
          {history.evaluation_reason &&
            ` ${reasonText(history.evaluation_reason)}`}
        </span>
        {skipped && (
          <span>
            Пропущенный промежуток: {displayTime(end, zone)} —{" "}
            {displayTime(evaluation, zone)}. Его окна не обучают модель и не
            обновляют личные нормы.
          </span>
        )}
      </figcaption>
    </figure>
  );
}

export const DetectorHistoryTimeline = observer(
  ({
    draft,
    zone,
    onCheck,
  }: {
    draft: DraftStore;
    zone: string;
    onCheck: () => void;
  }) => {
    const plot = useRef<HTMLDivElement>(null);
    const [plotWidth, setPlotWidth] = useState(640);
    useEffect(() => {
      const element = plot.current;
      if (!element || typeof ResizeObserver === "undefined") return;
      const observer = new ResizeObserver(([entry]) =>
        setPlotWidth(entry.contentRect.width),
      );
      observer.observe(element);
      return () => observer.disconnect();
    }, []);
    const history = draft.currentHistory;
    const error = draft.currentHistoryError;
    const pending =
      !!draft.historyKey &&
      !draft.frozen &&
      (draft.historyPending || (!history && !error));
    if (draft.kind === "entity") {
      const current = !pending && !error ? history : null;
      const status = !draft.aggregateId
        ? "Выберите агрегат сущностей, чтобы проверить историю."
        : draft.selected?.started === false
          ? "Проверка истории станет доступна после запуска агрегата."
          : !draft.historyKey
            ? "Укажите K и допустимые параметры прогрева."
            : pending
              ? "Проверяем личные истории и общий набор входов…"
              : error
                ? "Не удалось проверить историю"
                : current?.status === "suitable"
                  ? "История двух фаз пригодна для первоначального обучения"
                  : "История двух фаз пока непригодна";
      return (
        <>
          <div className={styles.historyToolbar}>
            <div className={styles.helpLabel}>
              <p role="status">{status}</p>
              <FieldHelp
                name="Результат проверки"
                text="Сначала каждая сущность набирает K пригодных наблюдений для личной нормы. Затем общая RCF получает равную долю последующих кандидатов. Готовность подтверждается после фактического запуска."
              />
            </div>
            <Button
              htmlType="button"
              disabled={!draft.historyKey || draft.frozen}
              loading={draft.historyPending}
              onClick={onCheck}
            >
              Проверить историю
            </Button>
          </div>
          {error !== null && (
            <AppRequestError
              error={error}
              message="Не удалось получить результат проверки. Повторите проверку истории."
            />
          )}
          {current?.reason && (
            <p className={styles.historyFailure} role="status">
              {guidance[current.reason.code] ?? reasonText(current.reason)}
              {current.affected_window &&
                ` Окно ${rangeText(current.affected_window, zone)}.`}
              {current.affected_feature &&
                ` Признак «${current.affected_feature}».`}
            </p>
          )}
          <WarmupWarnings warnings={current?.warnings} zone={zone} />
          {current && (
            <EntityHistoryFigure history={current} draft={draft} zone={zone} />
          )}
        </>
      );
    }
    const chart =
      draft.historyKey && draft.historyResult?.aggregateId === draft.aggregateId
        ? draft.historyResult.data
        : null;
    const bounds = chart
      ? [
          chart.checked,
          chart.required,
          ...chart.available,
          ...(chart.selected ?? []),
          ...(chart.exclusions ?? []),
        ]
          .filter((range) => range !== null)
          .flatMap((range) => [
            Date.parse(range.start_utc),
            Date.parse(range.end_utc),
          ])
      : [];
    const start = bounds.length ? Math.min(...bounds) : 0;
    const span = bounds.length ? Math.max(1, Math.max(...bounds) - start) : 1;
    const position = (left: number, right: number): CSSProperties => ({
      left: `${((left - start) / span) * 100}%`,
      width: `${((right - left) / span) * 100}%`,
    });
    const axisFractions = Array.from({ length: 9 }, (_, index) => index / 8);
    const groupFor = (step: number) =>
      Math.max(1, Math.ceil(span / ((Math.max(1, plotWidth) * step) / 14)));
    const baseline = chart ? chart.duration_seconds * 1000 : 1;
    const trainingStep = chart ? chart.step_seconds * 1000 : 1;
    const topGroup = groupFor(baseline);
    const bottomGroup = groupFor(trainingStep);
    const availableCells =
      chart?.available.flatMap((range) => {
        const left = Date.parse(range.start_utc);
        const right = Date.parse(range.end_utc);
        const anchor = Date.parse(chart.anchor_utc);
        const first =
          anchor + Math.floor((left - anchor) / baseline) * baseline;
        return splitWindows(
          left,
          right,
          first,
          Math.ceil((right - first) / baseline),
          baseline,
          baseline,
          topGroup,
        );
      }) ?? [];
    const requiredCells = chart?.selected
      ? selectedCells(chart.selected, baseline, trainingStep, bottomGroup)
      : chart?.required
        ? splitWindows(
            Date.parse(chart.required.start_utc),
            Date.parse(chart.required.end_utc),
            Date.parse(chart.required.start_utc),
            chart.required_windows,
            baseline,
            trainingStep,
            bottomGroup,
          )
        : [];
    const duration = draft.selected?.duration_seconds ?? 0;
    const step = draft.accelerated ? Number(draft.step) : duration;
    const required = minimumWarmupWindows(draft.sample, draft.output);
    const fresh = !pending && !error ? history : null;
    const acceleratedCount =
      draft.accelerated &&
      duration > 0 &&
      Number.isInteger(step) &&
      step > 0 &&
      step <= duration &&
      required !== null
        ? minimumAcceleratedWindows(required, duration, step)
        : null;
    const topState = fresh?.status ?? "neutral";
    const eligible = fresh?.eligible_windows;
    const minimum =
      fresh &&
      (draft.allowWarmupGaps
        ? fresh.required_windows
        : (required ?? fresh.required_windows));
    const actualCoverage = fresh?.eligible_coverage_seconds ?? 0;
    const requiredCoverage = fresh?.required_coverage_seconds ?? 0;
    const exclusionMarkers = exclusionCells(
      fresh?.exclusions ?? [],
      start,
      trainingStep,
      bottomGroup,
    );
    const timeCells = [...availableCells, ...exclusionMarkers].sort(
      (a, b) => a.first - b.first,
    );
    const bottomState = fresh
      ? (
          eligible === undefined
            ? fresh.coverage_ok
            : eligible >= (minimum ?? 0) &&
              actualCoverage >= requiredCoverage &&
              fresh.status === "suitable"
        )
        ? draft.accelerated
          ? "accelerated"
          : "covered"
        : "unsuitable"
      : "neutral";
    const localized = new Intl.DateTimeFormat("ru-RU", {
      timeZone: zone,
      dateStyle: "short",
      timeStyle: "medium",
    });
    const waiting =
      draft.allowWarmupGaps &&
      history?.reason &&
      historyWaiting[history.reason.code];
    const status = !draft.aggregateId
      ? "Выберите агрегат, чтобы проверить историю."
      : draft.selected?.started === false
        ? "Проверка истории станет доступна после запуска агрегата."
        : !draft.historyKey
          ? "Укажите допустимый период и параметры прогрева."
          : pending
            ? "Проверяем сохранённые окна…"
            : error
              ? "Не удалось проверить"
              : history?.status === "suitable"
                ? "История технически пригодна"
                : waiting ||
                  (history?.status === "unsuitable"
                    ? "История технически непригодна"
                    : "Проверка истории не завершена.");
    return (
      <>
        <div className={styles.historyToolbar}>
          <div className={styles.helpLabel}>
            <p role="status">{status}</p>
            <FieldHelp
              name="Результат проверки"
              text="Проверка оценивает покрытие периода, качество и изменчивость сохранённых значений. Готовность модели подтверждает обучение после запуска."
            />
          </div>
          <Button
            htmlType="button"
            disabled={!draft.historyKey || draft.frozen}
            loading={draft.historyPending}
            onClick={onCheck}
          >
            Проверить историю
          </Button>
        </div>
        {error !== null && (
          <AppRequestError
            error={error}
            message="Не удалось получить результат проверки. Повторите проверку истории."
          />
        )}
        {fresh?.reason && (
          <p className={styles.historyFailure} role="status">
            {fresh.reason.code === "history_quality"
              ? fresh.reason.message
              : (guidance[fresh.reason.code] ?? reasonText(fresh.reason))}
            {fresh.affected_window &&
              ` Окно ${rangeText(fresh.affected_window, zone)}.`}
            {fresh.affected_feature && ` Признак «${fresh.affected_feature}».`}
          </p>
        )}
        <WarmupWarnings warnings={fresh?.warnings} zone={zone} />
        {!!fresh?.zeroed_windows && (
          <p>
            Ноль вместо отсутствующих значений ·{" "}
            {fresh.zeroed_windows.toLocaleString("ru-RU")} окон.
          </p>
        )}
        {acceleratedCount !== null && acceleratedCount > maxWarmupWindows && (
          <p className={styles.historyFailure}>
            Увеличьте шаг или выберите обычный прогрев. Доступно до{" "}
            {maxWarmupWindows.toLocaleString("ru-RU")} окон для обучения.
          </p>
        )}
        <figure
          className={styles.timeline}
          aria-label="Доступная история и выборка прогрева"
        >
          {eligible !== undefined && minimum && (
            <div className={styles.historyProgress}>
              <div className={styles.helpLabel}>
                <label htmlFor="detector-history-progress">
                  Набрано для прогрева
                </label>
                <FieldHelp
                  name="Набрано для прогрева"
                  text="Показывает число пригодных входов. При ускорении отдельно учитывается общее время выбранных окон. Перекрывающиеся минуты считаются один раз."
                />
              </div>
              <progress
                id="detector-history-progress"
                value={Math.min(eligible, minimum)}
                max={minimum}
              />
              <span>
                {eligible > minimum
                  ? `${eligible.toLocaleString("ru-RU")} пригодных окон · минимум ${minimum.toLocaleString("ru-RU")}`
                  : `${eligible.toLocaleString("ru-RU")} из ${minimum.toLocaleString("ru-RU")} пригодных окон`}
                {eligible < minimum &&
                  ` · не хватает ${(minimum - eligible).toLocaleString("ru-RU")}`}
              </span>
              {requiredCoverage > 0 && (
                <span>
                  Охват {durationText(actualCoverage)} из{" "}
                  {durationText(requiredCoverage)}
                  {actualCoverage < requiredCoverage &&
                    ` · не хватает ${durationText(requiredCoverage - actualCoverage)}`}
                </span>
              )}
            </div>
          )}
          <div className={styles.plot} ref={plot}>
            {bounds.length > 0 && (
              <div className={styles.gridLines} aria-hidden="true">
                {axisFractions.map((fraction) => (
                  <i key={fraction} style={{ left: `${fraction * 100}%` }} />
                ))}
              </div>
            )}
            <div className={styles.helpLabel}>
              <span>Доступная история · пригодность</span>
              <FieldHelp
                name="Доступная история"
                text="Сегменты показывают сохранённые окна агрегата. Разрыв означает, что точек на этом участке нет. Цвет передаёт результат проверки пригодности всего выбранного набора."
              />
            </div>
            <HistoryTrack
              name="Окна доступной истории"
              cells={timeCells}
              state={topState}
              position={position}
              format={localized}
              checked={chart?.checked}
            />
            <div className={styles.helpLabel}>
              <span>{draft.accelerated && "🔥 "}Выборка прогрева</span>
              <FieldHelp
                name="Выборка прогрева"
                text="Сегменты отмечают фактически выбранные окна. Паузы между ними остаются видимыми. В ускоренном режиме полные границы соседних окон могут пересекаться."
              />
            </div>
            <HistoryTrack
              name="Окна выборки прогрева"
              cells={requiredCells}
              state={bottomState}
              position={position}
              format={localized}
            />
            {bounds.length > 0 && (
              <div
                className={styles.axis}
                aria-label={`Единая шкала времени, ${zone}`}
              >
                {axisFractions.map((fraction) => {
                  const instant = new Date(start + fraction * span);
                  return (
                    <time
                      key={fraction}
                      dateTime={instant.toISOString()}
                      style={{ left: `${fraction * 100}%` }}
                    >
                      {localized.format(instant)}
                    </time>
                  );
                })}
              </div>
            )}
          </div>
          <figcaption className={styles.legend}>
            <span>
              Первая временная полоса показывает сохранённые окна. Отметки
              объясняют исключения.
            </span>
            {bounds.length > 0 && (
              <span>
                Наведите указатель на сегмент или выберите его клавишами ← и →,
                чтобы увидеть точные границы. При плотной шкале соседние окна
                сгруппированы.
              </span>
            )}
            <span>
              Нижняя полоса показывает фактически набранные окна
              {fresh
                ? bottomState !== "unsuitable"
                  ? " · покрытия достаточно."
                  : " · покрытия недостаточно."
                : "."}
            </span>
          </figcaption>
        </figure>
        {required !== null && (
          <p>
            Минимум пригодных окон —{" "}
            <strong>{required.toLocaleString("ru-RU")}</strong>. Формула —
            большее из удвоенного размера выборки и порога начала оценки плюс
            одно окно.
            {duration > 0 &&
              ` При окне ${durationText(duration)} непрерывный прогрев займёт ${durationText(required * duration)}.`}
            {acceleratedCount !== null && (
              <>
                {" "}
                Шаг — {durationText(step)}, перекрытие окон —{" "}
                {durationText(duration - step)}. При этом шаге{" "}
                {acceleratedCount.toLocaleString("ru-RU")} окон покрывают{" "}
                {durationText(duration + (acceleratedCount - 1) * step)}.{" "}
                Ускоренный режим требует охвата не менее восьми длительностей
                окна.
              </>
            )}
          </p>
        )}
        {fresh && (
          <div className={styles.historyDetails}>
            <p>
              Требуется {fresh.required_windows.toLocaleString("ru-RU")} окон.
            </p>
            {fresh.checked && (
              <p>Проверен период {rangeText(fresh.checked, zone)}.</p>
            )}
            {fresh.required && (
              <p>Требуемый участок {rangeText(fresh.required, zone)}.</p>
            )}
            {fresh.planned && (
              <p>
                Точные границы выбранных окон {rangeText(fresh.planned, zone)}.
              </p>
            )}
            {fresh.available_truncated && (
              <p>На графике показана часть доступных участков.</p>
            )}
          </div>
        )}
        <p className={styles.note}>
          Проверка читает текущий снимок истории. При первом запуске детектор
          проверит данные заново. Готовность подтверждает обучение.
        </p>
      </>
    );
  },
);

export const EvaluationPreview = observer(
  ({ draft, zone }: { draft: DraftStore; zone: string }) => {
    const result = draft.currentHistory;
    if (!result || draft.historyPending || draft.currentHistoryError)
      return null;
    if (result.evaluation_reason) {
      const text =
        result.evaluation_reason.code === "evaluation_before_warmup"
          ? "Выбранное время раньше конца фактической истории. Выберите более поздний момент или другой период прогрева."
          : result.evaluation_reason.code === "evaluation_in_future"
            ? "Выбранное время ещё не наступило. Укажите текущий или более ранний момент."
            : reasonText(result.evaluation_reason);
      return (
        <p className={styles.historyFailure} role="status">
          {text}
        </p>
      );
    }
    if (!result.first_evaluation_start_utc) return null;
    return (
      <div className={styles.helpLabel}>
        <p>
          {draft.evaluationMode === "now"
            ? "Первое окно при запуске сейчас"
            : "Начало первого окна оценки"}{" "}
          <strong>
            <Time value={result.first_evaluation_start_utc} zone={zone} />
          </strong>
        </p>
        <FieldHelp
          name="Первое окно оценки"
          text="Показано начало первого целого окна на шкале агрегата. При запуске сервер уточнит его по фактическому плану прогрева и выбранному режиму."
        />
      </div>
    );
  },
);
