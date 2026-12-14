import { useEffect, useState } from "react";
import { Button, Select } from "antd";
import { observer } from "mobx-react-lite";
import { Link, useNavigate, useParams } from "react-router-dom";
import { useStores } from "../../app/providers/StoresProvider";
import { exact } from "../../app/api/aggregateJson";
import type { DetectorCard } from "../../app/api/detectors";
import {
  aggregateStates,
  executions,
  models,
  reasonText,
} from "../../features/detectors/labels";
import { featureCaption, measurement } from "../../shared/format/measurement";
import {
  adaptationModeLabels,
  adaptationSpeedLabels,
  detectorSettings,
} from "../../features/detectors/settings";
import { LoadingOverlay } from "../../shared/ui/LoadingOverlay";
import { CommandFeedback, Flame, Time, FieldLabel } from "./Parts";
import { DetectorActions } from "./DetectorActions";
import { DetectorWorkPanel } from "./DetectorWorkPanel";
import { DetectorActivity } from "./DetectorActivity";
import { EntityCardPanel } from "./EntityDetectorPanels";
import styles from "./Detectors.module.css";
import management from "./DetectorManagement.module.css";

const evaluationModes = {
  legacy: "Граница прежнего расчёта",
  after_warmup: "С конца истории прогрева",
  now: "С момента принятия первого запуска",
  custom: "С выбранной даты и времени",
} as const;

function DetectorSettings({
  card: c,
  zone,
}: {
  card: DetectorCard;
  zone: string;
}) {
  return (
    <>
      <section className={management.tile}>
        <h3>Настройки процесса детектора</h3>
        <p className={management.muted}>
          Параметры прогрева и оценки сохранённых окон.
        </p>
        <dl className={management.settings}>
          <div>
            <dt>
              <FieldLabel
                label="Период прогрева"
                help="Показывает, подбирает ли сервер недавнюю историю или использует сохранённый ручной период."
              />
            </dt>
            <dd>
              {c.history_mode === "manual"
                ? "Выбран вручную"
                : "Подбирается автоматически"}
            </dd>
            {c.history_mode === "manual" && (
              <dd>
                <Time value={c.history_start_utc ?? null} zone={zone} /> —{" "}
                <Time value={c.history_end_utc ?? null} zone={zone} />
              </dd>
            )}
          </div>
          {(
            (c.kind === "entity"
              ? [["allowWarmupGaps", c.allow_warmup_gaps]]
              : [
                  ["includeEmptyWindows", c.include_empty_windows ?? true],
                  ["allowEmptyIncomplete", c.allow_empty_incomplete],
                  ["allowWarmupGaps", c.allow_warmup_gaps],
                ]) as Array<
              [
                (
                  | "includeEmptyWindows"
                  | "allowEmptyIncomplete"
                  | "allowWarmupGaps"
                ),
                boolean | undefined,
              ]
            >
          ).map(([key, enabled]) => (
            <div key={key}>
              <dt>
                <FieldLabel {...detectorSettings[key]} />
              </dt>
              <dd>{enabled ? "Включено" : "Выключено"}</dd>
            </div>
          ))}
          <div>
            <dt>
              <FieldLabel {...detectorSettings.accelerated} />
            </dt>
            <dd>{c.accelerated ? "Включён" : "Выключен"}</dd>
          </div>
          <div>
            <dt>
              <FieldLabel {...detectorSettings.step} />
            </dt>
            <dd>{exact(c.step_seconds)} с</dd>
          </div>
          <div>
            <dt>
              <FieldLabel
                label="Начало оценок"
                help="Правило, по которому при первом запуске определяется окно начала поиска аномалий."
              />
            </dt>
            <dd>{evaluationModes[c.evaluation_mode ?? "legacy"]}</dd>
            {c.evaluation_mode === "custom" && (
              <dd>
                <Time value={c.evaluation_start_utc ?? null} zone={zone} />
              </dd>
            )}
          </div>
          <div>
            <dt>
              <FieldLabel
                label="Начало первого окна оценки"
                help="Зафиксированная граница на сетке агрегата, с которой детектор начинает оценивать окна."
              />
            </dt>
            <dd>
              {c.first_evaluation_start_utc ? (
                <Time value={c.first_evaluation_start_utc} zone={zone} />
              ) : (
                "Ещё не зафиксировано"
              )}
            </dd>
          </div>
        </dl>
      </section>
      <section className={management.tile}>
        <h3>Настройки RCF модели детектора</h3>
        <p className={management.muted}>
          Память модели, число независимых оценок и условия их воспроизведения.
        </p>
        <dl className={management.settings}>
          <div>
            <dt>
              <FieldLabel
                label={
                  c.kind === "entity"
                    ? "Число входных координат RCF"
                    : "Число признаков в каждом окне"
                }
                help={
                  c.kind === "entity"
                    ? "Каждый признак даёт отклонение от текущей и начальной личных норм. При включённом времени суток добавляются sin и cos середины окна."
                    : "Число отдельных значений агрегата, которые модель получает на вход из одного окна."
                }
              />
            </dt>
            <dd>{exact(c.config.dimensions)}</dd>
          </div>
          <div>
            <dt>
              <FieldLabel {...detectorSettings.adaptation} />
            </dt>
            <dd>
              {adaptationModeLabels[c.config.adaptation_mode ?? "adaptive"]}
            </dd>
          </div>
          {c.config.adaptation_mode !== "fixed" && (
            <div>
              <dt>
                <FieldLabel {...detectorSettings.adaptationSpeed} />
              </dt>
              <dd>
                {adaptationSpeedLabels[c.config.adaptation_speed ?? "standard"]}
              </dd>
            </div>
          )}
          {(
            [
              ["trees", "trees"],
              ["sample_size", "sample"],
              ["output_after", "output"],
              ["seed", "seed"],
            ] as const
          ).map(([key, setting]) => (
            <div key={key}>
              <dt>
                <FieldLabel {...detectorSettings[setting]} />
              </dt>
              <dd>{exact(c.config[key])}</dd>
            </div>
          ))}
        </dl>
      </section>
    </>
  );
}

export const DetectorCardPage = observer(() => {
  const { id = "" } = useParams();
  const { detectors, session } = useStores();
  const navigate = useNavigate();
  const s = detectors.card(id);
  const c = s.card;
  const [zone, setZone] = useState("UTC");
  const [visible, setVisible] = useState(!document.hidden);
  const [knownKind, setKnownKind] = useState<"general" | "entity">("general");
  useEffect(() => {
    if (c?.kind) setKnownKind(c.kind);
  }, [c?.kind]);
  useEffect(() => {
    const visibility = () => {
      s.pause();
      setVisible(!document.hidden);
      if (!document.hidden && session.has("detectors.read")) void s.load();
    };
    if (!document.hidden && session.has("detectors.read")) void s.load();
    document.addEventListener("visibilitychange", visibility);
    return () => {
      s.pause();
      document.removeEventListener("visibilitychange", visibility);
    };
  }, [s, session]);
  useEffect(() => {
    if (
      !visible ||
      !session.has("detectors.read") ||
      s.readError ||
      s.outcome === "unknown" ||
      s.busy ||
      s.deleted
    )
      return;
    const timer = setTimeout(() => void s.load(), 3000);
    return () => clearTimeout(timer);
  }, [
    s,
    session,
    visible,
    s.readVersion,
    s.readError,
    s.outcome,
    s.busy,
    s.deleted,
  ]);
  useEffect(() => {
    if (s.deleted) {
      detectors.list.showNotice(s.success);
      void navigate(
        knownKind === "entity" ? "/detectors?kind=entity" : "/detectors",
        { replace: true },
      );
    }
  }, [s.deleted, s.success, detectors, navigate, knownKind]);
  return (
    <div className={styles.page}>
      <Link
        to={knownKind === "entity" ? "/detectors?kind=entity" : "/detectors"}
      >
        К списку детекторов
      </Link>
      <CommandFeedback store={s} />
      <div className={styles.toolbar}>
        <Button
          loading={s.lifecycle.isPending("load")}
          disabled={
            s.busy ||
            s.deleted ||
            (s.outcome === "unknown" && s.intent?.action === "delete")
          }
          onClick={() => void s.load()}
        >
          Обновить состояние
        </Button>
        <div className={styles.zoneField}>
          <FieldLabel
            label="Часовой пояс"
            help="Меняет только отображение абсолютных моментов. UTC-границы, длительность окон, прогрев и серверные запросы не изменяются."
          />
          <Select
            aria-label="Часовой пояс"
            value={zone}
            options={[
              ...new Set([
                "UTC",
                Intl.DateTimeFormat().resolvedOptions().timeZone,
                "Asia/Yekaterinburg",
                "Europe/Moscow",
              ]),
            ].map((value) => ({ value, label: value }))}
            onChange={setZone}
          />
        </div>
      </div>
      {!c ? (
        !s.deleted && s.readError === null && <LoadingOverlay />
      ) : (
        <>
          <div className={management.cardHeader}>
            <h2>
              {c.name} <Flame used={c.accelerated_used} />
            </h2>
            <DetectorActions detector={c} store={s} />
          </div>
          {c.kind === "entity" ? (
            <section
              className={management.tile}
              aria-label="Статус детектора сущностей"
            >
              <h3>Состояние детектора сущностей</h3>
              <p>
                Исполнение: {executions[c.execution_state]}. Модель:{" "}
                {models[c.model_state]}.
              </p>
              {c.entity_history && (
                <>
                  <progress
                    aria-label="Входы общей RCF"
                    className={management.progress}
                    value={Math.min(
                      c.entity_history.selected_inputs,
                      c.entity_history.required_inputs,
                    )}
                    max={Math.max(1, c.entity_history.required_inputs)}
                  />
                  <p>
                    Первоначальное обучение:{" "}
                    {c.entity_history.selected_inputs.toLocaleString("ru-RU")}{" "}
                    из{" "}
                    {c.entity_history.required_inputs.toLocaleString("ru-RU")}{" "}
                    входов. Личных норм:{" "}
                    {c.entity_history.prepared_entities.toLocaleString("ru-RU")}
                    .
                  </p>
                </>
              )}
              {c.reason && <p>{reasonText(c.reason, c.execution_state)}</p>}
              {c.last_evaluated && (
                <p>
                  Последнее оценённое окно:{" "}
                  <Time value={c.last_evaluated.end_utc} zone={zone} />.
                </p>
              )}
              <dl className={management.settings}>
                <div>
                  <dt>Окон в очереди по расписанию</dt>
                  <dd>
                    {c.backlog === null ? "Нет данных" : exact(c.backlog)}
                  </dd>
                </div>
                <div>
                  <dt>Отставание от срока закрытия</dt>
                  <dd>
                    {c.lag_seconds === null
                      ? "Нет данных"
                      : `${measurement(exact(c.lag_seconds))} с`}
                  </dd>
                </div>
              </dl>
            </section>
          ) : (
            <DetectorActivity detector={c} zone={zone} />
          )}
          {c.kind !== "entity" && session.has("detectors.read") && (
            <DetectorWorkPanel
              key={c.id}
              card={c}
              zone={zone}
              canReadFindings={session.has("findings.read")}
            />
          )}
          <div className={`${management.activity} ${management.configuration}`}>
            <section className={management.tile}>
              <h3>
                {c.kind === "entity"
                  ? "Агрегат и вход модели"
                  : "Агрегат и признаки"}
              </h3>
              <p className={management.muted}>
                {c.kind === "entity"
                  ? "Источник и длительность окон, а также координаты RCF из отклонений личных норм и времени суток. Исходные признаки показаны в плитке норм выбранной сущности."
                  : "Источник окон, их длительность и значения, которые оценивает модель."}
              </p>
              <dl className={management.settings}>
                <div>
                  <dt>Агрегат и источник</dt>
                  <dd>
                    <Link to={`/aggregates/${c.aggregate_id}`}>
                      {c.aggregate_name}
                    </Link>
                  </dd>
                  <dd>
                    {aggregateStates[c.aggregate_state]} · {c.source_name}
                  </dd>
                </div>
                <div>
                  <dt>Окна</dt>
                  <dd>
                    {c.aggregate_semantic_basis === "event_time"
                      ? "Событийное время ECS @timestamp"
                      : "Прежнее основание времени доступности"}
                  </dd>
                  <dd>Длительность {exact(c.duration_seconds)} с</dd>
                  <dd>
                    Начало сетки <Time value={c.anchor_utc} zone={zone} />
                  </dd>
                </div>
                <div className={management.features}>
                  <dt>
                    {c.kind === "entity" ? "Координаты входа RCF" : "Признаки"}
                  </dt>
                  <dd>
                    <ol>
                      {c.feature_keys.map((key, i) => (
                        <li key={key}>
                          {featureCaption(c.feature_names[i], i)}
                        </li>
                      ))}
                    </ol>
                  </dd>
                </div>
                {c.kind === "entity" && (
                  <div>
                    <dt>Группировочное поле ECS</dt>
                    <dd>{c.entity_field}</dd>
                    <dd>Часовой пояс агрегата: {c.timezone}</dd>
                  </div>
                )}
              </dl>
            </section>
            <DetectorSettings card={c} zone={zone} />
            {c.kind === "entity" && (
              <section className={management.tile}>
                <h3>Правила личной нормы</h3>
                <dl className={management.settings}>
                  <div>
                    <dt>История K</dt>
                    <dd>{c.history_k ?? "—"} пригодных точек на сущность</dd>
                  </div>
                  <div>
                    <dt>Время суток</dt>
                    <dd>
                      {c.include_time_of_day
                        ? "Синус и косинус середины окна включены"
                        : "Не используется"}
                    </dd>
                  </div>
                </dl>
              </section>
            )}
          </div>
          {c.kind === "entity" && (
            <EntityCardPanel
              card={c}
              workspace={detectors}
              zone={zone}
              refreshVersion={s.readVersion}
            />
          )}
        </>
      )}
    </div>
  );
});
