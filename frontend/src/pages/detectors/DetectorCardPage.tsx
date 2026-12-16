import { useEffect, useState } from "react";
import { Button, Select } from "antd";
import { observer } from "mobx-react-lite";
import { Link, useNavigate, useParams } from "react-router-dom";
import { useStores } from "../../app/providers/StoresProvider";
import { exact } from "../../app/api/aggregateJson";
import type { DetectorCard } from "../../app/api/detectors";
import { aggregateStates } from "../../features/detectors/labels";
import { featureCaption } from "../../shared/format/measurement";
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
      void navigate("/detectors", { replace: true });
    }
  }, [s.deleted, s.success, detectors, navigate]);
  return (
    <div className={styles.page}>
      <Link to={"/detectors"}>К списку детекторов</Link>
      <CommandFeedback store={s} />
      <section aria-label="Действия детектора" className={management.tile}>
        <div className={management.cardHeader}>
          {c && (
            <h2>
              {c.name} <Flame used={c.accelerated_used} />
            </h2>
          )}
          <div className={styles.toolbar}>
            {c && <DetectorActions detector={c} store={s} />}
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
        </div>
      </section>
      {!c ? (
        !s.deleted && s.readError === null && <LoadingOverlay />
      ) : (
        <>
          <DetectorActivity detector={c} zone={zone} />
          {session.has("detectors.read") && (
            <DetectorWorkPanel
              key={c.id}
              card={c}
              zone={zone}
              canReadFindings={session.has("findings.read")}
            />
          )}
          {c.kind === "entity" && (
            <EntityCardPanel
              key={c.id}
              card={c}
              workspace={detectors}
              zone={zone}
              refreshVersion={s.readVersion}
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
          </div>
        </>
      )}
    </div>
  );
});
