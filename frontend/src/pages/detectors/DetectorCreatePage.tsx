import { useEffect, useRef, useState } from "react";
import { Alert, Button, Checkbox, Collapse, Input, Radio, Select } from "antd";
import { observer } from "mobx-react-lite";
import { Link, useNavigate, useSearchParams } from "react-router-dom";
import { useStores } from "../../app/providers/StoresProvider";
import {
  adaptationModes,
  adaptationSpeeds,
  type EvaluationMode,
  type HistoryMode,
} from "../../app/api/detectors";
import { browserZone } from "../../features/aggregates/time";
import { useDraftGuard } from "../../features/aggregates/useDraftGuard";
import {
  adaptationModeLabels,
  adaptationSpeedLabels,
  detectorSettings,
} from "../../features/detectors/settings";
import { featureCaption } from "../../shared/format/measurement";
import { ConfirmationDialog } from "../../shared/ui/ConfirmationDialog";
import { FieldHelp } from "../../shared/ui/FieldHelp";
import { DetectorDateField } from "./DetectorDateField";
import { TimeOfDayDial } from "./TimeOfDayDial";
import { EntityHistoryPanel, EntityNormsPanel } from "./EntityDetectorPanels";
import {
  DetectorHistoryTimeline,
  EvaluationPreview,
} from "./DetectorHistoryTimeline";
import { CommandFeedback, DetectorError } from "./Parts";
import createStyles from "./DetectorCreate.module.css";
import styles from "./Detectors.module.css";
export const DetectorCreatePage = observer(() => {
  const { detectors, session } = useStores();
  const s = detectors.draft;
  const navigate = useNavigate();
  const [searchParams] = useSearchParams();
  const requestedKind =
    searchParams.get("kind") === "entity" ? "entity" : "general";
  const previousReceipt = useRef(s.command.receipt);
  const catalogOpen = useRef(false);
  const historyTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const [zone] = useState(browserZone);
  const [rcfOpen, setRcfOpen] = useState(false);
  const guard = useDraftGuard(s);
  useEffect(() => {
    if (session.has("detectors.write")) {
      detectors.newDraft();
    }
  }, [detectors, session, s]);
  useEffect(() => s.setKind(requestedKind), [s, requestedKind]);
  const canWrite = session.has("detectors.write");
  useEffect(() => {
    if (!canWrite || s.frozen) return;
    const timer = setTimeout(() => void s.catalog(), s.query ? 250 : 0);
    return () => {
      clearTimeout(timer);
      s.lifecycle.cancel("catalog-read");
      s.lifecycle.cancel("catalog");
    };
  }, [s, s.query, s.kind, s.frozen, canWrite]);
  const historyKey = s.historyKey;
  const frozen = s.frozen;
  useEffect(() => {
    if (!canWrite || !historyKey || frozen) return;
    const timer = setTimeout(() => {
      historyTimer.current = null;
      void s.checkHistory();
    }, 300);
    historyTimer.current = timer;
    return () => {
      clearTimeout(timer);
      historyTimer.current = null;
      s.cancelHistory();
    };
  }, [s, canWrite, historyKey, frozen]);
  useEffect(() => {
    if (s.command.receipt && s.command.receipt !== previousReceipt.current)
      navigate(`/detectors/${s.command.receipt.detector_id}`, {
        replace: true,
      });
  }, [s.command.receipt, navigate]);
  if (!session.has("detectors.write"))
    return (
      <Alert type="warning" message="Нет разрешения на создание детектора" />
    );
  const field = (
    key: "name" | "step" | "trees" | "sample" | "output" | "seed",
  ) => {
    const { label, help } = detectorSettings[key];
    const id = `detector-${key}`;
    return (
      <div className={styles.field}>
        <div className={styles.inline}>
          <label htmlFor={id}>{label}</label>
          <FieldHelp name={label} text={help} />
        </div>
        <Input
          id={id}
          inputMode={
            key === "name" ? undefined : key === "seed" ? "text" : "numeric"
          }
          value={s[key]}
          disabled={s.frozen}
          aria-invalid={!!s.errors[key]}
          aria-describedby={s.errors[key] ? `error-${key}` : undefined}
          onChange={(e) => s.change(key, e.target.value)}
        />
        {s.errors[key] && (
          <span id={`error-${key}`} role="alert" className={styles.error}>
            {s.errors[key]}
          </span>
        )}
      </div>
    );
  };
  return (
    <div className={styles.page}>
      <Link to={s.kind === "entity" ? "/detectors?kind=entity" : "/detectors"}>
        К списку детекторов
      </Link>
      <h2>
        {s.kind === "entity"
          ? "Создание детектора сущностей"
          : "Создание детектора"}
      </h2>
      <CommandFeedback store={s.command} />
      <form
        className={`${createStyles.form} ${styles.page}`}
        onSubmit={(e) => {
          e.preventDefault();
          void s.submit();
          if (
            s.errors.trees ||
            s.errors.sample ||
            s.errors.output ||
            s.errors.seed
          )
            setRcfOpen(true);
        }}
      >
        <section
          className={createStyles.tile}
          aria-labelledby="detector-general"
        >
          <h3 id="detector-general">Общие настройки</h3>
          <p className={createStyles.note}>
            Назовите детектор и выберите агрегат, окна которого он будет
            оценивать.{" "}
            {s.kind === "entity" &&
              "Одна общая модель оценивает личные отклонения встреченных сущностей."}
          </p>
          <div className={styles.formFields}>
            {field("name")}
            <div className={styles.field}>
              <div className={styles.inline}>
                <label htmlFor="detector-aggregate">
                  {detectorSettings.aggregate.label}
                </label>
                <FieldHelp
                  name={detectorSettings.aggregate.label}
                  text={detectorSettings.aggregate.help}
                />
              </div>
              <Select
                id="detector-aggregate"
                aria-label={detectorSettings.aggregate.label}
                virtual={false}
                classNames={{ popup: { root: styles.catalogPopup } }}
                showSearch
                filterOption={false}
                searchValue={s.query}
                onOpenChange={(open) => {
                  catalogOpen.current = open;
                }}
                onSearch={(value) => {
                  // Select emits an empty search when its popup closes. Only a
                  // user's clear while open should replace the requested query.
                  if (value || catalogOpen.current) s.search(value);
                }}
                loading={
                  !s.frozen &&
                  (s.lifecycle.isPending("catalog") ||
                    s.catalogQuery !== s.query)
                }
                disabled={s.frozen}
                value={s.aggregateId || undefined}
                placeholder="Выберите сохранённый агрегат"
                options={s.aggregates
                  .filter((a) => a.state === "active")
                  .map((a) => ({
                    value: a.id,
                    title: a.name,
                    label: `${a.name} — ${a.source_name}`,
                    sourceName: a.source_name,
                    disabled:
                      a.execution_mode !== "current" ||
                      a.paused ||
                      !!a.active_cleanup_id,
                    unavailable:
                      a.execution_mode === "retired"
                        ? "Прежний расчёт остановлен — создайте копию"
                        : a.paused
                          ? "Агрегат на паузе"
                          : a.active_cleanup_id
                            ? "Идёт очистка истории"
                            : "",
                  }))}
                labelRender={(option) =>
                  s.selected?.id === option.value
                    ? s.selected.name
                    : option.label
                }
                optionRender={(option) => (
                  <div className={styles.cell}>
                    <span>{option.data.title}</span>
                    <small>Источник: {option.data.sourceName}</small>
                    {option.data.unavailable && (
                      <small>{option.data.unavailable}</small>
                    )}
                  </div>
                )}
                onChange={(v) => {
                  s.change("aggregateId", v);
                  s.search("");
                }}
                notFoundContent={
                  s.lifecycle.isPending("catalog") || s.catalogQuery !== s.query
                    ? "Поиск…"
                    : s.catalogError
                      ? "Поиск недоступен. Повторите запрос."
                      : "Активных агрегатов не найдено"
                }
                aria-invalid={!!s.errors.aggregateId}
                aria-describedby={
                  s.errors.aggregateId ? "detector-aggregate-error" : undefined
                }
              />
              {s.errors.aggregateId && (
                <span
                  id="detector-aggregate-error"
                  role="alert"
                  className={styles.error}
                >
                  {s.errors.aggregateId}
                </span>
              )}
            </div>
          </div>
          {s.catalogError !== null && (
            <DetectorError
              error={s.catalogError}
              onRetry={() => void s.catalog()}
            />
          )}
          {s.total > 10 && (
            <p className={styles.hint}>
              Найдено {s.total}. Показаны первые 10 — уточните имя в поле
              агрегата.
            </p>
          )}
          {!s.selected && (
            <p className={createStyles.note}>
              Если подходящего агрегата нет, откройте раздел{" "}
              <Link
                to={
                  s.kind === "entity"
                    ? "/aggregates?kind=entity"
                    : "/aggregates"
                }
              >
                «Агрегаты»
              </Link>
              .
            </p>
          )}
          {s.selected && (
            <section
              className={createStyles.note}
              aria-label="Выбранный агрегат"
            >
              <p>
                <strong>{s.selected.name}</strong> · источник{" "}
                {s.selected.source_name} · окно {s.selected.duration_seconds} с.
                {Array.isArray(s.selected.aggregate_rule?.features) &&
                  ` Признаки — ${s.selected.aggregate_rule.features
                    .map((feature, i) =>
                      typeof feature === "object" &&
                      feature !== null &&
                      "name" in feature
                        ? featureCaption(String(feature.name), i)
                        : featureCaption(null, i),
                    )
                    .join(", ")}.`}
              </p>
            </section>
          )}
        </section>
        {s.kind === "entity" && (
          <section
            className={createStyles.tile}
            aria-labelledby="detector-entity-norms"
          >
            <h3 id="detector-entity-norms">Нормы для сущностей</h3>
            <p className={createStyles.note}>
              Каждая сущность набирает собственную историю. На точке K
              фиксируется начальная норма; следующий пригодный вход может
              попасть в общую RCF. Текущая норма использует только
              предшествующие точки.
            </p>
            <div className={styles.formFields}>
              <div className={styles.field}>
                <div className={styles.inline}>
                  <label htmlFor="detector-history-k">
                    {detectorSettings.historyK.label}
                  </label>
                  <FieldHelp
                    name={detectorSettings.historyK.label}
                    text={detectorSettings.historyK.help}
                  />
                </div>
                <Input
                  id="detector-history-k"
                  inputMode="numeric"
                  value={s.historyK}
                  disabled={s.frozen}
                  aria-invalid={!!s.errors.historyK}
                  aria-describedby={
                    s.errors.historyK ? "detector-history-k-error" : undefined
                  }
                  onChange={(event) => s.change("historyK", event.target.value)}
                />
                {s.errors.historyK && (
                  <span
                    id="detector-history-k-error"
                    role="alert"
                    className={styles.error}
                  >
                    {s.errors.historyK}
                  </span>
                )}
              </div>
              <div className={styles.field}>
                <div className={styles.inline}>
                  <Checkbox
                    checked={s.includeTimeOfDay}
                    disabled={
                      s.frozen ||
                      !s.selected ||
                      s.selected.duration_seconds >= 21600
                    }
                    onChange={(event) => s.setTimeOfDay(event.target.checked)}
                  >
                    {detectorSettings.timeOfDay.label}
                  </Checkbox>
                  <FieldHelp
                    name={detectorSettings.timeOfDay.label}
                    text={detectorSettings.timeOfDay.help}
                  />
                </div>
                {s.selected && s.selected.duration_seconds >= 21600 && (
                  <span className={styles.hint}>
                    Доступно только при окне короче шести часов.
                  </span>
                )}
                {s.errors.includeTimeOfDay && (
                  <span role="alert" className={styles.error}>
                    {s.errors.includeTimeOfDay}
                  </span>
                )}
              </div>
            </div>
            {s.includeTimeOfDay &&
              s.selected &&
              s.selected.duration_seconds < 21600 && (
                <TimeOfDayDial durationSeconds={s.selected.duration_seconds} />
              )}
            <EntityNormsPanel
              entity={
                s.currentHistory?.entity_history?.page.items.find(
                  (item) => item.entity_key === s.selectedEntityKey,
                ) ?? null
              }
              includeTimeOfDay={s.includeTimeOfDay}
              mode="preview"
              zone={zone}
            />
          </section>
        )}
        <section
          className={createStyles.tile}
          aria-labelledby="detector-history"
        >
          <h3 id="detector-history">История для прогрева</h3>
          <p className={createStyles.note}>
            {s.kind === "entity"
              ? "Проверьте две фазы в одном периоде: «Изучение поведения» для личных норм и «Обучение на поведении» для общей RCF."
              : "Проверьте, хватит ли сохранённых окон и подходят ли их значения для обучения."}
          </p>
          <div className={styles.inline}>
            <span id="detector-period">Период обучения</span>
            <FieldHelp
              name="Период обучения"
              text="Выбор периода определяет, какие примеры модель увидит при начальном обучении. По умолчанию сервер берёт недавнюю историю. Вручную можно указать более ранний период, если рассчитанные точки этого участка ещё сохранены."
            />
          </div>
          <Radio.Group
            className={createStyles.modeOptions}
            aria-labelledby="detector-period"
            value={s.historyMode}
            disabled={s.frozen}
            onChange={(event) =>
              s.selectHistory(event.target.value as HistoryMode)
            }
          >
            <Radio value="automatic">Подобрать автоматически</Radio>
            <Radio value="manual">Выбрать период</Radio>
          </Radio.Group>
          {s.historyMode === "manual" && (
            <div className={styles.formFields}>
              <DetectorDateField
                field="detector-history-start"
                label="Начало периода прогрева"
                help="Окна, начавшиеся до этого момента, исключаются из начального обучения. Значение задаётся вручную."
                value={s.historyStart}
                onChange={(value) => s.change("historyStart", value)}
                error={s.errors.historyStart}
                zone={zone}
                disabled={s.frozen}
              />
              <DetectorDateField
                field="detector-history-end"
                label="Конец периода прогрева"
                help="Окна, закончившиеся позже этой границы, исключаются из начального обучения. Значение задаётся вручную."
                value={s.historyEnd}
                onChange={(value) => s.change("historyEnd", value)}
                error={s.errors.historyEnd}
                zone={zone}
                disabled={s.frozen}
              />
            </div>
          )}
          {(
            (s.kind === "entity"
              ? ["allowWarmupGaps"]
              : [
                  "includeEmptyWindows",
                  "allowEmptyIncomplete",
                  "allowWarmupGaps",
                ]) as Array<
              "includeEmptyWindows" | "allowEmptyIncomplete" | "allowWarmupGaps"
            >
          )
            .filter(
              (key) => key !== "allowEmptyIncomplete" || s.includeEmptyWindows,
            )
            .map((key) => (
              <div key={key} className={styles.inline}>
                <Checkbox
                  checked={s[key]}
                  disabled={s.frozen}
                  onChange={(event) =>
                    s.setHistoryOption(key, event.target.checked)
                  }
                >
                  {detectorSettings[key].label}
                </Checkbox>
                <FieldHelp
                  name={detectorSettings[key].label}
                  text={detectorSettings[key].help}
                />
              </div>
            ))}
          <DetectorHistoryTimeline
            draft={s}
            zone={zone}
            onCheck={() => {
              if (historyTimer.current !== null) {
                clearTimeout(historyTimer.current);
                historyTimer.current = null;
              }
              void s.checkHistory();
            }}
          />
          {s.kind === "entity" && <EntityHistoryPanel draft={s} zone={zone} />}
          <EvaluationPreview draft={s} zone={zone} />
        </section>
        <div
          className={createStyles.settings}
          role="region"
          aria-label="Настройки прогрева и модели"
          tabIndex={0}
        >
          <div className={createStyles.settingsTiles}>
            <section
              className={createStyles.tile}
              aria-labelledby="detector-training"
            >
              <h3 id="detector-training">Прогрев</h3>
              <p className={createStyles.note}>
                Выберите, обучать модель на последовательных или перекрывающихся
                окнах.
              </p>
              <div className={styles.inline}>
                <Checkbox
                  checked={s.accelerated}
                  disabled={s.frozen}
                  onChange={(event) => s.mode(event.target.checked)}
                >
                  {detectorSettings.accelerated.label}
                </Checkbox>
                <FieldHelp
                  name={detectorSettings.accelerated.label}
                  text={detectorSettings.accelerated.help}
                />
              </div>
              {s.accelerated && field("step")}
            </section>
            <section
              className={createStyles.tile}
              aria-labelledby="detector-evaluation"
            >
              <h3 id="detector-evaluation">Начало оценок</h3>
              <p className={createStyles.note}>
                Выберите первое окно поиска аномалий. Момент внутри окна
                округляется вперёд к началу следующего.
              </p>
              <Radio.Group
                className={createStyles.modeOptions}
                aria-labelledby="detector-evaluation"
                value={s.evaluationMode}
                disabled={s.frozen}
                onChange={(event) =>
                  s.selectEvaluation(event.target.value as EvaluationMode)
                }
              >
                <span className={createStyles.radioOption}>
                  <Radio value="after_warmup">С конца истории прогрева</Radio>
                  <FieldHelp
                    name="С конца истории прогрева"
                    text="Оценки начнутся с первого окна после фактически использованной истории. Это вариант по умолчанию."
                  />
                </span>
                <span className={createStyles.radioOption}>
                  <Radio value="now">Сейчас</Radio>
                  <FieldHelp
                    name="Сейчас"
                    text="Граница определяется по серверному времени принятия команды первого запуска."
                  />
                </span>
                <span className={createStyles.radioOption}>
                  <Radio value="custom">С выбранной даты и времени</Radio>
                  <FieldHelp
                    name="С выбранной даты и времени"
                    text="Укажите момент между фактическим концом прогрева и текущим временем."
                  />
                </span>
              </Radio.Group>
              {s.evaluationMode === "custom" && (
                <DetectorDateField
                  field="detector-evaluation-start"
                  label="Дата и время начала оценок"
                  help="Окна до выбранного момента оцениваться не будут. Допустимо время от конца фактического прогрева до текущего момента включительно."
                  value={s.evaluationStart}
                  onChange={(value) => s.change("evaluationStart", value)}
                  error={s.errors.evaluationStart}
                  zone={zone}
                  disabled={s.frozen}
                />
              )}
              <p className={createStyles.note}>
                Окна, использованные для прогрева, не создают находок. В
                рассчитанном архиве после прогрева находки возможны.
              </p>
            </section>
          </div>
          <section
            className={createStyles.tile}
            aria-labelledby="detector-adaptation"
          >
            <h3 id="detector-adaptation">
              {detectorSettings.adaptation.label}
            </h3>
            <p className={createStyles.note}>
              {detectorSettings.adaptation.help}
            </p>
            <Radio.Group
              aria-labelledby="detector-adaptation"
              className={createStyles.modeOptions}
              value={s.adaptationMode}
              disabled={s.frozen}
              onChange={(event) => s.selectAdaptationMode(event.target.value)}
            >
              {adaptationModes.map((mode) => (
                <Radio key={mode} value={mode}>
                  {adaptationModeLabels[mode]}
                </Radio>
              ))}
            </Radio.Group>
            {s.adaptationMode === "adaptive" && (
              <div
                className={createStyles.adaptationSpeed}
                role="group"
                aria-labelledby="detector-adaptation-speed"
              >
                <div className={createStyles.helpLabel}>
                  <span id="detector-adaptation-speed">
                    {detectorSettings.adaptationSpeed.label}
                  </span>
                  <FieldHelp
                    name={detectorSettings.adaptationSpeed.label}
                    text={detectorSettings.adaptationSpeed.help}
                  />
                </div>
                <Radio.Group
                  className={createStyles.modeOptions}
                  value={s.adaptationSpeed}
                  disabled={s.frozen}
                  onChange={(event) =>
                    s.selectAdaptationSpeed(event.target.value)
                  }
                >
                  {adaptationSpeeds.map((speed) => (
                    <Radio key={speed} value={speed}>
                      {adaptationSpeedLabels[speed]}
                    </Radio>
                  ))}
                </Radio.Group>
              </div>
            )}
          </section>
          <Collapse
            className={`${createStyles.modelSettings} ${createStyles.tile}`}
            activeKey={rcfOpen ? ["rcf"] : []}
            onChange={(keys) => setRcfOpen(keys.includes("rcf"))}
            items={[
              {
                key: "rcf",
                label: (
                  <div>
                    <span>Дополнительные настройки RCF</span>
                    <span className={createStyles.rcfSummary}>
                      Настройте память модели, чувствительность и
                      воспроизводимость расчёта.
                    </span>
                  </div>
                ),
                children: (
                  <div className={styles.formFields}>
                    {field("trees")}
                    {field("sample")}
                    {field("output")}
                    {field("seed")}
                  </div>
                ),
              },
            ]}
          />
        </div>
        <div className={createStyles.buttons}>
          <Button
            type="primary"
            htmlType="submit"
            loading={s.command.busy}
            disabled={s.frozen}
          >
            Создать без запуска
          </Button>
          <span className={createStyles.note}>
            Для запуска потребуется отдельная команда.
          </span>
        </div>
      </form>
      <ConfirmationDialog
        open={!!guard.leaving}
        title="Покинуть форму?"
        message="Несекретный черновик сохранится в текущей сессии. Незавершённая команда останется доступна для явного разрешения."
        confirmText="Перейти"
        onCancel={guard.cancelLeave}
        onConfirm={guard.confirmLeave}
      />
    </div>
  );
});
