import { Alert, Button, Tooltip } from "antd";
import { FieldHelp } from "../../shared/ui/FieldHelp";
import styles from "./Detectors.module.css";
import { ApiError } from "../../app/api/client";
import { exact } from "../../app/api/aggregateJson";
import type { DetectorWindow, HistoryWarning } from "../../app/api/detectors";
import { AppRequestError } from "../../app/ui/AppRequestError";
import { displayTime } from "../../features/aggregates/time";
import { completenessMessage } from "../../features/aggregates/labels";
import { reasonText } from "../../features/detectors/labels";
import type { CommandStore } from "../../features/detectors/Workspace";
import { observer } from "mobx-react-lite";
export function FieldLabel({ label, help }: { label: string; help: string }) {
  return (
    <span className={styles.inline}>
      {label}
      <FieldHelp name={label} text={help} />
    </span>
  );
}
export function Flame({ used }: { used: boolean }) {
  return used ? (
    <Tooltip
      title="Использован ускоренный прогрев"
      color="var(--color-surface-solid)"
      styles={{
        body: {
          color: "var(--color-text)",
          border: "1px solid var(--color-border)",
        },
      }}
    >
      <span role="img" aria-label="Использован ускоренный прогрев" tabIndex={0}>
        🔥
      </span>
    </Tooltip>
  ) : null;
}
export function Time({ value, zone }: { value: string | null; zone: string }) {
  return value ? (
    <time dateTime={value}>{displayTime(value, zone)}</time>
  ) : (
    <>Нет значения</>
  );
}
export function DetectorError({
  error,
  onRetry,
}: {
  error: unknown;
  onRetry?: () => void;
}) {
  const e = error instanceof ApiError ? error : null;
  const message =
    e?.code === "detector_create_key_retired"
      ? "Созданный этой командой детектор уже удалён. Если нужна новая модель, отправьте форму заново."
      : e?.code === "aggregate_not_started"
        ? "Агрегат не запущен. Сначала запустите агрегат."
        : e?.code === "aggregate_time_semantics_retired"
          ? "Прежний расчёт остановлен. Создайте копию агрегата с событийным временем и отдельный детектор. Прежняя история и модель сохранены."
          : e?.code === "cleanup_in_progress"
            ? "История агрегата очищается. Дождитесь завершения в карточке агрегата и обновите состояние перед новым действием."
            : e?.code === "idempotency_conflict"
              ? "Ключ команды уже связан с другим действием. Обновите состояние и обратитесь к администратору."
              : e?.status === 401
                ? "Сессия завершена. Войдите снова."
                : e?.status === 403
                  ? "Нет разрешения на действие или проверка сессии не пройдена. Обновите сессию и повторите действие вручную."
                  : e?.status === 404
                    ? "Детектор или агрегат не найден. Вернитесь к списку."
                    : e?.status === 409
                      ? "Состояние изменилось. Обновите карточку перед новым действием."
                      : e?.status === 422
                        ? "Проверьте поля формы и совместимость шага с агрегатом."
                        : e?.status === 503
                          ? "Сервис временно недоступен. Обновите состояние перед ручным повтором."
                          : undefined;
  return <AppRequestError error={error} message={message} onRetry={onRetry} />;
}
export const CommandFeedback = observer(
  ({
    store,
    showSuccess = true,
    onSettled,
    onRead,
  }: {
    store: CommandStore;
    showSuccess?: boolean;
    onSettled?: () => void;
    onRead?: () => void;
  }) => (
    <>
      {showSuccess && store.success && (
        <Alert type="success" role="status" message={store.success} />
      )}
      {store.error !== null && <DetectorError error={store.error} />}
      {store.outcome === "unknown" && (
        <Alert
          type="warning"
          role="alert"
          message="Результат команды неизвестен: сервер мог принять изменение."
          description={
            <>
              <p>
                {store.intent?.action === "delete"
                  ? "Повтор удаления безопасен и относится к тому же детектору."
                  : "Исходные данные и ключ сохранены. Автоматического повтора нет."}
              </p>
              <Button
                loading={store.busy}
                onClick={() => void store.retry().then(onSettled)}
              >
                Повторить исходную команду
              </Button>
              {store.id && store.intent?.action !== "delete" && (
                <Button
                  disabled={store.busy}
                  onClick={() => void store.load().then(onRead)}
                >
                  Прочитать текущее состояние
                </Button>
              )}
            </>
          }
        />
      )}
      {store.readError !== null && (
        <DetectorError
          error={store.readError}
          onRetry={() => void store.load().then(onRead)}
        />
      )}
      {store.outcome === "confirmed" &&
        store.receipt &&
        store.readError !== null && (
          <Alert
            type="info"
            message={`Команда подтверждена. Детектор ${store.receipt.detector_id}. Повторите чтение карточки.`}
          />
        )}
    </>
  ),
);
export function WindowView({
  value,
  zone,
}: {
  value: DetectorWindow | null;
  zone: string;
}) {
  return !value ? (
    <p>Нет значения</p>
  ) : (
    <dl>
      <dt>Индекс / результат</dt>
      <dd>
        {exact(value.index)} ·{" "}
        {value.kind === "evaluated" ? "Оценено" : "Пропущено"}
        {value.late && " · Запоздалая обработка"}
      </dd>
      <dt>
        {value.time_basis === "event_time"
          ? "Событийное окно"
          : "Прежнее техническое окно"}
      </dt>
      <dd>
        <Time value={value.start_utc} zone={zone} /> —{" "}
        <Time value={value.end_utc} zone={zone} />
      </dd>
      <dt>Основание времени / происхождение</dt>
      <dd>
        {value.time_basis === "event_time"
          ? "ECS @timestamp"
          : value.time_basis === "availability_at"
            ? "Время доступности записи (прежний расчёт)"
            : "Время обработки (прежняя историческая подготовка)"}
        {" · "}
        {
          {
            initial_history: "Начальная история",
            online: "Онлайн",
            legacy: "Прежний сохранённый результат",
            empty_history_tail: "Пустой промежуток после истории",
            intentional_archive: "Пропуск при архивировании",
          }[value.origin]
        }
      </dd>
      <dt>Номинальный конец окна</dt>
      <dd>
        <Time value={value.scheduled_at} zone={zone} />
      </dd>
      <dt>Закрытие не раньше</dt>
      <dd>
        <Time value={value.close_not_before_at} zone={zone} />
      </dd>
      <dt>Расчёт агрегата: начало / конец</dt>
      <dd>
        <Time value={value.aggregation_started_at} zone={zone} /> /{" "}
        <Time value={value.aggregation_completed_at} zone={zone} />
      </dd>
      <dt>Оценка: начало / конец</dt>
      <dd>
        <Time value={value.evaluation_started_at} zone={zone} /> /{" "}
        <Time value={value.evaluation_completed_at} zone={zone} />
      </dd>
      {value.reason && (
        <>
          <dt>Причина</dt>
          <dd>
            {value.reason.code === "history_quality"
              ? value.reason.message
              : reasonText(value.reason, "history")}
          </dd>
        </>
      )}
      {value.completeness_reason && (
        <>
          <dt>Неполнота исходных событий</dt>
          <dd>
            {completenessMessage(value.completeness_reason)}.
            {value.kind === "evaluated" &&
              " При сбое сбора часть событий могла не попасть в снимок."}
          </dd>
        </>
      )}
      {!!value.zeroed_features?.length && (
        <>
          <dt>Ноль вместо отсутствующих значений</dt>
          <dd>{value.zeroed_features.join(", ")}</dd>
        </>
      )}
    </dl>
  );
}

export function WarmupWarnings({
  warnings,
  zone,
}: {
  warnings?: HistoryWarning[];
  zone: string;
}) {
  if (!warnings?.length) return null;
  const time = new Intl.DateTimeFormat("ru-RU", {
    timeZone: zone,
    dateStyle: "short",
    timeStyle: "medium",
  });
  return (
    <details>
      <summary>
        Неполные окна с пригодными значениями ·{" "}
        {warnings.length.toLocaleString("ru-RU")}
      </summary>
      <p>При сбое сбора часть событий могла не попасть в снимок.</p>
      <ul aria-label={`Окна с предупреждениями, ${zone}`}>
        {warnings.map((warning) => (
          <li key={warning.start_utc}>
            <time dateTime={warning.start_utc}>
              {time.format(new Date(warning.start_utc))}
            </time>{" "}
            —{" "}
            <time dateTime={warning.end_utc}>
              {time.format(new Date(warning.end_utc))}
            </time>
            . {warning.reasons.map(completenessMessage).join(". ")}.
          </li>
        ))}
      </ul>
    </details>
  );
}
