import { ColumnLabel } from "./ColumnLabel";
import { compareValues } from "../../features/findings/numbers";
import { Button, Popover, Spin, Table } from "antd";
import type {
  FindingCard,
  FindingFeature,
  FindingStatistics,
} from "../../app/api/findings";
import { AppRequestError } from "../../app/ui/AppRequestError";
import { measurement } from "../../shared/format/measurement";
import { exactLocalTime } from "../../shared/time/utc";
import tableStyles from "../../shared/ui/WorkspaceTable.module.css";
import { Histogram } from "./Histogram";
import styles from "./Findings.module.css";

export function Activity({
  finding,
  allowed,
  read,
}: {
  finding: FindingCard;
  allowed: boolean;
  read: {
    data?: FindingStatistics;
    loading: boolean;
    error?: unknown;
    retry: () => void;
  };
}) {
  const stats = read.data;
  const unavailable = !allowed
    ? "Нет права на чтение событий."
    : !finding.event_range
      ? "Точный диапазон событий отсутствует."
      : stats?.status === "unavailable"
        ? "Участники расчёта недоступны или их состав нельзя подтвердить."
        : null;
  return (
    <>
      <section className={styles.tile}>
        <h3>
          <ColumnLabel
            name="Динамика активности"
            help="Число подтверждённых участников расчёта внутри окна этой находки по времени события (ECS @timestamp). Поздние записи исключены. Для сущностной находки учтена только выбранная сущность."
          />
        </h3>
        {read.loading && <Spin aria-label="Загрузка событий окна" />}
        {!!read.error && (
          <AppRequestError error={read.error} onRetry={read.retry} />
        )}
        {stats?.deleted && (
          <p>
            В диапазоне источника удалялись события. Это могло затронуть другие
            записи.
          </p>
        )}
        {stats?.status === "complete" && (
          <small>Состав подтверждён полностью · {stats.count}</small>
        )}
        {unavailable && <p>{unavailable}</p>}
        {stats?.status === "partial" && (
          <p role="status">
            Видна часть событий. Пустые интервалы могут содержать недоступные
            записи.
          </p>
        )}
        {!!stats?.counts.length &&
          finding.window_start &&
          finding.window_end && (
            <>
              <Histogram
                counts={stats.counts}
                from={finding.window_start}
                to={finding.window_end}
                partial={stats.status === "partial"}
              />
            </>
          )}
      </section>
      <section className={styles.tile}>
        <h3>Общая статистика</h3>
        <p>По снимку · {finding.event_count ?? "число событий неизвестно"}</p>
        {stats?.count != null ? (
          <>
            <p>
              {stats.status === "partial" ? "Только доступная часть · " : ""}
              Подтверждено {stats.count} · {measurement(stats.per_minute)}{" "}
              событий/мин
            </p>
            <ul>
              {stats.frequent.map(({ field, value, count }) => (
                <li key={JSON.stringify([field, value])}>
                  <strong>{field}</strong> · {value} × {count}
                </li>
              ))}
            </ul>
          </>
        ) : (
          <p>Интенсивность и частоты значений недоступны.</p>
        )}
      </section>
    </>
  );
}

function Clock({ finding: f }: { finding: FindingCard }) {
  if (!f.midpoint_utc || !f.timezone || !f.window_start || !f.window_end)
    return null;
  const format = new Intl.DateTimeFormat("ru-RU", {
    timeZone: f.timezone,
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hourCycle: "h23",
  });
  const angle = (s: string) => {
    const [h, m, sec] = format.format(new Date(s)).split(":").map(Number);
    return h * 15 + m / 4 + sec / 240;
  };
  const start = angle(f.window_start),
    end = angle(f.window_end);
  const arc =
    Date.parse(f.window_end) - Date.parse(f.window_start) >= 86400000
      ? 360
      : (end - start + 360) % 360;
  return (
    <figure>
      <div
        className={styles.clock}
        style={{
          background: `conic-gradient(from ${start}deg,#d48f27 ${Math.max(0.5, arc)}deg,var(--color-border) 0)`,
        }}
      >
        <span style={{ transform: `rotate(${angle(f.midpoint_utc)}deg)` }} />
      </div>
      <figcaption>
        Сутки с 00 сверху · {f.timezone} ·{" "}
        {format.format(new Date(f.window_start))} —{" "}
        {format.format(new Date(f.window_end))}. Стрелка отмечает середину{" "}
        {format.format(new Date(f.midpoint_utc))}.
      </figcaption>
    </figure>
  );
}

export function FeatureWeight({ feature }: { feature: FindingFeature }) {
  if (
    feature.attribution === null &&
    feature.attribution_reason === "rcf_small_negative_sum"
  )
    return (
      <span className={styles.missingWeight}>
        Вклад недоступен
        <small>RCF вернула малую отрицательную сумму компонентов.</small>
      </span>
    );
  return <>{measurement(feature.attribution)}</>;
}

export function PersonalComparison({ finding }: { finding: FindingCard }) {
  const norms = [finding.initial_norm, finding.current_norm_before];
  const titles = ["Ожидаемое по начальной норме", "Ожидаемое по текущей норме"];
  const inputs = new Map(finding.features.map((row) => [row.key, row]));
  const coordinates = (["initial", "current"] as const).map((role, i) => {
    const input = (row: FindingFeature) =>
      inputs.get(`entity:${role}:${row.key}`);
    return {
      title: i ? "Текущая норма до оценки" : "Начальная норма",
      key: role,
      children: (["actual", "expected", "attribution"] as const).map(
        (field) => ({
          title: {
            actual: "Факт",
            expected: "Ожидаемое",
            attribution: "Вклад",
          }[field],
          key: role + field,
          sorter: (a: FindingFeature, b: FindingFeature) =>
            compareValues(input(a)?.[field], input(b)?.[field]),
          render: (_: unknown, row: FindingFeature) => {
            const value = input(row);
            if (field === "attribution" && value)
              return <FeatureWeight feature={value} />;
            if (value?.[field] == null)
              return field === "expected"
                ? "Ориентир не сохранён"
                : "Нет данных";
            if (field !== "expected") return measurement(value[field]);
            return (
              <>
                {measurement(value.expected)}
                <small className={styles.origin}>
                  {value.expected_origin === "aws_rcf"
                    ? "AWS RCF"
                    : value.expected_origin === "preceding_median"
                      ? "Медиана"
                      : "Источник неизвестен"}
                </small>
              </>
            );
          },
        }),
      ),
    };
  });
  const positions = new Map(
    finding.original_features?.map((row, i) => [row.key, i]),
  );
  return (
    <>
      <h4>Личные нормы и исходные признаки</h4>
      {norms.map((norm, i) => (
        <p key={i}>
          {titles[i]} ·{" "}
          {norm
            ? exactLocalTime(norm.period_start_utc) +
              " — " +
              exactLocalTime(norm.period_end_utc)
            : "история не сохранена"}
        </p>
      ))}
      <Table<FindingFeature>
        rowKey="key"
        className={tableStyles.table}
        pagination={false}
        scroll={{ x: 600 }}
        dataSource={finding.original_features}
        columns={[
          {
            title: "Признак",
            dataIndex: "name",
            sorter: (a, b) => a.name.localeCompare(b.name),
          },
          {
            title: "Факт",
            dataIndex: "actual",
            render: measurement,
            sorter: (a, b) => compareValues(a.actual, b.actual),
          },
          ...norms.map((norm, i) => ({
            title: titles[i],
            key: titles[i],
            sorter: (a: FindingFeature, b: FindingFeature) =>
              compareValues(
                norm?.median[positions.get(a.key)!],
                norm?.median[positions.get(b.key)!],
              ),
            render: (_: unknown, row: FindingFeature) => {
              if (!norm) return "Недоступна";
              const j = positions.get(row.key)!;
              return (
                <>
                  {measurement(norm.median[j])}{" "}
                  <Popover
                    trigger="click"
                    title={row.name}
                    content={
                      <div>
                        <div>Медиана · {measurement(norm.median[j])}</div>
                        <div>MAD · {measurement(norm.mad[j])}</div>
                        <div>Масштаб · {measurement(norm.scale[j])}</div>
                      </div>
                    }
                  >
                    <Button
                      type="text"
                      aria-label={titles[i] + " · " + row.name}
                    >
                      ⋮
                    </Button>
                  </Popover>
                </>
              );
            },
          })),
        ]}
      />
      {finding.features.some((f) => f.key.startsWith("entity:time:")) && (
        <>
          <h4>Время суток</h4>
          <Clock finding={finding} />
          {finding.features
            .filter((f) => f.key.startsWith("entity:time:"))
            .map((f) => (
              <p key={f.key}>
                {f.name} · факт {measurement(f.actual)} · ожидаемое{" "}
                {measurement(f.expected)} ·{" "}
                {f.attribution === null ? (
                  <FeatureWeight feature={f} />
                ) : (
                  <>вклад {measurement(f.attribution)}</>
                )}
              </p>
            ))}
        </>
      )}
      <h4>Отклонения от личных норм</h4>
      <p>
        Из одного измерения модель получает два факта — отклонения от начальной
        и текущей норм. Каждое сравнивается со своим ориентиром. Медиана
        описывает личную норму в исходных единицах. Текущая норма взята до
        оценки. Отклонение равно разности факта и медианы, делённой на масштаб.
        Ориентиры даны в координатах модели. AWS RCF рассчитывает их по модели,
        медиана — по предшествующим входам. Исходные единицы признака приведены
        выше.
      </p>
      {!!finding.original_features?.length && (
        <Table<FindingFeature>
          rowKey="key"
          className={tableStyles.table}
          pagination={false}
          scroll={{ x: 790 }}
          dataSource={finding.original_features}
          columns={[
            {
              title: "Признак",
              dataIndex: "name",
              sorter: (a, b) => a.name.localeCompare(b.name),
            },
            ...coordinates,
          ]}
        />
      )}
    </>
  );
}
