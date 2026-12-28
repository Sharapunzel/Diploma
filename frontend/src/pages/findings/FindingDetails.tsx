import {
  compareValues,
  contributionShares,
} from "../../features/findings/numbers";
import { entityValue } from "../../shared/format/entityValue";
import { useCallback, useMemo, useState } from "react";
import { FindingsApi } from "../../app/api/findings";
import { useStores } from "../../app/providers/StoresProvider";
import { useRead } from "../../shared/hooks/useRead";
import { Activity, FeatureWeight, PersonalComparison } from "./Investigation";
import { ArrowRightOutlined } from "@ant-design/icons";
import { Button, Modal, Spin, Table, Tag } from "antd";
import { Link } from "react-router-dom";
import type {
  FindingCard,
  FindingFeature,
  FindingRow,
} from "../../app/api/findings";
import { AppRequestError } from "../../app/ui/AppRequestError";
import { findingEventsPath } from "../../features/events/findingLink";
import { timeBasisHelp, timeBasisLabel } from "../../features/findings/labels";
import {
  featureCaption,
  measurement,
  percent,
} from "../../shared/format/measurement";
import { displayZone, exactLocalTime } from "../../shared/time/utc";
import tableStyles from "../../shared/ui/WorkspaceTable.module.css";
import { ColumnLabel } from "./ColumnLabel";
import styles from "./Findings.module.css";

export function FindingFlags({ finding }: { finding: FindingRow }) {
  if (!finding.late && !finding.accelerated_used) return null;
  return (
    <div className={styles.flags}>
      {finding.late && <Tag>Запоздалая оценка</Tag>}
      {finding.accelerated_used && (
        <Tag>
          <span aria-hidden="true">🔥</span> Использован ускоренный прогрев
        </Tag>
      )}
    </div>
  );
}

function Attribution({ features }: { features: FindingFeature[] }) {
  const [open, setOpen] = useState(false);
  if (
    !features.length ||
    features.some((feature) => feature.attribution === null)
  )
    return <p>В снимке нет полного набора вкладов RCF.</p>;
  const sorted = features
    .map((feature, index) => ({
      ...feature,
      name: featureCaption(feature.name, index),
    }))
    .sort((a, b) => b.attribution! - a.attribution!);
  const shares = contributionShares(sorted.map((f) => f.attribution!));
  const nonzero = features.some((f) => f.attribution! > 0);
  let accumulated = 0;
  const entries = sorted.map((feature, index) => {
    const { share, significant } = shares[index];
    const start = accumulated;
    accumulated += share;
    const caption = feature.name;
    const role = feature.key.startsWith("entity:current:")
      ? "текущая"
      : feature.key.startsWith("entity:initial:")
        ? "начальная"
        : feature.key.startsWith("entity:time:")
          ? "время суток"
          : "";
    return {
      ...feature,
      name:
        role && !caption.toLowerCase().includes(role)
          ? caption + " · " + role
          : caption,
      significant,
      share,
      start,
      end: accumulated,
      color: `hsl(${(211 + index * 137.508) % 360} 65% ${index % 2 ? 44 : 56}%)`,
    };
  });
  const segments = entries
    .filter(({ share }) => share > 0)
    .map(({ color, start, end }) => `${color} ${start * 100}% ${end * 100}%`);
  const background =
    segments.length === 1
      ? entries.find(({ share }) => share > 0)!.color
      : `conic-gradient(${segments.join(", ")})`;
  return (
    <div className={styles.attribution}>
      {nonzero ? (
        <div className={styles.pie} style={{ background }} aria-hidden="true" />
      ) : (
        <p>Все сохранённые вклады равны нулю.</p>
      )}
      <div>
        {nonzero && entries.some((item) => item.significant) && (
          <ul
            className={styles.legend}
            aria-label="Доли вкладов признаков"
            tabIndex={0}
          >
            {entries
              .filter((item) => item.significant)
              .map(({ key, name, color, share }) => (
                <li key={key}>
                  <span
                    className={styles.swatch}
                    style={{ background: color }}
                    aria-hidden="true"
                  />
                  <span>{name}</span>
                  <strong>{percent.format(share)}</strong>
                </li>
              ))}
          </ul>
        )}
        {nonzero && !entries.some((item) => item.significant) && (
          <p>Долей больше 5% нет.</p>
        )}
        <Button onClick={() => setOpen(true)}>Подробнее</Button>
        <Modal
          open={open}
          title="Все вклады признаков"
          onCancel={() => setOpen(false)}
          footer={
            <Button onClick={() => setOpen(false)}>Закрыть список</Button>
          }
        >
          <ul className={styles.fullLegend}>
            {entries.map((item) => (
              <li key={item.key}>
                <span
                  className={styles.swatch}
                  style={{ background: item.color }}
                />
                <span>{item.name}</span>
                <strong>
                  {nonzero ? percent.format(item.share) : "Нет доли"}
                </strong>
                <span>Вклад · {measurement(item.attribution)}</span>
              </li>
            ))}
          </ul>
        </Modal>
      </div>
    </div>
  );
}

function RangeLink({ finding }: { finding: FindingCard }) {
  const { source_id: sourceId, event_range: range } = finding;
  if (!sourceId || !range) {
    const explanation = {
      empty_window: "В сохранённом окне не было событий.",
      unavailable: "В снимке отсутствует источник или точный диапазон событий.",
      unrepresentable:
        "Верхняя граница диапазона выходит за пределы поддерживаемых дат.",
    };
    return <p>{explanation[finding.event_range_reason ?? "unavailable"]}</p>;
  }
  return (
    <>
      <p>
        Поиск покажет, что происходило в этом источнике в диапазоне находки по
        времени события (ECS @timestamp). В «Событиях» можно добавить фильтры.
      </p>
      <p>
        {exactLocalTime(range.timestamp_from)} —{" "}
        {exactLocalTime(range.timestamp_to)} (до, исключительно)
      </p>
      <Link
        className={styles.eventLink}
        to={findingEventsPath({
          sourceId,
          findingId: finding.id,
          from: range.timestamp_from,
          to: range.timestamp_to,
        })}
      >
        Перейти к событиям
      </Link>
    </>
  );
}

function Details({ finding }: { finding: FindingCard }) {
  const { api, session } = useStores();
  const allowed = session.has("events.read");
  const client = useMemo(() => new FindingsApi(api), [api]);
  const load = useCallback(
    (signal: AbortSignal) => client.statistics(finding.id, signal),
    [client, finding.id],
  );
  const read = useRead(allowed && finding.event_range ? load : null);
  const entity = finding.kind === "entity";
  const expected =
    finding.expected_origin === "aws_rcf"
      ? "Ожидаемые значения — ориентир по оценке AWS RCF."
      : finding.expected_origin === "preceding_median"
        ? "Ожидаемые значения — ориентир по медиане предшествующих входов."
        : "Происхождение ожидаемых значений отсутствует в снимке.";
  const flow = [
    ["Источник", finding.source_name ?? "Нет данных"],
    ["Агрегат", finding.aggregate_name ?? "Нет данных"],
    ["Детектор", finding.detector_name || "Имя не сохранено"],
  ];
  const information = [
    ["Начало окна", exactLocalTime(finding.window_start)],
    ["Конец окна", exactLocalTime(finding.window_end)],
    ["Расчёт начат", exactLocalTime(finding.aggregation_started_at)],
    ["Расчёт завершён", exactLocalTime(finding.aggregation_completed_at)],
    ["Оценка начата", exactLocalTime(finding.evaluation_started_at)],
    ["Оценка завершена", exactLocalTime(finding.evaluation_completed_at)],
  ];
  return (
    <div className={styles.details}>
      <h3>Общая информация</h3>
      {entity && (
        <p>
          Сущность · {finding.entity_field} ={" "}
          <strong>{entityValue(finding.entity_value_json ?? "")}</strong> (
          {finding.entity_value_type})
        </p>
      )}
      <div className={styles.overview}>
        <div className={styles.metrics}>
          <section className={styles.tile}>
            <h3>Степень аномальности</h3>
            <p className={styles.description}>
              Насколько сильно окно отклонилось по шкале RCF от 0 до 1.
            </p>
            <strong>{measurement(finding.grade)}</strong>
          </section>
          <section className={styles.tile}>
            <h3>Уверенность оценки</h3>
            <p className={styles.description}>
              Насколько данных было достаточно для оценки модели по шкале от 0
              до 1.
            </p>
            <strong>{measurement(finding.confidence)}</strong>
          </section>
        </div>
        <FindingFlags finding={finding} />
      </div>
      <p>
        Оба показателя описывают работу модели. Они не измеряют опасность и не
        доказывают атаку.
      </p>
      <section className={styles.tile}>
        <h3>Как получена находка · {displayZone}</h3>
        <p className={styles.description}>
          Источник поставляет события, агрегат рассчитывает признаки окна,
          детектор оценивает их на аномальность.
        </p>
        <ol
          className={styles.processFlow}
          aria-label="Поток данных"
          role="list"
        >
          {flow.map(([label, value], index) => (
            <li key={label}>
              <div className={styles.processTile}>
                <span>{label}</span>
                <strong>{value}</strong>
              </div>
              {index < flow.length - 1 && (
                <span className={styles.flowArrow} aria-hidden="true">
                  <ArrowRightOutlined />
                </span>
              )}
            </li>
          ))}
        </ol>
        <dl className={`${styles.processTile} ${styles.timeBasis}`}>
          <dt>Основание времени</dt>
          <dd>{timeBasisLabel[finding.time_basis]}</dd>
          <dd className={styles.description}>
            {timeBasisHelp[finding.time_basis]}
          </dd>
        </dl>
        <p>
          Полнота данных ·{" "}
          {finding.completeness === "complete"
            ? "полные"
            : finding.completeness === "interrupted"
              ? "есть перерывы"
              : "не подтверждена"}{" "}
          {finding.quality_reason}
        </p>
        <dl className={styles.information}>
          {information.map(([label, value]) => (
            <div key={label}>
              <dt>{label}</dt>
              <dd>{value}</dd>
            </div>
          ))}
        </dl>
      </section>

      <Activity finding={finding} allowed={allowed} read={read} />
      <h3>Объяснение аномалии</h3>
      <section className={styles.tile}>
        <h3>Вклад признаков</h3>
        {finding.features.length > 0 &&
          finding.features.every((feature) => feature.attribution !== null) && (
            <p className={styles.description}>
              Доля каждого признака в сумме вкладов RCF для этой находки.
            </p>
          )}
        <Attribution features={finding.features} />
      </section>

      <section className={styles.tile}>
        <h3>Значения признаков</h3>
        {entity ? (
          <PersonalComparison finding={finding} />
        ) : (
          <p className={styles.description}>{expected}</p>
        )}
        {!!finding.zeroed_features?.length && (
          <p>
            Подставлен ноль при отсутствии значений ·{" "}
            {finding.zeroed_features.join(", ")}
          </p>
        )}
        {(!entity || !finding.original_features?.length) && (
          <Table<FindingFeature>
            rowKey="key"
            className={tableStyles.table}
            tableLayout="auto"
            pagination={false}
            scroll={{ x: 710 }}
            dataSource={finding.features}
            locale={{ emptyText: "В снимке нет сохранённых признаков" }}
            columns={[
              {
                title: (
                  <ColumnLabel
                    name="Признак"
                    help="Вход модели в порядке сохранённого вектора."
                  />
                ),
                dataIndex: "name",
                sorter: (a, b) => a.name.localeCompare(b.name),
                render: (name: string, _, index) => featureCaption(name, index),
              },
              {
                title: (
                  <ColumnLabel
                    name="Фактическое"
                    help="Точное значение, которое поступило на вход модели."
                  />
                ),
                dataIndex: "actual",
                render: measurement,
                sorter: (a, b) => compareValues(a.actual, b.actual),
              },
              {
                title: (
                  <ColumnLabel
                    name="Ожидаемое"
                    help="Сохранённое значение, с которым можно сопоставить результат окна."
                  />
                ),
                dataIndex: "expected",
                sorter: (a, b) => compareValues(a.expected, b.expected),
                render: (v: string | null, row) =>
                  v === null ? (
                    "Ориентир не сохранён"
                  ) : (
                    <>
                      {measurement(v)}
                      {entity && (
                        <small>
                          {" "}
                          ·{" "}
                          {row.expected_origin === "aws_rcf"
                            ? "AWS RCF"
                            : row.expected_origin === "preceding_median"
                              ? "Медиана"
                              : "Источник неизвестен"}
                        </small>
                      )}
                    </>
                  ),
              },
              {
                title: "Вклад",
                dataIndex: "attribution",
                sorter: (a, b) => compareValues(a.attribution, b.attribution),
                render: (_, feature) => <FeatureWeight feature={feature} />,
              },
            ]}
          />
        )}
        <details>
          <summary>Подготовленные координаты и ориентиры RCF</summary>
          {finding.features.map((row) => (
            <p key={row.key}>
              <strong>{row.name}</strong> · {row.key} · Вход RCF{" "}
              {measurement(row.model_input)} · Ориентир{" "}
              {measurement(row.expected)} ·{" "}
              {row.expected_origin === "aws_rcf"
                ? "AWS RCF"
                : row.expected_origin === "preceding_median"
                  ? "Медиана предшествующих входов"
                  : "Источник не сохранён"}
            </p>
          ))}
        </details>
      </section>
      <section className={styles.tile}>
        <h3>Исходные события · {displayZone}</h3>
        {allowed ? (
          <RangeLink finding={finding} />
        ) : (
          <p>Нет права на чтение событий.</p>
        )}
      </section>
    </div>
  );
}

export function FindingDetails({
  open,
  finding,
  loading,
  error,
  onRetry,
  onClose,
  onAfterClose,
}: {
  open: boolean;
  finding?: FindingCard;
  loading: boolean;
  error: unknown;
  onRetry: () => void;
  onClose: () => void;
  onAfterClose: () => void;
}) {
  return (
    <Modal
      open={open}
      title="Подробности находки"
      wrapClassName={styles.detailWrap}
      width="min(1100px, 100%)"
      style={{ top: 0, margin: 0, maxWidth: "100%", paddingBottom: 0 }}
      onCancel={onClose}
      afterClose={onAfterClose}
      focusTriggerAfterClose={false}
      footer={<Button onClick={onClose}>Закрыть</Button>}
    >
      {loading && <Spin aria-label="Загрузка находки" />}
      {!!error && <AppRequestError error={error} onRetry={onRetry} />}
      {finding && <Details finding={finding} />}
    </Modal>
  );
}
