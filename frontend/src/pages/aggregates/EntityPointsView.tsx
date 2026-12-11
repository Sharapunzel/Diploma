import { useEffect, useRef, useState } from "react";
import { Button, Pagination, Select, Spin } from "antd";
import { observer } from "mobx-react-lite";
import type {
  Aggregate,
  AggregatesApi,
  EntitySeriesWindow,
  Point,
} from "../../app/api/aggregates";
import { exact } from "../../app/api/aggregateJson";
import { CollectionStore } from "../../features/aggregates/CollectionStore";
import { useAggregateScope } from "../../features/aggregates/useAggregateScope";
import {
  chartScale,
  chartSeries,
  chartTimeScale,
} from "../../features/aggregates/chart";
import { displayTime } from "../../features/aggregates/time";
import { reasonText } from "../../features/aggregates/labels";
import { AggregateError } from "./AggregateError";
import { FeatureTable, Time, UncomputedNotice, quality } from "./ResultView";
import { SnapshotSummary } from "./SnapshotSummary";
import styles from "./PointsView.module.css";

const pageSize = 3;
const states: Record<EntitySeriesWindow["state"], string> = {
  computed: "Точка рассчитана",
  cleared: "Точка этой сущности очищена",
  absent: "Сущность отсутствовала в закрытом окне",
  uncomputed: "Окно не рассчитано",
};

export const EntityPointsView = observer(
  ({
    aggregate,
    entityKey,
    zone,
    refresh,
    clearedVersion,
    clearVersion = 0,
    historicalPoint,
  }: {
    aggregate: Aggregate;
    entityKey: string;
    zone: string;
    refresh: number;
    clearedVersion: number;
    clearVersion?: number;
    historicalPoint: Point | null;
  }) => {
    const { store } = useAggregateScope(
      (api: AggregatesApi) =>
        new CollectionStore((offset, signal) =>
          api.entitySeries(aggregate.id, entityKey, offset, signal, pageSize),
        ),
      `${aggregate.id}|${entityKey}`,
    );
    const [selected, setSelected] = useState<EntitySeriesWindow | null>(null);
    const [feature, setFeature] = useState("");
    const requestedOffset = useRef(0);
    const previousCleared = useRef(clearedVersion);
    const previousClearOnly = useRef(clearVersion);
    useEffect(() => {
      if (previousClearOnly.current === clearVersion) return;
      previousClearOnly.current = clearVersion;
      setSelected(null);
      store.clear({ preserveOffset: true });
    }, [store, clearVersion]);
    useEffect(() => {
      const cleared = previousCleared.current !== clearedVersion;
      previousCleared.current = clearedVersion;
      setSelected(null);
      if (cleared) store.clear({ preserveOffset: true });
      requestedOffset.current = store.offset;
      void store.load();
    }, [store, refresh, clearedVersion]);
    const rows = store.items;
    const computed = rows.flatMap((item) => (item.point ? [item.point] : []));
    const keys = [
      ...new Set(
        computed.flatMap(
          (item) => item.features?.map((value) => value.key) ?? [],
        ),
      ),
    ];
    const key = keys.includes(feature) ? feature : (keys[0] ?? "");
    const series = chartSeries(computed, key)[0].values;
    const scale = chartScale(
      series.filter((item) => item.value !== null).map((item) => item.value!),
    );
    const timeline = chartTimeScale(computed, 12, 888);
    const x = (point: Point) => timeline!.position(Date.parse(point.end_utc));
    const y = (value: number) => scale!.position(value);
    return (
      <section className={styles.points} aria-label="Сохранённые точки">
        <div className={styles.heading}>
          <h2>Сохранённые точки сущности</h2>
          <Button
            aria-label="Обновить точки"
            loading={store.loading}
            disabled={store.loading}
            onClick={() => {
              setSelected(null);
              void store.load();
            }}
          >
            Обновить точки
          </Button>
        </div>
        {store.loaded && (
          <p className={styles.notice}>
            Показаны только окна загруженной страницы для выбранной сущности.
            {store.total > rows.length &&
              " Остальные окна ещё не загружены; отсутствие строки на странице не означает отсутствие сущности в истории."}
          </p>
        )}
        {store.error !== null && (
          <AggregateError
            error={store.error}
            onRetry={() => void store.load(requestedOffset.current)}
          />
        )}
        {store.loaded && (store.loading || store.error !== null) && (
          <p role="status">
            Показана ранее загруженная страница.{" "}
            {store.loading
              ? "Запрошенная страница загружается."
              : "Запрошенную страницу не удалось загрузить."}
          </p>
        )}
        {!store.loaded && store.error !== null ? null : !store.loaded ? (
          <Spin />
        ) : !rows.length ? (
          <p role="status">Закрытых окон на этой странице нет.</p>
        ) : (
          <>
            <section
              className={styles.tile}
              aria-label="График сохранённых точек"
            >
              <h3>График выбранной сущности</h3>
              {keys.length > 0 && (
                <Select
                  aria-label="Признак графика"
                  value={key}
                  options={keys.map((value) => ({ value, label: value }))}
                  onChange={setFeature}
                />
              )}
              {scale && timeline ? (
                <figure
                  className={styles.chartFigure}
                  aria-label="График загруженной страницы"
                >
                  <figcaption>
                    Точки выбранной сущности, признак {key}. Разрывы истории не
                    соединяются.
                  </figcaption>
                  <svg
                    className={styles.chart}
                    viewBox="0 0 900 220"
                    role="img"
                    aria-label={`График ${key} выбранной сущности`}
                  >
                    <title>Только рассчитанные точки загруженных окон</title>
                    <line
                      x1="12"
                      x2="888"
                      y1="180"
                      y2="180"
                      stroke="currentColor"
                    />
                    {series.map(
                      (item, index) =>
                        item.value !== null &&
                        item.join &&
                        index > 0 &&
                        series[index - 1].value !== null && (
                          <line
                            key={`line-${item.point.id}`}
                            x1={x(series[index - 1].point)}
                            y1={y(series[index - 1].value!)}
                            x2={x(item.point)}
                            y2={y(item.value)}
                            stroke="currentColor"
                          />
                        ),
                    )}
                    {series.map(
                      (item) =>
                        item.value !== null && (
                          <circle
                            key={item.point.id}
                            cx={x(item.point)}
                            cy={y(item.value)}
                            r="5"
                            fill="currentColor"
                          >
                            <title>{`${displayTime(item.point.end_utc, zone)}: ${item.exact}`}</title>
                          </circle>
                        ),
                    )}
                  </svg>
                </figure>
              ) : (
                <p role="status">
                  На загруженной странице нет числовых точек для графика.
                </p>
              )}
            </section>
            <section
              className={styles.tile}
              aria-label="Таблица сохранённых точек"
            >
              <h3>История окон</h3>
              <p>
                Окна {store.offset + 1}–{store.offset + rows.length} из{" "}
                {store.total}.
              </p>
              <div
                className={styles.scroll}
                tabIndex={0}
                role="region"
                aria-label="Таблица точек"
              >
                <table className={styles.table}>
                  <thead>
                    <tr>
                      <th>Окно</th>
                      <th>Время</th>
                      <th>Состояние сущности</th>
                      <th>Качество</th>
                      <th>Значения</th>
                    </tr>
                  </thead>
                  <tbody>
                    {rows.map((row) => (
                      <tr key={row.closure_id}>
                        <td>
                          <Button
                            onClick={() => setSelected(row)}
                            aria-label={`Выбрать окно ${String(row.window_index)}`}
                          >
                            {exact(row.window_index)}
                          </Button>
                        </td>
                        <td>
                          [<Time value={row.start_utc} zone={zone} />,{" "}
                          <Time value={row.end_utc} zone={zone} />)
                        </td>
                        <td>
                          {states[row.state]}
                          {row.point_id && (
                            <p>
                              <code>{row.point_id}</code>
                            </p>
                          )}
                        </td>
                        <td>
                          {row.completeness
                            ? (quality[row.completeness] ?? row.completeness)
                            : "Неизвестно"}
                          {row.completeness_reason && (
                            <p>{reasonText(row.completeness_reason)}</p>
                          )}
                        </td>
                        <td>
                          {row.point?.features?.map((value) => (
                            <p key={value.key}>
                              <code>{value.key}</code>: {exact(value.value)}
                            </p>
                          )) ?? "—"}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </section>
          </>
        )}
        <div className={styles.pagination}>
          <Pagination
            pageSize={pageSize}
            current={store.offset / pageSize + 1}
            total={store.total}
            showSizeChanger={false}
            onChange={(page) => {
              setSelected(null);
              requestedOffset.current = (page - 1) * pageSize;
              void store.load(requestedOffset.current);
            }}
          />
        </div>
        {selected && (
          <section
            className={styles.tile}
            aria-label="Подробности выбранной точки"
          >
            <h3>
              Окно {exact(selected.window_index)}: {states[selected.state]}
            </h3>
            <p>
              Границы: <Time value={selected.start_utc} zone={zone} /> —{" "}
              <Time value={selected.end_utc} zone={zone} />.
            </p>
            {selected.state === "cleared" && (
              <p>
                UUID очищенной точки: <code>{selected.point_id}</code>. Данные
                очищены
                {selected.cleared_at && (
                  <>
                    {" "}
                    <Time value={selected.cleared_at} zone={zone} />
                  </>
                )}
                .
              </p>
            )}
            {selected.state === "absent" && (
              <p>
                У выбранной сущности не было точки в этом закрытом окне. Нуль не
                подставляется.
              </p>
            )}
            {selected.state === "uncomputed" && <UncomputedNotice />}
            {selected.point && (
              <>
                <p>
                  Событий: {exact(selected.point.event_count)}. Качество:{" "}
                  {quality[selected.point.completeness] ??
                    selected.point.completeness}
                  .
                </p>
                <SnapshotSummary
                  metadata={selected.point.snapshot_metadata ?? {}}
                  zone={zone}
                />
                <FeatureTable features={selected.point.features} />
              </>
            )}
          </section>
        )}
        {historicalPoint && (
          <section
            className={styles.tile}
            aria-label="Результат точного чтения окна"
          >
            <h3>Результат точного чтения окна</h3>
            {historicalPoint.calculation_status === "uncomputed" ? (
              <UncomputedNotice />
            ) : (
              <FeatureTable features={historicalPoint.features} />
            )}
          </section>
        )}
      </section>
    );
  },
);
