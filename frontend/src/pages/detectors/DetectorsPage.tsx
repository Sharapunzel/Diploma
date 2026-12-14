import { useEffect, useState } from "react";
import {
  Alert,
  Button,
  Empty,
  Input,
  Modal,
  Pagination,
  Select,
  Table,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import { observer } from "mobx-react-lite";
import { Link, useSearchParams } from "react-router-dom";
import { useStores } from "../../app/providers/StoresProvider";
import { executionStates, type DetectorSummary } from "../../app/api/detectors";
import { exact } from "../../app/api/aggregateJson";
import { measurement } from "../../shared/format/measurement";
import {
  executions,
  models,
  aggregateStates,
  reasonText,
} from "../../features/detectors/labels";
import { CommandFeedback, DetectorError, Flame, Time } from "./Parts";
import { DetectorActions } from "./DetectorActions";
import styles from "./Detectors.module.css";
import management from "./DetectorManagement.module.css";

const DetectorRowActions = observer(
  ({ detector }: { detector: DetectorSummary }) => {
    const { detectors } = useStores();
    const store = detectors.card(detector.id);
    const list = detectors.list;
    const refresh = () => void list.refreshAfterCommand(store, detector);
    return (
      <div className={styles.cell}>
        <DetectorActions
          detector={detector}
          store={store}
          onSettled={refresh}
        />
        <CommandFeedback
          store={store}
          showSuccess={false}
          onSettled={refresh}
          onRead={() => void list.load()}
        />
      </div>
    );
  },
);

export const DetectorsPage = observer(() => {
  const { detectors, session } = useStores();
  const [searchParams] = useSearchParams();
  const kind = searchParams.get("kind") === "entity" ? "entity" : "general";
  const s = detectors.list;
  const [filters, setFilters] = useState<{
    aggregate: string;
    execution: string;
  } | null>(null);
  useEffect(() => {
    void s.selectKind(kind);
    return () => {
      s.lifecycle.cancel("read");
      s.lifecycle.cancel("load");
    };
  }, [s, kind]);
  useEffect(() => {
    setFilters(null);
  }, [s, session.version]);
  const loading = s.lifecycle.isPending("load");
  const canWrite = session.has("detectors.write");
  const columns: ColumnsType<DetectorSummary> = [
    {
      title: "Детектор",
      key: "name",
      width: 185,
      render: (_, d) => (
        <div className={styles.inline}>
          <Link to={`/detectors/${d.id}`}>{d.name}</Link>
          <Flame used={d.accelerated_used} />
        </div>
      ),
    },
    {
      title: "Агрегат / источник",
      key: "aggregate",
      width: 200,
      render: (_, d) => (
        <div className={styles.cell}>
          <span>
            {d.aggregate_name} · {aggregateStates[d.aggregate_state]}
          </span>
          <span>{d.source_name}</span>
          <span>
            {d.aggregate_semantic_basis === "event_time"
              ? "Событийное время"
              : "Прежнее время доступности"}
            {d.aggregate_execution_mode === "retired"
              ? " · Прежний расчёт остановлен"
              : ""}
          </span>
        </div>
      ),
    },
    {
      title: "Исполнение / модель",
      key: "state",
      width: 188,
      render: (_, d) => (
        <div className={styles.cell}>
          <span>{executions[d.execution_state]}</span>
          <span>{models[d.model_state]}</span>
          {d.aggregate_paused && d.aggregate_execution_mode === "current" && (
            <span>
              {d.execution_state === "running" ||
              d.execution_state === "starting" ||
              d.execution_state === "requested"
                ? "Ожидает возобновления агрегата"
                : "Пауза агрегата"}
            </span>
          )}
        </div>
      ),
    },
    {
      title: "Последние окна",
      key: "windows",
      width: 228,
      render: (_, d) => (
        <div className={styles.cell}>
          <span>
            Обработано:{" "}
            <Time value={d.last_consumed?.end_utc ?? null} zone="UTC" />
          </span>
          <span>
            Оценено:{" "}
            <Time value={d.last_evaluated?.end_utc ?? null} zone="UTC" />
          </span>
        </div>
      ),
    },
    {
      title: "Отставание / причина",
      key: "lag",
      width: 220,
      render: (_, d) => (
        <div className={styles.cell}>
          <span>Окон: {exact(d.backlog)}</span>
          <span>
            Задержка:{" "}
            {measurement(d.lag_seconds === null ? null : exact(d.lag_seconds))}
            {d.lag_seconds !== null && " с"}
          </span>
          {d.reason && <span>{reasonText(d.reason, d.execution_state)}</span>}
        </div>
      ),
    },
  ];
  if (canWrite)
    columns.push({
      title: "Действия",
      key: "actions",
      width: 214,
      render: (_, detector) => <DetectorRowActions detector={detector} />,
    });
  return (
    <div className={styles.page}>
      <nav aria-label="Виды детекторов" className={styles.inline}>
        {kind === "entity" ? (
          <Link to="/detectors">Детекторы</Link>
        ) : (
          <strong>Детекторы</strong>
        )}
        <span aria-hidden="true">/</span>
        {kind === "entity" ? (
          <strong>Детекторы сущностей</strong>
        ) : (
          <Link to="/detectors?kind=entity">Детекторы сущностей</Link>
        )}
      </nav>
      <div className={styles.toolbar}>
        {canWrite && (
          <Link
            to={
              kind === "entity"
                ? "/detectors/new?kind=entity"
                : "/detectors/new"
            }
          >
            <Button type="primary">
              {kind === "entity"
                ? "Создать детектор сущностей"
                : "Создать детектор"}
            </Button>
          </Link>
        )}
        <Button
          onClick={() =>
            setFilters({ aggregate: s.aggregate, execution: s.execution })
          }
        >
          Фильтры
        </Button>
        <Button loading={loading} onClick={() => void s.load()}>
          Обновить
        </Button>
      </div>
      {s.notice && (
        <Alert
          type="success"
          role="status"
          message={s.notice}
          closable
          onClose={() => s.clearNotice()}
        />
      )}
      <section
        className={styles.panel}
        aria-label={
          kind === "entity"
            ? "Список детекторов сущностей"
            : "Список детекторов"
        }
      >
        {s.error !== null && (
          <DetectorError error={s.error} onRetry={() => void s.load()} />
        )}
        <div className={management.tableScroll}>
          <Table<DetectorSummary>
            className={management.detectorsTable}
            tableLayout="auto"
            rowKey="id"
            columns={columns}
            dataSource={s.items}
            loading={loading}
            pagination={false}
            scroll={{ x: canWrite ? 1235 : 1021 }}
            locale={{
              emptyText: (
                <Empty
                  description={
                    s.error
                      ? "Список недоступен"
                      : s.aggregate || s.execution
                        ? "По фильтрам ничего не найдено"
                        : kind === "entity"
                          ? "Детекторов сущностей пока нет"
                          : "Детекторов пока нет"
                  }
                />
              ),
            }}
          />
        </div>
        <div className={styles.tablePagination}>
          <Pagination
            current={s.offset / s.limit + 1}
            total={s.total}
            pageSize={s.limit}
            showSizeChanger={false}
            onChange={(page) => void s.load((page - 1) * s.limit)}
          />
        </div>
      </section>
      <Modal
        title="Фильтры детекторов"
        open={filters !== null}
        onCancel={() => {
          if (!loading) setFilters(null);
        }}
        maskClosable={!loading}
        keyboard={!loading}
        closable={!loading}
        footer={
          <div className={styles.modalActions}>
            <Button disabled={loading} onClick={() => setFilters(null)}>
              Отмена
            </Button>
            <Button
              disabled={loading}
              onClick={() => setFilters({ aggregate: "", execution: "" })}
            >
              Сбросить
            </Button>
            <Button
              type="primary"
              loading={loading}
              disabled={
                !filters ||
                (!!filters.aggregate &&
                  !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(
                    filters.aggregate,
                  ))
              }
              onClick={() => {
                if (filters)
                  void s
                    .filter(filters.aggregate, filters.execution)
                    .then((ok) => {
                      if (ok) setFilters(null);
                    });
              }}
            >
              Применить
            </Button>
          </div>
        }
      >
        <div className={styles.formFields}>
          <label className={styles.field}>
            UUID агрегата
            <Input
              aria-label="UUID агрегата"
              value={filters?.aggregate ?? ""}
              disabled={loading}
              onChange={(e) =>
                setFilters(
                  (old) => old && { ...old, aggregate: e.target.value },
                )
              }
            />
            <span className={styles.hint}>
              Можно указать UUID архивного или удалённого агрегата для чтения
              истории.
            </span>
          </label>
          <label className={styles.field}>
            Исполнение
            <Select
              aria-label="Исполнение"
              value={filters?.execution ?? ""}
              disabled={loading}
              options={[
                { value: "", label: "Все состояния" },
                ...executionStates.map((value) => ({
                  value,
                  label: executions[value],
                })),
              ]}
              onChange={(execution) =>
                setFilters((old) => old && { ...old, execution })
              }
            />
          </label>
          {s.error !== null && <DetectorError error={s.error} />}
        </div>
      </Modal>
    </div>
  );
});
