import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Button, Pagination, Spin, Table } from "antd";
import { observer } from "mobx-react-lite";
import { useLocation } from "react-router-dom";
import { ApiError } from "../../app/api/client";
import { DetectorsApi } from "../../app/api/detectors";
import {
  FindingsApi,
  type FindingFilters,
  type FindingDetector,
  type FindingLocation,
  type FindingRow,
} from "../../app/api/findings";
import { useStores } from "../../app/providers/StoresProvider";
import { AppRequestError } from "../../app/ui/AppRequestError";
import { timeBasisLabel } from "../../features/findings/labels";
import {
  DetectorWorkChart,
  type ActivityFocus,
} from "../../features/detectors/DetectorWorkChart";
import { windowBounds } from "../../features/findings/windows";
import { useRead } from "../../shared/hooks/useRead";
import {
  featureCaption,
  measurement,
  percent,
} from "../../shared/format/measurement";
import { displayZone, localTime } from "../../shared/time/utc";
import tableStyles from "../../shared/ui/WorkspaceTable.module.css";
import { ColumnLabel } from "./ColumnLabel";
import { FindingDetails, FindingFlags } from "./FindingDetails";
import { FindingFilterDialog } from "./FindingFilterDialog";
import { Timeline } from "./Timeline";
import styles from "./Findings.module.css";

const PAGE_SIZE = 25;
const TIMELINE_SIZE = 100;
const WEEK_MS = 7 * 24 * 60 * 60 * 1000;
type Jump = { destination: "row" | "window"; id: string };

function linkedFinding(search: string) {
  const params = new URLSearchParams(search);
  const id = params.get("finding");
  const detector = params.get("detector");
  const from = params.get("timestamp_from");
  const to = params.get("timestamp_to");
  const uuid = /^[a-f\d]{8}(?:-[a-f\d]{4}){3}-[a-f\d]{12}$/i;
  if (
    !id ||
    !detector ||
    !uuid.test(id) ||
    !uuid.test(detector) ||
    !from ||
    !to ||
    !(Date.parse(from) < Date.parse(to))
  )
    return null;
  return {
    id,
    filters: {
      timestamp_from: from,
      timestamp_to: to,
      detector_ids: [detector],
    },
  };
}

function defaultFilters(): FindingFilters {
  const now = Date.now();
  return {
    timestamp_from: new Date(now - WEEK_MS).toISOString(),
    timestamp_to: new Date(now).toISOString(),
  };
}

export const FindingsPage = observer(function FindingsPage() {
  const { api, session } = useStores();
  const location = useLocation();
  const findings = useMemo(() => new FindingsApi(api), [api]);
  const detectorApi = useMemo(() => new DetectorsApi(api), [api]);
  const [entry] = useState(() => linkedFinding(location.search));
  const [filters, setFilters] = useState<FindingFilters>(
    () => entry?.filters ?? defaultFilters(),
  );
  const [tableLocation, setTableLocation] = useState<FindingLocation>({
    offset: 0,
    anchorId: entry?.id,
  });
  const [chartLocation, setChartLocation] = useState<FindingLocation>({
    offset: 0,
  });
  const [pendingJump, setPendingJump] = useState<Jump | null>(
    entry ? { destination: "row", id: entry.id } : null,
  );
  const [highlight, setHighlight] = useState<Jump | null>(null);
  const [active, setActive] = useState<string | null>(null);
  const detailTrigger = useRef<HTMLElement>(null);
  const [filterOpen, setFilterOpen] = useState(false);
  const [view, setView] = useState<"findings" | "work">(
    entry ? "work" : "findings",
  );
  const [workFocus, setWorkFocus] = useState<ActivityFocus>();
  const [showAnchorPage, setShowAnchorPage] = useState(false);
  const [search, setSearch] = useState("");
  const [debouncedSearch, setDebouncedSearch] = useState("");
  const [remembered, setRemembered] = useState<Record<string, FindingDetector>>(
    {},
  );
  const canReadDetectors = session.has("detectors.read");
  const selected =
    filters.detector_ids?.length === 1 ? filters.detector_ids[0] : undefined;
  useEffect(() => {
    if (search === debouncedSearch) return;
    const timer = window.setTimeout(() => setDebouncedSearch(search), 250);
    return () => window.clearTimeout(timer);
  }, [search, debouncedSearch]);

  const loadTimeline = useCallback(
    (signal: AbortSignal) =>
      findings.timeline(filters, TIMELINE_SIZE, chartLocation, signal),
    [findings, filters, chartLocation],
  );
  const loadDetectors = useCallback(
    (signal: AbortSignal) => findings.detectors(signal),
    [findings],
  );
  const loadPage = useCallback(
    (signal: AbortSignal) => {
      const applied = showAnchorPage
        ? {
            timestamp_from: filters.timestamp_from,
            timestamp_to: filters.timestamp_to,
            detector_ids: filters.detector_ids,
          }
        : filters;
      return findings.page(applied, PAGE_SIZE, tableLocation, signal);
    },
    [findings, filters, tableLocation, showAnchorPage],
  );
  const loadLiveOptions = useCallback(
    (signal: AbortSignal) =>
      detectorApi.list(
        {
          limit: 50,
          offset: 0,
          ...(debouncedSearch ? { name: debouncedSearch } : {}),
        },
        signal,
      ),
    [detectorApi, debouncedSearch],
  );
  const loadSelected = useCallback(
    (signal: AbortSignal) => detectorApi.card(selected!, signal),
    [detectorApi, selected],
  );
  const liveOptions = useRead(
    filterOpen && canReadDetectors ? loadLiveOptions : null,
  );
  const detector = useRead(selected && canReadDetectors ? loadSelected : null);
  const deleted =
    detector.error instanceof ApiError && detector.error.status === 404;
  const showWork = Boolean(canReadDetectors && selected && detector.data);
  const work = view === "work" && showWork;
  const loadCard = useCallback(
    (signal: AbortSignal) => findings.card(active!, signal),
    [findings, active],
  );

  const timeline = useRead(work ? null : loadTimeline);
  const detectors = useRead(loadDetectors);
  const rows = useRead(loadPage);
  const card = useRead(active ? loadCard : null);
  const detectorOptions = detectors.data ?? [];
  const filterOptions = new Map(
    detectorOptions.map((item) => [item.detector_id, item]),
  );
  for (const item of Object.values(remembered)) {
    if (!filterOptions.has(item.detector_id))
      filterOptions.set(item.detector_id, item);
  }
  for (const item of liveOptions.data?.items ?? []) {
    if (!filterOptions.has(item.id))
      filterOptions.set(item.id, {
        detector_id: item.id,
        detector_name: item.name,
      });
  }
  if (detector.data && !filterOptions.has(detector.data.id)) {
    filterOptions.set(detector.data.id, {
      detector_id: detector.data.id,
      detector_name: detector.data.name,
    });
  }

  useEffect(() => {
    if (!pendingJump) return;
    const target = document.getElementById(
      `finding-${pendingJump.destination}-${pendingJump.id}`,
    );
    if (!target) return;
    target.scrollIntoView?.({ block: "center", inline: "center" });
    target.focus({ preventScroll: true });
    setHighlight(pendingJump);
    setPendingJump(null);
  }, [pendingJump, rows.data, timeline.data]);

  useEffect(() => {
    if (!highlight) return;
    const timeout = window.setTimeout(() => setHighlight(null), 2000);
    return () => window.clearTimeout(timeout);
  }, [highlight]);

  function jumpTo(destination: Jump["destination"], id: string) {
    if (destination === "window") setView("findings");
    const page = destination === "row" ? rows.data : timeline.data;
    if (!page?.items.some((row) => row.id === id)) {
      const updateLocation =
        destination === "row" ? setTableLocation : setChartLocation;
      updateLocation({ offset: 0, anchorId: id });
    }
    setHighlight(null);
    setPendingJump({ destination, id });
  }

  function jumpFromWork(id: string) {
    const hiddenByFilters =
      !rows.data?.items.some((row) => row.id === id) &&
      Boolean(
        filters.grade_min ||
          filters.grade_max ||
          filters.confidence_min ||
          filters.confidence_max,
      );
    if (hiddenByFilters) setShowAnchorPage(true);
    jumpTo("row", id);
  }

  function jumpToWork(row: FindingRow) {
    if (!row.window_start) return;
    setPendingJump(null);
    setHighlight(null);
    setWorkFocus({ id: row.id, at: row.window_start });
    setView("work");
  }

  function changePage(destination: Jump["destination"], page: number) {
    const size = destination === "row" ? PAGE_SIZE : TIMELINE_SIZE;
    const updateLocation =
      destination === "row" ? setTableLocation : setChartLocation;
    updateLocation({ offset: (page - 1) * size });
    setPendingJump(null);
    setHighlight(null);
  }

  function applyFilters(value: FindingFilters) {
    setFilters(value);
    setTableLocation({ offset: 0 });
    setChartLocation({ offset: 0 });
    setPendingJump(null);
    setHighlight(null);
    setWorkFocus(undefined);
    setShowAnchorPage(false);
    setFilterOpen(false);
    setSearch("");
    if (value.detector_ids?.length !== 1) setView("findings");
  }

  return (
    <main className={styles.page}>
      <div className={styles.actions}>
        <Button onClick={() => setFilterOpen(true)}>Фильтры</Button>
      </div>
      <section
        aria-label={work ? "Работа детектора" : "Таймлайн находок"}
        className={styles.panel}
        aria-busy={timeline.loading}
      >
        {showWork && (
          <nav className={styles.chartViews} aria-label="График в находках">
            <Button
              type="link"
              aria-current={!work ? "true" : undefined}
              onClick={() => setView("findings")}
            >
              Находки
            </Button>
            <span aria-hidden="true">/</span>
            <Button
              type="link"
              aria-current={work ? "true" : undefined}
              onClick={() => setView("work")}
            >
              Работа детектора
            </Button>
          </nav>
        )}
        {deleted && (
          <p>
            Детектор удалён. Его сохранённые находки доступны в графике находок
            и таблице.
          </p>
        )}
        {!!detector.error && !deleted && (
          <AppRequestError error={detector.error} onRetry={detector.retry} />
        )}
        {work && selected && (
          <DetectorWorkChart
            detectorId={selected}
            period={{
              timestamp_from: filters.timestamp_from,
              timestamp_to: filters.timestamp_to,
            }}
            zone={displayZone}
            hideEmptyByDefault={detector.data?.include_empty_windows === false}
            focus={workFocus}
            onFindingSelect={jumpFromWork}
          />
        )}
        {timeline.loading && <Spin aria-label="Загрузка таймлайна" />}
        {!!timeline.error && (
          <AppRequestError error={timeline.error} onRetry={timeline.retry} />
        )}
        {timeline.data && (
          <Timeline
            detectors={detectorOptions}
            items={timeline.data.items}
            highlighted={
              highlight?.destination === "window" ? highlight.id : null
            }
            onSelect={(id) => jumpTo("row", id)}
          />
        )}
        {timeline.data && timeline.data.total > TIMELINE_SIZE && (
          <Pagination
            aria-label="Страницы таймлайна"
            className={styles.pagination}
            size="small"
            current={Math.floor(timeline.data.offset / TIMELINE_SIZE) + 1}
            total={timeline.data.total}
            pageSize={TIMELINE_SIZE}
            showSizeChanger={false}
            onChange={(page) => changePage("window", page)}
          />
        )}
      </section>
      <section aria-label="Список находок" className={styles.panel}>
        <div className={styles.period}>
          Период: {localTime(filters.timestamp_from)} —{" "}
          {localTime(filters.timestamp_to)}
        </div>
        {showAnchorPage && (
          <p className={styles.period} role="status">
            Для выбранной находки таблица открыта без ограничений по степени
            аномальности и уверенности.
            <Button
              type="link"
              onClick={() => {
                setShowAnchorPage(false);
                changePage("row", 1);
              }}
            >
              Вернуть фильтры таблицы
            </Button>
          </p>
        )}
        {!!rows.error && (
          <AppRequestError error={rows.error} onRetry={rows.retry} />
        )}
        <Table<FindingRow>
          rowKey="id"
          className={tableStyles.table}
          tableLayout="auto"
          pagination={false}
          loading={rows.loading}
          dataSource={rows.data?.items ?? []}
          onRow={(row) => ({
            id: `finding-row-${row.id}`,
            tabIndex: -1,
            "data-highlighted":
              (highlight?.destination === "row" && highlight.id === row.id) ||
              undefined,
          })}
          scroll={{ x: 960 }}
          locale={{
            emptyText: rows.loading
              ? "Загрузка"
              : rows.error
                ? "Не удалось загрузить находки"
                : "Находок по выбранным фильтрам нет",
          }}
          columns={[
            {
              title: (
                <ColumnLabel
                  name="Детектор"
                  help="Имя детектора на момент сохранения находки. Нажмите на имя, чтобы открыть карточку."
                />
              ),
              render: (_, row) => (
                <Button
                  type="link"
                  className={styles.rowLink}
                  onClick={(event) => {
                    detailTrigger.current = event.currentTarget;
                    setActive(row.id);
                  }}
                >
                  {row.detector_name || "Имя не сохранено"}
                </Button>
              ),
            },
            {
              title: (
                <ColumnLabel
                  name="Источник"
                  help="Локальный источник событий, из которых рассчитаны признаки окна."
                />
              ),
              render: (_, row) => row.source_name ?? "Нет данных",
            },
            {
              title: (
                <ColumnLabel
                  name="Окно"
                  help="Границы окна и основание времени, сохранённое в находке. Новые окна идут первыми."
                />
              ),
              onHeaderCell: () => ({ "aria-sort": "descending" }),
              render: (_, row) => (
                <>
                  <div>
                    {localTime(row.window_start)} — {localTime(row.window_end)}
                  </div>
                  <small>{timeBasisLabel[row.time_basis]}</small>
                  {windowBounds(row) && (
                    <Button
                      type="link"
                      size="small"
                      className={styles.chartJump}
                      onClick={() => jumpTo("window", row.id)}
                    >
                      На графике
                    </Button>
                  )}
                  {showWork &&
                    row.detector_id === selected &&
                    row.time_basis === "event_time" &&
                    windowBounds(row) && (
                      <Button
                        type="link"
                        size="small"
                        className={styles.chartJump}
                        onClick={() => jumpToWork(row)}
                      >
                        На графике детектора
                      </Button>
                    )}
                </>
              ),
            },
            {
              title: (
                <ColumnLabel
                  name="Степень аномальности"
                  help="Насколько сильно окно отклонилось по шкале RCF от 0 до 1."
                />
              ),
              width: 165,
              render: (_, row) => measurement(row.grade),
            },
            {
              title: (
                <ColumnLabel
                  name="Уверенность"
                  help="Достаточность данных для оценки модели по шкале от 0 до 1."
                />
              ),
              width: 135,
              render: (_, row) => measurement(row.confidence),
            },
            {
              title: (
                <ColumnLabel
                  name="Вклад признаков"
                  help="До трёх наибольших долей вклада в оценку. Все признаки доступны в карточке находки."
                />
              ),
              width: 217,
              render: (_, row) =>
                row.top_contributions?.length ? (
                  <ul className={styles.contributions}>
                    {row.top_contributions.map(
                      ({ key, name, share }, index) => (
                        <li key={key}>
                          <span>{featureCaption(name, index)}</span>
                          <strong>{percent.format(share)}</strong>
                        </li>
                      ),
                    )}
                  </ul>
                ) : (
                  "Нет данных"
                ),
            },
            {
              title: (
                <ColumnLabel
                  name="Отметки"
                  help="Дополнительные сведения о находке. Здесь отмечаются запоздалая оценка и использование ускоренного прогрева модели."
                />
              ),
              render: (_, row) =>
                row.late || row.accelerated_used ? (
                  <FindingFlags finding={row} />
                ) : (
                  <span className={styles.description}>Без отметок</span>
                ),
            },
          ]}
        />
        {rows.data && rows.data.total > PAGE_SIZE && (
          <Pagination
            className={styles.pagination}
            size="small"
            current={Math.floor(rows.data.offset / PAGE_SIZE) + 1}
            total={rows.data.total}
            pageSize={PAGE_SIZE}
            showSizeChanger={false}
            onChange={(page) => changePage("row", page)}
          />
        )}
      </section>
      {filterOpen && (
        <FindingFilterDialog
          initial={filters}
          detectors={[...filterOptions.values()]}
          loading={detectors.loading || liveOptions.loading}
          error={detectors.error || liveOptions.error}
          onRetry={detectors.error ? detectors.retry : liveOptions.retry}
          onSearch={canReadDetectors ? setSearch : undefined}
          onSelection={(ids) =>
            setRemembered(
              Object.fromEntries(
                ids.flatMap((id) => {
                  const item = filterOptions.get(id);
                  return item ? [[id, item]] : [];
                }),
              ),
            )
          }
          onApply={applyFilters}
          onCancel={() => {
            setFilterOpen(false);
            setSearch("");
          }}
        />
      )}
      <FindingDetails
        open={active !== null}
        finding={card.data}
        loading={card.loading}
        error={card.error}
        onRetry={card.retry}
        onClose={() => setActive(null)}
        onAfterClose={() =>
          detailTrigger.current?.focus({ preventScroll: true })
        }
      />
    </main>
  );
});
