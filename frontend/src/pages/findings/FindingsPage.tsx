import {
  useLayoutEffect,
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { createPortal } from "react-dom";
import { FilterOutlined } from "@ant-design/icons";
import { entityValue, entityLabel } from "../../shared/format/entityValue";
import { Button, Pagination, Select, Spin, Table } from "antd";
import { observer } from "mobx-react-lite";
import { useLocation } from "react-router-dom";
import { ApiError } from "../../app/api/client";
import { DetectorsApi } from "../../app/api/detectors";
import {
  FindingsApi,
  type FindingFilters,
  type FindingDetector,
  type FindingLocation,
  type FindingPage,
  type FindingRow,
} from "../../app/api/findings";
import { useStores } from "../../app/providers/StoresProvider";
import { AppRequestError } from "../../app/ui/AppRequestError";
import { timeBasisLabel } from "../../features/findings/labels";
import {
  DetectorWorkChart,
  type ChartChoice,
} from "../../features/detectors/DetectorWorkChart";
import { timestampUs } from "../../features/findings/intervals";
import { windowBounds } from "../../features/findings/windows";
import { useDebouncedSearch } from "../../shared/hooks/useDebouncedSearch";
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
type TableSnapshot = {
  filters: FindingFilters;
  zoomBase?: FindingFilters;
  location: FindingLocation;
  highlight: string | null;
};
type Jump = {
  destination: "row" | "window" | "marker";
  id: string;
  // Only an anchor lookup from the work chart may broaden the selection.
  probe?: TableSnapshot;
};

type SavedFindings = {
  actor: string;
  locationKey: string;
  filters: FindingFilters;
  tableLocation: FindingLocation;
  zoomBase?: FindingFilters;
  workDetector?: string;
  view: "findings" | "work";
  chart?: ChartChoice;
  active: string | null;
  highlight: string | null;
  returnTo?: TableSnapshot;
  scrollTop: number;
};
// Store navigation choices only. Always recheck data and permissions on return.
const savedViews = new WeakMap<object, SavedFindings>();
const noDetectors: FindingDetector[] = [];

function linkedFinding(search: string) {
  const params = new URLSearchParams(search);
  const id = params.get("finding");
  const detector = params.get("detector");
  const from = params.get("timestamp_from");
  const to = params.get("timestamp_to");
  const start = timestampUs(from);
  const end = timestampUs(to);
  const uuid = /^[a-f\d]{8}(?:-[a-f\d]{4}){3}-[a-f\d]{12}$/i;
  if (
    !id ||
    !detector ||
    !uuid.test(id) ||
    !uuid.test(detector) ||
    !from ||
    !to ||
    start === null ||
    end === null ||
    start >= end
  )
    return null;
  return {
    id,
    chart: {
      detectorId: detector,
      feature: params.get("feature") || undefined,
      entityKey: params.get("entity") || undefined,
    },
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
  const actor = `${session.version}|${session.data?.user?.id}|${session.data?.permissions.join("|")}`;
  const [saved] = useState(() => {
    const last = savedViews.get(api);
    return last?.actor === actor &&
      (!location.search || last.locationKey === location.key)
      ? last
      : undefined;
  });
  const [entry] = useState(() =>
    saved ? null : linkedFinding(location.search),
  );
  const [chart, setChart] = useState<ChartChoice | undefined>(
    saved?.chart ?? entry?.chart,
  );
  const [filters, setFilters] = useState<FindingFilters>(
    () => saved?.filters ?? entry?.filters ?? defaultFilters(),
  );
  // A probe never replaces the visible page or the position saved on navigation.
  const [table, setTable] = useState<{
    location: FindingLocation;
    resolved?: FindingPage;
  }>({
    location: saved?.tableLocation ?? { offset: 0, anchorId: entry?.id },
  });
  const tableLocation = table.location;
  const [zoomBase, setZoomBase] = useState<FindingFilters | undefined>(
    saved?.zoomBase,
  );
  const [workDetector, setWorkDetector] = useState<string | undefined>(
    saved?.workDetector,
  );
  const [pendingJump, setPendingJump] = useState<Jump | null>(
    entry ? { destination: "row", id: entry.id } : null,
  );
  const [highlight, setHighlight] = useState(
    saved?.highlight ?? entry?.id ?? null,
  );
  const [active, setActive] = useState<string | null>(saved?.active ?? null);
  const detailTrigger = useRef<HTMLElement>(null);
  const [filterOpen, setFilterOpen] = useState(false);
  const [view, setView] = useState<"findings" | "work">(
    saved?.view ?? (entry ? "work" : "findings"),
  );
  const [returnTo, setReturnTo] = useState(saved?.returnTo);
  const from = timestampUs(filters.timestamp_from);
  const to = timestampUs(filters.timestamp_to);
  const precise = from !== null && to !== null && to - from < 2_000_000n;
  const [search, setSearch] = useState("");
  const debouncedSearch = useDebouncedSearch(search);
  const [remembered, setRemembered] = useState<Record<string, FindingDetector>>(
    {},
  );
  const canReadDetectors = session.has("detectors.read");
  const selected =
    workDetector ??
    (filters.detector_ids?.length === 1 ? filters.detector_ids[0] : undefined);
  const work = canReadDetectors && view === "work";

  const loadTimeline = useCallback(
    async (signal: AbortSignal) => {
      const first = await findings.timeline(
        filters,
        TIMELINE_SIZE,
        { offset: 0 },
        signal,
      );
      const items = [...first.items];
      while (items.length < first.total) {
        signal.throwIfAborted();
        const page = await findings.page(
          filters,
          TIMELINE_SIZE,
          { offset: items.length },
          signal,
        );
        if (
          !page.items.length ||
          page.offset !== items.length ||
          page.total !== first.total
        )
          throw new Error("Список находок изменился. Обновите период.");
        items.push(...page.items);
      }
      if (new Set(items.map((item) => item.id)).size !== first.total)
        throw new Error("Список находок изменился. Обновите период.");
      return { ...first, items };
    },
    [findings, filters],
  );
  const loadDetectors = useCallback(
    (signal: AbortSignal) => findings.detectors(signal),
    [findings],
  );
  // A block serves four table pages and can populate the plots while
  // the server checks the distinct input events in hot and archived data.
  const blockOffset =
    Math.floor(tableLocation.offset / TIMELINE_SIZE) * TIMELINE_SIZE;
  const tableBlock = useMemo(
    () => ({ offset: blockOffset, anchorId: tableLocation.anchorId }),
    [tableLocation.anchorId, blockOffset],
  );
  const loadPage = useCallback(
    (signal: AbortSignal) =>
      findings.page(
        filters,
        tableBlock.anchorId ? PAGE_SIZE : TIMELINE_SIZE,
        tableBlock,
        signal,
      ),
    [findings, filters, tableBlock],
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
    (filterOpen || work) && canReadDetectors ? loadLiveOptions : null,
  );
  const detector = useRead(selected && canReadDetectors ? loadSelected : null);
  const deleted =
    detector.error instanceof ApiError && detector.error.status === 404;
  const showWork = canReadDetectors && Boolean(detector.data);
  const loadCard = useCallback(
    (signal: AbortSignal) => findings.card(active!, signal),
    [findings, active],
  );

  const [openedTimeline, setOpenedTimeline] = useState(!work);
  useEffect(() => {
    if (!work) setOpenedTimeline(true);
  }, [work]);
  const timeline = useRead(openedTimeline || !work ? loadTimeline : null);
  const detectors = useRead(filterOpen ? loadDetectors : null);
  const page = useRead(table.resolved ? null : loadPage);
  const block = { ...page, data: table.resolved ?? page.data };
  const probeId = pendingJump?.probe ? pendingJump.id : undefined;
  const loadProbe = useCallback(
    async (signal: AbortSignal) => {
      const result = await findings.page(
        filters,
        PAGE_SIZE,
        { offset: 0, anchorId: probeId },
        signal,
      );
      if (!result.items.some((row) => row.id === probeId))
        throw new ApiError(502, "invalid_response");
      return result;
    },
    [findings, filters, probeId],
  );
  const probe = useRead(probeId ? loadProbe : null);
  const excluded =
    probe.error instanceof ApiError &&
    probe.error.status === 404 &&
    probe.error.code === "finding_not_found";
  const tableData = useMemo(() => {
    const data = block.data;
    if (!data || tableBlock.anchorId || data.limit === PAGE_SIZE) return data;
    const start = tableLocation.offset - data.offset;
    return {
      ...data,
      offset: tableLocation.offset,
      items: data.items.slice(start, start + PAGE_SIZE),
    };
  }, [block.data, tableBlock.anchorId, tableLocation.offset]);
  const rows = { ...block, data: tableData };
  const [delayed, setDelayed] = useState<FindingFilters>();
  useEffect(() => {
    if (!timeline.loading || work) return;
    const timer = window.setTimeout(() => setDelayed(filters), 350);
    return () => window.clearTimeout(timer);
  }, [filters, timeline.loading, work]);
  const chartData =
    timeline.data ??
    (timeline.loading &&
    delayed === filters &&
    !work &&
    block.data &&
    block.data.total > 0 &&
    block.data.total === block.data.items.length &&
    block.data.offset === 0
      ? block.data
      : undefined);
  const card = useRead(active ? loadCard : null);
  const restore = useRef(saved?.scrollTop);
  useLayoutEffect(() => {
    const main = document.getElementById("main");
    if (
      main &&
      restore.current !== undefined &&
      !rows.loading &&
      !(work ? detector.loading : timeline.loading)
    ) {
      main.scrollTop = restore.current;
      restore.current = undefined;
    }
  }, [rows.loading, work, detector.loading, timeline.loading]);
  useLayoutEffect(() => {
    const main = document.getElementById("main");
    return () => {
      savedViews.set(api, {
        actor,
        locationKey: location.key,
        filters,
        tableLocation,
        zoomBase,
        workDetector,
        view,
        chart,
        active,
        highlight,
        returnTo,
        scrollTop: restore.current ?? main?.scrollTop ?? 0,
      });
    };
  }, [
    api,
    actor,
    location.key,
    filters,
    tableLocation,
    zoomBase,
    workDetector,
    view,
    chart,
    active,
    highlight,
    returnTo,
  ]);
  const detectorOptions = detectors.data ?? noDetectors;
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

  const openTemporaryTable = useCallback(
    (previous: TableSnapshot, detectorId: string) => {
      setReturnTo((current) => current ?? previous);
      setFilters({
        timestamp_from: previous.filters.timestamp_from,
        timestamp_to: previous.filters.timestamp_to,
        detector_ids: [detectorId],
      });
      setZoomBase(undefined);
    },
    [],
  );

  useEffect(() => {
    if (!pendingJump || pendingJump.destination === "marker") return;
    if (pendingJump.probe) {
      // Only a confirmed exclusion allows broadening the filters. An aborted
      // request leaves the confirmed table untouched, including its focus target.
      if (!probe.data && !excluded) return;
      if (excluded && selected) openTemporaryTable(pendingJump.probe, selected);
      const id = pendingJump.id;
      setTable({ location: { offset: 0, anchorId: id }, resolved: probe.data });
      setHighlight(id);
      setPendingJump({ destination: "row", id });
      return;
    }
    if (pendingJump.destination === "row" && rows.error) return;
    restore.current = undefined;
    const target = document.getElementById(
      `finding-${pendingJump.destination}-${pendingJump.id}`,
    );
    if (!target) {
      const loading =
        pendingJump.destination === "window" ? timeline.loading : rows.loading;
      if (!loading) setPendingJump(null);
      return;
    }
    target.scrollIntoView?.({ block: "center", inline: "center" });
    target.focus({ preventScroll: true });
    setPendingJump(null);
  }, [
    pendingJump,
    rows.data,
    rows.loading,
    rows.error,
    selected,
    probe.data,
    excluded,
    openTemporaryTable,
    chartData,
    timeline.loading,
    work,
  ]);

  const jumpTo = useCallback(
    (destination: Jump["destination"], id: string) => {
      if (destination === "window") setView("findings");
      if (
        destination === "row" &&
        !rows.data?.items.some((row) => row.id === id)
      ) {
        setTable({ location: { offset: 0, anchorId: id } });
      }
      setHighlight(id);
      setPendingJump({ destination, id });
    },
    [rows.data],
  );
  const selectRow = useCallback((id: string) => jumpTo("row", id), [jumpTo]);

  function jumpFromWork(id: string) {
    if (probeId === id) return;
    const differentDetector =
      filters.detector_ids?.length &&
      selected &&
      !filters.detector_ids.includes(selected);
    const differentKind =
      filters.kind && (detector.data?.kind ?? "general") !== filters.kind;
    const numeric =
      filters.grade_min ||
      filters.grade_max ||
      filters.confidence_min ||
      filters.confidence_max;
    const known =
      block.data?.items.some((row) => row.id === id) ||
      timeline.data?.items.some((row) => row.id === id);
    if (!known && selected && (differentDetector || differentKind || numeric)) {
      const previous = {
        filters,
        zoomBase,
        location: tableLocation,
        highlight,
      };
      const complete =
        timeline.data ||
        (block.data &&
          block.data.offset === 0 &&
          block.data.items.length === block.data.total);
      if (!differentDetector && !differentKind && !complete) {
        setPendingJump({ destination: "row", id, probe: previous });
        return;
      }
      openTemporaryTable(previous, selected);
    }
    jumpTo("row", id);
  }

  function restoreTable(focusRow = false) {
    if (!returnTo) return;
    setFilters(returnTo.filters);
    setZoomBase(returnTo.zoomBase);
    setTable({ location: returnTo.location });
    setHighlight(returnTo.highlight);
    setPendingJump(
      focusRow && returnTo.highlight
        ? { destination: "row", id: returnTo.highlight }
        : null,
    );
    setReturnTo(undefined);
  }

  function jumpToWork(row: FindingRow) {
    if (!row.window_start) return;
    setChart({
      ...chart,
      detectorId: row.detector_id,
      entityKey: row.entity_key ?? undefined,
      entityLabel: row.entity_value_json
        ? entityLabel(row.entity_value_json, row.entity_value_type)
        : undefined,
    });
    jumpTo("marker", row.id);
    setView("work");
  }

  function changePage(page: number) {
    setTable({ location: { offset: (page - 1) * PAGE_SIZE } });
    setPendingJump(null);
    setHighlight(null);
  }

  const applyFilters = useCallback((value: FindingFilters) => {
    setFilters(value);
    setTable({ location: { offset: 0 } });
    setWorkDetector(undefined);
    setChart(undefined);
    setPendingJump(null);
    setHighlight(null);
    setFilterOpen(false);
    setSearch("");
    setView("findings");
  }, []);
  const zoom = useCallback(
    (next: FindingFilters) => {
      setZoomBase((previous) => previous ?? filters);
      applyFilters(next);
    },
    [filters, applyFilters],
  );

  const slot = document.getElementById("workspace-page-actions");
  const filtersButton = (
    <Button
      className={styles.filterButton}
      icon={<FilterOutlined />}
      aria-label="Фильтры"
      onClick={() => setFilterOpen(true)}
    >
      Фильтры
    </Button>
  );
  const linkedRow = rows.data?.items.find(
    (row) => row.id === highlight && row.detector_id === selected,
  );
  const choice =
    linkedRow?.entity_value_json &&
    (!chart?.entityKey || chart.entityKey === linkedRow.entity_key)
      ? {
          ...chart,
          detectorId: linkedRow.detector_id,
          entityKey: linkedRow.entity_key ?? undefined,
          entityLabel: entityLabel(
            linkedRow.entity_value_json,
            linkedRow.entity_value_type,
          ),
        }
      : chart;
  // Selection is shared. Only a deliberate jump from the table moves focus
  // to the marker. In the other direction the destination is the row.
  const markerJump =
    pendingJump?.destination === "marker" ? pendingJump.id : null;
  const focus = useMemo(
    () =>
      highlight
        ? {
            id: highlight,
            onFocused:
              markerJump === highlight ? () => setPendingJump(null) : undefined,
          }
        : undefined,
    [highlight, markerJump],
  );
  return (
    <main className={styles.page}>
      {slot ? createPortal(filtersButton, slot) : filtersButton}
      <section
        aria-label={work ? "Работа детектора" : "Таймлайн находок"}
        className={styles.panel}
        aria-busy={timeline.loading}
      >
        {canReadDetectors && (
          <nav className={styles.chartViews} aria-label="График в находках">
            <Button
              type="link"
              aria-current={!work ? "true" : undefined}
              onClick={() => {
                setPendingJump(null);
                setView("findings");
              }}
            >
              Находки
            </Button>
            <span aria-hidden="true">/</span>
            <Button
              type="link"
              aria-current={work ? "true" : undefined}
              onClick={() => {
                setPendingJump(null);
                setWorkDetector(selected);
                setView("work");
              }}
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
        {work && (
          <div className={styles.workDetector}>
            <label htmlFor="work-detector">Детектор</label>
            <Select
              id="work-detector"
              className={styles.select}
              showSearch
              filterOption={false}
              placeholder="Выберите детектор"
              value={selected}
              loading={liveOptions.loading}
              onSearch={setSearch}
              options={(liveOptions.data?.items ?? []).map((item) => ({
                value: item.id,
                label: item.name,
              }))}
              onChange={(id: string) => {
                setWorkDetector(id);
                setChart(undefined);
                setPendingJump(null);
                setSearch("");
                restoreTable();
              }}
            />
            {!!liveOptions.error && (
              <AppRequestError
                error={liveOptions.error}
                onRetry={liveOptions.retry}
              />
            )}
            {detector.loading && <Spin aria-label="Загрузка детектора" />}
          </div>
        )}
        {showWork && selected && (
          <div hidden={!work}>
            {(work || chart || workDetector) && (
              <DetectorWorkChart
                detectorId={selected}
                choice={choice}
                onChoice={(choice) => {
                  setPendingJump(null);
                  setChart(choice);
                }}
                entity={detector.data?.kind === "entity"}
                period={{
                  timestamp_from: filters.timestamp_from,
                  timestamp_to: filters.timestamp_to,
                }}
                zone={displayZone}
                hideEmptyByDefault={
                  detector.data?.include_empty_windows === false
                }
                focus={focus}
                onFindingSelect={jumpFromWork}
              />
            )}
          </div>
        )}
        {!work && (
          <>
            {zoomBase && (
              <Button
                onClick={() => {
                  applyFilters(zoomBase);
                  setZoomBase(undefined);
                }}
              >
                Вернуть исходный период
              </Button>
            )}
            {timeline.loading && !chartData && (
              <Spin aria-label="Загрузка таймлайна" />
            )}
            {!!timeline.error && (
              <AppRequestError
                error={timeline.error}
                onRetry={timeline.retry}
              />
            )}
            {chartData && (
              <Timeline
                pending={timeline.loading}
                detectors={noDetectors}
                filters={filters}
                total={chartData.total}
                overview={chartData.overview}
                onZoom={zoom}
                items={chartData.items}
                highlighted={highlight}
                onSelect={selectRow}
              />
            )}
          </>
        )}
      </section>
      <section aria-label="Список находок" className={styles.panel}>
        <div className={styles.period}>
          Период: {localTime(filters.timestamp_from, true)} —{" "}
          {localTime(filters.timestamp_to, true)}
          {probe.loading && (
            <span role="status"> · Ищем находку в текущей выборке…</span>
          )}
        </div>
        {returnTo && (
          <p className={styles.period} role="status">
            Для выбранной находки таблица открыта по детектору за выбранный
            период. Сводка и общий график используют тот же отбор.
            <Button type="link" onClick={() => restoreTable(true)}>
              Вернуть фильтры таблицы
            </Button>
          </p>
        )}
        {!!probe.error && !excluded && (
          <AppRequestError error={probe.error} onRetry={probe.retry} />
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
            "data-highlighted": highlight === row.id || undefined,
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
                    setPendingJump(null);
                    detailTrigger.current = event.currentTarget;
                    setHighlight(row.id);
                    setActive(row.id);
                  }}
                >
                  {row.detector_name || "Имя не сохранено"}
                </Button>
              ),
            },
            {
              title: "Тип и сущность",
              render: (_, row) =>
                row.kind === "entity" ? (
                  <>
                    Сущностный · {row.entity_field} ={" "}
                    {entityValue(row.entity_value_json ?? "")} (
                    {row.entity_value_type})
                  </>
                ) : (
                  "Обычный"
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
                    {localTime(row.window_start, precise)} —{" "}
                    {localTime(row.window_end, precise)}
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
            onChange={changePage}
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
          onApply={(next) => {
            if (next === filters) {
              setFilterOpen(false);
              setSearch("");
              return;
            }
            setZoomBase(undefined);
            applyFilters(next);
          }}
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
        onAfterClose={() => {
          const target =
            detailTrigger.current ??
            document
              .getElementById(`finding-row-${highlight}`)
              ?.querySelector("button");
          target?.focus({ preventScroll: true });
        }}
      />
    </main>
  );
});
