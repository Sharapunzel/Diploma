import { lazy, Suspense, type ReactNode } from "react";
import { Alert, Spin } from "antd";
import { observer } from "mobx-react-lite";
import {
  BrowserRouter,
  Navigate,
  Route,
  Routes,
  useLocation,
} from "react-router-dom";
import { useStores } from "../providers/StoresProvider";
import { AppLayout } from "../../widgets/layout/AppLayout";
import { AppRequestError } from "../ui/AppRequestError";
import { ThemeToggleControl } from "../ui/ThemeToggleControl";
import styles from "./routes.module.css";
import { canAccessPage, homePage, pages } from "./permissions";

const LoginPage = lazy(() =>
  import("../../pages/login/LoginPage").then(({ LoginPage }) => ({
    default: LoginPage,
  })),
);
const HomePage = lazy(() =>
  import("../../pages/home/HomePage").then(({ HomePage }) => ({
    default: HomePage,
  })),
);
const PlaceholderPage = lazy(() =>
  import("../../pages/home/PlaceholderPage").then(({ PlaceholderPage }) => ({
    default: PlaceholderPage,
  })),
);
const ExternalConnectionsPage = lazy(() =>
  import("../../pages/resources/ExternalConnectionsPage").then(
    ({ ExternalConnectionsPage }) => ({ default: ExternalConnectionsPage }),
  ),
);
const ExternalSourcesPage = lazy(() =>
  import("../../pages/resources/ExternalSourcesPage").then(
    ({ ExternalSourcesPage }) => ({ default: ExternalSourcesPage }),
  ),
);
const SourcesPage = lazy(() =>
  import("../../pages/resources/SourcesPage").then(({ SourcesPage }) => ({
    default: SourcesPage,
  })),
);
const NormalizersPage = lazy(() =>
  import("../../pages/normalizers/NormalizersPage").then(
    ({ NormalizersPage }) => ({ default: NormalizersPage }),
  ),
);
const NormalizerEditor = lazy(() =>
  import("../../pages/normalizers/NormalizerEditor").then(
    ({ NormalizerEditor }) => ({ default: NormalizerEditor }),
  ),
);
const EventsPage = lazy(() =>
  import("../../pages/events/EventsPage").then(({ EventsRoute }) => ({
    default: EventsRoute,
  })),
);
const AgentsPage = lazy(() =>
  import("../../pages/agents/ManagedAgentsPage").then(
    ({ ManagedAgentsPage }) => ({
      default: ManagedAgentsPage,
    }),
  ),
);
const AdministrationPage = lazy(() =>
  import("../../pages/administration/AdministrationPage").then(
    ({ AdministrationPage }) => ({ default: AdministrationPage }),
  ),
);
const AggregatesPage = lazy(() =>
  import("../../pages/aggregates/AggregatesPage").then((m) => ({
    default: m.AggregatesPage,
  })),
);
const AggregateCreatePage = lazy(() =>
  import("../../pages/aggregates/AggregateCreatePage").then((m) => ({
    default: m.AggregateCreatePage,
  })),
);
const AggregateCardPage = lazy(() =>
  import("../../pages/aggregates/AggregateCardPage").then((m) => ({
    default: m.AggregateCardPage,
  })),
);
const DetectorsPage = lazy(() =>
  import("../../pages/detectors/DetectorsPage").then((m) => ({
    default: m.DetectorsPage,
  })),
);
const FindingsPage = lazy(() =>
  import("../../pages/findings/FindingsPage").then(({ FindingsPage }) => ({
    default: FindingsPage,
  })),
);
const DetectorCreatePage = lazy(() =>
  import("../../pages/detectors/DetectorCreatePage").then((m) => ({
    default: m.DetectorCreatePage,
  })),
);
const DetectorCardPage = lazy(() =>
  import("../../pages/detectors/DetectorCardPage").then((m) => ({
    default: m.DetectorCardPage,
  })),
);

function LoadingStatus() {
  return (
    <div className={styles.statusPage} data-testid="session-status-page">
      <ThemeToggleControl className={styles.theme} />
      <section
        aria-busy="true"
        className={styles.statusCard}
        data-testid="session-status-card"
      >
        <Spin size="large" aria-label="Проверка сессии" />
      </section>
      <footer className={styles.statusVersion} data-testid="status-version">
        v{__APP_VERSION__}
      </footer>
    </div>
  );
}

function ErrorStatus({
  error,
  onRetry,
}: {
  error: unknown;
  onRetry: () => void;
}) {
  return (
    <div className={styles.statusPage} data-testid="session-status-page">
      <ThemeToggleControl className={styles.theme} />
      <section
        className={`${styles.statusCard} ${styles.errorCard}`}
        data-testid="session-status-card"
      >
        <AppRequestError error={error} onRetry={onRetry} variant="page" />
      </section>
      <footer className={styles.statusVersion} data-testid="status-version">
        v{__APP_VERSION__}
      </footer>
    </div>
  );
}

export const Protected = observer(
  ({
    permission,
    children,
  }: {
    permission?: string | readonly string[];
    children: ReactNode;
  }) => {
    const { session } = useStores();
    const location = useLocation();
    if (session.state === "loading") return <LoadingStatus />;
    if (session.state === "error") {
      return (
        <ErrorStatus
          error={session.error}
          onRetry={() => void session.refresh(true)}
        />
      );
    }
    if (session.state === "anonymous") {
      return (
        <Navigate to="/login" state={{ from: location.pathname }} replace />
      );
    }
    return (
      <AppLayout>
        {permission &&
        !canAccessPage(permission, (value) => session.has(value)) ? (
          <Alert
            type="warning"
            message="Недостаточно прав для просмотра раздела"
          />
        ) : (
          children
        )}
      </AppLayout>
    );
  },
);

const LoginRoute = observer(() => {
  const { session } = useStores();
  if (session.state === "loading") return <LoadingStatus />;
  if (session.state === "error") {
    return (
      <ErrorStatus
        error={session.error}
        onRetry={() => void session.refresh(true)}
      />
    );
  }
  return <LoginPage />;
});

export function AppRoutes() {
  return (
    <BrowserRouter>
      <Suspense fallback={<LoadingStatus />}>
        <Routes>
          <Route path="/login" element={<LoginRoute />} />
          <Route
            path={homePage.path}
            element={
              <Protected>
                <HomePage />
              </Protected>
            }
          />
          {pages.map((page) => (
            <Route
              key={page.path}
              path={page.path}
              element={
                <Protected permission={page.permission}>
                  {page.path === "/sources" ? (
                    <SourcesPage />
                  ) : page.path === "/external-sources" ? (
                    <ExternalSourcesPage />
                  ) : page.path === "/normalizers" ? (
                    <NormalizersPage />
                  ) : page.path === "/events" ? (
                    <EventsPage />
                  ) : page.path === "/agents" ? (
                    <AgentsPage />
                  ) : page.path === "/aggregates" ? (
                    <AggregatesPage />
                  ) : page.path === "/detectors" ? (
                    <DetectorsPage />
                  ) : page.path === "/findings" ? (
                    <FindingsPage />
                  ) : page.path === "/administration" ? (
                    <AdministrationPage />
                  ) : (
                    <PlaceholderPage name={page.label} />
                  )}
                </Protected>
              }
            />
          ))}
          <Route
            path="/external-connections"
            element={
              <Protected permission="connections.read">
                <ExternalConnectionsPage />
              </Protected>
            }
          />
          <Route
            path="/aggregates/entities"
            element={
              <Protected permission="aggregates.read">
                <AggregatesPage />
              </Protected>
            }
          />
          <Route
            path="/aggregates/new"
            element={
              <Protected permission="aggregates.write">
                <AggregateCreatePage />
              </Protected>
            }
          />
          <Route
            path="/detectors/new"
            element={
              <Protected permission="detectors.read">
                <DetectorCreatePage />
              </Protected>
            }
          />
          <Route
            path="/detectors/:id"
            element={
              <Protected permission="detectors.read">
                <DetectorCardPage />
              </Protected>
            }
          />
          <Route
            path="/aggregates/:id"
            element={
              <Protected permission="aggregates.read">
                <AggregateCardPage />
              </Protected>
            }
          />
          <Route
            path="/sources/:id"
            element={
              <Protected permission="sources.read">
                <SourcesPage />
              </Protected>
            }
          />
          <Route
            path="/agents/:id"
            element={
              <Protected permission="agents.read">
                <AgentsPage />
              </Protected>
            }
          />
          <Route
            path="/normalizers/new"
            element={
              <Protected permission="normalizers.write">
                <NormalizerEditor />
              </Protected>
            }
          />
          <Route
            path="/normalizers/:id/edit"
            element={
              <Protected permission="normalizers.write">
                <NormalizerEditor />
              </Protected>
            }
          />
          <Route
            path="/normalizers/:id"
            element={
              <Protected permission="normalizers.read">
                <NormalizerEditor />
              </Protected>
            }
          />
          <Route
            path="*"
            element={
              <Protected>
                <PlaceholderPage name="Страница не найдена" notFound />
              </Protected>
            }
          />
        </Routes>
      </Suspense>
    </BrowserRouter>
  );
}
