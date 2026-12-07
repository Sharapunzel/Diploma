import { Link, useLocation } from "react-router-dom";
import { useStores } from "../../app/providers/StoresProvider";
import styles from "./IngestTabs.module.css";

export function ExternalBreadcrumb() {
  const { session } = useStores();
  const { pathname } = useLocation();
  const connections = pathname === "/external-connections";
  return (
    <nav aria-label="Внешние данные" className={styles.breadcrumbs}>
      <ol>
        {session.has("connections.read") && (
          <li>
            {connections ? (
              <span aria-current="page">Подключения</span>
            ) : (
              <Link to="/external-connections">Подключения</Link>
            )}
          </li>
        )}
        {session.has("sources.read") && (
          <li>
            {connections ? (
              <Link to="/external-sources">Внешние источники</Link>
            ) : (
              <span aria-current="page">Внешние источники</span>
            )}
          </li>
        )}
      </ol>
    </nav>
  );
}
