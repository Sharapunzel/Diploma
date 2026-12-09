import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Alert,
  Button,
  Form,
  Input,
  Modal,
  Pagination,
  Table,
  Tag,
} from "antd";
import { Link } from "react-router-dom";
import { useStores } from "../../app/providers/StoresProvider";
import {
  ResourcesApi,
  type ExternalConnection,
  type ExternalSource,
  type Page,
} from "../../app/api/resources";
import { AppRequestError } from "../../app/ui/AppRequestError";
import { ConfirmationDialog } from "../../shared/ui/ConfirmationDialog";
import { ExternalBreadcrumb } from "../../widgets/ingest/IngestTabs";
import styles from "../../shared/ui/IngestLayout.module.css";

type Values = {
  name: string;
  base_url: string;
  username: string;
  password?: string;
};
export function ExternalConnectionsPage() {
  const { api, session } = useStores();
  const resources = useMemo(() => new ResourcesApi(api), [api]);
  const [connections, setConnections] = useState<ExternalConnection[]>([]);
  const [sources, setSources] = useState<ExternalSource[]>([]);
  const [loading, setLoading] = useState(false);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const [notice, setNotice] = useState("");
  const [partialNotice, setPartialNotice] = useState(false);
  const [editing, setEditing] = useState<ExternalConnection | "new" | null>(
    null,
  );
  const [impact, setImpact] = useState<{
    connection: ExternalConnection;
    values: Values;
  } | null>(null);
  const [deleting, setDeleting] = useState<ExternalConnection | null>(null);
  const [caRemoval, setCaRemoval] = useState<ExternalConnection | null>(null);
  const [savedForCa, setSavedForCa] = useState<ExternalConnection | null>(null);
  const [inspect, setInspect] = useState<ExternalConnection | null>(null);
  const [discovered, setDiscovered] = useState<{
    indices: Page<string>;
    streams: Page<string>;
  } | null>(null);
  const [targetError, setTargetError] = useState<unknown>(null);
  const [targetsLoading, setTargetsLoading] = useState(false);
  const inspectToken = useRef(0);
  const pageTokens = useRef({ indices: 0, streams: 0 });
  const [pageLoading, setPageLoading] = useState({
    indices: false,
    streams: false,
  });
  const [caFile, setCaFile] = useState<File | null>(null);
  const [form] = Form.useForm<Values>();
  const canWrite = session.has("connections.write");
  const refresh = useCallback(
    async (signal?: AbortSignal) => {
      setLoading(true);
      setError(null);
      try {
        const readAll = async <T,>(
          read: (
            offset: number,
            signal?: AbortSignal,
          ) => Promise<{ items: T[]; total: number }>,
        ) => {
          const all: T[] = [];
          for (let offset = 0; ; offset += 50) {
            const page = await read(offset, signal);
            all.push(...page.items);
            if (all.length >= page.total || page.items.length === 0) break;
          }
          return all;
        };
        const [nextConnections, nextSources] = await Promise.all([
          readAll((offset, currentSignal) =>
            resources.externalConnections(offset, currentSignal),
          ),
          session.has("sources.read")
            ? readAll((offset, currentSignal) =>
                resources.externalSources(offset, currentSignal),
              )
            : Promise.resolve([]),
        ]);
        if (!signal?.aborted) {
          setConnections(nextConnections);
          setSources(nextSources);
        }
      } catch (issue) {
        if (!signal?.aborted) setError(issue);
      } finally {
        if (!signal?.aborted) setLoading(false);
      }
    },
    [resources, session],
  );

  useEffect(() => {
    const controller = new AbortController();
    void refresh(controller.signal);
    return () => controller.abort();
  }, [refresh, session.version]);

  const linked = (id: string) =>
    sources.filter((source) => source.external_connection_id === id);
  const open = (connection?: ExternalConnection) => {
    setEditing(connection || "new");
    setSavedForCa(connection && connection.ca_pending ? connection : null);
    setError(null);
    setCaFile(null);
    form.setFieldsValue(
      connection
        ? {
            name: connection.name,
            base_url: connection.base_url,
            username: connection.username,
            password: "",
          }
        : { name: "", base_url: "https://", username: "", password: "" },
    );
  };
  const submit = async (values: Values) => {
    if (pending) return;
    if (savedForCa && !caFile) {
      setError(
        new Error(
          "Выберите CA для завершения настройки или явно удалите ожидающий CA.",
        ),
      );
      return;
    }
    if (savedForCa) {
      await save(values);
      return;
    }
    const current = editing;
    if (current && current !== "new" && !session.has("sources.read")) {
      setError(
        new Error(
          "Для изменения общего подключения требуется право просмотра затронутых источников.",
        ),
      );
      return;
    }
    if (
      current &&
      current !== "new" &&
      (values.name.trim() !== current.name ||
        values.base_url.trim() !== current.base_url ||
        values.username.trim() !== current.username ||
        !!values.password ||
        !!caFile) &&
      linked(current.id).length
    ) {
      setImpact({ connection: current, values });
      return;
    }
    await save(values);
  };
  const save = async (values: Values) => {
    if (pending) return;
    setPending(true);
    setError(null);
    let saved: ExternalConnection | null = null;
    try {
      if (savedForCa) {
        saved = savedForCa;
      } else if (editing && editing !== "new") {
        saved = await resources.patchExternalConnection(editing.id, {
          name: values.name.trim(),
          base_url: values.base_url.trim(),
          username: values.username.trim(),
          ...(values.password ? { password: values.password } : {}),
          ...(caFile ? { ca_pending: true } : {}),
        });
      } else {
        saved = await resources.createExternalConnection({
          name: values.name.trim(),
          base_url: values.base_url.trim(),
          username: values.username.trim(),
          password: values.password || "",
          ca_pending: !!caFile,
        });
      }
      if (caFile) {
        setSavedForCa(saved);
        setEditing(saved);
        setImpact(null);
        form.setFieldValue("password", "");
        await resources.uploadCa(saved.id, await caFile.text());
      }
      setSavedForCa(null);
      setEditing(null);
      setImpact(null);
      setCaFile(null);
      form.resetFields();
      setNotice(
        "Подключение сохранено. Проверьте соединение и связанные источники.",
      );
      setPartialNotice(false);
      await refresh();
    } catch (issue) {
      if (saved && caFile) {
        setNotice(
          "Основные настройки сохранены, но CA не подтверждён. Повторите загрузку для того же подключения либо удалите ожидающий CA.",
        );
        setPartialNotice(true);
        await refresh();
      }
      setError(issue);
    } finally {
      setPending(false);
    }
  };
  const remove = async () => {
    if (!deleting || pending) return;
    setPending(true);
    setError(null);
    try {
      await resources.deleteConnection("external", deleting.id);
      setDeleting(null);
      setNotice("Подключение удалено.");
      await refresh();
    } catch (issue) {
      setError(issue);
    } finally {
      setPending(false);
    }
  };
  const removeCa = async () => {
    if (!caRemoval || pending) return;
    setPending(true);
    setError(null);
    try {
      await resources.deleteCa(caRemoval.id);
      if (savedForCa?.id === caRemoval.id) setSavedForCa(null);
      setEditing(null);
      setCaRemoval(null);
      setNotice(
        "CA удалён. Связанные источники выключены и требуют повторной проверки.",
      );
      await refresh();
    } catch (issue) {
      setError(issue);
    } finally {
      setPending(false);
    }
  };
  const test = async (connection: ExternalConnection) => {
    if (pending) return;
    setPending(true);
    setError(null);
    try {
      await resources.testConnection("external", connection.id);
      setNotice(`Соединение «${connection.name}» доступно.`);
    } catch (issue) {
      setError(issue);
    } finally {
      setPending(false);
    }
  };
  const inspectTargets = async (connection: ExternalConnection) => {
    const token = ++inspectToken.current;
    pageTokens.current.indices++;
    pageTokens.current.streams++;
    setPageLoading({ indices: false, streams: false });
    setInspect(connection);
    setDiscovered(null);
    setTargetError(null);
    setTargetsLoading(true);
    try {
      const [indices, streams] = await Promise.all([
        resources.discovered(connection.id, "indices"),
        resources.discovered(connection.id, "data-streams"),
      ]);
      if (token === inspectToken.current) setDiscovered({ indices, streams });
    } catch (issue) {
      if (token === inspectToken.current) setTargetError(issue);
    } finally {
      if (token === inspectToken.current) setTargetsLoading(false);
    }
  };
  const pageTargets = async (kind: "indices" | "streams", offset: number) => {
    if (!inspect) return;
    const token = inspectToken.current;
    const pageToken = ++pageTokens.current[kind];
    setPageLoading((current) => ({ ...current, [kind]: true }));
    setTargetError(null);
    try {
      const page = await resources.discovered(
        inspect.id,
        kind === "indices" ? "indices" : "data-streams",
        offset,
      );
      if (
        token === inspectToken.current &&
        pageToken === pageTokens.current[kind]
      )
        setDiscovered((current) =>
          current ? { ...current, [kind]: page } : current,
        );
    } catch (issue) {
      if (
        token === inspectToken.current &&
        pageToken === pageTokens.current[kind]
      )
        setTargetError(issue);
    } finally {
      if (
        token === inspectToken.current &&
        pageToken === pageTokens.current[kind]
      )
        setPageLoading((current) => ({ ...current, [kind]: false }));
    }
  };

  return (
    <main className={styles.page}>
      <ExternalBreadcrumb />
      <section className={styles.tile}>
        <header className={styles.heading}>
          <div>
            <h2>Внешние подключения</h2>
            <p>
              Доступ к индексам и потокам внешнего хранилища. Пароль не
              показывается после сохранения.
            </p>
          </div>
          {canWrite && (
            <Button type="primary" onClick={() => open()}>
              Добавить подключение
            </Button>
          )}
        </header>
        {notice && (
          <Alert
            type={partialNotice ? "warning" : "success"}
            showIcon
            closable
            message={notice}
            onClose={() => setNotice("")}
          />
        )}
        {error !== null && (
          <AppRequestError error={error} onRetry={() => void refresh()} />
        )}
        <p className={styles.tableHint}>
          Таблица прокручивается по горизонтали: справа есть действия.
        </p>
        <Table
          rowKey="id"
          dataSource={connections}
          loading={loading}
          scroll={{ x: 700 }}
          pagination={{ pageSize: 20 }}
          columns={[
            { title: "Подключение", dataIndex: "name" },
            { title: "Адрес", dataIndex: "base_url", className: styles.value },
            {
              title: "Доверие",
              render: (_: unknown, item: ExternalConnection) => (
                <Tag>
                  {item.ca_pending
                    ? item.has_ca
                      ? "Новый CA не подтверждён; прежний сохранён"
                      : "CA не подтверждён"
                    : item.has_ca
                      ? "Свой CA"
                      : "Системный CA"}
                </Tag>
              ),
            },
            {
              title: "Источники",
              render: (_: unknown, item: ExternalConnection) =>
                session.has("sources.read") ? (
                  <Link to={`/external-sources?connection=${item.id}`}>
                    {linked(item.id).length}
                  </Link>
                ) : (
                  "Недоступно"
                ),
            },
            {
              title: "Действия",
              render: (_: unknown, item: ExternalConnection) => (
                <div className={styles.actions}>
                  {canWrite && (
                    <>
                      <Button
                        loading={pending}
                        disabled={item.ca_pending}
                        onClick={() => void test(item)}
                      >
                        Проверить
                      </Button>
                      <Button
                        disabled={item.ca_pending}
                        onClick={() => void inspectTargets(item)}
                      >
                        Индексы и потоки
                      </Button>
                      <Button
                        disabled={!session.has("sources.read")}
                        title={
                          !session.has("sources.read")
                            ? "Требуется право просмотра затронутых источников"
                            : undefined
                        }
                        onClick={() => open(item)}
                      >
                        Изменить
                      </Button>
                      <Button
                        danger
                        disabled={
                          linked(item.id).length > 0 ||
                          !session.has("sources.read")
                        }
                        title={
                          linked(item.id).length
                            ? "Сначала удалите связанные источники"
                            : undefined
                        }
                        onClick={() => setDeleting(item)}
                      >
                        Удалить
                      </Button>
                      {(item.has_ca || item.ca_pending) && (
                        <Button
                          disabled={!session.has("sources.read")}
                          onClick={() => setCaRemoval(item)}
                        >
                          Удалить CA
                        </Button>
                      )}
                    </>
                  )}
                </div>
              ),
            },
          ]}
        />
        {!loading && connections.length === 0 && (
          <p>Внешних подключений пока нет.</p>
        )}
      </section>
      <Modal
        title={editing === "new" ? "Новое подключение" : "Изменить подключение"}
        open={editing !== null}
        onCancel={() => !pending && setEditing(null)}
        footer={null}
        destroyOnHidden
      >
        {savedForCa && (
          <Alert
            type="warning"
            message="Основные настройки уже сохранены"
            description={`Подключение «${savedForCa.name}» создано или изменено. ${savedForCa.has_ca ? "Прежний CA сохранён; связанные источники выключены. " : ""}Загрузите CA повторно без создания второго подключения либо подтвердите переход на системное доверие.`}
          />
        )}
        {error !== null && <AppRequestError error={error} />}
        <Form
          form={form}
          layout="vertical"
          onFinish={(values) => void submit(values)}
        >
          <Form.Item name="name" label="Название" rules={[{ required: true }]}>
            <Input disabled={!!savedForCa} />
          </Form.Item>
          <Form.Item
            name="base_url"
            label="HTTPS адрес"
            rules={[
              { required: true },
              {
                validator: async (_, value: string | undefined) => {
                  if (!value) return;
                  try {
                    const url = new URL(value);
                    if (
                      url.protocol === "https:" &&
                      url.hostname &&
                      !url.username &&
                      !url.password &&
                      !url.search &&
                      !url.hash
                    )
                      return;
                  } catch {
                    // Report the same safe field error for malformed URLs.
                  }
                  throw new Error(
                    "Укажите HTTPS адрес без учётных данных, запроса и фрагмента",
                  );
                },
              },
            ]}
          >
            <Input type="url" disabled={!!savedForCa} />
          </Form.Item>
          <Form.Item
            name="username"
            label="Пользователь"
            rules={[{ required: true }]}
          >
            <Input autoComplete="off" disabled={!!savedForCa} />
          </Form.Item>
          <Form.Item
            name="password"
            label={
              editing === "new"
                ? "Пароль"
                : "Новый пароль (оставьте пустым, чтобы сохранить текущий)"
            }
            rules={editing === "new" ? [{ required: true }] : []}
          >
            <Input.Password
              autoComplete="new-password"
              disabled={!!savedForCa}
            />
          </Form.Item>
          <label>
            Публичный CA сертификат (PEM, при необходимости)
            <br />
            <input
              type="file"
              accept=".pem,.crt"
              onChange={(event) => setCaFile(event.target.files?.[0] || null)}
            />
          </label>
          <div className={styles.actions}>
            <Button disabled={pending} onClick={() => setEditing(null)}>
              Отмена
            </Button>
            <Button type="primary" htmlType="submit" loading={pending}>
              {savedForCa ? "Повторить загрузку CA" : "Сохранить"}
            </Button>
            {savedForCa && (
              <Button onClick={() => setCaRemoval(savedForCa)}>
                Удалить ожидающий CA
              </Button>
            )}
          </div>
        </Form>
      </Modal>
      <Modal
        title={inspect ? `Доступные цели: ${inspect.name}` : "Доступные цели"}
        open={inspect !== null}
        onCancel={() => {
          inspectToken.current++;
          pageTokens.current.indices++;
          pageTokens.current.streams++;
          setInspect(null);
        }}
        footer={
          <Button
            onClick={() => {
              inspectToken.current++;
              pageTokens.current.indices++;
              pageTokens.current.streams++;
              setInspect(null);
            }}
          >
            Закрыть
          </Button>
        }
      >
        {(targetsLoading || pageLoading.indices || pageLoading.streams) && (
          <p>Загрузка или проверка доступа…</p>
        )}
        {targetError !== null && (
          <AppRequestError
            error={targetError}
            onRetry={() => {
              if (inspect) void inspectTargets(inspect);
            }}
          />
        )}
        {discovered && (
          <div className={styles.grid}>
            <section>
              <h3>Индексы: {discovered.indices.total}</h3>
              {discovered.indices.items.length ? (
                <ul>
                  {discovered.indices.items.map((item) => (
                    <li className={styles.value} key={item}>
                      {item}
                    </li>
                  ))}
                </ul>
              ) : (
                <p>Нет доступных индексов.</p>
              )}
              <Pagination
                current={Math.floor(discovered.indices.offset / 50) + 1}
                pageSize={50}
                total={discovered.indices.total}
                showSizeChanger={false}
                onChange={(page) =>
                  void pageTargets("indices", (page - 1) * 50)
                }
              />
            </section>
            <section>
              <h3>Потоки: {discovered.streams.total}</h3>
              {discovered.streams.items.length ? (
                <ul>
                  {discovered.streams.items.map((item) => (
                    <li className={styles.value} key={item}>
                      {item}
                    </li>
                  ))}
                </ul>
              ) : (
                <p>Нет доступных потоков.</p>
              )}
              <Pagination
                current={Math.floor(discovered.streams.offset / 50) + 1}
                pageSize={50}
                total={discovered.streams.total}
                showSizeChanger={false}
                onChange={(page) =>
                  void pageTargets("streams", (page - 1) * 50)
                }
              />
            </section>
          </div>
        )}
      </Modal>
      <ConfirmationDialog
        open={impact !== null}
        zIndex={1100}
        pending={pending}
        title="Изменить общее подключение?"
        message={
          impact
            ? `Изменение «${impact.connection.name}» затронет ${linked(impact.connection.id).length} источник(ов). Они перейдут в выключенное состояние и потребуют повторной проверки.`
            : ""
        }
        confirmText="Изменить"
        onCancel={() => setImpact(null)}
        onConfirm={() => {
          if (impact) void save(impact.values);
        }}
      >
        {impact && (
          <ul>
            {linked(impact.connection.id).map((source) => (
              <li key={source.id}>{source.name}</li>
            ))}
          </ul>
        )}
      </ConfirmationDialog>
      <ConfirmationDialog
        open={deleting !== null}
        pending={pending}
        danger
        title="Удалить внешнее подключение?"
        message={
          deleting
            ? `«${deleting.name}» будет удалено. Связанные источники блокируют удаление.`
            : ""
        }
        confirmText="Удалить"
        onCancel={() => setDeleting(null)}
        onConfirm={() => void remove()}
      />
      <ConfirmationDialog
        open={caRemoval !== null}
        pending={pending}
        danger
        title="Удалить пользовательский CA?"
        message={
          caRemoval
            ? `Подключение «${caRemoval.name}» перейдёт на системное доверие. Все ${linked(caRemoval.id).length} связанных источника будут выключены до повторной проверки.`
            : ""
        }
        confirmText="Удалить CA"
        onCancel={() => setCaRemoval(null)}
        onConfirm={() => void removeCa()}
      >
        {caRemoval && (
          <ul>
            {linked(caRemoval.id).map((source) => (
              <li key={source.id}>
                <Link to={`/external-sources?id=${source.id}`}>
                  {source.name}
                </Link>
              </li>
            ))}
          </ul>
        )}
      </ConfirmationDialog>
    </main>
  );
}
