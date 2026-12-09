import { useCallback, useEffect, useMemo, useState } from "react";
import { Alert, Button, Form, Input, Modal, Select, Table, Tag } from "antd";
import { Link, useSearchParams } from "react-router-dom";
import { useStores } from "../../app/providers/StoresProvider";
import {
  ResourcesApi,
  externalTargetPayload,
  targetLabel,
  targetName,
  type ExternalConnection,
  type ExternalSource,
  type TargetType,
} from "../../app/api/resources";
import { AppRequestError } from "../../app/ui/AppRequestError";
import { ApiError } from "../../app/api/client";
import { ConfirmationDialog } from "../../shared/ui/ConfirmationDialog";
import { ExternalBreadcrumb } from "../../widgets/ingest/IngestTabs";
import styles from "../../shared/ui/IngestLayout.module.css";

type Values = {
  name: string;
  connection: string;
  targetType: TargetType;
  target: string;
};
export function ExternalSourcesPage() {
  const { api, session } = useStores();
  const resources = useMemo(() => new ResourcesApi(api), [api]);
  const [params, setParams] = useSearchParams();
  const [sources, setSources] = useState<ExternalSource[]>([]);
  const [connections, setConnections] = useState<ExternalConnection[]>([]);
  const [loading, setLoading] = useState(false);
  const [pending, setPending] = useState(false);
  const [unknownOutcome, setUnknownOutcome] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const [notice, setNotice] = useState("");
  const [editing, setEditing] = useState<ExternalSource | "new" | null>(null);
  const [confirmation, setConfirmation] = useState<{
    source: ExternalSource;
    action: "disable" | "delete";
  } | null>(null);
  const [form] = Form.useForm<Values>();
  const canWrite = session.has("sources.write");
  const selectedConnection = params.get("connection") || "";
  const selectedSource = params.get("id") || "";
  const pendingCaIds = new Set(
    connections.filter((item) => item.ca_pending).map((item) => item.id),
  );

  const refresh = useCallback(
    async (signal?: AbortSignal) => {
      setLoading(true);
      setError(null);
      try {
        const readSources = async () => {
          const result: ExternalSource[] = [];
          for (let offset = 0; ; offset += 50) {
            const page = await resources.externalSources(offset, signal);
            result.push(...page.items);
            if (result.length >= page.total || page.items.length === 0) break;
          }
          return result;
        };
        const readConnections = async () => {
          if (!session.has("connections.read")) return [];
          const result: ExternalConnection[] = [];
          for (let offset = 0; ; offset += 50) {
            const page = await resources.externalConnections(offset, signal);
            result.push(...page.items);
            if (result.length >= page.total || page.items.length === 0) break;
          }
          return result;
        };
        const [nextSources, nextConnections] = await Promise.all([
          readSources(),
          readConnections(),
        ]);
        if (!signal?.aborted) {
          setSources(nextSources);
          setConnections(nextConnections);
        }
        return true;
      } catch (issue) {
        if (!signal?.aborted) setError(issue);
        return false;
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

  const visible = sources.filter(
    (source) =>
      !selectedConnection ||
      source.external_connection_id === selectedConnection,
  );
  const open = (source?: ExternalSource) => {
    setEditing(source || "new");
    setError(null);
    form.setFieldsValue(
      source
        ? {
            name: source.name,
            connection: source.external_connection_id,
            targetType: source.target_type,
            target: targetName(source),
          }
        : {
            name: "",
            connection: selectedConnection || undefined,
            targetType: "index",
            target: "",
          },
    );
  };
  const save = async (values: Values) => {
    if (pending) return;
    if (pendingCaIds.has(values.connection)) {
      setError(
        new Error(
          "CA подключения ещё не подтверждён. Завершите настройку подключения.",
        ),
      );
      return;
    }
    setPending(true);
    setError(null);
    try {
      const payload = {
        name: values.name.trim(),
        external_connection_id: values.connection,
        ...externalTargetPayload(values.targetType, values.target.trim()),
      };
      if (editing && editing !== "new")
        await resources.patchExternalSource(editing.id, payload);
      else await resources.createExternalSource(payload);
      setEditing(null);
      setNotice(
        editing === "new"
          ? "Внешний источник создан выключенным."
          : "Внешний источник сохранён. После смены цели проверьте его и включите вручную.",
      );
      await refresh();
    } catch (issue) {
      setError(issue);
    } finally {
      setPending(false);
    }
  };
  const action = async (
    source: ExternalSource,
    kind: "enable" | "disable" | "delete",
  ) => {
    if (pending) return;
    setPending(true);
    setError(null);
    try {
      await resources.sourceAction("external", source.id, kind);
      setConfirmation(null);
      setNotice(
        kind === "delete"
          ? "Удалён только выбранный источник. Подключение сохранено."
          : kind === "enable"
            ? "Цель проверена и источник включён."
            : "Источник выключен.",
      );
      await refresh();
    } catch (issue) {
      if (issue instanceof ApiError && issue.status === 0)
        setUnknownOutcome(true);
      setError(issue);
    } finally {
      setPending(false);
    }
  };
  const ask = (source: ExternalSource, action: "disable" | "delete") => {
    setUnknownOutcome(false);
    setConfirmation({ source, action });
  };

  return (
    <main className={styles.page}>
      <ExternalBreadcrumb />
      <section className={styles.tile}>
        <header className={styles.heading}>
          <div>
            <h2>Внешние источники</h2>
            <p>
              Один доступ к индексеру может обслуживать несколько независимых
              целей.
            </p>
          </div>
          {canWrite && session.has("connections.read") && (
            <Button type="primary" onClick={() => open()}>
              Добавить источник
            </Button>
          )}
        </header>
        {notice && (
          <Alert
            type="success"
            showIcon
            closable
            message={notice}
            onClose={() => setNotice("")}
          />
        )}
        {error !== null && (
          <AppRequestError error={error} onRetry={() => void refresh()} />
        )}
        {session.has("connections.read") && (
          <Select
            aria-label="Фильтр по подключению"
            className={styles.filter}
            value={selectedConnection}
            onChange={(value) =>
              setParams((current) => {
                const next = new URLSearchParams(current);
                if (value) next.set("connection", value);
                else next.delete("connection");
                return next;
              })
            }
            options={[
              { value: "", label: "Все подключения" },
              ...connections.map((connection) => ({
                value: connection.id,
                label: connection.name,
              })),
            ]}
          />
        )}
        <p className={styles.tableHint}>
          Таблица прокручивается по горизонтали: справа есть действия.
        </p>
        <Table
          rowKey="id"
          dataSource={visible}
          loading={loading}
          scroll={{ x: 700 }}
          pagination={{ pageSize: 20 }}
          rowClassName={(source) =>
            source.id === selectedSource ? styles.selected : ""
          }
          columns={[
            {
              title: "Источник",
              dataIndex: "name",
              render: (name: string, source: ExternalSource) => (
                <Link
                  to={`/external-sources?id=${source.id}${selectedConnection ? `&connection=${selectedConnection}` : ""}`}
                >
                  {name}
                </Link>
              ),
            },
            {
              title: "Подключение",
              render: (_: unknown, source: ExternalSource) =>
                connections.find(
                  (item) => item.id === source.external_connection_id,
                )?.name || "Сведения недоступны",
            },
            {
              title: "Цель",
              render: (_: unknown, source: ExternalSource) =>
                `${targetLabel[source.target_type]}: ${targetName(source)}`,
            },
            {
              title: "Состояние",
              render: (_: unknown, source: ExternalSource) => (
                <Tag>
                  {pendingCaIds.has(source.external_connection_id)
                    ? "CA подключения не подтверждён"
                    : source.is_enabled
                      ? "Включён"
                      : "Выключен"}
                </Tag>
              ),
            },
            {
              title: "Действия",
              render: (_: unknown, source: ExternalSource) => (
                <div className={styles.actions}>
                  {session.has("events.read") && (
                    <Link to={`/events?source_id=${source.id}`}>События</Link>
                  )}
                  {canWrite && (
                    <>
                      <Button onClick={() => open(source)}>Изменить</Button>
                      <Button
                        loading={pending}
                        disabled={
                          !source.is_enabled &&
                          pendingCaIds.has(source.external_connection_id)
                        }
                        onClick={() =>
                          source.is_enabled
                            ? ask(source, "disable")
                            : void action(source, "enable")
                        }
                      >
                        {source.is_enabled
                          ? "Выключить"
                          : "Проверить цель и включить"}
                      </Button>
                      <Button danger onClick={() => ask(source, "delete")}>
                        Удалить
                      </Button>
                    </>
                  )}
                </div>
              ),
            },
          ]}
        />
        {!loading && visible.length === 0 && (
          <p>Внешних источников для этого подключения пока нет.</p>
        )}
      </section>
      <Modal
        title={
          editing === "new"
            ? "Новый внешний источник"
            : "Изменить внешний источник"
        }
        open={editing !== null}
        onCancel={() => !pending && setEditing(null)}
        footer={null}
        destroyOnHidden
      >
        <Form
          form={form}
          layout="vertical"
          onFinish={(values) => void save(values)}
        >
          <Form.Item name="name" label="Название" rules={[{ required: true }]}>
            <Input maxLength={120} />
          </Form.Item>
          <Form.Item
            name="connection"
            label="Подключение"
            rules={[{ required: true }]}
          >
            <Select
              options={connections.map((item) => ({
                value: item.id,
                label: pendingCaIds.has(item.id)
                  ? `${item.name} — CA не подтверждён`
                  : item.name,
                disabled: pendingCaIds.has(item.id),
              }))}
            />
          </Form.Item>
          <Form.Item
            name="targetType"
            label="Тип цели"
            rules={[{ required: true }]}
          >
            <Select
              onChange={() => form.setFieldValue("target", "")}
              options={Object.entries(targetLabel).map(([value, label]) => ({
                value,
                label,
              }))}
            />
          </Form.Item>
          <Form.Item
            name="target"
            label="Индекс, маска или поток"
            rules={[{ required: true }]}
          >
            <Input />
          </Form.Item>
          <p>
            Изменение подключения или цели работающего источника выключит его.
            После сохранения проверьте доступность и включите вручную.
          </p>
          <div className={styles.actions}>
            <Button onClick={() => setEditing(null)} disabled={pending}>
              Отмена
            </Button>
            <Button type="primary" htmlType="submit" loading={pending}>
              Сохранить
            </Button>
          </div>
        </Form>
      </Modal>
      <ConfirmationDialog
        open={confirmation !== null}
        pending={pending}
        confirmDisabled={unknownOutcome}
        danger
        title={
          confirmation?.action === "delete"
            ? "Удалить внешний источник?"
            : "Выключить внешний источник?"
        }
        message={
          confirmation
            ? `${confirmation.source.name}: ${confirmation.action === "delete" ? "документы индексера и подключение сохранятся." : "поиск через этот источник остановится."}`
            : ""
        }
        confirmText={
          confirmation?.action === "delete" ? "Удалить" : "Выключить"
        }
        onCancel={() => {
          setConfirmation(null);
          setUnknownOutcome(false);
        }}
        onConfirm={() => {
          if (confirmation)
            void action(confirmation.source, confirmation.action);
        }}
      >
        {unknownOutcome && (
          <div>
            <p>
              Неизвестно, применилось ли действие. Сначала обновите список;
              повтор отправьте вручную после сверки.
            </p>
            <Button
              onClick={() => {
                void refresh().then((loaded) => {
                  if (loaded) setUnknownOutcome(false);
                });
              }}
            >
              Обновить состояние
            </Button>
          </div>
        )}
      </ConfirmationDialog>
    </main>
  );
}
