import { useMemo, useState } from "react";
import { Alert, Button, Form, Input, Modal, Select, Steps } from "antd";
import { useStores } from "../../app/providers/StoresProvider";
import { ManagedApi, type ManagedAgent } from "../../app/api/managed";
import { AppRequestError } from "../../app/ui/AppRequestError";
import styles from "../resources/IngestPage.module.css";

const packages = [
  {
    value: "ubuntu2404",
    label: "Ubuntu 24.04 x64",
    file: "diploma-managed-agent_0.1.6+ubuntu2404_amd64.deb",
    install: "sudo dpkg -i <пакет.deb>",
  },
  {
    value: "ubuntu2604",
    label: "Ubuntu 26.04 x64",
    file: "diploma-managed-agent_0.1.6+ubuntu2604_amd64.deb",
    install: "sudo dpkg -i <пакет.deb>",
  },
  {
    value: "debian13",
    label: "Debian 13 x64",
    file: "diploma-managed-agent_0.1.6+debian13_amd64.deb",
    install: "sudo dpkg -i <пакет.deb>",
  },
  {
    value: "rocky",
    label: "Rocky Linux 9.5 / 10.3 x64",
    file: "diploma-managed-agent-0.1.6-1.x86_64.rpm",
    install: "sudo rpm -Uvh <пакет.rpm>",
  },
  {
    value: "windows",
    label: "Windows 11 x64",
    file: "diploma-managed-agent_0.1.6_windows11_x64.msi",
    install: "Установите MSI с правами администратора",
  },
] as const;
function httpsOrigin(value: string) {
  try {
    const url = new URL(value);
    return (
      url.protocol === "https:" &&
      !!url.hostname &&
      !url.username &&
      !url.password &&
      !url.search &&
      !url.hash &&
      (url.pathname === "/" || url.pathname === "") &&
      value.replace(/\/$/, "") === url.origin
    );
  } catch {
    return false;
  }
}

export function AgentInstallWizard({
  open,
  onClose,
  onCreated,
}: {
  open: boolean;
  onClose: () => void;
  onCreated: (agent: ManagedAgent) => void;
}) {
  const { api } = useStores();
  const managed = useMemo(() => new ManagedApi(api), [api]);
  const [form] = Form.useForm<{ name: string; platform: string }>();
  const [step, setStep] = useState(0);
  const [platform, setPlatform] = useState<string>("ubuntu2404");
  const [created, setCreated] = useState<{
    agent_id: string;
    registration_code: string;
    expires_at: string;
  } | null>(null);
  const [agent, setAgent] = useState<ManagedAgent | null>(null);
  const [serverUrl, setServerUrl] = useState(
    window.location.protocol === "https:" ? window.location.origin : "https://",
  );
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const selected =
    packages.find((item) => item.value === platform) || packages[0];
  const validServer = httpsOrigin(serverUrl);
  const windows = selected.value === "windows";
  const enroll = windows
    ? "& 'C:\\Program Files\\Diploma Managed Agent\\managed-agent.exe' enroll --server https://<адрес-приложения> --ca <CA.pem>"
    : "sudo /opt/diploma-managed-agent/managed-agent enroll --server https://<адрес-приложения> --ca <CA.pem>";

  const create = async () => {
    if (pending) return;
    const values = await form.validateFields();
    setPending(true);
    setError(null);
    try {
      const result = await managed.createAgent(
        values.name,
        values.platform === "windows" ? "windows" : "linux",
      );
      setCreated(result);
      setStep(1);
      const detail = await managed.agent(result.agent_id);
      setAgent(detail);
      onCreated(detail);
    } catch (issue) {
      setError(issue);
    } finally {
      setPending(false);
    }
  };
  const check = async () => {
    if (!created || pending) return;
    setPending(true);
    setError(null);
    try {
      const detail = await managed.agent(created.agent_id);
      setAgent(detail);
      onCreated(detail);
      if (detail.registered) setStep(2);
    } catch (issue) {
      setError(issue);
    } finally {
      setPending(false);
    }
  };
  const close = () => {
    if (pending) return;
    onClose();
    setCreated(null);
    setAgent(null);
    setStep(0);
    form.resetFields();
  };

  return (
    <Modal
      title="Установка агента"
      open={open}
      onCancel={close}
      footer={null}
      width={920}
      destroyOnHidden
    >
      <Steps
        current={step}
        items={[
          { title: "Платформа" },
          { title: "Установка и регистрация" },
          { title: "Проверка связи" },
        ]}
        responsive
      />
      {error !== null && (
        <AppRequestError error={error} onRetry={() => void check()} />
      )}
      {step === 0 && (
        <section className={styles.tile}>
          <h3>Хост и пакет</h3>
          <p>
            Пакет содержит службу управления и Fluent Bit. Выберите точную
            поддерживаемую ОС.
          </p>
          <Form
            form={form}
            layout="vertical"
            initialValues={{ platform: "ubuntu2404" }}
          >
            <Form.Item
              name="name"
              label="Название агента"
              rules={[{ required: true }]}
            >
              <Input maxLength={120} />
            </Form.Item>
            <Form.Item
              name="platform"
              label="Операционная система"
              rules={[{ required: true }]}
            >
              <Select
                onChange={setPlatform}
                options={packages.map(({ value, label }) => ({ value, label }))}
              />
            </Form.Item>
          </Form>
          <p>
            Пакет: <strong className={styles.value}>{selected.file}</strong>.
            Сверьте SHA-256 по манифесту <code>SHA256SUMS-0.1.6.txt</code>.
          </p>
          <Button
            type="primary"
            loading={pending}
            onClick={() => void create()}
          >
            Создать регистрацию
          </Button>
        </section>
      )}
      {step >= 1 && (
        <section className={styles.tile}>
          <h3>Установка на хосте</h3>
          <p>
            Получите пакет{" "}
            <strong className={styles.value}>{selected.file}</strong> из
            комплекта приложения, сверьте хеш, затем выполните установку с
            правами администратора.
          </p>
          <pre className={styles.value}>{selected.install}</pre>
          <p>
            Укажите HTTPS адрес приложения, доступный с хоста агента. Агенту
            нужен доверенный CA и совпадение имени в сертификате; проверку TLS
            отключать нельзя.
          </p>
          <Input
            aria-label="HTTPS адрес приложения для агента"
            value={serverUrl}
            onChange={(event) => setServerUrl(event.target.value)}
            placeholder="https://app.example"
          />
          {validServer ? (
            <pre className={styles.value}>
              {enroll.replace("https://<адрес-приложения>", serverUrl)}
            </pre>
          ) : (
            <Alert
              type="warning"
              message="Введите HTTPS адрес перед выполнением команды регистрации."
            />
          )}
          <p>
            Команда запросит одноразовый код интерактивно. Постоянные секреты в
            команду не вводятся.
          </p>
          {created && (
            <Alert
              type="warning"
              showIcon
              message={
                <span>
                  Одноразовый код (до{" "}
                  {new Date(created.expires_at).toLocaleString("ru-RU")}):{" "}
                  <code>{created.registration_code}</code>
                </span>
              }
              description="Скопируйте код сейчас. После закрытия восстановить его нельзя; при истечении потребуется новая регистрация."
            />
          )}
          <Button loading={pending} onClick={() => void check()}>
            Проверить регистрацию
          </Button>
          {agent && (
            <p>
              Состояние:{" "}
              {agent.registered
                ? "зарегистрирован, ожидаем свежего сигнала хоста"
                : "регистрация ещё не подтверждена"}
              . Последняя связь:{" "}
              {agent.last_seen_at
                ? new Date(agent.last_seen_at).toLocaleString("ru-RU")
                : "неизвестна"}
              .
            </p>
          )}
        </section>
      )}
      {step === 2 && (
        <Alert
          type="info"
          showIcon
          message="Регистрация подтверждена сервером"
          description="Это ещё не подтверждает запуск службы и чтение журналов. Проверьте свежий сигнал и состояние входов в карточке агента."
        />
      )}
      <div className={styles.actions}>
        <Button onClick={close}>Закрыть</Button>
      </div>
    </Modal>
  );
}
