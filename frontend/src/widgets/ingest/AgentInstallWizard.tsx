import { useEffect, useMemo, useRef, useState } from "react";
import {
  Alert,
  Button,
  Checkbox,
  Form,
  Input,
  Modal,
  Select,
  Spin,
  Steps,
} from "antd";
import { useStores } from "../../app/providers/StoresProvider";
import { ManagedApi, type ManagedAgent } from "../../app/api/managed";
import { ApiError } from "../../app/api/client";
import { AppRequestError } from "../../app/ui/AppRequestError";
import { FieldHelp } from "../../shared/ui/FieldHelp";
import {
  managedAgentManifest,
  managedAgentPackages,
} from "../../features/agents/managedPackages";
import styles from "../../shared/ui/IngestLayout.module.css";

type UnknownRegistration = {
  key: string;
  userId: string | null;
  baselineIds: string[];
  name: string;
  platform: string;
  osKind: "linux" | "windows";
  state: "unread" | "pending" | "ambiguous" | "unavailable";
  candidateId?: string;
  candidateRegistered?: boolean;
};

const intentStorageKey = "diploma:managed-agent-create-intent";

function savedIntent(userId: string | null): UnknownRegistration | null {
  try {
    const raw = sessionStorage.getItem(intentStorageKey);
    if (!raw) return null;
    const value = JSON.parse(raw) as UnknownRegistration;
    return value.key && value.userId === userId ? value : null;
  } catch {
    return null;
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
  const { api, session } = useStores();
  const userId = session.data?.user?.id ?? null;
  const onCreatedRef = useRef(onCreated);
  onCreatedRef.current = onCreated;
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
  const [codeExpired, setCodeExpired] = useState(false);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const [unknownRegistration, setUnknownRegistration] =
    useState<UnknownRegistration | null>(() =>
      session.state === "loading" ? null : savedIntent(userId),
    );
  const [recoveryNotice, setRecoveryNotice] = useState("");
  const [oldRegistrationResolved, setOldRegistrationResolved] = useState(false);
  const selected =
    managedAgentPackages.find((item) => item.value === platform) ||
    managedAgentPackages[0];
  const windows = selected.value === "windows";
  const setup = windows
    ? "& '<выбранный каталог>\\managed-agent.exe' setup"
    : "sudo /opt/diploma-managed-agent/managed-agent setup";

  useEffect(() => {
    if (session.state !== "loading")
      setUnknownRegistration(savedIntent(userId));
  }, [session.state, userId]);

  const updateUnknownRegistration = (value: UnknownRegistration | null) => {
    if (value) sessionStorage.setItem(intentStorageKey, JSON.stringify(value));
    else sessionStorage.removeItem(intentStorageKey);
    setUnknownRegistration(value);
  };

  useEffect(() => {
    if (!open || !created || agent?.registered) return;
    const expiresAt = Date.parse(created.expires_at);
    if (!Number.isFinite(expiresAt)) return;
    const timer = window.setTimeout(
      () => setCodeExpired(true),
      Math.max(0, expiresAt - Date.now()),
    );
    return () => window.clearTimeout(timer);
  }, [open, created, agent?.registered]);

  useEffect(() => {
    if (!open || !created || agent?.registered) return;
    let active = true;
    let timer: number;
    const observe = async () => {
      try {
        const detail = await managed.agent(created.agent_id);
        if (!active) return;
        setAgent(detail);
        setError(null);
        if (detail.registered) {
          setCreated((current) =>
            current ? { ...current, registration_code: "" } : current,
          );
          onCreatedRef.current(detail);
          setStep(2);
          return;
        }
      } catch (issue) {
        if (active) setError(issue);
      }
      if (active) timer = window.setTimeout(() => void observe(), 3000);
    };
    timer = window.setTimeout(() => void observe(), 3000);
    return () => {
      active = false;
      window.clearTimeout(timer);
    };
  }, [open, created, agent?.registered, managed]);

  useEffect(() => {
    if (!open || !unknownRegistration || step !== 0) return;
    form.setFieldsValue({
      name: unknownRegistration.name,
      platform: unknownRegistration.platform,
    });
    setPlatform(unknownRegistration.platform);
  }, [open, unknownRegistration, step, form]);

  const submitIntent = async (intent: UnknownRegistration) => {
    sessionStorage.setItem(intentStorageKey, JSON.stringify(intent));
    setPending(true);
    setError(null);
    setRecoveryNotice("");
    try {
      const result = await managed.createAgent(
        intent.name,
        intent.osKind,
        intent.key,
      );
      updateUnknownRegistration(null);
      setCreated(result);
      setCodeExpired(false);
      setPlatform(intent.platform);
      setStep(1);
      try {
        const detail = await managed.agent(result.agent_id);
        setAgent(detail);
        if (detail.registered) {
          setCreated({ ...result, registration_code: "" });
          setStep(2);
        }
        onCreatedRef.current(detail);
      } catch (issue) {
        setError(issue);
      }
    } catch (issue) {
      if (
        issue instanceof ApiError &&
        (issue.status === 0 || issue.code === "invalid_response")
      ) {
        updateUnknownRegistration({ ...intent, state: "unread" });
      } else if (
        issue instanceof ApiError &&
        issue.code === "registration_code_unavailable"
      ) {
        updateUnknownRegistration({ ...intent, state: "unavailable" });
        setRecoveryNotice(
          "Одноразовый код уже использован или истёк. Прочитайте список и карточку возможного агента; новый код для этой записи не раскрывается.",
        );
      } else if (
        issue instanceof ApiError &&
        issue.code === "idempotency_key_conflict"
      ) {
        updateUnknownRegistration({ ...intent, state: "ambiguous" });
      } else {
        updateUnknownRegistration({ ...intent, state: "unread" });
      }
      setError(issue);
    } finally {
      setPending(false);
    }
  };
  const create = async () => {
    if (pending || unknownRegistration) return;
    setPending(true);
    setError(null);
    try {
      const values = await form.validateFields();
      const baselineIds = (await managed.agents()).map((item) => item.agent_id);
      const osKind = values.platform === "windows" ? "windows" : "linux";
      const intent: UnknownRegistration = {
        key: crypto.randomUUID(),
        userId,
        baselineIds,
        name: values.name,
        platform: values.platform,
        osKind,
        state: "unread",
      };
      await submitIntent(intent);
    } catch (issue) {
      setError(issue);
      setPending(false);
    }
  };
  const retryUnknownRegistration = () => {
    if (
      !unknownRegistration ||
      pending ||
      unknownRegistration.state === "unavailable" ||
      unknownRegistration.state === "ambiguous"
    )
      return;
    void submitIntent(unknownRegistration);
  };
  const beginNewRegistration = () => {
    if (
      !unknownRegistration ||
      unknownRegistration.state !== "unavailable" ||
      !oldRegistrationResolved ||
      pending
    )
      return;
    updateUnknownRegistration(null);
    setOldRegistrationResolved(false);
    setError(null);
    setRecoveryNotice(
      "Начните новую регистрацию: следующий запрос получит новый идентификатор операции и новый одноразовый код.",
    );
  };
  const readUnknownRegistration = async () => {
    if (!unknownRegistration || pending) return;
    setPending(true);
    setError(null);
    try {
      const agents = await managed.agents();
      const added = agents.filter(
        (item) =>
          !unknownRegistration.baselineIds.includes(item.agent_id) &&
          item.name === unknownRegistration.name &&
          item.os_kind === unknownRegistration.osKind,
      );
      if (!added.length) {
        setRecoveryNotice(
          unknownRegistration.state === "unavailable"
            ? "Подходящая запись пока не найдена. Код этой операции уже недоступен; проверьте список позднее и завершите прежнюю регистрацию до создания новой."
            : "Новая запись пока не видна. Первое создание ещё может завершиться; безопасный повтор использует тот же ключ.",
        );
        return;
      }
      if (added.length !== 1) {
        setRecoveryNotice(
          unknownRegistration.state === "unavailable"
            ? "Найдено несколько похожих записей. Проверьте их карточки и завершите прежнюю регистрацию до создания новой."
            : "Найдено несколько похожих записей. Список не доказывает, какая относится к потерянному запросу; безопасный повтор по прежнему ключу остаётся доступен.",
        );
        return;
      }
      const candidate = added[0];
      const detail = await managed.agent(candidate.agent_id);
      updateUnknownRegistration({
        ...unknownRegistration,
        state:
          unknownRegistration.state === "unavailable"
            ? "unavailable"
            : "pending",
        candidateId: detail.agent_id,
        candidateRegistered: detail.registered,
      });
      setRecoveryNotice(
        detail.registered
          ? "Найдена подходящая зарегистрированная запись. Проверьте её карточку: список не доказывает соответствие потерянному запросу. Код повторно не раскрывается."
          : unknownRegistration.state === "unavailable"
            ? "Найдена подходящая запись без подтверждённой регистрации. Код уже недоступен; завершите эту запись перед созданием новой."
            : "Найдена подходящая запись без подтверждённой регистрации. Если код ещё действует, безопасный повтор с тем же ключом восстановит его.",
      );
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
    setCodeExpired(false);
    setAgent(null);
    setStep(0);
    setPlatform("ubuntu2404");
    setRecoveryNotice("");
    setOldRegistrationResolved(false);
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
      <div className={styles.wizardContent}>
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
          <AppRequestError
            error={error}
            actionLabel="Скрыть"
            onRetry={() => setError(null)}
          />
        )}
        {recoveryNotice && (
          <Alert type="info" showIcon message={recoveryNotice} />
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
                label={
                  <span className={styles.fieldLabel}>
                    Название агента
                    <FieldHelp
                      name="Название агента"
                      text="Подпись для поиска агента в приложении. Имя хоста агент сообщит после регистрации."
                    />
                  </span>
                }
                rules={[{ required: true }]}
              >
                <Input maxLength={120} />
              </Form.Item>
              <Form.Item
                name="platform"
                label={
                  <span className={styles.fieldLabel}>
                    Операционная система
                    <FieldHelp
                      name="Операционная система"
                      text="Выберите точную систему целевого хоста: от неё зависит установочный пакет."
                    />
                  </span>
                }
                rules={[{ required: true }]}
              >
                <Select
                  onChange={setPlatform}
                  options={managedAgentPackages.map(({ value, label }) => ({
                    value,
                    label,
                  }))}
                />
              </Form.Item>
            </Form>
            <p>
              Пакет: <strong className={styles.value}>{selected.file}</strong>.
            </p>
            <p>
              SHA-256: <code className={styles.value}>{selected.sha256}</code>.
              Сверьте с манифестом <code>{managedAgentManifest}</code>.
            </p>
            {unknownRegistration && (
              <Alert
                type="warning"
                showIcon
                message="Результат создания регистрации неизвестен"
                description={
                  <div className={styles.formFields}>
                    <span>
                      {unknownRegistration.state === "unavailable"
                        ? "Код этой операции использован или истёк. Новый код для неё не выдаётся. Прочитайте карточку возможной записи и при необходимости отзовите и удалите незарегистрированного агента."
                        : unknownRegistration.state === "ambiguous"
                          ? "Список не позволяет надёжно сопоставить запись с потерянным запросом. Проверьте записи в карточках агентов; новый запрос здесь заблокирован."
                          : unknownRegistration.state === "pending"
                            ? "Найдена подходящая запись. Код можно безопасно восстановить повтором с тем же ключом, если он ещё действует и не использован."
                            : "Ответ сервера потерян. Один пустой список не доказывает, что запрос не завершится. Повтор с тем же ключом не создаст второго агента."}
                    </span>
                    {unknownRegistration.candidateId && (
                      <a href={`/agents/${unknownRegistration.candidateId}`}>
                        Открыть карточку возможного агента
                      </a>
                    )}
                  </div>
                }
              />
            )}
            {unknownRegistration && (
              <div className={styles.actions}>
                <Button
                  loading={pending}
                  onClick={() => void readUnknownRegistration()}
                >
                  Прочитать список агентов
                </Button>
                {unknownRegistration.state !== "unavailable" &&
                  unknownRegistration.state !== "ambiguous" && (
                    <Button
                      type="primary"
                      loading={pending}
                      onClick={retryUnknownRegistration}
                    >
                      Повторить с тем же ключом
                    </Button>
                  )}
              </div>
            )}
            {unknownRegistration?.state === "unavailable" && (
              <div className={styles.formFields}>
                <Checkbox
                  checked={oldRegistrationResolved}
                  onChange={(event) =>
                    setOldRegistrationResolved(event.target.checked)
                  }
                >
                  Я проверил список агентов и завершил прежнюю
                  незарегистрированную запись или убедился, что агент уже
                  зарегистрирован.
                </Checkbox>
                <Button
                  disabled={!oldRegistrationResolved || pending}
                  onClick={beginNewRegistration}
                >
                  Начать новую регистрацию после проверки
                </Button>
              </div>
            )}
            <Button
              type="primary"
              loading={pending}
              disabled={!!unknownRegistration}
              onClick={() => void create()}
            >
              Создать регистрацию
            </Button>
            {pending && (
              <span className={styles.actionProgress} role="status">
                <Spin size="small" />
                <span>Создаётся регистрация или читается её состояние…</span>
              </span>
            )}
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
            <p>
              SHA-256: <code className={styles.value}>{selected.sha256}</code>.
            </p>
            <pre className={styles.value}>{selected.install}</pre>
            <p>
              На целевом хосте локальная настройка запросит HTTPS-адрес
              приложения, доверие к сертификату (системное хранилище или файл
              CA) и одноразовый код. Проверка имени и цепочки сертификата
              обязательна.
            </p>
            {windows && (
              <p>
                Выберите новую папку внутри 64-битного Program Files или
                существующую пустую защищённую папку. После установки откройте
                PowerShell от имени администратора и подставьте фактически
                выбранный каталог в команду ниже. При ошибке исправьте данные и
                повторите эту команду.
              </p>
            )}
            <pre className={styles.value}>{setup}</pre>
            <p>
              Код вводится скрыто в локальном мастере. Не передавайте его в
              аргументах команды или свойствах установщика.
            </p>
            {codeExpired && !agent?.registered ? (
              <Alert
                type="warning"
                showIcon
                message="Срок одноразового кода истёк"
                description="Закройте мастер и создайте новую регистрацию, если сервер не подтвердит текущую. Проверка уже отправленной регистрации продолжается автоматически."
              />
            ) : created?.registration_code ? (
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
                description="Скопируйте код сейчас. После закрытия мастер его больше не показывает; при истечении потребуется новая регистрация."
              />
            ) : null}
            {!agent?.registered && !codeExpired && (
              <span className={styles.actionProgress} role="status">
                <Spin size="small" />
                <span>Ожидается подтверждение регистрации…</span>
              </span>
            )}
            <Alert
              type={
                agent?.registered ? "success" : codeExpired ? "warning" : "info"
              }
              showIcon
              aria-live="polite"
              message={
                agent?.registered
                  ? "Регистрация подтверждена сервером"
                  : codeExpired
                    ? "Регистрация не подтверждена до истечения кода"
                    : "Ожидается регистрация агента"
              }
              description={`${agent?.registered ? "Регистрация ещё не подтверждает запуск службы и чтение журналов. Проверьте свежий сигнал в карточке агента." : codeExpired ? "Сервер всё ещё проверяется: подтверждение принятого ранее кода может появиться позже." : "Приложение наблюдает за регистрацией автоматически."} Последняя связь: ${agent?.last_seen_at ? new Date(agent.last_seen_at).toLocaleString("ru-RU") : "неизвестна"}.`}
            />
          </section>
        )}
        <div className={`${styles.actions} ${styles.wizardFooter}`}>
          <Button onClick={close}>Закрыть</Button>
        </div>
      </div>
    </Modal>
  );
}
