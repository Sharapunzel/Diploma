import {
  isErrorBody,
  isMethods,
  isSession,
  type Methods,
  type Session,
} from "./dto";

export class ApiError extends Error {
  constructor(
    public status: number,
    public code: string,
    public requestId: string | null = null,
    public serverMessage: string | null = null,
    public details: unknown = null,
  ) {
    super(code);
    this.name = "ApiError";
  }
}

type AuthEventHandlers = {
  unauthorized: () => void;
  csrfInvalid: () => Promise<void>;
};

type ApiRequestOptions = RequestInit & {
  ignoreUnauthorized?: boolean;
  decodeResponse?: (body: string) => unknown;
};

export class ApiClient {
  private csrf: string | null = null;
  private handlers: AuthEventHandlers | null = null;
  private pending = new Set<AbortController>();

  setCsrf(token: string | null) {
    this.csrf = token;
  }

  setAuthHandlers(handlers: AuthEventHandlers | null) {
    this.handlers = handlers;
  }

  cancelPending(except?: AbortSignal) {
    for (const controller of this.pending) {
      if (controller.signal !== except) controller.abort();
    }
  }

  async request<T>(path: string, options: ApiRequestOptions = {}): Promise<T> {
    const {
      ignoreUnauthorized = false,
      decodeResponse,
      ...fetchOptions
    } = options;
    const method = (fetchOptions.method || "GET").toUpperCase();
    const headers = new Headers(fetchOptions.headers);
    if (!["GET", "HEAD", "OPTIONS"].includes(method) && this.csrf) {
      headers.set("X-CSRF-Token", this.csrf);
    }

    const controller = new AbortController();
    const onAbort = () => controller.abort();
    if (fetchOptions.signal?.aborted) controller.abort();
    else
      fetchOptions.signal?.addEventListener("abort", onAbort, { once: true });
    this.pending.add(controller);

    try {
      let response: Response;
      try {
        response = await fetch(`/api/v1${path}`, {
          ...fetchOptions,
          credentials: "same-origin",
          headers,
          signal: controller.signal,
        });
      } catch (error) {
        if (controller.signal.aborted) throw abortError();
        if (isAbort(error)) throw error;
        throw new ApiError(0, "network_error");
      }
      throwIfAborted(controller.signal);

      if (response.status === 204 && !decodeResponse) {
        throwIfAborted(controller.signal);
        return undefined as T;
      }

      let payload: unknown = null;
      try {
        const body = await response.text();
        throwIfAborted(controller.signal);
        if (response.ok && decodeResponse) payload = decodeResponse(body);
        else if (body) payload = JSON.parse(body) as unknown;
      } catch (error) {
        if (controller.signal.aborted) throw abortError();
        if (isAbort(error)) throw error;
        if (response.ok)
          throw new ApiError(
            response.status,
            "invalid_response",
            response.headers.get("X-Request-ID"),
          );
      }

      if (!response.ok) {
        throwIfAborted(controller.signal);
        const body = isErrorBody(payload) ? payload : null;
        const apiError = new ApiError(
          response.status,
          body?.code || "http_error",
          body?.request_id || response.headers.get("X-Request-ID"),
          body?.message || null,
          body?.details ?? null,
        );
        if (response.status === 401 && !ignoreUnauthorized)
          this.handlers?.unauthorized();
        if (
          apiError.code === "csrf_invalid" &&
          !["GET", "HEAD", "OPTIONS"].includes(method)
        ) {
          await this.handlers?.csrfInvalid();
          throwIfAborted(controller.signal);
        }
        throw apiError;
      }
      throwIfAborted(controller.signal);
      return payload as T;
    } finally {
      this.pending.delete(controller);
      fetchOptions.signal?.removeEventListener("abort", onAbort);
    }
  }

  async session(signal?: AbortSignal): Promise<Session> {
    const data = await this.request<unknown>("/auth/session", { signal });
    if (!isSession(data)) throw new ApiError(200, "invalid_response");
    return data;
  }

  async methods(signal?: AbortSignal): Promise<Methods> {
    const data = await this.request<unknown>("/auth/methods", { signal });
    if (!isMethods(data)) throw new ApiError(200, "invalid_response");
    return data;
  }

  async login(
    username: string,
    password: string,
    signal?: AbortSignal,
  ): Promise<Session> {
    const data = await this.request<unknown>("/auth/local/login", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ username, password }),
      signal,
      ignoreUnauthorized: true,
    });
    if (!isSession(data) || !data.authenticated)
      throw new ApiError(200, "invalid_response");
    return data;
  }

  logout(signal?: AbortSignal) {
    return this.request<{ status: string }>("/auth/logout", {
      method: "POST",
      signal,
    });
  }
}

function isAbort(error: unknown): boolean {
  return error instanceof DOMException && error.name === "AbortError";
}

function throwIfAborted(signal: AbortSignal) {
  if (signal.aborted) throw abortError();
}

function abortError() {
  return new DOMException("The operation was aborted", "AbortError");
}

export function errorText(error: unknown): string {
  if (!(error instanceof ApiError)) return "Не удалось выполнить запрос.";
  if (
    error.code === "normalizer_rule_invalid" &&
    error.details &&
    typeof error.details === "object" &&
    "parameter" in error.details &&
    error.details.parameter === "rule_size"
  )
    return "Правило превышает 200 000 байт UTF-8 после серверной сериализации. Сократите правило.";
  const known: Record<string, string> = {
    archive_delete_requires_worker:
      "Архивное событие пока нельзя удалить через эту команду. Обратитесь к администратору.",
    parsed_log_bulk_archive_conflict:
      "Выбранная область содержит архивные события. Удаление не выполнено.",
    kafka_timeout: "Время ожидания системы приёма истекло.",
    kafka_unavailable: "Система приёма недоступна.",
    kafka_tls_failed:
      "Не удалось проверить сертификат системы приёма. Обратитесь к администратору.",
    kafka_authentication_failed:
      "Система приёма отклонила служебные учётные данные. Обратитесь к администратору.",
    kafka_acl_denied:
      "Система приёма отказала в выполнении операции из-за прав доступа. Обратитесь к администратору.",
    kafka_security_configuration_invalid:
      "Адрес системы приёма несовместим с настроенным профилем безопасности.",
    source_enabled: "Сначала выключите источник, затем измените его настройки.",
    source_exists:
      "У подключения есть зарегистрированные источники. Изменить адреса системы приёма или параметры безопасности нельзя.",
    legacy_removal_risk_unavailable:
      "Состояние источника изменилось. Обновите карточку и подтвердите удаление заново.",
    source_archived: "Архивный источник нельзя включить или изменить.",
    source_normalizer_required: "Для включения назначьте готовый нормализатор.",
    source_removal_normalizer_required:
      "Для удаления назначьте готовый нормализатор и включите источник. Затем повторите удаление.",
    source_removal_topic_identity_required:
      "Для удаления включите источник и проверьте прежний канал. Затем повторите удаление.",
    source_topic_conflict: "Канал уже зарегистрирован для текущего поколения.",
    topic_recreated: "Канал был пересоздан. Зарегистрируйте новый источник.",
    topic_identity_changed:
      "Идентичность канала изменилась. Обновите сведения.",
    topic_identity_history_unknown:
      "Идентичность прежнего канала при сохранённой истории неизвестна. Проверьте карточку источника и выберите порядок завершения удаления.",
    normalizer_legacy_incompatible:
      "Правило нормализатора несовместимо с текущим форматом.",
    normalizer_rule_invalid:
      "Правило не прошло серверную проверку. Проверьте указанный вариант и блок.",
    version_conflict:
      "Версия изменилась на сервере. Обновите состояние и разрешите конфликт вручную.",
    cluster_connection_conflict: "Эта система приёма уже подключена.",
    unconfirmed_delivery_action_unavailable:
      "Действие недоступно в текущем состоянии источника.",
    unconfirmed_delivery_not_found:
      "Неподтверждённая доставка больше не обнаружена. Обновите карточку.",
    external_source_conflict: "Эта внешняя цель уже зарегистрирована.",
    source_configuration_changed:
      "Настройки подключения изменились. Обновите состояние перед повтором.",
    external_configuration_changed:
      "Настройки внешнего источника изменились во время проверки. Обновите состояние перед повтором.",
    external_conflict: "Внешнее подключение с такими данными уже существует.",
    external_key_unavailable: "Ключ внешних подключений недоступен.",
    external_key_mismatch:
      "Ключ внешних подключений не соответствует сохранённым данным.",
    indexer_access_denied:
      "Индексер отказал в доступе. Проверьте его учётные данные и права.",
    indexer_untrusted_certificate:
      "Сертификат индексера не доверен. Проверьте CA.",
    indexer_hostname_mismatch:
      "Имя хоста не совпадает с сертификатом индексера.",
    indexer_timeout: "Время ожидания индексера истекло.",
    indexer_unavailable: "Индексер недоступен.",
    indexer_response_too_large: "Ответ индексера слишком велик.",
    indexer_invalid_response: "Индексер вернул некорректный ответ.",
    index_not_found: "Цель не найдена в индексере.",
    invalid_ca: "CA не прошёл проверку. Загрузите публичный PEM сертификат.",
    invalid_ca_media_type: "Для CA требуется PEM файл.",
    oidc_key_unavailable:
      "Ключ шифрования OIDC недоступен. Проверьте защищённый файл на хосте.",
    oidc_configuration_unavailable:
      "Активная конфигурация OIDC недоступна. Войдите локальным администратором и восстановите настройки.",
    oidc_version_conflict:
      "Черновик изменился. Обновите состояние перед следующим действием.",
    oidc_secret_required: "Укажите client secret для проверки провайдера.",
    oidc_trial_required: "Выполните пробный вход для текущей версии черновика.",
    oidc_ca_invalid:
      "CA не прошёл проверку. Загрузите публичный PEM сертификат.",
    oidc_url_invalid: "Введите допустимый абсолютный адрес.",
    oidc_https_required:
      "Для провайдера требуется HTTPS; локальный HTTP допускается только на loopback.",
    oidc_callback_invalid:
      "Callback должен указывать на /api/v1/auth/oidc/callback.",
    oidc_callback_origin_invalid:
      "Callback не совпадает с текущим публичным адресом приложения. Исправьте адрес в черновике.",
    oidc_public_origin_invalid:
      "Публичный адрес приложения на хосте некорректен. Исправьте PUBLIC_ORIGIN; локальный вход доступен.",
    oidc_tls_invalid: "Сертификат провайдера не прошёл проверку.",
    oidc_hostname_mismatch: "Имя провайдера не совпадает с его сертификатом.",
    oidc_unreachable: "Провайдер недоступен.",
    oidc_metadata_invalid: "Discovery провайдера вернул некорректные данные.",
    oidc_metadata_origin_invalid:
      "Адреса OIDC endpoint отличаются от адреса issuer.",
    oidc_jwks_invalid: "Ключи подписи провайдера недоступны или некорректны.",
    oidc_trial_failed:
      "Пробный вход не завершился. Проверьте настройки провайдера и повторите попытку.",
  };
  if (known[error.code]) return known[error.code];
  let message: string;
  if (error.code === "invalid_response")
    message = "Получен некорректный ответ сервера. Повторите попытку.";
  else if (error.code === "csrf_invalid")
    message = "Сессия изменилась. Повторите действие.";
  else if (error.code === "invalid_credentials")
    message = "Неверное имя пользователя или пароль.";
  else if (error.status === 0)
    message =
      "Нет соединения с сервером. Если выполнялось изменение, обновите состояние перед повтором: результат неизвестен.";
  else if (error.status === 401)
    message = "Сессия истекла. Войдите в систему снова.";
  else if (error.status === 403) message = "Недостаточно прав для действия.";
  else if (error.status === 409)
    message = "Конфликт данных. Обновите страницу.";
  else if (error.status === 422) message = "Проверьте введённые данные.";
  else if (error.status >= 500) message = "Сервер временно недоступен.";
  else message = "Не удалось выполнить запрос.";
  return message;
}
