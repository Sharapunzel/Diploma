import { afterEach, describe, expect, it, vi } from "vitest";
import { ApiClient, ApiError, errorText } from "./client";

afterEach(() => vi.unstubAllGlobals());

describe("ApiClient", () => {
  it.each([200, 201, 204, 205])(
    "always invokes an opt-in decoder for empty success %s",
    async (status) => {
      const fetch = vi.fn().mockResolvedValue(
        new Response(null, {
          status,
          headers: { "X-Request-ID": "empty-id" },
        }),
      );
      vi.stubGlobal("fetch", fetch);
      const decodeResponse = vi.fn(() => {
        throw new Error("required DTO");
      });
      const client = new ApiClient();
      await expect(
        client.request("/required", { decodeResponse }),
      ).rejects.toMatchObject({
        status,
        code: "invalid_response",
        requestId: "empty-id",
      });
      expect(decodeResponse).toHaveBeenCalledExactlyOnceWith("");
      client.cancelPending();
      expect(fetch.mock.calls[0][1].signal.aborted).toBe(false);
    },
  );
  it("preserves empty successes without a decoder and cleans completed requests", async () => {
    const fetch = vi
      .fn()
      .mockResolvedValueOnce(new Response(null, { status: 204 }))
      .mockResolvedValueOnce(new Response(null, { status: 200 }))
      .mockResolvedValueOnce(new Response(null, { status: 205 }));
    vi.stubGlobal("fetch", fetch);
    const client = new ApiClient();
    expect(await client.request("/legacy")).toBeUndefined();
    expect(await client.request("/legacy")).toBeNull();
    expect(await client.request("/legacy")).toBeNull();
    client.cancelPending();
    expect(
      fetch.mock.calls.every(([, options]) => !options.signal.aborted),
    ).toBe(true);
  });
  it("keeps auth/error handling independent of the success decoder without replay", async () => {
    const fetch = vi
      .fn()
      .mockResolvedValueOnce(
        Response.json(
          {
            code: "csrf_invalid",
            message: "private",
            request_id: "csrf-id",
            details: null,
          },
          { status: 403 },
        ),
      )
      .mockResolvedValueOnce(new Response(null, { status: 401 }));
    vi.stubGlobal("fetch", fetch);
    const client = new ApiClient(),
      unauthorized = vi.fn(),
      csrfInvalid = vi.fn().mockResolvedValue(undefined),
      decodeResponse = vi.fn();
    client.setAuthHandlers({ unauthorized, csrfInvalid });
    await expect(
      client.request("/x", { method: "POST", decodeResponse }),
    ).rejects.toMatchObject({ code: "csrf_invalid", requestId: "csrf-id" });
    await expect(
      client.request("/x", { decodeResponse }),
    ).rejects.toMatchObject({ status: 401 });
    expect(csrfInvalid).toHaveBeenCalledTimes(1);
    expect(unauthorized).toHaveBeenCalledTimes(1);
    expect(decodeResponse).not.toHaveBeenCalled();
    expect(fetch).toHaveBeenCalledTimes(2);
    client.cancelPending();
    expect(
      fetch.mock.calls.every(([, options]) => !options.signal.aborted),
    ).toBe(true);
  });
  it("does not decode a response body after cancellation and releases pending state", async () => {
    let finish!: (body: string) => void;
    const body = new Promise<string>((resolve) => {
      finish = resolve;
    });
    const fetch = vi
      .fn()
      .mockResolvedValue({ status: 200, ok: true, text: () => body });
    vi.stubGlobal("fetch", fetch);
    const client = new ApiClient(),
      controller = new AbortController(),
      decodeResponse = vi.fn();
    const request = client.request("/x", {
      signal: controller.signal,
      decodeResponse,
    });
    await Promise.resolve();
    controller.abort();
    finish("{}");
    await expect(request).rejects.toMatchObject({ name: "AbortError" });
    expect(decodeResponse).not.toHaveBeenCalled();
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(new Response("{}")));
    await expect(client.request("/next")).resolves.toEqual({});
  });
  it("uses same-origin cookies and CSRF for all unsafe methods, including search", async () => {
    const fetchMock = vi
      .fn()
      .mockImplementation(() => Promise.resolve(new Response("{}")));
    vi.stubGlobal("fetch", fetchMock);
    const client = new ApiClient();
    client.setCsrf("token");
    for (const method of ["POST", "PUT", "PATCH", "DELETE"]) {
      await client.request("/events/search", { method, body: "{}" });
    }
    expect(fetchMock).toHaveBeenCalledTimes(4);
    for (const [url, options] of fetchMock.mock.calls) {
      expect(url).toBe("/api/v1/events/search");
      expect(options.credentials).toBe("same-origin");
      expect(options.headers.get("X-CSRF-Token")).toBe("token");
    }
  });

  it("keeps caller media type for non-JSON body", async () => {
    const fetchMock = vi.fn().mockResolvedValue(new Response("{}"));
    vi.stubGlobal("fetch", fetchMock);
    await new ApiClient().request("/upload", {
      method: "POST",
      headers: { "Content-Type": "application/x-pem-file" },
      body: "PEM data",
    });
    expect(fetchMock.mock.calls[0][1].headers.get("Content-Type")).toBe(
      "application/x-pem-file",
    );
  });

  it("handles 204, preserves server error fields and does not retry changes", async () => {
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce(new Response(null, { status: 204 }))
      .mockResolvedValueOnce(
        new Response(
          JSON.stringify({
            code: "csrf_invalid",
            message: "Private backend detail",
            request_id: "req-1",
            details: { field: "x" },
          }),
          { status: 403 },
        ),
      );
    vi.stubGlobal("fetch", fetchMock);
    const client = new ApiClient();
    expect(
      await client.request("/auth/logout", { method: "POST" }),
    ).toBeUndefined();
    const error = await client
      .request("/auth/logout", { method: "POST" })
      .catch((value: unknown) => value);
    expect(error).toMatchObject({
      status: 403,
      code: "csrf_invalid",
      requestId: "req-1",
      serverMessage: "Private backend detail",
      details: { field: "x" },
    });
    expect(errorText(error)).not.toContain("Private backend detail");
    expect(errorText(new ApiError(401, "invalid_credentials"))).toBe(
      "Неверное имя пользователя или пароль.",
    );
    expect(errorText(new ApiError(401, "expired"))).toBe(
      "Сессия истекла. Войдите в систему снова.",
    );
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });

  it.each([401, 403, 409, 422, 503])(
    "keeps HTTP status %s and request ID",
    async (status) => {
      vi.stubGlobal(
        "fetch",
        vi.fn().mockResolvedValue(
          new Response("proxy error", {
            status,
            headers: { "X-Request-ID": "proxy-id" },
          }),
        ),
      );
      await expect(new ApiClient().request("/x")).rejects.toMatchObject({
        status,
        code: "http_error",
        requestId: "proxy-id",
      });
    },
  );

  it("rejects malformed successful auth responses", async () => {
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce(new Response("not json"))
      .mockResolvedValueOnce(new Response("{}"))
      .mockResolvedValueOnce(
        new Response(JSON.stringify({ authenticated: false })),
      );
    vi.stubGlobal("fetch", fetchMock);
    const client = new ApiClient();
    await expect(client.methods()).rejects.toMatchObject({
      code: "invalid_response",
    });
    await expect(client.methods()).rejects.toMatchObject({
      code: "invalid_response",
    });
    await expect(client.session()).rejects.toMatchObject({
      code: "invalid_response",
    });
  });

  it("distinguishes network failures and abort during fetch or body read", async () => {
    const client = new ApiClient();
    vi.stubGlobal("fetch", vi.fn().mockRejectedValue(new Error("offline")));
    await expect(client.session()).rejects.toMatchObject({
      status: 0,
      code: "network_error",
    });
    vi.stubGlobal(
      "fetch",
      vi.fn().mockRejectedValue(new DOMException("aborted", "AbortError")),
    );
    await expect(client.session()).rejects.toMatchObject({
      name: "AbortError",
    });
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        status: 200,
        ok: true,
        text: () => Promise.reject(new DOMException("aborted", "AbortError")),
      }),
    );
    await expect(client.session()).rejects.toMatchObject({
      name: "AbortError",
    });
    expect(ApiError).toBeDefined();
  });

  it("localizes the exact resource domain error codes", () => {
    const codes = [
      "source_normalizer_required",
      "source_topic_conflict",
      "topic_identity_changed",
      "topic_identity_history_unknown",
      "source_configuration_changed",
      "external_configuration_changed",
      "archive_delete_requires_worker",
      "parsed_log_bulk_archive_conflict",
    ];
    for (const code of codes) {
      const text = errorText(new ApiError(409, code));
      expect(text).not.toBe("Конфликт данных. Обновите страницу.");
      expect(text.length).toBeGreaterThan(20);
    }
    expect(errorText(new ApiError(409, "source_exists"))).toContain(
      "зарегистрированные источники",
    );
    expect(errorText(new ApiError(403, "indexer_access_denied"))).toContain(
      "Индексер",
    );
  });

  it("shows four distinct safe ingestion security errors", () => {
    const descriptions = [
      errorText(new ApiError(503, "kafka_tls_failed")),
      errorText(new ApiError(503, "kafka_authentication_failed")),
      errorText(new ApiError(503, "kafka_acl_denied")),
      errorText(new ApiError(503, "kafka_security_configuration_invalid")),
    ];
    expect(new Set(descriptions).size).toBe(4);
    expect(descriptions[0]).toContain("сертификат");
    expect(descriptions[1]).toContain("учётные данные");
    expect(descriptions[2]).toContain("прав доступа");
    expect(descriptions[3]).toContain("профилем безопасности");
    expect(descriptions.every((text) => /систем[аы] приёма/i.test(text))).toBe(
      true,
    );
    expect(descriptions.every((text) => !/Kafka|брокер/i.test(text))).toBe(
      true,
    );
  });

  it("explains invalid OIDC callback and public origin safely", () => {
    expect(
      errorText(new ApiError(422, "oidc_callback_origin_invalid")),
    ).toContain("публичным адресом приложения");
    expect(
      errorText(new ApiError(503, "oidc_public_origin_invalid")),
    ).toContain("PUBLIC_ORIGIN");
  });
});
