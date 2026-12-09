/*
 * Copyright 2024 ScopeDB, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import {
  AppendRowsError,
  asScopeDBError,
  ScopeDBError,
  writeErrorDetailsFromCause,
} from "./errors.js";
import type {
  AppendRowError,
  AppendRowsErrorPayload,
  AppendRowsResult,
  ChunkedStatementSnapshot,
  ResultSetMetadata,
  StatementCancelResult,
  StatementErrorDetails,
  StatementRequest,
  StatementResultSet,
  StatementSnapshot,
  StatementSnapshotFinished,
  StatementSubmission,
} from "./protocol.js";
import {
  Catalog,
  type CatalogOptions,
  decodeTableStats,
  normalizeCatalogDefinition,
  type TableStats,
  validateCatalogResponse,
} from "./catalog.js";
import type { ResultSet } from "./result.js";
import { canonicalStatementId, isDataType } from "./protocol.js";
import { Statement, StatementHandle } from "./statement.js";
import type { WaitOptions } from "./statement.js";
import {
  byteLength,
  MAX_APPEND_BODY_BYTES,
  MAX_APPEND_ROWS,
  writeTimeoutConfig,
} from "./stream-internals.js";
import { Table, type TableOptions } from "./table.js";
import { SDK_VERSION } from "./version.js";

export interface RequestOptions {
  signal?: AbortSignal;
}

export interface WriteOptions extends RequestOptions {
  /** Per-request timeout in milliseconds; undefined inherits, null disables the SDK deadline. */
  timeoutMs?: number | null;
}

export interface ClientOptions {
  fetch?: typeof globalThis.fetch;
  /**
   * Timeout for each table append or catalog mutation, including its
   * response body, in milliseconds. Defaults to 30,000; null disables the SDK deadline, positive integers override it.
   * The budget starts after local encoding, compression, and request preparation.
   * Stream attemptTimeoutMs settings override this default. A timeout does not
   * roll back the write; its commit outcome can be unknown.
   */
  writeTimeoutMs?: number | null;
  /** Default headers sent with every request. */
  headers?: ConstructorParameters<typeof Headers>[0];
  /**
   * ScopeDB API key. It is sent as a Bearer credential and must only be used
   * from trusted server-side code. It takes precedence over an
   * `Authorization` value in `headers`.
   */
  apiKey?: string;
}

export class Client {
  private readonly endpoint: URL;
  private readonly fetchFn: typeof globalThis.fetch;
  private readonly defaultHeaders: Headers;
  private readonly writeTimeoutMs: number | null;

  constructor(endpoint: string | URL, options: ClientOptions = {}) {
    this.writeTimeoutMs = writeTimeoutConfig(
      "writeTimeoutMs",
      options.writeTimeoutMs === undefined ? 30_000 : options.writeTimeoutMs,
    );
    try {
      this.endpoint = normalizeEndpoint(endpoint);
    } catch (cause) {
      throw new ScopeDBError("ConfigInvalid", "failed to parse endpoint", {
        cause,
      });
    }

    const fetchFn = options.fetch ?? globalThis.fetch;
    // Some Web runtimes require fetch to be called without an arbitrary
    // receiver. Calling a stored function as `this.fetchFn()` would otherwise
    // pass the Client instance as `this` and fail with an illegal invocation.
    this.fetchFn = (input, init) => fetchFn(input, init);
    this.defaultHeaders = new Headers(options.headers);
    const apiKey = options.apiKey;
    if (apiKey !== undefined) {
      if (apiKey.length === 0) {
        throw new ScopeDBError("ConfigInvalid", "apiKey must not be empty");
      }
      this.defaultHeaders.set("Authorization", `Bearer ${apiKey}`);
    }
  }

  statement(scopeql: string): Statement {
    return Statement.create(this, scopeql);
  }

  statementHandle(statementId: string): StatementHandle {
    return StatementHandle.create(this, statementId);
  }

  table(table: string, options: TableOptions = {}): Table {
    return Table.create(this, table, options);
  }

  /**
   * Executes a ScopeQL statement and returns all rows.
   *
   * Shorthand for `client.statement(scopeql).execute(options)`.
   *
   * @example
   * const result = await client.query("FROM events SELECT * LIMIT 10");
   * for (const row of result.toObjects()) {
   *   console.log(row);
   * }
   */
  async query(scopeql: string, options: WaitOptions = {}): Promise<ResultSet> {
    return this.statement(scopeql).execute(options);
  }

  catalog(): Catalog {
    return Catalog.create((method, path, definition, options) =>
      this.catalogRequest(method, path, definition, options, (value, response) => {
        const etag = response.headers.get("etag");
        if (!isRecord(value) || !etag) {
          throw new Error("invalid catalog response or missing ETag");
        }
        validateCatalogResponse(value, path, method);
        return { body: value, version: etag };
      })
    );
  }

  /** @internal */
  async tableStats(
    database: string,
    schema: string,
    table: string,
    options: RequestOptions,
  ): Promise<TableStats> {
    return this.catalogRequest(
      "GET",
      ["databases", database, "schemas", schema, "tables", table, "stats"],
      undefined,
      options,
      decodeTableStats,
    );
  }

  private async catalogRequest<T>(
    method: string,
    path: string[],
    definition: unknown,
    options: CatalogOptions,
    decode: (value: unknown, response: Response) => T,
  ): Promise<T> {
    const url = this.resourceUrl(["catalog", ...path]);
    if (options.dryRun) url.searchParams.set("dry_run", "true");
    if (options.allowDestructive) {
      url.searchParams.set("allow_destructive", "true");
    }
    const headers = new Headers();
    if (options.expectedVersion !== undefined) headers.set("If-Match", options.expectedVersion);
    const body = definition === undefined
      ? undefined
      : JSON.stringify(normalizeCatalogDefinition(definition, path));
    options.signal?.throwIfAborted();
    // ScopeDB 0.6 Catalog handlers decode JSON directly without request decompression.
    const prepared = this.prepareRequest(url, { method, headers, body });
    const mutation = method !== "GET";
    const writing = mutation && !options.dryRun;
    const controller = new AbortController();
    const abort = () => controller.abort(options.signal?.reason);
    const timeoutMs = mutation
      ? writeTimeoutConfig(
        "timeoutMs",
        options.timeoutMs === undefined
          ? this.writeTimeoutMs
          : options.timeoutMs,
      )
      : null;
    options.signal?.addEventListener("abort", abort, { once: true });
    const timer = timeoutMs === null
      ? undefined
      : setTimeout(() =>
        controller.abort(
          new DOMException("catalog request timed out", "TimeoutError"),
        ), timeoutMs);
    let rejectAborted!: () => void;
    const aborted = new Promise<never>((_resolve, reject) => {
      rejectAborted = () => reject(controller.signal.reason);
      controller.signal.addEventListener("abort", rejectAborted, {
        once: true,
      });
    });
    let response: Response | undefined;
    let failure: ScopeDBError | undefined;
    try {
      return await Promise.race([
        (async () => {
          response = await this.sendRequest(prepared.url, {
            ...prepared.init,
            signal: controller.signal,
          });
          if (!response.ok) {
            const { error, valid } = await decodeHttpError(response);
            failure = error;
            if (writing) {
              const rejected = valid && response.status >= 400 && response.status < 500 &&
                response.status !== 408 && failure.code !== undefined;
              failure = new ScopeDBError("CatalogFailed", failure.message, {
                ...failure,
                cause: failure,
                catalogOutcome: rejected ? "rejected" : "unknown",
                status: rejected ? "permanent" : "persistent",
              });
              for (const [key, value] of error.context()) failure.withContext(key, value);
            }
            throw failure;
          }
          const value: unknown = await response.json();
          return decode(value, response);
        })(),
        aborted,
      ]);
    } catch (cause) {
      if (failure !== undefined && cause === failure) throw cause;
      throw new ScopeDBError(
        "CatalogFailed",
        writing
          ? "catalog commit outcome is unknown"
          : "failed to read catalog",
        {
          cause,
          catalogOutcome: writing ? "unknown" : undefined,
          writeDetails: writing
            ? writeErrorDetailsFromCause(cause) ?? (options.signal?.aborted
              ? { reason: "cancelled", outcome: "ambiguous" }
              : undefined)
            : undefined,
          status: writing
            ? "persistent"
            : cause instanceof ScopeDBError
            ? cause.status()
            : "permanent",
          ...(response === undefined ? {} : responseMetadata(response)),
        },
      );
    } finally {
      clearTimeout(timer);
      options.signal?.removeEventListener("abort", abort);
      controller.signal.removeEventListener("abort", rejectAborted);
    }
  }

  /**
   * Appends at most 8 MiB of uncompressed newline-delimited JSON.
   * @internal Transport used by Table and AppendStream.
   */
  async appendRows(
    database: string,
    schema: string,
    table: string,
    ndjson: string,
    options: WriteOptions = {},
  ): Promise<AppendRowsResult> {
    options.signal?.throwIfAborted();
    const uncompressedBytes = byteLength(ndjson);
    if (uncompressedBytes > MAX_APPEND_BODY_BYTES) {
      const message =
        `append payload requires ${uncompressedBytes} bytes, exceeds the ${MAX_APPEND_BODY_BYTES}-byte append limit`;
      throw new AppendRowsError(
        {
          message,
          status: "failed",
          row_errors: [],
          row_errors_truncated: false,
        },
        message,
      );
    }
    const expectedRows = countNDJSONRows(ndjson);
    if (expectedRows > MAX_APPEND_ROWS) {
      const message =
        `append payload contains ${expectedRows} rows, exceeds the ${MAX_APPEND_ROWS}-row append limit`;
      throw new AppendRowsError({
        message,
        status: "failed",
        row_errors: [],
        row_errors_truncated: false,
      }, message);
    }
    const { body } = await gzipJsonRequestBody(ndjson);
    const url = this.resourceUrl([
      "catalog",
      "databases",
      database,
      "schemas",
      schema,
      "tables",
      table,
      "ingest",
    ]);
    return this.appendRequest(
      url,
      {
        method: "POST",
        headers: {
          "Content-Type": "application/x-ndjson",
          "Content-Encoding": "gzip",
        },
        body,
      },
      options,
      (value) => {
        const wire = expectResponse(
          value,
          isAppendRowsResult,
          "append response",
        );
        const result: AppendRowsResult = {
          status: "succeeded",
          num_rows_inserted: wire.num_rows_inserted,
        };
        if (result.num_rows_inserted !== expectedRows) {
          throw new ScopeDBError(
            "Unexpected",
            `table append response reported ${result.num_rows_inserted} inserted rows for a ${expectedRows}-row request`,
          );
        }
        return result;
      },
    );
  }

  /** @internal Transport used by Statement.submit(). */
  async submitStatement(
    request: StatementRequest,
    options: RequestOptions = {},
  ): Promise<StatementSubmission> {
    const url = this.resourceUrl(["statements"]);
    try {
      const raw = await this.requestJson(url, {
        method: "POST",
        body: JSON.stringify(request),
        signal: options.signal,
      });
      if (isChunkedStatementSnapshot(raw)) return { kind: "chunked", manifest: raw };
      const snapshot = expectResponse(raw, isStatementSnapshot, "statement response");
      return { kind: "snapshot", snapshot };
    } catch (cause) {
      if (options.signal?.aborted || !(cause instanceof ScopeDBError)) throw cause;
      const status = cause.httpStatus;
      // A transport failure or a gateway response cannot prove
      // that submission was rejected. Replaying a mutating statement may run it twice.
      if (
        (status === undefined && cause.isTemporary()) ||
        (status !== undefined && status >= 500) || status === 408 ||
        (status === 429 && (cause.code === undefined || cause.context().has("response")))
      ) {
        throw new ScopeDBError("Unexpected", "statement submission outcome is unknown", {
          cause,
          code: "statement_submission_outcome_unknown",
          status: "persistent",
          httpStatus: cause.httpStatus,
          requestId: cause.requestId,
          retryAfterMs: cause.retryAfterMs,
          serverRetryable: cause.serverRetryable,
          details: cause.details,
        });
      }
      if (status !== 429 && cause.isTemporary()) cause.setPermanent();
      throw cause;
    }
  }

  /** @internal Transport used by StatementHandle.refresh(). */
  async fetchStatement(
    statementId: string,
    options: RequestOptions = {},
  ): Promise<StatementSnapshot> {
    const url = this.resourceUrl(["statements", statementId]);
    const { value: raw, status } = await this.requestJsonWithStatus(url, {
      method: "GET",
      signal: options.signal,
    });
    if (isChunkedStatementSnapshot(raw)) {
      if (canonicalStatementId(raw.statement_id) !== canonicalStatementId(statementId)) {
        throw new ScopeDBError("Unexpected", "statement response ID does not match the handle", {
          httpStatus: status,
        });
      }
      return this.hydrateChunkedStatement(statementId, raw, options);
    }
    const snapshot = expectResponse(raw, isStatementSnapshot, "statement response");
    if (canonicalStatementId(snapshot.statement_id) !== canonicalStatementId(statementId)) {
      throw new ScopeDBError("Unexpected", "statement response ID does not match the handle", {
        httpStatus: status,
      });
    }
    return snapshot;
  }

  /** @internal */
  async hydrateChunkedStatement(
    statementId: string,
    manifest: ChunkedStatementSnapshot,
    options: RequestOptions = {},
  ): Promise<StatementSnapshotFinished> {
    return withCallerAbort(async () => {
      const { metadata, chunks } = manifest.result_set;
      const rows: StatementResultSet["rows"] = [];
      for (const [index, chunk] of chunks.entries()) {
        options.signal?.throwIfAborted();
        const url = this.resourceUrl(["statements", statementId, "chunks", String(index)]);
        const { value: rawChunk, status } = await this.requestJsonWithStatus(url, {
          method: "GET",
          signal: options.signal,
        });
        if (!isStatementChunkPayload(rawChunk, chunk.num_rows, metadata.fields.length)) {
          throw new ScopeDBError("Unexpected", "statement chunk response has an invalid body", {
            httpStatus: status,
          });
        }
        for (const row of rawChunk.rows) rows.push(row);
      }
      return { ...manifest, result_set: { metadata, format: "json" as const, rows } };
    }, options.signal);
  }

  /** @internal Transport used by StatementHandle.cancel(). */
  async cancelStatement(
    statementId: string,
    options: RequestOptions = {},
  ): Promise<{ result: StatementCancelResult; snapshot?: StatementSnapshot }> {
    const url = this.resourceUrl(["statements", statementId, "cancel"]);
    const { value: raw, status } = await this.requestJsonWithStatus(url, {
      method: "POST",
      signal: options.signal,
    });
    const validated = expectResponse(
      raw,
      (value): value is StatementCancelResult =>
        isRecord(value) && typeof value["statement_id"] === "string" &&
        value["statement_id"].length > 0 &&
        (value["status"] === "cancelled" || value["status"] === "finished" ||
          value["status"] === "failed"),
      "statement cancellation response",
    );
    if (canonicalStatementId(validated.statement_id) !== canonicalStatementId(statementId)) {
      throw new ScopeDBError("Unexpected", "statement response ID does not match the handle", {
        httpStatus: status,
      });
    }
    return {
      result: { statement_id: validated.statement_id, status: validated.status },
      snapshot: isStatementSnapshot(raw) ? raw : undefined,
    };
  }

  private async requestJson<T>(
    path: string | URL,
    init: RequestInit,
  ): Promise<T> {
    return (await this.requestJsonWithStatus<T>(path, init)).value;
  }

  private async requestJsonWithStatus<T>(
    path: string | URL,
    init: RequestInit,
  ): Promise<{ value: T; status: number }> {
    return withCallerAbort(async () => {
      const prepared = await this.prepareJsonRequest(init);
      init.signal?.throwIfAborted();
      const response = await this.request(path, prepared);
      if (!response.ok) {
        throw await responseToError(response);
      }
      return { value: await parseJsonResponse<T>(response), status: response.status };
    }, init.signal);
  }

  private async prepareJsonRequest(init: RequestInit): Promise<RequestInit> {
    if (init.body === undefined) {
      return init;
    }
    init.signal?.throwIfAborted();
    if (typeof init.body !== "string") {
      throw new ScopeDBError(
        "Unexpected",
        "JSON request body must be a string before compression",
      );
    }
    const { body, uncompressedBytes } = await gzipJsonRequestBody(init.body);
    const headers = new Headers(init.headers);
    headers.set("Content-Encoding", "gzip");
    headers.set(
      "X-ScopeDB-Uncompressed-Content-Length",
      String(uncompressedBytes),
    );
    return { ...init, body, headers };
  }

  private async appendRequest<T>(
    path: string | URL,
    init: RequestInit,
    options: WriteOptions,
    decode: (value: unknown) => T,
  ): Promise<T> {
    // Cancellation before sending cannot have an ambiguous commit outcome.
    const signal = options.signal;
    signal?.throwIfAborted();
    const timeoutMs = writeTimeoutConfig(
      "timeoutMs",
      options.timeoutMs === undefined ? this.writeTimeoutMs : options.timeoutMs,
    );
    const prepared = this.prepareRequest(path, init);
    signal?.throwIfAborted();
    const controller = new AbortController();
    const abort = () =>
      controller.abort(
        new ScopeDBError(
          "Unexpected",
          "write request cancelled; commit outcome is unknown",
          {
            cause: signal?.reason,
            writeDetails: {
              reason: signal?.reason instanceof DOMException &&
                  signal.reason.name === "TimeoutError"
                ? "timeout"
                : "cancelled",
              outcome: "ambiguous",
            },
          },
        ).setPersistent(),
      );
    signal?.addEventListener("abort", abort, { once: true });
    const timer = timeoutMs === null
      ? undefined
      : setTimeout(() =>
        controller.abort(
          new ScopeDBError(
            "Unexpected",
            "write request timed out; commit outcome is unknown",
            {
              cause: new DOMException(
                "write request timed out",
                "TimeoutError",
              ),
              writeDetails: { reason: "timeout", outcome: "ambiguous" },
            },
          ).withContext("write_timeout_ms", timeoutMs).setPersistent(),
        ), timeoutMs);
    let rejectAborted!: () => void;
    const aborted = new Promise<never>((_resolve, reject) => {
      rejectAborted = () => reject(controller.signal.reason);
      controller.signal.addEventListener("abort", rejectAborted, {
        once: true,
      });
    });
    let response: Response | undefined;
    let responseFailure: ScopeDBError | undefined;
    try {
      return await Promise.race([
        (async () => {
          response = await this.sendRequest(prepared.url, {
            ...prepared.init,
            signal: controller.signal,
          });
          if (!response.ok) {
            responseFailure = await responseToError(response, true);
            throw responseFailure;
          }
          if (response.status !== 200) {
            throw new ScopeDBError("Unexpected", "append response must have HTTP status 200");
          }
          return decode(await parseJsonResponse<unknown>(response));
        })(),
        aborted,
      ]);
    } catch (cause) {
      const error = asScopeDBError(
        "Unexpected",
        "failed to append rows",
        cause,
      );
      const writeDetails = error.writeDetails ??
        writeErrorDetailsFromCause(error);
      if (
        responseFailure !== undefined && cause === responseFailure &&
        writeDetails === undefined
      ) {
        if (error instanceof AppendRowsError) {
          throw error;
        }
      }
      const metadata = response === undefined
        ? undefined
        : responseMetadata(response);
      const errorOptions = {
        cause: error,
        code: error.code,
        serverRetryable: error.serverRetryable,
        details: error.details,
        httpStatus: error.httpStatus ?? metadata?.httpStatus,
        requestId: error.requestId ?? metadata?.requestId,
        retryAfterMs: error.retryAfterMs ?? metadata?.retryAfterMs,
        writeDetails,
      };
      const unknown = new AppendRowsError(
        {
          message: error.message,
          status: "ambiguous",
          row_errors: [],
          row_errors_truncated: false,
        },
        error.message,
        errorOptions,
      );
      for (const [key, value] of error.context()) {
        unknown.withContext(key, value);
      }
      throw unknown.setPersistent();
    } finally {
      clearTimeout(timer);
      signal?.removeEventListener("abort", abort);
      controller.signal.removeEventListener("abort", rejectAborted);
    }
  }

  private async request(
    path: string | URL,
    init: RequestInit,
  ): Promise<Response> {
    const prepared = this.prepareRequest(path, init);
    return this.sendRequest(prepared.url, prepared.init);
  }

  private prepareRequest(
    path: string | URL,
    init: RequestInit,
  ): { url: URL; init: RequestInit } {
    const headers = new Headers(this.defaultHeaders);
    headers.set("Accept", "application/json");
    if (init.body !== undefined) {
      headers.set("Content-Type", "application/json");
    }
    const providedHeaders = new Headers(init.headers);
    providedHeaders.forEach((value, key) => headers.set(key, value));
    headers.set("X-ScopeDB-Client", `scopedb-js/${SDK_VERSION}`);

    const url = path instanceof URL ? path : this.makeUrl(path);

    return { url, init: { ...init, cache: init.cache ?? "no-store", headers } };
  }

  private async sendRequest(url: URL, init: RequestInit): Promise<Response> {
    try {
      return await this.fetchFn(url, init);
    } catch (cause) {
      if (init.signal?.aborted === true) {
        throw init.signal.reason;
      }
      throw asScopeDBError(
        "Unexpected",
        `failed to send request to ${url}`,
        cause,
      ).setTemporary();
    }
  }

  private makeUrl(path: string): URL {
    return new URL(path, this.endpoint);
  }

  private resourceUrl(segments: readonly string[]): URL {
    if (
      segments.some((segment) =>
        segment === "" || segment === "." || segment === ".."
      )
    ) {
      throw new ScopeDBError(
        "ConfigInvalid",
        "resource names must not be empty or dot segments",
      );
    }
    return this.makeUrl(["v1", ...segments].map(encodeURIComponent).join("/"));
  }
}

async function withCallerAbort<T>(
  operation: () => Promise<T>,
  signal: AbortSignal | null | undefined,
): Promise<T> {
  if (signal == null) return operation();
  signal.throwIfAborted();
  let onAbort!: () => void;
  const aborted = new Promise<never>((_resolve, reject) => {
    onAbort = () => reject(signal.reason);
    signal.addEventListener("abort", onAbort, { once: true });
  });
  try {
    return await Promise.race([operation(), aborted]);
  } catch (cause) {
    if (signal.aborted) throw signal.reason;
    throw cause;
  } finally {
    signal.removeEventListener("abort", onAbort);
  }
}

async function gzipJsonRequestBody(
  body: string,
): Promise<{ body: ArrayBuffer; uncompressedBytes: number }> {
  try {
    const uncompressed = new Blob([body]);
    const compressed = uncompressed
      .stream()
      .pipeThrough(new CompressionStream("gzip"));
    return {
      body: await new Response(compressed).arrayBuffer(),
      uncompressedBytes: uncompressed.size,
    };
  } catch (cause) {
    throw new ScopeDBError(
      "Unexpected",
      "failed to compress request body with gzip",
      { cause },
    );
  }
}

function normalizeEndpoint(endpoint: string | URL): URL {
  const url = new URL(endpoint.toString());
  if (!url.pathname.endsWith("/")) {
    url.pathname = `${url.pathname}/`;
  }
  return url;
}

async function responseToError(response: Response, append = false): Promise<ScopeDBError> {
  return (await decodeHttpError(response, append)).error;
}

async function decodeHttpError(response: Response, append = false): Promise<{ error: ScopeDBError; valid: boolean }> {
  const retryableByStatus = response.status === 408 ||
    response.status === 429 ||
    response.status >= 500;
  const validHttpStatus = response.status >= 400 && response.status < 600;
  let body: string;
  try {
    body = await response.text();
  } catch (cause) {
    const error = new ScopeDBError("Unexpected", "failed to read response body", {
      cause,
      ...responseMetadata(response),
      status: !append && validHttpStatus && retryableByStatus ? "temporary" : "permanent",
    });
    const valid = !append && validHttpStatus;
    if (!valid) error.withContext("response", "inconsistent HTTP status and error code");
    return { error, valid };
  }

  let parsed: ParsedErrorPayload | undefined;
  try {
    parsed = parseErrorPayload(JSON.parse(body));
  } catch {
    // Fall back to the raw response body.
  }
  const { code, details, retryable: serverRetryable } = parsed ?? {};
  const message = parsed?.message ?? (body || response.statusText || `HTTP ${response.status}`);
  const valid = validHttpStatus &&
    (!parsed?.modern || (parsed.message !== undefined && code !== undefined &&
      validHttpErrorCode(code, response.status))) &&
    (!append || (parsed?.raw !== undefined && code !== undefined &&
      (parsed.raw["retryable"] == null || typeof parsed.raw["retryable"] === "boolean")));
  const metadata = {
    code,
    details,
    serverRetryable,
    ...responseMetadata(response),
    ...(parsed?.requestId === undefined ? {} : { requestId: parsed.requestId }),
  };

  let error: ScopeDBError;
  if (append) {
    const legacy = parsed?.raw && !parsed.modern
      ? asAppendRowsErrorPayload(parsed.raw, message)
      : undefined;
    error = new AppendRowsError({
      message,
      status: valid && response.status < 500 && (parsed?.modern || legacy?.status === "failed")
        ? "failed" : "ambiguous",
      row_errors: legacy?.row_errors ?? [],
      row_errors_truncated: legacy?.row_errors_truncated ?? false,
    }, message, metadata);
  } else {
    error = new ScopeDBError("Unexpected", message, metadata);
  }
  if (!valid) error.withContext("response", "inconsistent HTTP status and error code");
  if (error instanceof AppendRowsError && error.outcome === "ambiguous") {
    error.setPersistent();
  } else if (append ? response.status === 429 && serverRetryable !== false
    : valid && (serverRetryable ?? retryableByStatus)) {
    error.setTemporary();
  }
  return { error, valid };
}

async function parseJsonResponse<T>(response: Response): Promise<T> {
  try {
    return (await response.json()) as T;
  } catch (cause) {
    throw new ScopeDBError("Unexpected", "failed to parse response body", {
      cause,
      ...responseMetadata(response),
    });
  }
}

function responseMetadata(response: Response): {
  httpStatus: number;
  requestId?: string;
  retryAfterMs?: number;
} {
  const requestId = response.headers.get("x-request-id") ?? undefined;
  return {
    httpStatus: response.status,
    ...(requestId === undefined ? {} : { requestId }),
    ...parseRetryAfter(response.headers.get("retry-after")),
  };
}

interface ParsedErrorPayload {
  modern: boolean;
  message?: string;
  code?: string;
  details?: unknown;
  requestId?: string;
  retryable?: boolean;
  raw?: Record<string, unknown>;
}

function parseErrorPayload(value: unknown): ParsedErrorPayload | undefined {
  if (!isRecord(value)) return undefined;
  const modern = "error" in value;
  if (!modern && typeof value["message"] !== "string") return undefined;

  const nested = modern ? value["error"] : value;
  const raw = isRecord(nested) && !Array.isArray(nested) ? nested : undefined;
  return {
    modern,
    message: typeof raw?.["message"] === "string" ? raw["message"] : undefined,
    code: typeof raw?.["code"] === "string" && raw["code"].length > 0 ? raw["code"] : undefined,
    details: raw?.["details"],
    requestId: typeof value["request_id"] === "string" ? value["request_id"] : undefined,
    retryable: typeof raw?.["retryable"] === "boolean" ? raw["retryable"] : undefined,
    raw,
  };
}

function asAppendRowsErrorPayload(
  value: Record<string, unknown>,
  message: string,
): AppendRowsErrorPayload | undefined {
  const details = value["details"];
  if (!isRecord(details)) return undefined;
  const outcome = details["status"];
  if (outcome !== "rejected" && outcome !== "unknown") {
    return undefined;
  }

  const rowErrors = details["row_errors"];
  if (rowErrors !== undefined && !isAppendRowErrors(rowErrors)) {
    return undefined;
  }
  const rowErrorsTruncated = details["row_errors_truncated"];
  if (
    rowErrorsTruncated !== undefined && typeof rowErrorsTruncated !== "boolean"
  ) {
    return undefined;
  }

  return {
    message,
    status: outcome === "rejected" ? "failed" : "ambiguous",
    row_errors: rowErrors ?? [],
    row_errors_truncated: rowErrorsTruncated ?? false,
  };
}

function parseRetryAfter(value: string | null): { retryAfterMs?: number } {
  if (value === null) {
    return {};
  }
  const seconds = Number(value);
  if (Number.isFinite(seconds) && seconds >= 0) {
    return { retryAfterMs: Math.round(seconds * 1_000) };
  }
  const at = Date.parse(value);
  if (!Number.isNaN(at)) {
    return { retryAfterMs: Math.max(0, at - Date.now()) };
  }
  return {};
}

function isAppendRowErrors(value: unknown): value is AppendRowError[] {
  return Array.isArray(value) && value.every((row) =>
    isRecord(row) &&
    typeof row["row_index"] === "number" &&
    typeof row["column"] === "string" &&
    typeof row["message"] === "string"
  );
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

function expectResponse<T>(
  value: unknown,
  validate: (value: unknown) => value is T,
  responseName: string,
): T {
  if (!validate(value)) {
    throw new ScopeDBError("Unexpected", `${responseName} has an invalid body`);
  }
  return value;
}

function isStatementEnvelope(value: unknown): value is Record<string, unknown> {
  return isRecord(value) &&
    typeof value["statement_id"] === "string" && value["statement_id"].length > 0 &&
    typeof value["created_at"] === "string" && isStatementProgress(value["progress"]);
}

function isStatementSnapshot(value: unknown): value is StatementSnapshot {
  if (!isStatementEnvelope(value)) return false;
  switch (value["status"]) {
    case "pending":
    case "running":
      return true;
    case "finished":
      return isStatementResultSet(value["result_set"]);
    case "failed":
      return isStatementErrorDetails(value["error"]);
    case "cancelled":
      return true;
    default:
      return false;
  }
}

const STATEMENT_PROGRESS_FIELDS = [
  "compute_seconds",
  "total_percentage",
  "nanos_from_submitted",
  "nanos_from_started",
  "total_stages",
  "total_partitions",
  "total_rows",
  "total_compressed_bytes",
  "total_uncompressed_bytes",
  "scanned_stages",
  "scanned_partitions",
  "scanned_rows",
  "scanned_compressed_bytes",
  "scanned_uncompressed_bytes",
  "skipped_partitions",
  "skipped_rows",
  "skipped_compressed_bytes",
  "skipped_uncompressed_bytes",
] as const;

function isStatementProgress(value: unknown): boolean {
  return isRecord(value) &&
    STATEMENT_PROGRESS_FIELDS.every((field) =>
      typeof value[field] === "number" && Number.isFinite(value[field])
    );
}

function isStatementResultSet(value: unknown): value is StatementResultSet {
  return isRecord(value) &&
    (value["delivery"] === undefined || value["delivery"] === "inline") &&
    (value["chunks"] === undefined || value["chunks"] === null) &&
    value["format"] === "json" && isResultSetMetadata(value["metadata"]) &&
    isStatementChunkPayload(value, value["metadata"].num_rows, value["metadata"].fields.length);
}

function isResultSetMetadata(value: unknown): value is ResultSetMetadata {
  return isRecord(value) && isNonnegativeSafeInteger(value["num_rows"]) &&
    Array.isArray(value["fields"]) && value["fields"].every(isFieldSchemaPayload);
}

function isNonnegativeSafeInteger(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

function isChunkedStatementSnapshot(value: unknown): value is ChunkedStatementSnapshot {
  if (!isStatementEnvelope(value) || value["status"] !== "finished") return false;
  const result = value["result_set"];
  // Tolerating `rows: null` is defensive only (matching the Rust SDK's
  // `Option` decoding): the kernel omits `rows` for chunked results, so an
  // explicit null never occurs in practice.
  if (
    !isRecord(result) || result["delivery"] !== "chunked" || result["format"] !== "json" ||
    (result["rows"] !== undefined && result["rows"] !== null) ||
    !isResultSetMetadata(result["metadata"]) ||
    !Array.isArray(result["chunks"])
  ) return false;
  let total = 0;
  for (const chunk of result["chunks"]) {
    if (!isRecord(chunk) || !isNonnegativeSafeInteger(chunk["num_rows"]) ||
      !isNonnegativeSafeInteger(chunk["uncompressed_bytes"])) return false;
    total += chunk["num_rows"];
  }
  return total === result["metadata"].num_rows;
}

function isStatementChunkPayload(
  value: unknown,
  expectedRows: number,
  expectedWidth: number,
): value is Pick<StatementResultSet, "rows"> {
  return isRecord(value) && Array.isArray(value["rows"]) &&
    value["rows"].length === expectedRows && value["rows"].every((row) =>
      Array.isArray(row) &&
      row.length === expectedWidth &&
      row.every((cell) => cell === null || typeof cell === "string")
    );
}

function isFieldSchemaPayload(value: unknown): boolean {
  return isRecord(value) &&
    typeof value["name"] === "string" &&
    isDataType(value["data_type"]);
}

function isStatementErrorDetails(
  value: unknown,
): value is StatementErrorDetails {
  return isRecord(value) &&
    typeof value["code"] === "string" && value["code"].length > 0 &&
    typeof value["message"] === "string";
}

function countNDJSONRows(ndjson: string): number {
  return ndjson.split("\n").filter((line) => line.trim().length > 0).length;
}

function isAppendRowsResult(
  value: unknown,
): value is { num_rows_inserted: number } {
  return isRecord(value) &&
    (value["status"] === undefined || value["status"] === "committed") &&
    typeof value["num_rows_inserted"] === "number" &&
    Number.isSafeInteger(value["num_rows_inserted"]) &&
    value["num_rows_inserted"] >= 0;
}

// Known HTTP codes must agree with the status; unknown codes remain forward compatible.
function validHttpErrorCode(code: string, status: number): boolean {
  const expected: Record<string, number> = {
    bad_request: 400, not_found: 404, method_not_allowed: 405,
    request_timeout: 408, conflict: 409, precondition_failed: 412,
    too_many_requests: 429, internal_server_error: 500, service_unavailable: 503,
  };
  if (["statement_timeout", "invalid_request", "unauthorized", "payload_too_large",
    "timeout", "unavailable", "internal_error"].includes(code)) return false;
  return !Object.hasOwn(expected, code) || expected[code] === status;
}
