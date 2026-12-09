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

import type {
  AppendOutcome,
  AppendRowsErrorPayload,
  StatementErrorDetails,
} from "./protocol.js";

export type ErrorKind =
  | "Unexpected"
  | "CatalogFailed"
  | "ConfigInvalid"
  /** The statement execution was rejected by the server (failed in-band). */
  | "StatementFailed"
  | "StatementCancelled"
  /** The table append was rejected or its commit outcome is unknown. */
  | "AppendRowsFailed";
export type CatalogMutationOutcome = "rejected" | "unknown";

export type ErrorStatus = "permanent" | "temporary" | "persistent";

/** The client-side reason an in-flight write was interrupted. */
export type WriteErrorReason = "timeout" | "cancelled";

/** An unknown write outcome may have committed and must not be automatically replayed. */
export interface WriteErrorDetails {
  readonly reason: WriteErrorReason;
  readonly outcome: AppendOutcome;
}

/** Reason a statement terminated with `statement_timeout`. */
export type StatementTimeoutCause = "queued" | "running" | "estimated" | "unknown";

/** Parsed timeout diagnostics from a terminal `statement_timeout` failure. */
export interface StatementTimeoutDetails {
  readonly timeoutMs: number;
  readonly estimatedMs?: number;
  readonly cause: StatementTimeoutCause;
}

/** UTF-8 byte span annotation in a submitted ScopeQL statement. */
export interface DiagnosticAnnotation {
  readonly start: number;
  readonly end: number;
  readonly message: string;
}

export interface ScopeDBErrorOptions {
  catalogOutcome?: CatalogMutationOutcome;
  code?: string;
  /** Explicit retry permission from the server, independent of local replay policy. */
  serverRetryable?: boolean;
  details?: unknown;
  cause?: unknown;
  status?: ErrorStatus;
  /** HTTP response status, when the error came from the server. */
  httpStatus?: number;
  /** Request identifier returned by ScopeDB or an intermediary. */
  requestId?: string;
  /** Delay suggested by `Retry-After`, in milliseconds. */
  retryAfterMs?: number;
  /** Structured server failure for a failed statement. */
  statementDetails?: StatementErrorDetails;
  /** Client timeout or cancellation details after sending began. */
  writeDetails?: WriteErrorDetails;
}

/**
 * Base type for SDK operation errors. Caller abort reasons and input iterator
 * errors may propagate unchanged instead of being wrapped in this type.
 *
 * Inspect {@link kind} for the failure category, {@link isTemporary} for general
 * retry classification, {@link statementId} to recover an in-flight statement,
 * or {@link catalogOutcome} to determine whether a catalog mutation may have committed.
 */
export class ScopeDBError extends Error {
  readonly kind: ErrorKind;
  /** Commit certainty for a Catalog mutation; absent for reads and dry runs. */
  readonly catalogOutcome?: CatalogMutationOutcome;
  readonly code?: string;
  readonly serverRetryable?: boolean;
  readonly details?: unknown;
  readonly httpStatus?: number;
  readonly requestId?: string;
  readonly retryAfterMs?: number;
  readonly statementDetails?: StatementErrorDetails;
  readonly writeDetails?: WriteErrorDetails;
  private errorStatus: ErrorStatus;
  private readonly errorContext: Map<string, string>;

  constructor(
    kind: ErrorKind,
    message: string,
    options?: ScopeDBErrorOptions,
  ) {
    super(
      message,
      options?.cause === undefined ? undefined : { cause: options.cause },
    );
    this.name = "ScopeDBError";
    this.kind = kind;
    this.catalogOutcome = options?.catalogOutcome;
    this.code = options?.code;
    this.serverRetryable = options?.serverRetryable;
    this.details = options?.details;
    this.httpStatus = options?.httpStatus;
    this.requestId = options?.requestId;
    this.retryAfterMs = options?.retryAfterMs;
    this.statementDetails = options?.statementDetails;
    this.writeDetails = options?.writeDetails;
    this.errorStatus = options?.status ?? "permanent";
    this.errorContext = new Map();
  }

  /** Whether this error is temporary; this alone does not make replaying a statement or write safe. */
  get retryable(): boolean {
    return this.errorStatus === "temporary";
  }

  /** Known statement ID for inspection or resuming a wait; it does not prove submission succeeded. */
  get statementId(): string | undefined {
    return this.errorContext.get("statement_id");
  }

  /** Whether a caller-supplied precondition failed (HTTP 412 `precondition_failed`). */
  get isConditionNotMatch(): boolean {
    return this.httpStatus === 412 || this.code === "precondition_failed";
  }

  /** Whether the server reported a state conflict (HTTP 409 `conflict`). */
  get isConflict(): boolean {
    return this.httpStatus === 409 || this.code === "conflict";
  }

  /**
   * Whether the underlying failure condition is transient (advisory).
   * A transient failure on an ambiguous mutation is not automatically safe to replay;
   * inspect {@link retryable} and {@link catalogOutcome} / `AppendRowsError.outcome`.
   */
  get isTransient(): boolean {
    return (
      this.retryable ||
      this.httpStatus === 408 ||
      this.httpStatus === 429 ||
      (this.httpStatus !== undefined && this.httpStatus >= 500) ||
      this.writeDetails !== undefined
    );
  }

  /**
   * Parses structured timeout diagnostics from a terminal `statement_timeout` failure.
   * Returns `undefined` for non-timeout failures, client wait timeouts, or malformed details.
   */
  statementTimeout(): StatementTimeoutDetails | undefined {
    if (
      this.statementDetails?.code !== "statement_timeout" ||
      typeof this.statementDetails.details !== "object" ||
      this.statementDetails.details === null
    ) {
      return undefined;
    }
    const obj = this.statementDetails.details as Record<string, unknown>;
    const timeoutSeconds = positiveSeconds(obj["timeout_seconds"]);
    if (timeoutSeconds === undefined) return undefined;
    let estimatedMs: number | undefined;
    if (obj["estimated_seconds"] !== undefined) {
      const estimatedSeconds = positiveSeconds(obj["estimated_seconds"]);
      if (estimatedSeconds === undefined) return undefined;
      estimatedMs = Math.round(estimatedSeconds * 1_000);
    }
    let cause: StatementTimeoutCause = "unknown";
    if (typeof obj["cause"] === "string") {
      if (obj["cause"] === "queued" || obj["cause"] === "running" || obj["cause"] === "estimated") {
        cause = obj["cause"];
      }
    } else if (estimatedMs !== undefined) {
      cause = "estimated";
    }
    return {
      timeoutMs: Math.round(timeoutSeconds * 1_000),
      ...(estimatedMs === undefined ? {} : { estimatedMs }),
      cause,
    };
  }

  /** Parses validated UTF-8 byte-span annotations from structured error details. */
  diagnosticAnnotations(): DiagnosticAnnotation[] | undefined {
    const rawDetails = this.details ?? this.statementDetails?.details;
    if (typeof rawDetails !== "object" || rawDetails === null) return undefined;
    const items = (rawDetails as Record<string, unknown>)["annotations"];
    if (!Array.isArray(items) || items.length === 0) return undefined;
    const annotations: DiagnosticAnnotation[] = [];
    for (const item of items) {
      if (typeof item !== "object" || item === null) return undefined;
      const obj = item as Record<string, unknown>;
      const start = obj["start"];
      const end = obj["end"];
      const message = obj["message"];
      if (
        typeof start !== "number" || !Number.isSafeInteger(start) || start < 0 ||
        typeof end !== "number" || !Number.isSafeInteger(end) || start > end ||
        typeof message !== "string"
      ) {
        return undefined;
      }
      annotations.push({ start, end, message });
    }
    return annotations;
  }

  /** @internal */
  withContext(key: string, value: string | number | boolean): this {
    this.errorContext.set(key, String(value));
    return this;
  }

  context(): ReadonlyMap<string, string> {
    return this.errorContext;
  }

  status(): ErrorStatus {
    return this.errorStatus;
  }

  /** @internal */
  setPermanent(): this {
    this.errorStatus = "permanent";
    return this;
  }

  /** @internal */
  setTemporary(): this {
    this.errorStatus = "temporary";
    return this;
  }

  /** @internal */
  setPersistent(): this {
    this.errorStatus = "persistent";
    return this;
  }

  isPermanent(): boolean {
    return this.errorStatus === "permanent";
  }

  isTemporary(): boolean {
    return this.errorStatus === "temporary";
  }

  isPersistent(): boolean {
    return this.errorStatus === "persistent";
  }

  override toString(): string {
    let s = `ScopeDBError [${this.kind}/${this.errorStatus}]: ${this.message}`;
    const metadata = new Map(this.errorContext);
    if (this.writeDetails !== undefined) {
      metadata.set("write_reason", this.writeDetails.reason);
      metadata.set("write_outcome", this.writeDetails.outcome);
    }
    if (this.httpStatus !== undefined) {
      metadata.set("http_status", String(this.httpStatus));
    }
    if (this.requestId !== undefined) {
      metadata.set("request_id", this.requestId);
    }
    if (this.retryAfterMs !== undefined) {
      metadata.set("retry_after_ms", String(this.retryAfterMs));
    }
    if (metadata.size > 0) {
      const ctx = [...metadata.entries()]
        .map(([k, v]) => `${k}=${v}`)
        .join(", ");
      s += ` { ${ctx} }`;
    }
    return s;
  }
}

/**
 * Error thrown when a direct {@link Table.append} call or an {@link AppendStream} batch fails.
 *
 * Check {@link outcome} before replaying a batch:
 * - `"failed"`: no rows in the batch were committed.
 * - `"ambiguous"`: the request reached the transport boundary without a confirmed rejection
 *   and may have committed; reconcile downstream before replaying.
 */
export class AppendRowsError extends ScopeDBError {
  readonly outcome: AppendRowsErrorPayload["status"];

  constructor(
    payload: AppendRowsErrorPayload,
    message: string,
    options?: ScopeDBErrorOptions,
  ) {
    super("AppendRowsFailed", message, options);
    this.name = "AppendRowsError";
    this.outcome = payload.status;
  }
}

/** @internal */
export function asScopeDBError(
  kind: ErrorKind,
  message: string,
  cause: unknown,
): ScopeDBError {
  if (cause instanceof ScopeDBError) {
    return cause;
  }
  return new ScopeDBError(kind, message, { cause });
}

/** @internal */
export function writeErrorDetailsFromCause(
  cause: unknown,
): WriteErrorDetails | undefined {
  const visited = new Set<unknown>();
  while (cause instanceof Error && !visited.has(cause)) {
    visited.add(cause);
    const code = "code" in cause ? cause.code : undefined;
    if (
      (cause instanceof DOMException && cause.name === "TimeoutError") ||
      code === "UND_ERR_CONNECT_TIMEOUT" ||
      code === "UND_ERR_HEADERS_TIMEOUT" ||
      code === "UND_ERR_BODY_TIMEOUT"
    ) {
      return { reason: "timeout", outcome: "ambiguous" };
    }
    cause = cause.cause;
  }
  return undefined;
}

function positiveSeconds(value: unknown): number | undefined {
  return typeof value === "number" && Number.isFinite(value) && value > 0
    ? value
    : undefined;
}
