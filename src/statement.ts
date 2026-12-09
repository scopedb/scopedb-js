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

import type { Client, RequestOptions } from "./client.js";
import { ScopeDBError } from "./errors.js";
import type { ChunkedStatementSnapshot, StatementCancelResult, StatementSnapshot } from "./protocol.js";
import { canonicalStatementId, statementIsTerminated } from "./protocol.js";
import { ResultSet } from "./result.js";
import {
  MAX_TIMER_MS,
  nonnegativeIntegerConfig,
  sleep,
} from "./stream-internals.js";

export interface WaitOptions extends RequestOptions {
  /** Initial polling delay in milliseconds; doubles up to maxDelayMs. Defaults to 5. */
  initialDelayMs?: number;
  /** Maximum polling delay in milliseconds. Defaults to 1,000. */
  maxDelayMs?: number;
}

export class Statement {
  private maxElapsedSeconds?: number;

  private constructor(
    private readonly client: Client,
    private readonly statementText: string,
  ) {}

  /** @internal */
  static create(client: Client, statementText: string): Statement {
    return new Statement(client, statementText);
  }

  withMaxElapsedSeconds(seconds: number): this {
    this.maxElapsedSeconds = durationLimit(seconds);
    return this;
  }

  /** Submits for admission only. For immediate chunked results, snapshot() stays undefined until refresh() or wait() fetches the chunks. */
  async submit(options: RequestOptions = {}): Promise<StatementHandle> {
    const submission = await this.client.submitStatement({
      statement: this.statementText,
      timeout_seconds: this.maxElapsedSeconds,
      format: "json",
    }, options);
    if (submission.kind === "chunked") {
      const { manifest } = submission;
      return StatementHandle.create(this.client, manifest.statement_id, undefined, manifest);
    }
    const { snapshot } = submission;
    return StatementHandle.create(this.client, snapshot.statement_id, snapshot);
  }

  async execute(options: WaitOptions = {}): Promise<ResultSet> {
    const handle = await this.submit(options);
    try {
      return await handle.wait(options);
    } catch (cause) {
      // Retrying this convenience method would submit a second execution.
      // Temporary read failures remain retryable when using a retained handle.
      if (
        cause instanceof ScopeDBError && cause !== options.signal?.reason &&
        cause.isTemporary()
      ) {
        cause.setPersistent();
      }
      throw cause;
    }
  }
}

export class StatementHandle {
  private currentSnapshot?: StatementSnapshot;
  private pendingChunked?: ChunkedStatementSnapshot;
  private cancelResult?: StatementCancelResult;
  private nextObservation = 0;
  private appliedObservation = 0;
  readonly statementId: string;

  private constructor(
    private readonly client: Client,
    statementId: string,
    snapshot?: StatementSnapshot,
    pendingChunked?: ChunkedStatementSnapshot,
  ) {
    this.statementId = canonicalStatementId(statementId);
    if (pendingChunked !== undefined) {
      if (canonicalStatementId(pendingChunked.statement_id) !== this.statementId) {
        throw new ScopeDBError("Unexpected", "statement response ID does not match the handle");
      }
      this.pendingChunked = structuredClone(pendingChunked);
    } else if (snapshot !== undefined) {
      this.remember(snapshot, 0);
    }
  }

  /** @internal */
  static create(
    client: Client,
    statementId: string,
    snapshot?: StatementSnapshot,
    pendingChunked?: ChunkedStatementSnapshot,
  ): StatementHandle {
    return new StatementHandle(client, statementId, snapshot, pendingChunked);
  }

  /** Returns a caller-owned copy of the latest retained snapshot without a request. Immediate chunked completions return undefined until refresh() or wait() fetches the chunks; after a slim cancellation response, non-terminal poll responses do not replace the retained snapshot. */
  snapshot(): StatementSnapshot | undefined {
    return this.currentSnapshot === undefined
      ? undefined
      : structuredClone(this.currentSnapshot);
  }

  /** Fetches one observation, or returns a cached terminal snapshot. Failed requests leave the cache intact. */
  async refresh(options: RequestOptions = {}): Promise<StatementSnapshot> {
    if (
      this.currentSnapshot !== undefined &&
      statementIsTerminated(this.currentSnapshot)
    ) {
      return structuredClone(this.currentSnapshot);
    }
    const observation = ++this.nextObservation;
    try {
      if (this.pendingChunked !== undefined) {
        const hydrated = await this.client.hydrateChunkedStatement(this.statementId, this.pendingChunked, options);
        this.pendingChunked = undefined;
        return this.remember(hydrated, observation);
      }
      return this.remember(
        await this.client.fetchStatement(this.statementId, options),
        observation,
      );
    } catch (cause) {
      throw attachStatementId(cause, this.statementId, options.signal);
    }
  }

  /** Waits for a terminal result. Aborting stops local waiting; use cancel() to request server cancellation. */
  async wait(options: WaitOptions = {}): Promise<ResultSet> {
    try {
      let delayMs = nonnegativeIntegerConfig(
        "initialDelayMs",
        options.initialDelayMs ?? 5,
        MAX_TIMER_MS,
      );
      const maxDelayMs = nonnegativeIntegerConfig(
        "maxDelayMs",
        options.maxDelayMs ?? 1_000,
        MAX_TIMER_MS,
      );
      delayMs = Math.min(delayMs, maxDelayMs);
      for (;;) {
        options.signal?.throwIfAborted();
        this.throwIfCancelled(this.currentSnapshot);
        let snapshot: StatementSnapshot;
        try {
          snapshot = await this.refresh(options);
        } catch (cause) {
          if (!options.signal?.aborted) this.throwIfCancelled(this.currentSnapshot);
          throw cause;
        }
        this.throwIfCancelled(snapshot);
        switch (snapshot.status) {
          case "finished":
            return ResultSet.fromStatementResultSet(snapshot.result_set);
          case "failed":
            throw new ScopeDBError("StatementFailed", snapshot.error.message, {
              code: snapshot.error.code,
              details: snapshot.error.details,
              statementDetails: snapshot.error,
            });
          case "cancelled":
            throw new ScopeDBError(
              "StatementCancelled",
              `statement ${this.statementId} is cancelled`,
            );
          case "pending":
          case "running":
            await sleep(delayMs, options.signal);
            delayMs = Math.min(delayMs * 2, maxDelayMs);
        }
      }
    } catch (cause) {
      throw attachStatementId(cause, this.statementId, options.signal);
    }
  }

  private throwIfCancelled(snapshot: StatementSnapshot | undefined): void {
    if (
      this.cancelResult?.status === "cancelled" &&
      (snapshot === undefined || !statementIsTerminated(snapshot))
    ) {
      throw new ScopeDBError("StatementCancelled", `statement ${this.statementId} is cancelled`);
    }
  }

  /** Requests cancellation and returns the statement ID and terminal status. Use wait() for result or failure details. */
  async cancel(options: RequestOptions = {}): Promise<StatementCancelResult> {
    const current = this.currentSnapshot;
    if (current !== undefined && statementIsTerminated(current)) {
      return { statement_id: current.statement_id, status: current.status };
    }
    if (this.pendingChunked !== undefined) {
      return { statement_id: this.pendingChunked.statement_id, status: "finished" };
    }
    if (this.cancelResult !== undefined) return { ...this.cancelResult };
    const observation = ++this.nextObservation;
    try {
      const { result, snapshot } = await this.client.cancelStatement(this.statementId, options);
      if (canonicalStatementId(result.statement_id) !== this.statementId) {
        throw new ScopeDBError("Unexpected", "statement response ID does not match the handle");
      }
      const latest = this.currentSnapshot;
      if (latest !== undefined && statementIsTerminated(latest)) {
        return { statement_id: latest.statement_id, status: latest.status };
      }
      this.cancelResult = { statement_id: result.statement_id, status: result.status };
      if (snapshot !== undefined) this.remember(snapshot, observation);
      return { ...this.cancelResult };
    } catch (cause) {
      throw attachStatementId(cause, this.statementId, options.signal);
    }
  }

  private remember(
    snapshot: StatementSnapshot,
    observation: number,
  ): StatementSnapshot {
    if (canonicalStatementId(snapshot.statement_id) !== this.statementId) {
      throw new ScopeDBError(
        "Unexpected",
        "statement response ID does not match the handle",
      );
    }
    const previous = this.currentSnapshot;
    if (this.cancelResult !== undefined && !statementIsTerminated(snapshot)) {
      return previous === undefined ? structuredClone(snapshot) : this.snapshot()!;
    }
    // Concurrent refresh/cancel responses may arrive out of order. Terminal
    // results stay cached even after the server expires its saved result.
    if (previous !== undefined) {
      const previousTime = previous.progress.nanos_from_submitted;
      const observedTime = snapshot.progress.nanos_from_submitted;
      const olderProgress = previous.status === snapshot.status &&
        (observedTime < previousTime ||
          (observedTime === previousTime &&
            observation < this.appliedObservation));
      const regressesToPending = previous.status === "running" &&
        snapshot.status === "pending";
      if (
        statementIsTerminated(previous) ||
        (!statementIsTerminated(snapshot) &&
          (regressesToPending || olderProgress))
      ) {
        return this.snapshot()!;
      }
    }
    this.currentSnapshot = structuredClone(snapshot);
    this.appliedObservation = observation;
    return this.snapshot()!;
  }
}

function attachStatementId(
  cause: unknown,
  statementId: string | undefined,
  signal?: AbortSignal,
): unknown {
  // Caller-owned abort reasons retain their identity and metadata, even if
  // the caller supplied a ScopeDBError from another operation.
  if (
    cause instanceof ScopeDBError && cause !== signal?.reason &&
    statementId !== undefined
  ) {
    cause.withContext("statement_id", canonicalStatementId(statementId));
  }
  return cause;
}

function durationLimit(seconds: number): number {
  if (!Number.isFinite(seconds) || seconds <= 0) {
    throw new ScopeDBError(
      "ConfigInvalid",
      "statement duration limits must be finite and positive",
    );
  }
  return seconds;
}
