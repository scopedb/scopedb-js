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

import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { describe, it } from "node:test";
import { Client, ScopeDBError } from "../src/index.js";
import { SDK_VERSION } from "../src/version.js";
import {
  jsonResponse,
  makeFetchStub,
  pendingStatus,
  textResponse,
} from "./helpers.js";

describe("Client configuration and transport", () => {
  it("keeps the SDK version in sync with the package version", () => {
    const manifest = createRequire(import.meta.url)("scopedb/package.json");
    assert.equal(SDK_VERSION, manifest.version);
  });

  it("sends the SDK version on statement, append, and catalog requests even with a caller-supplied client header", async () => {
    for (const value of [undefined, "custom-client", ""]) {
      const { fn, calls } = makeFetchStub([
        jsonResponse(202, pendingStatus()),
        jsonResponse(200, { num_rows_inserted: 1 }),
        jsonResponse(200, { databases: [] }, { ETag: '"v1"' }),
      ]);
      const client = new Client("http://localhost:8080", {
        fetch: fn,
        headers: value === undefined ? undefined : { "x-scopedb-client": value },
      });

      await client.statement("SELECT 1").submit();
      await client.table("events").append('{"id":1}');
      await client.catalog().get();

      assert.equal(calls.length, 3);
      for (const { init } of calls) {
        assert.equal(new Headers(init?.headers).get("X-ScopeDB-Client"), `scopedb-js/${SDK_VERSION}`);
      }
    }
  });

  it("rejects invalid endpoints and empty API keys", () => {
    for (const invalid of ["", "not-a-url", "http://"]) {
      assert.throws(
        () => new Client(invalid),
        (err: unknown) => err instanceof ScopeDBError && err.kind === "ConfigInvalid",
      );
    }
    assert.throws(
      () => new Client("http://localhost:8080", { apiKey: "" }),
      (err: unknown) => err instanceof ScopeDBError && err.kind === "ConfigInvalid",
    );
  });

  it("sends the API key as a Bearer credential and disables framework fetch caching", async () => {
    const { fn, calls } = makeFetchStub([
      jsonResponse(200, { databases: [] }, { ETag: '"v1"' }),
    ]);
    const client = new Client("http://localhost:8080", {
      fetch: fn,
      apiKey: "api-key",
    });

    await client.catalog().get();

    const init = calls[0]!.init as RequestInit;
    const headers = new Headers(init.headers);
    assert.equal(headers.get("Authorization"), "Bearer api-key");
    assert.equal(init.cache, "no-store");
  });

  it("invokes custom fetch without binding the Client instance as receiver", async () => {
    const fetch: typeof globalThis.fetch = function (
      this: unknown,
      _input: RequestInfo | URL,
      _init?: RequestInit,
    ): Promise<Response> {
      assert.equal(this, undefined);
      return Promise.resolve(
        jsonResponse(200, { databases: [] }, { ETag: '"v1"' }),
      );
    };
    const client = new Client("http://localhost:8080", { fetch });

    assert.deepEqual(await client.catalog().get(), {
      definition: { databases: [] },
      version: '"v1"',
    });
  });
});

describe("Client error mapping", () => {
  it("only retries statement reads on valid transient HTTP errors", async () => {
    const { fn } = makeFetchStub([
      jsonResponse(404, { error: { code: "not_found", message: "not found" } }),
      jsonResponse(429, { error: { code: "too_many_requests", message: "rate limited" } }),
      jsonResponse(503, { error: { code: "service_unavailable", message: "busy" } }),
      jsonResponse(429, { message: "rate limited" }),
      textResponse(502, "Bad Gateway"),
    ]);
    const handle = new Client("http://localhost:8080", { fetch: fn }).statementHandle("stmt-1");

    await assert.rejects(handle.refresh(), { message: "not found", retryable: false });
    await assert.rejects(handle.refresh(), { httpStatus: 429, retryable: true });
    await assert.rejects(handle.refresh(), { httpStatus: 503, retryable: true });
    await assert.rejects(handle.refresh(), { httpStatus: 429, retryable: false });
    await assert.rejects(handle.cancel(), { httpStatus: 502, retryable: false });
  });

  it("allows resuming an interrupted statement read without replaying a submission", async () => {
    const client = new Client("https://example.com", {
      fetch: async () => new Response(new ReadableStream({
        start(controller) {
          controller.error(new TypeError("connection reset"));
        },
      })),
    });
    await assert.rejects(client.statementHandle("stmt-1").refresh(), { retryable: true, statementId: "stmt-1" });
    await assert.rejects(client.statement("SELECT 1").submit(), (error) => {
      assert.ok(error instanceof ScopeDBError);
      assert.equal(error.code, "statement_submission_outcome_unknown");
      assert.ok(error.isPersistent());
      assert.equal(error.retryable, false);
      return true;
    });
  });

  it("falls back to plain text on non-JSON error bodies and wraps transport errors", async () => {
    const cause = new TypeError("network connection lost");
    let requests = 0;
    const client = new Client("http://localhost:8080", {
      fetch: async () => {
        if (++requests === 1) return textResponse(500, "internal server error");
        throw cause;
      },
    });

    await assert.rejects(
      () => client.catalog().get(),
      (err: unknown) => err instanceof ScopeDBError && err.message.includes("internal server error"),
    );
    await assert.rejects(
      () => client.catalog().get(),
      (err: unknown) => {
        assert.ok(err instanceof ScopeDBError);
        assert.equal(err.isTemporary(), true);
        assert.equal(err.httpStatus, undefined);
        return true;
      },
    );
    assert.equal(requests, 2);
  });

  it("discards empty error codes and ignores legacy unwrapped envelopes", async () => {
    const empty = { code: "", message: "empty code" };
    for (const body of [{ error: empty }, { code: "bad_request", message: "legacy" }]) {
      const { fn } = makeFetchStub([jsonResponse(400, body)]);
      const client = new Client("https://example.com", { fetch: fn });
      await assert.rejects(client.statementHandle("stmt-1").refresh(), (error) => {
        assert.ok(error instanceof ScopeDBError);
        assert.equal(error.httpStatus, 400);
        assert.equal(error.code, undefined);
        return true;
      });
    }
  });

  it("accepts 401 unauthorized and 403 forbidden modern error envelopes", async () => {
    for (const [status, code] of [[401, "unauthorized"], [403, "forbidden"]] as const) {
      const { fn } = makeFetchStub([
        jsonResponse(status, { error: { code, message: `${code} error` } }),
      ]);
      const client = new Client("https://example.com", { fetch: fn });
      await assert.rejects(client.statementHandle("stmt-1").refresh(), (err) => {
        assert.ok(err instanceof ScopeDBError);
        assert.equal(err.httpStatus, status);
        assert.equal(err.code, code);
        assert.equal(err.context().has("response"), false);
        assert.equal(err.retryable, false);
        return true;
      });
    }
  });

  it("treats inconsistent modern error envelopes as non-retryable", async () => {
    for (const [status, error] of [
      [503, { code: "bad_request", message: "oops" }],
      [429, { code: "too_many_requests" }],
    ] as const) {
      const { fn } = makeFetchStub([jsonResponse(status, { error })]);
      const client = new Client("https://example.com", { fetch: fn });
      await assert.rejects(client.statementHandle("stmt-1").refresh(), (err) => {
        assert.ok(err instanceof ScopeDBError);
        assert.equal(err.httpStatus, status);
        assert.equal(err.retryable, false);
        return true;
      });
    }
  });

  it("preserves nested server errors and response metadata", async () => {
    const response = new Response(
      JSON.stringify({
        error: { code: "service_unavailable", message: "capacity is unavailable" },
        request_id: "request-from-body",
      }),
      {
        status: 503,
        headers: {
          "Content-Type": "application/json",
          "Retry-After": "2",
          "X-Request-Id": "request-from-header",
        },
      },
    );
    const { fn } = makeFetchStub([response]);
    const client = new Client("http://localhost:8080", { fetch: fn });

    await assert.rejects(
      () => client.catalog().get(),
      (err: unknown) => {
        assert.ok(err instanceof ScopeDBError);
        assert.equal(err.message, "capacity is unavailable");
        assert.equal(err.kind, "CatalogFailed");
        assert.equal(err.cause, undefined);
        assert.equal(err.httpStatus, 503);
        assert.equal(err.requestId, "request-from-body");
        assert.equal(err.retryable, true);
        assert.equal(err.retryAfterMs, 2_000);
        return true;
      },
    );
  });
});
