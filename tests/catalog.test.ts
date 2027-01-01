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
import { describe, it } from "node:test";
import { type CatalogTable, Client, ScopeDBError } from "../src/index.js";
import { jsonResponse, makeFetchStub, requestBodyText } from "./helpers.js";

describe("Table.stats()", () => {
  it("reads counters for default and escaped table locations", async () => {
    const stats = { num_rows: 7, compressed_bytes: 83, uncompressed_bytes: Number.MAX_SAFE_INTEGER };
    const { fn, calls } = makeFetchStub([
      jsonResponse(200, stats),
      jsonResponse(200, { num_rows: null, compressed_bytes: 83, uncompressed_bytes: null }),
      jsonResponse(200, { num_rows: null, compressed_bytes: null, uncompressed_bytes: null }),
    ]);
    const client = new Client("https://example.com/base", { apiKey: "test", fetch: fn });
    const table = client.table("events");
    assert.deepEqual(await table.stats(), stats);
    const custom = client.table("events#1", { database: "data/warehouse", schema: "app logs" });
    assert.deepEqual(await custom.stats(), { num_rows: 0, compressed_bytes: 83, uncompressed_bytes: 0 });
    assert.deepEqual(await table.stats(), { num_rows: 0, compressed_bytes: 0, uncompressed_bytes: 0 });
    assert.equal(
      calls[0]!.url,
      "https://example.com/base/v1/catalog/databases/scopedb/schemas/public/tables/events/stats",
    );
    assert.equal(
      calls[1]!.url,
      "https://example.com/base/v1/catalog/databases/data%2Fwarehouse/schemas/app%20logs/tables/events%231/stats",
    );
    assert.equal(calls[0]!.init?.method, "GET");
    assert.equal(new Headers(calls[0]!.init?.headers).get("authorization"), "Bearer test");
  });

  it("preserves HTTP errors and honors caller cancellation", async () => {
    const failures = [[403, "forbidden"], [404, "not_found"]] as const;
    const { fn, calls } = makeFetchStub(failures.map(([status, code]) => jsonResponse(status, {
      error: { code, message: "cannot read stats" }, request_id: "stats-read",
    })));
    const table = new Client("https://example.com", { fetch: fn }).table("events");
    const reason = new Error("cancelled");
    await assert.rejects(table.stats({ signal: AbortSignal.abort(reason) }), (error) => error === reason);
    assert.equal(calls.length, 0);
    for (const [status, code] of failures) {
      await assert.rejects(table.stats(), (error) => {
        assert.ok(error instanceof ScopeDBError);
        assert.equal(error.httpStatus, status);
        assert.equal(error.code, code);
        assert.equal(error.requestId, "stats-read");
        return true;
      });
    }
  });

  it("rejects malformed bodies and unexpected success statuses", async () => {
    const stats = { num_rows: 1, compressed_bytes: 2, uncompressed_bytes: 3 };
    const headers = { "x-request-id": "stats-read" };
    const malformed = [
      null, [], "stats",
      { num_rows: 1, compressed_bytes: 2 },
      { ...stats, num_rows: -1 },
      { ...stats, compressed_bytes: "2" },
      { ...stats, uncompressed_bytes: 1.5 },
      { ...stats, num_rows: Number.MAX_SAFE_INTEGER + 1 },
    ];
    const responses = [
      new Response("{", { headers }),
      ...malformed.map((body) => jsonResponse(200, body, headers)),
      jsonResponse(201, stats, headers),
    ];
    const { fn } = makeFetchStub(responses);
    const table = new Client("https://example.com", { fetch: fn }).table("events");
    for (const response of responses) {
      await assert.rejects(table.stats(), (error) => {
        assert.ok(error instanceof ScopeDBError);
        assert.equal(error.kind, "CatalogFailed");
        assert.equal(error.httpStatus, response.status);
        assert.equal(error.requestId, "stats-read");
        return true;
      });
    }
  });
});

function tableWithAnalyzer(analyzer: unknown) {
  return {
    name: "events",
    columns: [{
      name: "message",
      data_type: "string" as const,
      indexes: [{ type: "search" as const, analyzer }],
    }],
  };
}

describe("Catalog and Table.catalog()", () => {
  it("previews a replacement and applies it with the opaque version and escaped identity", async () => {
    const before = { name: "events/2026", tables: [] };
    const after = {
      ...before,
      tables: [
        { name: "events", columns: [{ name: "id", data_type: "int" as const }] },
      ],
    };
    const { fn, calls } = makeFetchStub([
      jsonResponse(200, before, { ETag: '"v1"' }),
      jsonResponse(
        200,
        { before, after, destructive: false },
        { ETag: '"v1"' },
      ),
      jsonResponse(
        200,
        { before, after, destructive: false },
        { ETag: '"v2"' },
      ),
      jsonResponse(412, {
        error: {
          code: "precondition_failed",
          message: "changed",
          details: { expected: "v1" },
        },
      }),
    ]);
    const resource = new Client("https://example.com/base", {
      apiKey: "test",
      fetch: fn,
    })
      .catalog()
      .schema("analytics", before.name);
    const snapshot = await resource.get();
    const preview = await resource.apply(after, {
      dryRun: true,
      expectedVersion: snapshot.version,
    });
    assert.deepEqual(preview.after, after);
    assert.equal(preview.version, snapshot.version);
    const applied = await resource.apply(after, {
      expectedVersion: preview.version,
    });
    assert.equal(applied.version, '"v2"');
    await assert.rejects(
      resource.apply(after, { expectedVersion: preview.version }),
      (error: unknown) => {
        assert.ok(error instanceof ScopeDBError);
        assert.equal(error.code, "precondition_failed");
        assert.equal(error.httpStatus, 412);
        assert.deepEqual(error.details, { expected: "v1" });
        assert.equal(error.retryable, false);
        return true;
      },
    );
    assert.equal(calls.length, 4);
    assert.equal(
      calls[1]!.url,
      "https://example.com/base/v1/catalog/databases/analytics/schemas/events%2F2026?dry_run=true",
    );
    assert.equal(
      new Headers(calls[2]!.init?.headers).get("If-Match"),
      snapshot.version,
    );
    assert.deepEqual(await new Response(calls[2]!.init?.body).json(), after);
  });

  it("accepts an empty catalog in snapshots and on either side of an update", async () => {
    const populated = { databases: [{ name: "analytics" }] };
    const { fn } = makeFetchStub([
      jsonResponse(200, {}, { ETag: '"1"' }),
      jsonResponse(200, { before: {}, after: populated, destructive: false }, { ETag: '"2"' }),
      jsonResponse(200, { before: populated, after: {}, destructive: true }, { ETag: '"2"' }),
      jsonResponse(200, { databases: null }, { ETag: '"2"' }),
    ]);
    const catalog = new Client("https://example.com", { fetch: fn }).catalog();
    assert.deepEqual((await catalog.get()).definition, {});
    assert.deepEqual((await catalog.apply(populated)).before, {});
    assert.deepEqual((await catalog.apply({}, { dryRun: true })).after, {});
    await assert.rejects(catalog.get(), { kind: "CatalogFailed", retryable: false });
  });

  it("describes a table via Table.catalog() and round-trips nested extension fields", async () => {
    const definition = {
      name: "events",
      columns: [
        {
          name: "id",
          data_type: "int" as const,
          future_column_option: true,
        },
      ],
    };
    const { fn, calls } = makeFetchStub([
      jsonResponse(200, definition, { ETag: '"original"' }),
      jsonResponse(
        200,
        {
          before: definition,
          after: { ...definition, comment: "updated" },
          destructive: false,
        },
        { ETag: '"next"' },
      ),
    ]);
    const client = new Client("https://example.com", { fetch: fn });
    const resource = client
      .table("events", { database: "analytics", schema: "logs" })
      .catalog();
    const snapshot = await resource.get();
    assert.equal(
      calls[0]!.url,
      "https://example.com/v1/catalog/databases/analytics/schemas/logs/tables/events",
    );
    snapshot.definition.comment = "updated";
    const applied = await resource.apply(snapshot.definition, {
      expectedVersion: snapshot.version,
    });
    assert.equal(new Headers(calls[1]!.init?.headers).get("if-match"), '"original"');
    assert.deepEqual(JSON.parse(requestBodyText(calls[1]!.init)), {
      ...definition,
      comment: "updated",
    });
    assert.equal(applied.after?.columns?.[0]?.["future_column_option"], true);
  });

  it("rejects unsafe resource names and invalid null fields locally or on read", async () => {
    const { fn, calls } = makeFetchStub([]);
    const client = new Client("https://example.com", { fetch: fn });
    for (const name of ["", ".", ".."]) {
      await assert.rejects(
        client
          .catalog()
          .table("scopedb", "public", name)
          .delete({ allowDestructive: true }),
        (err: unknown) => err instanceof ScopeDBError && err.kind === "ConfigInvalid",
      );
    }
    assert.equal(calls.length, 0);

    for (const badDef of [
      { name: "events", columns: "invalid" },
      { name: "events", storage: null },
      ...[
        "english", "", 123, [], { unknown: true },
        "log",
        { patterns: ["a"], extra: true }, { patterns: "a" }, { patterns: [1] },
      ].map(tableWithAnalyzer),
    ]) {
      const badClient = new Client("https://example.com", {
        fetch: async () => jsonResponse(200, badDef, { ETag: '"v1"' }),
      });
      await assert.rejects(badClient.table("events").catalog().get(), ScopeDBError);
    }
  });

  for (const [name, analyzer, defaultAnalyzer] of [
    ["null", null, true],
    ["empty object", {}, true],
    ["empty patterns", { patterns: [] }, false],
    ["custom patterns", { patterns: ["[A-Za-z0-9_]+", "req-[0-9]+"] }, false],
  ] as const) {
    it(`normalizes the ${name} search analyzer across GET and PUT`, async () => {
      const input = tableWithAnalyzer(analyzer);
      const original = structuredClone(input);
      const { fn, calls } = makeFetchStub([
        jsonResponse(200, input, { ETag: '"v1"' }),
        jsonResponse(200, {
          before: input, after: { ...input, comment: "updated" }, destructive: false,
        }, { ETag: '"v2"' }),
      ]);
      const resource = new Client("https://example.com", { fetch: fn }).table("events").catalog();
      const snapshot = await resource.get();
      const mutation = await resource.apply(input as CatalogTable);
      assert.deepEqual(input, original);
      assert.equal(calls[1]!.init?.method, "PUT");
      const sent = JSON.parse(requestBodyText(calls[1]!.init)) as CatalogTable;
      for (const table of [snapshot.definition, mutation.before, mutation.after, sent]) {
        const index = table?.columns?.[0]?.indexes?.[0];
        assert.ok(index);
        if (defaultAnalyzer) {
          assert.equal(index.analyzer, undefined);
          assert.equal("analyzer" in index, false);
        } else {
          assert.deepEqual(index.analyzer, analyzer);
        }
      }
    });
  }

  for (const [method, status, code] of [
    ["PUT", 400, "internal_server_error"],
    ["PUT", 412, "bad_request"],
    ["PUT", 400, ""],
    ["GET", 503, "bad_request"],
  ] as const) {
    it(`treats an inconsistent ${method} ${status} (${code || "empty code"}) as non-retryable`, async () => {
      const { fn } = makeFetchStub([jsonResponse(status, {
        error: { code, message: code ? "mismatch" : "empty code" },
      })]);
      const resource = new Client("https://example.com", { fetch: fn }).table("events").catalog();
      const request = method === "GET" ? resource.get() : resource.apply({ name: "events" });
      await assert.rejects(request, (error) => {
        assert.ok(error instanceof ScopeDBError);
        assert.equal(error.httpStatus, status);
        assert.equal(error.catalogOutcome, method === "PUT" ? "unknown" : undefined);
        assert.equal(error.retryable, false);
        return true;
      });
    });
  }

  it("distinguishes an interrupted catalog read from an invalid response", async () => {
    const interrupted = new Response(new ReadableStream({
      start(controller) {
        controller.error(new TypeError("connection reset"));
      },
    }));
    const { fn } = makeFetchStub([
      interrupted,
      new Response("invalid json"),
      jsonResponse(502, { message: "gateway failure" }),
      jsonResponse(429, { error: { code: "too_many_requests", message: "busy" } }),
    ]);
    const catalog = new Client("https://example.com", { fetch: fn }).catalog();
    await assert.rejects(catalog.get(), { kind: "CatalogFailed", retryable: true });
    await assert.rejects(catalog.get(), { kind: "CatalogFailed", retryable: false });
    await assert.rejects(catalog.get(), { httpStatus: 502, retryable: false });
    await assert.rejects(catalog.apply({}, { dryRun: true }), { httpStatus: 429, retryable: true });
  });

  it("classifies catalogOutcome across unreadable, gateway, coded, and timed-out mutations", async (t) => {
    const unreadable = new Response("invalid json", {
      status: 200,
      headers: { ETag: '"v2"', "X-Request-ID": "request-1" },
    });
    const { fn, calls } = makeFetchStub([unreadable]);
    const resource = new Client("https://example.com", { fetch: fn })
      .catalog()
      .table("scopedb", "public", "events");
    await assert.rejects(
      resource.delete({ allowDestructive: true }),
      (error: unknown) => {
        assert.ok(error instanceof ScopeDBError);
        assert.equal(error.catalogOutcome, "unknown");
        assert.equal(error.requestId, "request-1");
        assert.equal(error.retryable, false);
        return true;
      },
    );
    assert.equal(calls[0]!.init?.method, "DELETE");
    assert.equal(
      new URL(calls[0]!.url).searchParams.get("allow_destructive"),
      "true",
    );

    const malformedClient = new Client("https://example.com", {
      fetch: async () =>
        jsonResponse(
          200,
          { before: null, after: { name: "events", columns: "invalid" }, destructive: false },
          { ETag: '"v1"' },
        ),
    });
    await assert.rejects(
      malformedClient.table("events").catalog().apply({ name: "events" }),
      (err: unknown) => err instanceof ScopeDBError && err.catalogOutcome === "unknown",
    );

    for (const status of [408, 429, 502]) {
      const gwClient = new Client("https://example.com", {
        fetch: async () => jsonResponse(status, { message: "gateway error" }),
      });
      await assert.rejects(
        gwClient.table("events").catalog().apply({ name: "events" }),
        (err: unknown) =>
          err instanceof ScopeDBError &&
          err.catalogOutcome === "unknown" &&
          !err.retryable,
      );
    }

    const rateLimited = new Client("https://example.com", {
      fetch: async () =>
        Response.json(
          { error: { code: "too_many_requests", message: "busy" } },
          { status: 429 },
        ),
    }).table("events").catalog();
    await assert.rejects(rateLimited.apply({ name: "events" }), (error: unknown) => {
      assert.ok(error instanceof ScopeDBError);
      assert.equal(error.catalogOutcome, "rejected");
      assert.equal(error.retryable, true);
      assert.equal(error.isTransient, true);
      return true;
    });
    for (const [status, code, outcome] of [
      [412, "precondition_failed", "rejected"],
      [408, "request_timeout", "unknown"],
      [503, "service_unavailable", "unknown"],
    ] as const) {
      for (const mode of ["write", "read", "preview"] as const) {
        const codedResource = new Client("https://example.com", {
          fetch: async () =>
            Response.json(
              {
                error: { code, message: "failed", details: { reason: "test" } },
                request_id: "catalog-request",
              },
              { status },
            ),
        })
          .table("events")
          .catalog();
        await assert.rejects(
          mode === "read"
            ? codedResource.get()
            : codedResource.apply({ name: "events" }, { dryRun: mode === "preview" }),
          (error: unknown) => {
            assert.ok(error instanceof ScopeDBError);
            assert.equal(
              error.catalogOutcome,
              mode === "write" ? outcome : undefined,
            );
            assert.equal(error.code, code);
            assert.equal(error.requestId, "catalog-request");
            assert.deepEqual(error.details, { reason: "test" });
            assert.equal(error.kind, "CatalogFailed");
            assert.equal(error.retryable, mode !== "write" && status !== 412);
            return true;
          },
        );
      }
    }

    let stalledRequests = 0;
    const stalledClient = new Client("https://example.com", {
      fetch: async () => {
        stalledRequests++;
        return new Promise<Response>(() => {});
      },
    });
    await assert.rejects(
      stalledClient
        .catalog()
        .schema("scopedb", "events")
        .apply({ name: "events" }, { timeoutMs: 10 }),
      (error: unknown) => {
        assert.ok(error instanceof ScopeDBError);
        assert.equal(error.catalogOutcome, "unknown");
        assert.deepEqual(error.writeDetails, {
          reason: "timeout",
          outcome: "ambiguous",
        });
        assert.equal(error.retryable, false);
        return true;
      },
    );
    await assert.rejects(
      stalledClient.catalog().apply({}, { dryRun: true, timeoutMs: 10 }),
      { kind: "CatalogFailed", retryable: true, catalogOutcome: undefined },
    );
    assert.equal(stalledRequests, 2);

    t.mock.timers.enable({ apis: ["setTimeout"] });
    let capturedSignal: AbortSignal | undefined;
    let ready!: () => void;
    const readyPromise = new Promise<void>((r) => {
      ready = r;
    });
    const noDeadlineClient = new Client("https://example.com", {
      writeTimeoutMs: 1,
      fetch: async (_url, init) => {
        capturedSignal = init?.signal ?? undefined;
        ready();
        return new Promise<Response>(() => {});
      },
    });
    const controller = new AbortController();
    const rejected = assert.rejects(
      noDeadlineClient.table("events").catalog().apply(
        { name: "events" },
        { timeoutMs: null, signal: controller.signal },
      ),
      (err: unknown) =>
        err instanceof ScopeDBError &&
        err.catalogOutcome === "unknown" &&
        err.writeDetails?.reason === "cancelled",
    );
    await readyPromise;
    t.mock.timers.tick(60_000);
    assert.equal(capturedSignal?.aborted, false);
    controller.abort();
    await rejected;
  });
});
