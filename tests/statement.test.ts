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
import { setImmediate as nextTurn } from "node:timers/promises";
import { Client, ScopeDBError } from "../src/index.js";
import { Deferred } from "../src/stream-internals.js";
import {
  cancelledStatus,
  emptyResultSet,
  failedStatus,
  finishedStatus,
  jsonResponse,
  makeFetchStub,
  parseJsonRequestBody,
  pendingStatus,
  runningStatus,
} from "./helpers.js";

describe("Statement result delivery", () => {
  const inline = {
    metadata: { fields: [{ name: "value", data_type: "string" as const }], num_rows: 3 },
    format: "json" as const,
    rows: [["one"], [null], ["three"]],
  };
  const finished = finishedStatus(inline);
  const manifest = {
    ...finished,
    result_set: {
      metadata: inline.metadata,
      format: "json",
      delivery: "chunked",
      chunks: [{ num_rows: 2, uncompressed_bytes: 16 }, { num_rows: 1, uncompressed_bytes: 11 }],
    },
  };
  const chunk0 = { rows: inline.rows.slice(0, 2) };
  const chunk1 = { rows: inline.rows.slice(2) };
  const endpoint = "https://example.com";
  const statements = "/v1/statements";
  const path = statements + "/stmt-1";

  for (const delivery of [undefined, "inline"]) {
    it(`accepts ${delivery ?? "omitted"} delivery on submit and refresh`, async () => {
      const snapshot = { ...finished, result_set: { ...inline, delivery } };
      const { fn } = makeFetchStub([jsonResponse(200, snapshot), jsonResponse(200, snapshot)]);
      const client = new Client(endpoint, { fetch: fn });
      const submitted = await client.statement("SELECT value").submit();
      for (const observation of [submitted.snapshot(), await client.statementHandle("stmt-1").refresh()]) {
        assert.ok(observation?.status === "finished");
        assert.deepEqual(observation.result_set.rows, inline.rows);
      }
    });
  }

  for (const immediate of [true, false]) {
    it(`fetches chunks in order after a ${immediate ? "submission" : "poll"} manifest`, async () => {
      const responses = immediate ? [] : [jsonResponse(202, runningStatus())];
      const { fn, calls } = makeFetchStub([
        ...responses, jsonResponse(200, manifest), jsonResponse(200, chunk0), jsonResponse(200, chunk1),
      ]);
      const handle = await new Client(endpoint, { fetch: fn }).statement("SELECT value").submit();
      if (immediate) {
        assert.equal(handle.snapshot(), undefined);
        assert.deepEqual(await handle.cancel(), { statement_id: "stmt-1", status: "finished" });
        assert.equal(calls.length, 1);
      }
      assert.deepEqual((await handle.wait()).toObjects(), [
        { value: "one" }, { value: null }, { value: "three" },
      ]);
      assert.deepEqual(handle.snapshot(), finished);
      assert.deepEqual(await handle.refresh(), finished);
      await handle.wait();
      assert.deepEqual(calls.map(({ url, init }) => [init?.method, new URL(url).pathname]), [
        ["POST", statements], ...(immediate ? [] : [["GET", path]]),
        ["GET", path + "/chunks/0"], ["GET", path + "/chunks/1"],
      ]);
    });
  }

  it("rejects a mismatched poll manifest before requesting any chunks", async () => {
    const { fn, calls } = makeFetchStub([jsonResponse(200, { ...manifest, statement_id: "another-statement" })]);
    const handle = new Client(endpoint, { fetch: fn }).statementHandle("stmt-1");
    await assert.rejects(handle.refresh(), (error) => {
      assert.ok(error instanceof ScopeDBError);
      assert.equal(error.kind, "Unexpected");
      assert.equal(error.httpStatus, 200);
      assert.equal(error.message, "statement response ID does not match the handle");
      assert.equal(error.statementId, "stmt-1");
      return true;
    });
    assert.deepEqual(calls.map(({ url, init }) => [init?.method, new URL(url).pathname]), [["GET", path]]);
  });

  it("finishes an empty chunked poll without requesting a chunk", async () => {
    const empty = emptyResultSet();
    const { fn, calls } = makeFetchStub([jsonResponse(200, {
      ...manifest, result_set: { ...manifest.result_set, metadata: empty.metadata, chunks: [] },
    })]);
    const handle = new Client(endpoint, { fetch: fn }).statementHandle("stmt-1");
    assert.deepEqual(await handle.refresh(), finishedStatus(empty));
    assert.equal(calls.length, 1);
  });

  for (const status of [503, 404]) {
    it(`restarts chunk fetching after HTTP ${status}`, async () => {
      const { fn, calls } = makeFetchStub([
        jsonResponse(200, manifest), jsonResponse(200, chunk0), jsonResponse(status, { message: "unavailable" }),
        jsonResponse(200, chunk0), jsonResponse(200, chunk1),
      ]);
      const handle = await new Client(endpoint, { fetch: fn }).statement("SELECT value").submit();
      await assert.rejects(handle.wait(), { httpStatus: status, statementId: "stmt-1" });
      assert.equal(handle.snapshot(), undefined);
      assert.deepEqual(await handle.refresh(), finished);
      assert.deepEqual(calls.slice(1).map(({ url }) => new URL(url).pathname),
        [0, 1, 0, 1].map((i) => path + "/chunks/" + i));
    });
  }

  it("marks a temporary chunk error persistent after execute admits the statement", async () => {
    const { fn } = makeFetchStub([jsonResponse(200, manifest), jsonResponse(503, { message: "unavailable" })]);
    const statement = new Client(endpoint, { fetch: fn }).statement("SELECT value");
    await assert.rejects(statement.execute(), (error) => {
      assert.ok(error instanceof ScopeDBError);
      assert.equal(error.httpStatus, 503);
      assert.equal(error.statementId, "stmt-1");
      assert.ok(error.isPersistent());
      return true;
    });
  });

  it("preserves the caller's abort reason during chunk fetching and allows a fresh read", async () => {
    const controller = new AbortController();
    const reason = new ScopeDBError("Unexpected", "caller stopped").setTemporary();
    const started = new Deferred<void>();
    const { fn } = makeFetchStub([jsonResponse(200, manifest), jsonResponse(200, chunk0), jsonResponse(200, chunk1)]);
    const client = new Client(endpoint, {
      fetch: (url, init) => {
        if (init?.signal === controller.signal) {
          started.resolve();
          return new Promise<Response>(() => {});
        }
        return fn(url, init);
      },
    });
    const handle = await client.statement("SELECT value").submit();
    const reading = handle.wait({ signal: controller.signal });
    await started.promise;
    controller.abort(reason);
    await assert.rejects(reading, (error) => error === reason);
    assert.equal(reason.statementId, undefined);
    assert.equal(reason.retryable, true);
    assert.deepEqual(await handle.refresh(), finished);
  });

  for (const [name, result_set] of [
    ["unknown delivery", { ...inline, delivery: "unknown" }],
    ["rows with chunked delivery", { ...manifest.result_set, rows: inline.rows }],
    ["chunks with inline delivery", { ...inline, chunks: manifest.result_set.chunks }],
    ["incorrect chunk total", { ...manifest.result_set, chunks: [] }],
    ["negative chunk size", { ...manifest.result_set, chunks: [{ num_rows: 3, uncompressed_bytes: -1 }] }],
    ["fractional row counts", { ...manifest.result_set, chunks: [
      { num_rows: 1.5, uncompressed_bytes: 8 }, { num_rows: 1.5, uncompressed_bytes: 8 },
    ] }],
  ] as const) {
    it(`rejects a manifest with ${name}`, async () => {
      const { fn, calls } = makeFetchStub([jsonResponse(200, { ...manifest, result_set })]);
      const client = new Client(endpoint, { fetch: fn });
      await assert.rejects(client.statement("SELECT value").submit(), {
        kind: "Unexpected", message: "statement response has an invalid body",
      });
      assert.equal(calls.length, 1);
    });
  }

  for (const [name, rows] of [
    ["row count", [["one"]]], ["row width", [["one"], []]], ["cell type", [["one"], [2]]],
  ] as const) {
    it(`rejects an invalid chunk ${name} and retains the manifest`, async () => {
      const { fn } = makeFetchStub([
        jsonResponse(200, manifest), jsonResponse(200, { rows }), jsonResponse(200, chunk0), jsonResponse(200, chunk1),
      ]);
      const handle = await new Client(endpoint, { fetch: fn }).statement("SELECT value").submit();
      await assert.rejects(handle.refresh(), {
        kind: "Unexpected", message: "statement chunk response has an invalid body", statementId: "stmt-1",
      });
      assert.deepEqual(await handle.refresh(), finished);
    });
  }
});

describe("Statement.submit", () => {
  it("sends POST /v1/statements with gzip compression and optional fields", async () => {
    const status = pendingStatus("server-id");
    const { fn, calls } = makeFetchStub([jsonResponse(202, status)]);
    const client = new Client("http://localhost:8080", { fetch: fn });

    const handle = await client
      .statement("SELECT 1")
      .withMaxElapsedSeconds(60)
      .submit();

    assert.equal(handle.statementId, status.statement_id);
    assert.equal(handle.snapshot()?.status, "pending");
    assert.equal(calls.length, 1);
    const call = calls[0]!;
    assert.ok(call.url.endsWith("/v1/statements"));
    assert.equal((call.init as RequestInit).method, "POST");
    const headers = new Headers(call.init?.headers);
    assert.equal(headers.get("Content-Encoding"), "gzip");
    assert.equal(headers.get("X-ScopeDB-Uncompressed-Content-Length"), null);

    const body = parseJsonRequestBody(call.init) as Record<string, unknown>;
    assert.equal(body["statement"], "SELECT 1");
    assert.equal(body["statement_id"], undefined);
    assert.equal(body["timeout_seconds"], 60);
    assert.equal(body["max_elapsed_seconds"], undefined);
    assert.equal(body["max_estimated_seconds"], undefined);
    assert.equal(body["format"], "json");
  });

  for (const [status, snapshot] of [
    [202, pendingStatus()],
    [202, runningStatus()],
    [200, finishedStatus(emptyResultSet())],
    [200, failedStatus("invalid statement")],
    [200, cancelledStatus()],
  ] as const) {
    it(`accepts HTTP ${status} with a ${snapshot.status} submission snapshot`, async () => {
      const { fn } = makeFetchStub([jsonResponse(status, snapshot)]);
      const client = new Client("https://example.com", { fetch: fn });
      const handle = await client.statement("SELECT 1").submit();
      assert.deepEqual(handle.snapshot(), snapshot);
    });
  }

  it("captures each server-assigned ID when reusing a statement", async () => {
    const started = new Deferred<void>();
    const firstResponse = new Deferred<Response>();
    let requests = 0;
    const client = new Client("https://example.com", {
      fetch: async () => {
        if (++requests === 1) {
          started.resolve();
          return firstResponse.promise;
        }
        return jsonResponse(202, pendingStatus(`stmt-${requests}`));
      },
    });
    const statement = client.statement("SELECT 1");
    const first = statement.submit();
    await started.promise;
    const second = await statement.submit();
    firstResponse.resolve(jsonResponse(202, pendingStatus("stmt-1")));
    const handles = [await first, second, await statement.submit()];
    assert.deepEqual(handles.map((handle) => handle.statementId), ["stmt-1", "stmt-2", "stmt-3"]);
    for (const handle of handles) {
      assert.equal(handle.snapshot()?.statement_id, handle.statementId);
    }
  });

  it("accepts equivalent UUID spellings for statement handles", async () => {
    const canonical = "01890a5d-4ac8-7c3f-b8a2-2f50f2dca7c4";
    for (const supplied of [canonical.toUpperCase(), canonical.replaceAll("-", ""), `{${canonical}}`]) {
      const { fn, calls } = makeFetchStub([jsonResponse(202, runningStatus(canonical))]);
      const client = new Client("https://example.com", { fetch: fn });
      const handle = client.statementHandle(supplied);
      assert.equal(handle.statementId, canonical);
      assert.equal((await handle.refresh()).statement_id, canonical);
      assert.ok(calls[0]!.url.endsWith(`/statements/${canonical}`));
    }
  });
});

describe("StatementHandle.refresh and snapshot", () => {
  it("fetches status, URL-encodes statementId, and caches terminal snapshots", async () => {
    for (const terminal of [
      finishedStatus(emptyResultSet(), "stmt/99"),
      failedStatus("boom", "stmt/99"),
      cancelledStatus("stmt/99"),
    ]) {
      const { fn, calls } = makeFetchStub([jsonResponse(200, terminal)]);
      const client = new Client("http://localhost:8080", { fetch: fn });
      const handle = client.statementHandle("stmt/99");

      const first = await handle.refresh();
      const second = await handle.refresh();

      assert.equal(calls.length, 1);
      assert.equal(
        calls[0]!.url,
        "http://localhost:8080/v1/statements/stmt%2F99",
      );
      assert.deepEqual(first, terminal);
      assert.deepEqual(second, terminal);
      assert.deepEqual(handle.snapshot(), terminal);
    }
  });

  for (const terminal of [
    finishedStatus(emptyResultSet()),
    failedStatus("original failure"),
    cancelledStatus(),
  ]) {
    it(`keeps ${terminal.status} after an older running response and isolates caller mutations`, async () => {
      const started = new Deferred<void>();
      const response = new Deferred<Response>();
      let calls = 0;
      const client = new Client("https://example.com", {
        fetch: async () => {
          calls++;
          if (calls === 2) return jsonResponse(200, terminal);
          started.resolve();
          return response.promise;
        },
      });
      const handle = client.statementHandle("stmt-1");
      const refreshing = handle.refresh();
      await started.promise;
      const newer = await handle.refresh();
      assert.deepEqual(newer, terminal);
      newer.statement_id = "changed";
      response.resolve(jsonResponse(200, runningStatus()));

      assert.equal((await refreshing).status, terminal.status);
      assert.deepEqual(handle.snapshot(), terminal);
      assert.deepEqual(await handle.refresh(), terminal);
      assert.equal(calls, 2);
      if (terminal.status === "finished") {
        assert.equal((await handle.wait()).numRows(), 0);
      }
    });
  }

  for (const [name, delayed, expected] of [
    [
      "keeps newer progress when an older response arrives late",
      runningWithProgress(0, 1),
      runningWithProgress(100, 2),
    ],
    [
      "uses request order to break equal progress timestamps",
      runningWithProgress(100, 1),
      runningWithProgress(100, 2),
    ],
    [
      "uses newer server progress even when its request was sent first",
      runningWithProgress(200, 3),
      runningWithProgress(200, 3),
    ],
    [
      "accepts a terminal result from an older request",
      finishedStatus(emptyResultSet()),
      finishedStatus(emptyResultSet()),
    ],
  ] as const) {
    it(name, async () => {
      const first = new Deferred<Response>();
      const started = new Deferred<void>();
      let requests = 0;
      const client = new Client("https://example.com", {
        fetch: async () => {
          if (++requests === 1) {
            started.resolve();
            return first.promise;
          }
          return jsonResponse(200, runningWithProgress(100, 2));
        },
      });
      const handle = client.statementHandle("stmt-1");
      const earlierRequest = handle.refresh();
      await started.promise;
      await handle.refresh();
      first.resolve(jsonResponse(200, delayed));

      assert.deepEqual(await earlierRequest, expected);
      assert.deepEqual(handle.snapshot(), expected);
      if (expected.status === "finished") {
        assert.equal((await handle.wait()).numRows(), 0);
      }
      assert.equal(requests, 2);
    });
  }

  it("rejects mismatched statement identities without replacing a valid cache", async () => {
    let calls = 0;
    const client = new Client("https://example.com", {
      fetch: async () =>
        jsonResponse(
          200,
          runningStatus(calls++ ? "another-statement" : "stmt-1"),
        ),
    });
    const handle = client.statementHandle("stmt-1");
    await handle.refresh();
    await assert.rejects(handle.refresh(), /does not match/);
    assert.equal(handle.snapshot()?.statement_id, "stmt-1");
  });
});

describe("StatementHandle.wait and cancel", () => {
  it("polls through pending -> running -> finished and returns ResultSet", async () => {
    const resultSet = {
      metadata: {
        fields: [{ name: "x", data_type: "int" as const }],
        num_rows: 1,
      },
      format: "json" as const,
      rows: [["42"]],
    };
    const { fn, calls } = makeFetchStub([
      jsonResponse(200, pendingStatus()),
      jsonResponse(200, runningStatus()),
      jsonResponse(200, finishedStatus(resultSet)),
    ]);
    const client = new Client("http://localhost:8080", { fetch: fn });
    const handle = client.statementHandle("stmt-1");

    const rs = await handle.wait();

    assert.equal(calls.length, 3);
    assert.equal(rs.numRows(), 1);
    assert.deepEqual(rs.first(), { x: 42n });
  });

  it("throws ScopeDBError with details when statement fails or is cancelled in-band", async () => {
    const details = {
      code: "row_limit_exceeded",
      message: "query returned too many rows",
      details: { total_rows: 101, max_total_rows: 100 },
    };
    const { fn } = makeFetchStub([
      jsonResponse(200, failedStatus("query error", "stmt-1", details)),
      jsonResponse(200, cancelledStatus("stmt-2")),
    ]);
    const client = new Client("http://localhost:8080", { fetch: fn });

    await assert.rejects(
      () => client.statementHandle("stmt-1").wait(),
      (err: unknown) => {
        assert.ok(err instanceof ScopeDBError);
        assert.equal(err.kind, "StatementFailed");
        assert.equal(err.statementId, "stmt-1");
        assert.deepEqual(err.statementDetails, details);
        return true;
      },
    );
    await assert.rejects(
      () => client.statementHandle("stmt-2").wait(),
      (err: unknown) => {
        assert.ok(err instanceof ScopeDBError);
        assert.equal(err.kind, "StatementCancelled");
        assert.equal(err.statementId, "stmt-2");
        return true;
      },
    );
  });

  for (const failure of [
    {
      code: "bad_request",
      message: "invalid query",
      details: { annotations: [{ start: 7, end: 23, message: "unknown function" }] },
    },
    { code: "statement_timeout", message: "timed out", details: { timeout_seconds: 10 } },
    { code: "internal_server_error", message: "execution failed", details: { phase: "execute" } },
  ]) {
    it(`preserves ${failure.code} details from a failed snapshot`, async () => {
      const { fn } = makeFetchStub([jsonResponse(200, failedStatus(failure.message, "stmt-1", failure))]);
      const client = new Client("https://example.com", { fetch: fn });
      await assert.rejects(client.query("SELECT 1"), (error) => {
        assert.ok(error instanceof ScopeDBError);
        assert.equal(error.kind, "StatementFailed");
        assert.equal(error.code, failure.code);
        assert.deepEqual(error.details, failure.details);
        assert.deepEqual(error.statementDetails, failure);
        return true;
      });
    });
  }

  it("rejects an unknown statement status instead of polling again", async () => {
    const malformed = { ...pendingStatus(), status: "paused" };
    const { fn, calls } = makeFetchStub([jsonResponse(200, malformed)]);
    const client = new Client("http://localhost:8080", { fetch: fn });
    const handle = client.statementHandle("stmt-1");

    await assert.rejects(
      () => handle.wait(),
      (error: unknown) => {
        assert.ok(error instanceof ScopeDBError);
        assert.match(error.message, /statement response has an invalid body/);
        assert.equal(error.statementId, handle.statementId);
        return true;
      },
    );
    assert.equal(calls.length, 1);
  });

  it("cancels active statements and skips network requests once terminal", async () => {
    for (const status of ["finished", "failed", "cancelled"] as const) {
      const result = { statement_id: "stmt-1", status };
      const { fn, calls } = makeFetchStub([jsonResponse(200, result)]);
      const client = new Client("http://localhost:8080", { fetch: fn });
      const handle = client.statementHandle("stmt-1");

      const first = await handle.cancel();
      const second = await handle.cancel();

      assert.equal(calls.length, 1);
      assert.ok(calls[0]!.url.endsWith("/v1/statements/stmt-1/cancel"));
      assert.equal((calls[0]!.init as RequestInit).method, "POST");
      assert.deepEqual(first, result);
      assert.deepEqual(second, first);
    }
  });

  it("fetches complete failure details after a slim failed cancellation response", async () => {
    const failure = {
      ...failedStatus("later failure"),
      error: {
        code: "future_failure",
        message: "later failure",
        details: { phase: "commit" },
      },
    };
    const result = { statement_id: "stmt-1", status: "failed" };
    const { fn, calls } = makeFetchStub([jsonResponse(200, result), jsonResponse(200, failure)]);
    const client = new Client("https://example.com", { fetch: fn });
    const handle = client.statementHandle("stmt-1");
    assert.deepEqual(await handle.cancel(), result);
    await assert.rejects(handle.wait(), (error) => {
      assert.ok(error instanceof ScopeDBError);
      assert.equal(error.kind, "StatementFailed");
      assert.equal(error.code, "future_failure");
      assert.deepEqual(error.statementDetails, failure.error);
      assert.deepEqual(error.details, { phase: "commit" });
      return true;
    });
    const snapshot = handle.snapshot()!;
    if (snapshot.status === "failed") {
      (snapshot.error.details as { phase: string }).phase = "changed";
    }
    assert.deepEqual(handle.snapshot(), failure);
    assert.equal(calls.length, 2);
    assert.equal(calls[1]!.init?.method, "GET");
    assert.ok(calls[1]!.url.endsWith("/v1/statements/stmt-1"));
  });

  it("caches a slim cancelled result independently of callers and the last snapshot", async () => {
    const previous = runningStatus();
    const result = { statement_id: "stmt-1", status: "cancelled" };
    const { fn, calls } = makeFetchStub([jsonResponse(200, previous), jsonResponse(200, result)]);
    const handle = new Client("https://example.com", { fetch: fn }).statementHandle("stmt-1");
    await handle.refresh();
    const first = await handle.cancel();
    assert.deepEqual(first, result);
    first.status = "finished";
    (await handle.cancel()).statement_id = "changed";
    assert.deepEqual(await handle.cancel(), result);
    assert.deepEqual(handle.snapshot(), previous);
    await assert.rejects(handle.wait(), { name: "ScopeDBError", kind: "StatementCancelled", statementId: "stmt-1" });
    assert.deepEqual(calls.map(({ init }) => init?.method), ["GET", "POST"]);
  });

  it("fetches the result set after a slim finished cancellation response", async () => {
    const result = { statement_id: "stmt-1", status: "finished" };
    const finished = finishedStatus({
      metadata: { fields: [{ name: "id", data_type: "int" }], num_rows: 1 },
      format: "json",
      rows: [["7"]],
    });
    const { fn, calls } = makeFetchStub([jsonResponse(200, result), jsonResponse(200, finished)]);
    const handle = new Client("https://example.com", { fetch: fn }).statementHandle("stmt-1");
    assert.deepEqual(await handle.cancel(), result);
    assert.equal(handle.snapshot(), undefined);
    assert.deepEqual((await handle.wait()).first(), { id: 7n });
    assert.deepEqual(calls.map(({ init }) => init?.method), ["POST", "GET"]);
    assert.ok(calls[1]!.url.endsWith("/v1/statements/stmt-1"));
  });

  for (const [statement_id, status, message] of [
    ["another-statement", "cancelled", "statement response ID does not match the handle"],
    ["", "finished", "statement cancellation response has an invalid body"],
    ["stmt-1", "running", "statement cancellation response has an invalid body"],
    ["stmt-1", "unknown", "statement cancellation response has an invalid body"],
  ]) {
    it(`rejects cancellation with ID "${statement_id}" and status "${status}" without caching it`, async () => {
      const valid = { statement_id: "stmt-1", status: "finished" };
      const { fn } = makeFetchStub([jsonResponse(200, { statement_id, status }), jsonResponse(200, valid)]);
      const handle = new Client("https://example.com", { fetch: fn }).statementHandle("stmt-1");
      await assert.rejects(handle.cancel(), { kind: "Unexpected", statementId: "stmt-1", message });
      assert.deepEqual(await handle.cancel(), valid);
    });
  }

  for (const outcome of ["pending", "running", "HTTP 503"]) {
    it(`stops waiting when an in-flight poll returns ${outcome} after cancellation`, { timeout: 1_000 }, async () => {
      const started = new Deferred<void>();
      const response = new Deferred<Response>();
      const client = new Client("https://example.com", {
        fetch: async (_url, init) => {
          if (init?.method === "POST") return jsonResponse(200, { statement_id: "stmt-1", status: "cancelled" });
          started.resolve();
          return response.promise;
        },
      });
      const handle = client.statementHandle("stmt-1");
      const waiting = handle.wait();
      await started.promise;
      await handle.cancel();
      response.resolve(outcome === "HTTP 503"
        ? jsonResponse(503, { message: "unavailable" })
        : jsonResponse(200, outcome === "pending" ? pendingStatus() : runningStatus()));
      await assert.rejects(waiting, { name: "ScopeDBError", kind: "StatementCancelled", statementId: "stmt-1" });
      assert.equal(handle.snapshot(), undefined);
    });
  }
});

describe("Statement recovery and cancellation signals", () => {
  for (const status of [undefined, 408, 429, 502]) {
    it(`does not mark an unacknowledged submission as retryable (${status ?? "transport"})`, async () => {
      let calls = 0;
      const client = new Client("https://example.com", {
        fetch: async () => {
          calls++;
          if (status === undefined) throw new TypeError("connection lost after acceptance");
          return new Response("gateway failure", { status });
        },
      });
      await assert.rejects(
        client.statement("FROM incoming_events SELECT id INSERT INTO events").submit(),
        (error) => {
          assert.ok(error instanceof ScopeDBError);
          assert.equal(error.retryable, false);
          assert.equal(error.code, "statement_submission_outcome_unknown");
          assert.equal(error.statementId, undefined);
          assert.equal(error.httpStatus, status);
          assert.ok(error.cause instanceof ScopeDBError);
          return true;
        },
      );
      assert.equal(calls, 1);
    });
  }

  for (const [status, body, retryable] of [
    [429, { error: { code: "too_many_requests", message: "busy" } }, true],
    [429, { error: { code: "future_refusal", message: "busy" } }, true],
    [429, { error: { code: "too_many_requests", message: "busy", retryable: false } }, false],
    [429, { error: { code: "", message: "busy" } }, false],
    [429, { code: "", message: "busy" }, false],
    [429, { error: { message: "missing code" } }, false],
    [429, { message: "busy" }, false],
    [429, { detail: "proxy limit" }, false],
    [429, { error: { code: "bad_request", message: "inconsistent" } }, false],
    [429, { error: { code: "internal_server_error", message: "inconsistent" } }, false],
    [429, { error: { code: "unavailable", message: "inconsistent" } }, false],
    [429, { error: { code: "too_many_requests" } }, false],
    [408, { error: { code: "request_timeout", message: "slow body", retryable: true } }, false],
    [408, { message: "slow body" }, false],
    [503, { error: { code: "service_unavailable", message: "draining" } }, false],
    [503, { code: "unavailable", message: "draining", retryable: true }, false],
    [400, { error: { code: "bad_request", message: "bad sql", retryable: true } }, false],
  ] as const) {
    it(`classifies submission retryability through submit and query for ${status} ${JSON.stringify(body)}`, async () => {
      const { fn, calls } = makeFetchStub([jsonResponse(status, body), jsonResponse(status, body)]);
      const client = new Client("https://example.com", { fetch: fn });
      for (const op of [() => client.statement("SELECT 1").submit(), () => client.query("SELECT 1")]) {
        await assert.rejects(op, (error) => {
          assert.ok(error instanceof ScopeDBError);
          assert.equal(error.httpStatus, status);
          assert.equal(error.retryable, retryable);
          assert.equal(error.statementId, undefined);
          return true;
        });
      }
      assert.equal(calls.length, 2);
    });
  }

  it("keeps structured HTTP 503 submissions ambiguous through submit and query", async () => {
    const { fn, calls } = makeFetchStub([
      jsonResponse(503, { error: { code: "service_unavailable", message: "draining" } }),
      jsonResponse(503, { error: { code: "service_unavailable", message: "draining" } }),
    ]);
    const client = new Client("https://example.com", { fetch: fn });
    for (const op of [() => client.statement("SELECT 1").submit(), () => client.query("SELECT 1")]) {
      await assert.rejects(op, (error) => {
        assert.ok(error instanceof ScopeDBError);
        assert.equal(error.code, "statement_submission_outcome_unknown");
        assert.equal(error.retryable, false);
        assert.ok(error.cause instanceof ScopeDBError);
        assert.equal(error.cause.code, "service_unavailable");
        assert.equal(error.statementId, undefined);
        return true;
      });
    }
    assert.equal(calls.length, 2);
  });

  for (const failure of ["HTTP 503", "transport"] as const) {
    it(`resumes a query after a polling ${failure} without submitting it again`, async () => {
      const methods: Array<string | undefined> = [];
      const cause = new TypeError("poll connection lost");
      const client = new Client("https://example.com", {
        fetch: async (url, init) => {
          methods.push(init?.method);
          if (methods.length === 1) return jsonResponse(202, runningStatus());
          assert.ok(String(url).endsWith("/statements/stmt-1"));
          if (methods.length === 2) {
            if (failure === "transport") throw cause;
            return jsonResponse(
              503,
              {
                error: {
                  code: "service_unavailable",
                  message: "temporarily unavailable",
                  retryable: true,
                  details: { phase: "read" },
                },
              },
              { "X-Request-Id": "poll-request", "Retry-After": "2" },
            );
          }
          return jsonResponse(200, finishedStatus(emptyResultSet()));
        },
      });
      let statementId: string | undefined;
      await assert.rejects(client.query("SELECT 1"), (error) => {
        assert.ok(error instanceof ScopeDBError);
        assert.equal(error.statementId, "stmt-1");
        assert.equal(error.retryable, false);
        assert.equal(error.isPersistent(), true);
        if (failure === "transport") {
          assert.equal(error.cause, cause);
        } else {
          assert.equal(error.code, "service_unavailable");
          assert.equal(error.message, "temporarily unavailable");
          assert.equal(error.httpStatus, 503);
          assert.equal(error.requestId, "poll-request");
          assert.equal(error.retryAfterMs, 2_000);
          assert.equal(error.serverRetryable, true);
          assert.deepEqual(error.details, { phase: "read" });
        }
        statementId = error.statementId;
        return true;
      });
      assert.deepEqual(methods, ["POST", "GET"]);
      assert.ok(statementId);
      const result = await client.statementHandle(statementId).wait();
      assert.equal(result.numRows(), 0);
      assert.deepEqual(methods, ["POST", "GET", "GET"]);
    });
  }

  for (const method of ["refresh", "wait", "cancel"] as const) {
    it(`retains a handle's identity and temporary classification after ${method} fails`, async () => {
      const snapshot = runningStatus();
      const { fn, calls } = makeFetchStub([
        jsonResponse(202, snapshot),
        jsonResponse(503, { error: { code: "service_unavailable", message: "try again" } }),
        jsonResponse(200, finishedStatus(emptyResultSet())),
      ]);
      const client = new Client("https://example.com", { fetch: fn });
      const handle = await client.statement("SELECT 1").submit();
      await assert.rejects(handle[method](), (error) => {
        assert.ok(error instanceof ScopeDBError);
        assert.equal(error.statementId, handle.statementId);
        assert.equal(error.retryable, true);
        return true;
      });
      assert.equal(calls.length, 2);
      assert.deepEqual(handle.snapshot(), snapshot);
      assert.equal((await handle.wait()).numRows(), 0);
      assert.deepEqual(calls.map(({ init }) => init?.method), [
        "POST",
        method === "cancel" ? "POST" : "GET",
        "GET",
      ]);
    });
  }

  it("retains the server-assigned ID when execute fails after submission", async () => {
    const { fn } = makeFetchStub([
      jsonResponse(202, runningStatus("server-id")),
      jsonResponse(503, { error: { code: "service_unavailable", message: "draining" } }),
    ]);
    const client = new Client("https://example.com", { fetch: fn });
    await assert.rejects(client.statement("SELECT 1").execute(), (error) => {
      assert.ok(error instanceof ScopeDBError);
      assert.equal(error.statementId, "server-id");
      return true;
    });
  });

  for (const operation of ["query", "submit", "cancel", "refresh"] as const) {
    it(`preserves caller abort reason when ${operation} is aborted`, { timeout: 1_000 }, async () => {
      const controller = new AbortController();
      const started = new Deferred<void>();
      const reason = new ScopeDBError("Unexpected", "caller stopped")
        .setTemporary()
        .withContext("statement_id", "earlier-statement");
      const client = new Client("https://example.com", {
        fetch: async (_url, init) => {
          if (operation === "query" && init?.method === "POST") {
            return jsonResponse(202, runningStatus());
          }
          started.resolve();
          return new Promise<Response>(() => {});
        },
      });
      const options = { signal: controller.signal };
      const pending = operation === "query"
        ? client.query("SELECT 1", options)
        : operation === "submit"
        ? client.statement("SELECT 1").submit(options)
        : operation === "cancel"
        ? client.statementHandle("stmt-1").cancel(options)
        : client.statementHandle("stmt-1").refresh(options);
      await started.promise;
      controller.abort(reason);
      await assert.rejects(pending, (error: unknown) => error === reason);
      assert.equal(reason.retryable, true);
      assert.deepEqual([...reason.context()], [["statement_id", "earlier-statement"]]);
    });
  }

  for (const status of [200, 503]) {
    it(`preserves caller abort reason while reading a ${status} statement response`, async () => {
      const controller = new AbortController();
      const reason = new Error("caller stopped reading");
      const started = new Deferred<void>();
      const client = new Client("https://example.com", {
        fetch: async () => {
          const body = new ReadableStream<Uint8Array>({
            start(stream) {
              controller.signal.addEventListener(
                "abort",
                () => stream.error(reason),
                { once: true },
              );
            },
          });
          started.resolve();
          return new Response(body, { status });
        },
      });
      const waiting = client.statementHandle("stmt-1").refresh({
        signal: controller.signal,
      });
      await started.promise;
      controller.abort(reason);

      await assert.rejects(waiting, (error: unknown) => error === reason);
    });
  }

  it("parses statementTimeout, diagnosticAnnotations, and rejects mismatched submit HTTP status", async () => {
    const { fn } = makeFetchStub([
      jsonResponse(
        200,
        failedStatus("estimated", "stmt-1", {
          code: "statement_timeout",
          message: "estimated",
          details: { timeout_seconds: 30, estimated_seconds: 120.5 },
        }),
      ),
      jsonResponse(
        200,
        failedStatus("elapsed", "stmt-1", {
          code: "statement_timeout",
          message: "elapsed",
          details: { timeout_seconds: 10 },
        }),
      ),
      jsonResponse(
        200,
        failedStatus("bad", "stmt-1", {
          code: "bad_request",
          message: "bad",
          details: { annotations: [{ start: 7, end: 11, message: "unknown" }] },
        }),
      ),
      jsonResponse(200, pendingStatus("stmt-bad-status")),
    ]);
    const client = new Client("https://example.com", { fetch: fn });
    await assert.rejects(client.query("SELECT 1"), (err: unknown) => {
      assert.ok(err instanceof ScopeDBError);
      assert.deepEqual(err.statementTimeout(), {
        timeoutMs: 30_000,
        estimatedMs: 120_500,
      });
      return true;
    });
    await assert.rejects(client.query("SELECT 1"), (err: unknown) => {
      assert.ok(err instanceof ScopeDBError);
      assert.deepEqual(err.statementTimeout(), {
        timeoutMs: 10_000,
      });
      return true;
    });
    await assert.rejects(client.query("SELECT oops"), (err: unknown) => {
      assert.ok(err instanceof ScopeDBError);
      assert.deepEqual(err.diagnosticAnnotations(), [
        { start: 7, end: 11, message: "unknown" },
      ]);
      return true;
    });
    await assert.rejects(client.statement("SELECT 1").submit(), (err: unknown) => {
      assert.ok(err instanceof ScopeDBError);
      assert.match(err.message, /HTTP 200 for pending/);
      return true;
    });
  });

  it("skips client sleep after server long-polls and enforces a minimum interval on fast replies", async (t) => {
    let now = 1_000;
    t.mock.timers.enable({ apis: ["setTimeout"] });
    t.mock.method(performance, "now", () => now);
    const pollDurations = [1_000, 30, 0, 0];
    let attempt = 0;
    const client = new Client("https://example.com", {
      fetch: async () => {
        const current = attempt++;
        now += pollDurations[current]!;
        if (current < 3) return jsonResponse(200, runningStatus());
        return jsonResponse(200, finishedStatus(emptyResultSet()));
      },
    });
    const waiting = client.statementHandle("stmt-1").wait();
    // Poll 0 takes 1000ms (server long-poll) -> immediately issues poll 1.
    // Poll 1 takes 30ms -> sleeps remaining 70ms before poll 2.
    await nextTurn();
    assert.equal(attempt, 2);
    t.mock.timers.tick(69);
    await nextTurn();
    assert.equal(attempt, 2);
    t.mock.timers.tick(1);
    await nextTurn();
    // Poll 2 takes 0ms -> sleeps full 100ms before poll 3.
    assert.equal(attempt, 3);
    t.mock.timers.tick(99);
    await nextTurn();
    assert.equal(attempt, 3);
    t.mock.timers.tick(1);
    const result = await waiting;
    assert.equal(result.numRows(), 0);
    assert.equal(attempt, 4);
  });
});

function runningWithProgress(nanos: number, rows: number) {
  const snapshot = runningStatus();
  snapshot.progress.nanos_from_submitted = nanos;
  snapshot.progress.scanned_rows = rows;
  return snapshot;
}
