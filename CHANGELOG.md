# Changelog

All significant changes to the ScopeDB JavaScript SDK are documented in this file.

## Unreleased

## v0.7.0 (2027-01-02)

### Breaking Changes

* Remove `WaitOptions` (`initialDelayMs` and `maxDelayMs`) from `Client.query()`, `Statement.execute()`, and `StatementHandle.wait()`, which now accept `RequestOptions`; `StatementHandle.wait()` re-polls immediately after server long-polls while enforcing a 100 ms minimum interval on fast responses. See [Upgrade from 0.6 to 0.7](docs/migration-0.7.md#remove-polling-delay-options).
* Remove `serverRetryable` from `ScopeDBError` and its options. See [Check retry safety](docs/migration-0.7.md#check-retry-safety).

### Bug Fixes

* Classify HTTP 413 `payload_too_large` as a rejected append. Reduce the batch size before resubmitting.
* Accept empty Catalog documents in snapshots and change responses when the server omits `databases`.
* Classify interrupted Catalog reads and preview timeouts as retryable. Report Catalog HTTP failures as `CatalogFailed`.
* Mark statement reads and cancellation as non-retryable when the HTTP error response is malformed.
* Report `statement_submission_outcome_unknown` when the connection drops while reading a statement submission response.

## v0.6.0 (2026-12-09)

### Breaking Changes

* Change `StatementHandle.cancel()` to return `Promise<StatementCancelResult>` (`{ statement_id, status }` with a terminal `cancelled`, `finished`, or `failed` status) instead of `Promise<StatementSnapshot>`, because the server returns only the terminal outcome from the cancellation request. Call `wait()` or `refresh()` after `cancel()` for the result set or failure details. See [Upgrade from 0.5 to 0.6](docs/migration-0.6.md#handle-the-new-cancel-result).
* Require the modern `{"error": {"code", "message", "details?"}}` HTTP error envelope and remove legacy `AppendRowError`, `AppendRowsError.rowErrors`, `AppendRowsError.rowErrorsTruncated`, `AppendRowsErrorPayload.row_errors`, and `AppendRowsErrorPayload.row_errors_truncated`.
* Remove legacy `"log"` string shorthand compatibility for `CatalogColumnIndex.analyzer`; omit `analyzer` or pass `null`/`{}` for the default analyzer, or `{"patterns": [...]}` for custom patterns.
* Disable automatic HTTP redirect following (`redirect: "manual"`) by default so mutations cannot silently replay across hops, and validate exact HTTP `200` (terminal) / `202` (active) status codes on `POST /v1/statements`.

### New Features

* Add `Table.stats()` to read a table’s row count and compressed and uncompressed sizes in bytes.
* Support chunked statement result sets: `refresh()` and `wait()` fetch large finished results chunk by chunk, and `snapshot()` remains `undefined` after an immediate chunked completion until then. See [Upgrade from 0.5 to 0.6](docs/migration-0.6.md#fetch-chunked-results-with-refresh-or-wait).
* Add defensively validated optional error helpers `ScopeDBError.statementTimeout()` (`StatementTimeoutDetails`), `ScopeDBError.diagnosticAnnotations()` (`DiagnosticAnnotation`), `isConditionNotMatch`, `isConflict`, and advisory `isTransient`.

### Bug Fixes

* Mark validated HTTP `429` catalog mutation errors as `retryable` (unless vetoed by `serverRetryable === false`).
* Accept modern `401 unauthorized` and `403 forbidden` HTTP error responses instead of classifying `unauthorized` as an invalid error envelope.

### Improvements

* Include the SDK version in the `X-ScopeDB-Client` header on every request as `scopedb-js/<version>`.
* Stop sending the ignored `format=json` query parameter on statement endpoints and the legacy `X-ScopeDB-Uncompressed-Content-Length` header.

## v0.5.0 (2026-12-05)

### Breaking Changes

* Remove `Statement.withStatementId()` and `Statement.withMaxEstimatedSeconds()`. The server assigns statement IDs on submission, so failed submissions leave `error.statementId` as `undefined`; post-submission errors and `StatementHandle.statementId` retain the server-assigned ID. Replace estimated limits with `withMaxElapsedSeconds()` only when a total deadline is intended. See [Upgrade from 0.4 to 0.5](docs/migration-0.5.md).
* Change `CatalogColumnIndex.analyzer` from `"log"` to `CatalogSearchAnalyzer` (`{ patterns: string[] }`). Omit `analyzer` for the default search tokenization patterns, or set `{ patterns }` for custom regular-expression patterns. See [Upgrade from 0.4 to 0.5](docs/migration-0.5.md#update-catalog-search-index-analyzers).

### Bug Fixes

* Send `withMaxElapsedSeconds()` as the supported `timeout_seconds` server deadline and pass `format=json` in the statement submission query string.
* Restrict retryable statement submission failures to validated coded HTTP 429 admission refusals (with `serverRetryable !== false`), rejecting uncoded proxy responses, empty error codes, HTTP 408, HTTP 5xx, other HTTP 4xx, and inconsistent modern error envelopes across HTTP endpoints.

## v0.4.0 (2026-11-02)

### Breaking Changes

* Rename Catalog `etag` / `ifMatch` to `version` / `expectedVersion` and expose mutation certainty through `ScopeDBError.catalogOutcome` (`"rejected"` or `"unknown"`) while preserving server error codes. See [Upgrade from 0.3 to 0.4](docs/migration-0.4.md).
* Rename `AppendState` to `AppendOutcome`, with `"succeeded"`, `"failed"`, and `"ambiguous"` values. `AppendRowsError.outcome` changes from `"rejected"` / `"unknown"` to `"failed"` / `"ambiguous"`, and interrupted writes use `writeDetails.outcome: "ambiguous"` instead of `"unknown"`. Update runtime string comparisons and mocked errors, including untyped classifiers; see [Append outcomes and replay](docs/migration-0.4.md#append-outcomes-and-replay). Use `retryAmbiguous`, `ambiguousRows`, and `ambiguousBatches`; delivery reports use `"succeeded"` and `"ambiguous"` instead of `"ok"` and `"unknown"`.
* Make `Table`, `Statement`, `StatementHandle`, `Catalog`, and `CatalogResource` constructors private, and remove `ResultSet.fromStatementResultSet()` from the public TypeScript API. Use the client and catalog factory methods described in [Object creation](docs/migration-0.4.md#object-creation).

### New Features

* Add `encodeAppendRecord()` and opt-in stream `.strictEncoding(true)` to serialize signed 64-bit `bigint` values without precision loss and reject non-finite numbers, unsafe integer-valued numbers, and unsupported values locally with field paths.

### Bug Fixes

* Make the public header option type-check in Node.js projects without the DOM type library.
* Include TypeScript sources in the package so declaration navigation and source-map debugging can resolve their targets.
* Record timeout and cancellation reasons in `ScopeDBError.writeDetails` when a Catalog mutation is interrupted in flight.
* Confirm table appends from HTTP 200 responses with matching `num_rows_inserted` counts, classify validated HTTP 4xx errors as `"failed"`, and keep HTTP 5xx or malformed responses `"ambiguous"` while limiting default stream retries to validated HTTP 429 rejections.
* Preserve known statement IDs on `ScopeDBError.statementId` so callers can resume waiting with `client.statementHandle(id)`. After successful submission, `query()` and `execute()` no longer mark polling failures as retryable; handle polling keeps its temporary error classification, and caller abort reasons remain unchanged.

## v0.3.0 (2026-10-23)

### Breaking Changes

* Replace legacy Ingest APIs with Append, which accepts rows matching the destination columns. Move transformations into producer code or a separate ScopeQL query; see [Upgrade from 0.2 to 0.3](docs/migration-0.3.md).
* Replace paginated Catalog methods with `client.catalog()` and `table.catalog()`. Replace Statement status helpers with complete observations through `snapshot()`, `refresh()`, `wait()`, and `cancel()`.
* Remove deprecated compatibility aliases and `withMaxParallelism()`. Replace `withExecTimeout()` with `withMaxElapsedSeconds()` and optional `withMaxEstimatedSeconds()`. Append results now use `status`, errors use `outcome`, and stream failure details are available through `stats().lastFailure.error`.
* Apply a 30-second default deadline to Append attempts and Catalog mutations, with a separate five-minute per-batch delivery budget for streams. Configure `writeTimeoutMs`, request `timeoutMs`, stream `attemptTimeoutMs`, and `maxElapsedTimeMs` as needed; `null` disables the per-attempt deadline.

### New Features

* Support declarative Catalog replacement and deletion with dry-run, ETags, conditional mutations, views, computed columns, and destructive-change controls. Preserve extension fields during read/modify/write.
* Add explicit `.retryUnknown(true)` support for callers willing to accept possible duplicate writes. Unknown outcomes remain non-retryable by default.
* Expose structured server errors, compute usage, and write interruption details. Distinguish confirmed server cancellation from aborting local waiting.

### Bug Fixes

* Keep Statement snapshots monotonic and isolated from caller mutation. Preserve terminal results and caller cancellation reasons, and mark unacknowledged submissions as non-retryable.
* Carry cancelled flush outcomes into the next delivery report without double counting, while retaining complete HTTP and timeout diagnostics.
* Validate numeric ranges and malformed result cells with row/column diagnostics. Handle special float values, preserve columns named `__proto__`, and reject duplicate column names during object conversion.
* Enforce the 64 KiB request-body limit in Next.js and Worker templates, including streamed bodies, and reject unsafe JSON numbers before Append.

### Improvements

* Use a 4 MiB default Append batch target. Compress direct appends with gzip and enforce the same 8 MiB and 200,000-row request limits as streams.
* Bound retries by count and elapsed time, add jitter, and honor `Retry-After` and server retry refusal. Client timeouts and cancellations are never replayed.

## v0.2.2 (2026-08-22)

### Improvements

* `AppendStream` now caps each uncompressed NDJSON request at 8 MiB.

## v0.2.1 (2026-08-20)

### Improvements

* JSON request bodies and `AppendStream` batches now use gzip compression by default. Direct caller-encoded table appends remain identity-encoded.

## v0.2.0 (2026-08-06)

### Breaking Changes

* `StatementHandle.status()` now asynchronously requests the latest remote status. Use `lastStatus()` for the synchronous local snapshot.

### New Features

* `ClientOptions.apiKey` for server-side API-key authentication.
* Named table locations through `Client.table(name, { database, schema })`.
* Automatic database, schema, and table catalog iterators.
* `Table.describe()` with JavaScript-style metadata field names.
* `ResultSet.rawRows()`, `toValues()`, and `toObjects()` aliases.
* `StatementHandle.lastStatus()` and `wait()` lifecycle methods.
* `WaitOptions` for statement polling configuration.
* Clearer streaming-write configuration names and configurable row batching.
* HTTP status, request ID, retryability, and `Retry-After` diagnostics on `ScopeDBError`.
* Runtime templates for Next.js Route Handlers and Cloudflare Workers.

### Improvements

* Streaming writes now reject non-object top-level JSON values locally.
* Requests opt out of framework fetch caches.
* Safe append retries honor `Retry-After` up to the configured maximum backoff.
* Ambiguous append responses retain HTTP and request metadata for reconciliation.
* Fetch transports are invoked without an arbitrary receiver, including in workerd-based runtimes.
* The SDK source no longer requires Node.js `Buffer`, allowing Web-standard server runtimes to use streaming writes without Node compatibility shims.
* Examples use `SCOPEDB_API_KEY` and the new application-facing API names.
* Deprecated `ClientOptions.token` in favor of `apiKey`; mutable table location builders in favor of options passed to `Client.table()`; `ResultSet.jsonRows()`, `intoValues()`, and `intoObjects()` in favor of their JavaScript-style aliases; `StatementHandle.fetchOnce()` and `fetch()` in favor of `status()` and `wait()`; `FetchOptions` in favor of `WaitOptions`; and ambiguous streaming-write configuration names in favor of names that include their units or operational meaning. All deprecated names remain available as compatibility aliases.
