# Upgrade from 0.4 to 0.5

Update your dependency with `npm install scopedb@0.5`, then follow the sections for APIs your application uses. Applications upgrading from earlier versions should first follow [Upgrade from 0.3 to 0.4](migration-0.4.md) and [Upgrade from 0.2 to 0.3](migration-0.3.md).

## Update statement identifiers, deadlines, and submission recovery

The server assigns each statement ID when accepting a submission. Client-supplied statement IDs and estimated execution limits are removed:

| In 0.4                                   | In 0.5                                                                 |
| ---------------------------------------- | ---------------------------------------------------------------------- |
| `statement.withStatementId(id)`          | Removed; read `handle.statementId` after `submit()`                    |
| `statement.withMaxEstimatedSeconds(sec)` | Removed; use `withMaxElapsedSeconds(sec)` if a total deadline fits     |
| `error.statementId` on failed `submit()` | `undefined`; reconcile side effects unless `error.retryable` is `true` |

`Statement.withMaxElapsedSeconds(seconds)` sets the server's `timeout_seconds` deadline, covering queueing, preparation, and execution. Remove calls to `withMaxEstimatedSeconds()`, or replace them with `withMaxElapsedSeconds()` only when a total elapsed deadline matches your intent.

If `Statement.submit()` (or the submission step of `Statement.execute()` / `Client.query()`) fails before receiving a valid status snapshot, `error.statementId` is now `undefined`. Only validated coded HTTP `429` admission refusals (where `error.serverRetryable !== false`) report `error.retryable === true`; transport failures, timeouts, HTTP `408`, and HTTP `5xx` responses leave acceptance uncertain and require reconciling possible effects before replaying a mutating statement.

Once submission succeeds, `handle.statementId` and any subsequent failure from `Statement.execute()`, `Client.query()`, `StatementHandle.refresh()`, `StatementHandle.wait()`, or `StatementHandle.cancel()` retain the server-assigned ID so you can inspect or resume waiting with `client.statementHandle(id)`:

```ts
import { ScopeDBError } from "scopedb";

try {
  const result = await client
    .statement("SELECT 1 AS ready")
    .withMaxElapsedSeconds(60)
    .execute();
  console.log(result.toObjects());
} catch (error) {
  if (error instanceof ScopeDBError && error.statementId !== undefined) {
    const result = await client.statementHandle(error.statementId).wait();
    console.log(result.toObjects());
  } else {
    throw error;
  }
}
```

See [Track or cancel a query](usage.md#track-or-cancel-a-query) and [Errors](usage.md#errors) for statement lifecycle and retry contracts.

## Update Catalog search index analyzers

`CatalogColumnIndex.analyzer` changes from `"log"` to `CatalogSearchAnalyzer` (`{ patterns: string[] }`):

| In 0.4                                                        | In 0.5                                              |
| ------------------------------------------------------------- | --------------------------------------------------- |
| `{ type: "search" }` or `{ type: "search", analyzer: "log" }` | `{ type: "search" }`                                |
| Untyped JSON workarounds for custom regex rules               | `{ type: "search", analyzer: { patterns: [...] } }` |

Omit `analyzer` to use the server's default tokenization patterns. Pass `{ patterns }` to configure custom regular-expression tokenization patterns; an explicit empty `patterns` array disables token extraction. Reading definitions normalizes `null`, `{}`, and legacy `"log"` values to omitted `analyzer`, and applying definitions omits default `analyzer` fields:

```ts
import type { CatalogColumn, CatalogSearchAnalyzer } from "scopedb";

const defaultSearch: CatalogColumn = {
  name: "message",
  data_type: "string",
  indexes: [{ type: "search" }],
};

const customAnalyzer: CatalogSearchAnalyzer = {
  patterns: ["[A-Za-z0-9_]+", "req-[0-9]+"],
};

const customSearch: CatalogColumn = {
  name: "message",
  data_type: "string",
  indexes: [{ type: "search", analyzer: customAnalyzer }],
};
```
