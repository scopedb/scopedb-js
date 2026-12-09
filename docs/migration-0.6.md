# Upgrade from 0.5 to 0.6

Update your dependency with `npm install scopedb@0.6`, then follow the sections for APIs your application uses. Applications upgrading from earlier versions should first follow [Upgrade from 0.4 to 0.5](migration-0.5.md).

## Handle the new cancel result

`StatementHandle.cancel()` now returns a `StatementCancelResult` (`{ statement_id, status }`) instead of a full `StatementSnapshot`, because ScopeDB v0.8.0 returns only the terminal outcome from the cancellation request. The return value no longer carries progress, result rows, or failure details:

| In 0.5                                                   | In 0.6                                                                                                   |
| ---------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| `(await handle.cancel()).status`                           | Same; one of `"cancelled"`, `"finished"`, or `"failed"`                                                  |
| `(await handle.cancel()).result_set.rows`                  | `(await handle.wait()).toObjects()` after a `"finished"` result, or `handle.snapshot()` after `refresh()` |
| Failure details on the value returned by `cancel()`        | The `ScopeDBError` thrown by `wait()` (`statementDetails`), after a `"failed"` result                      |

Code that only reads `status` from `cancel()` keeps working without changes. Code that inspected the returned snapshot should call `wait()` or `refresh()` for the final result or failure details instead:

```ts
const { status } = await handle.cancel();
if (status === "finished") {
  const rows = (await handle.wait()).toObjects();
  console.log(rows);
} else if (status === "failed") {
  try {
    await handle.wait();
  } catch (error) {
    // error.statementDetails carries the failure details.
    throw error;
  }
}
```

A cancellation request is still not confirmation that a write was rolled back: when the statement already finished or failed, `cancel()` reports that outcome, and `wait()` returns its result or failure.

## Fetch chunked results with refresh or wait

Against ScopeDB v0.8.0, large finished result sets use chunked delivery. `Statement.submit()` stays admission-only: when the server finishes immediately with a chunked result, `handle.snapshot()` remains `undefined` until `refresh()` or `wait()` downloads the chunks sequentially. `wait()` hydrates chunked results transparently; passing an `AbortSignal` stops the chunk downloads locally without cancelling the server statement, and a later `refresh()` or `wait()` restarts the download. See [Track or cancel a query](usage.md#track-or-cancel-a-query).

## Remove legacy protocol compatibility

`scopedb@0.6` targets ScopeDB's modern HTTP contract and removes legacy pre-0.6 wire compatibility:

- `AppendRowError`, `AppendRowsError.rowErrors`, and `AppendRowsError.rowErrorsTruncated` have been removed. Inspect `error.code`, `error.message`, and `error.details` instead.
- HTTP error decoding now requires the nested `{"error": {"code", "message", ...}}` envelope and accepts `401 unauthorized` and `403 forbidden`.
- Legacy `"log"` search analyzer string normalization has been removed; omit `analyzer` for the default search analyzer or pass `{ patterns }`.
- Statement requests no longer send the legacy `X-ScopeDB-Uncompressed-Content-Length` header.
