# Upgrade from 0.6 to 0.7

Update your dependency with `npm install scopedb@0.7`, then follow the sections for APIs your application uses. Applications upgrading from earlier versions should first follow [Upgrade from 0.5 to 0.6](migration-0.6.md).

## Remove polling delay options

`WaitOptions` (and its `initialDelayMs` and `maxDelayMs` fields) has been removed. ScopeDB's statement status endpoint waits up to one second for pending or running statements, and `StatementHandle.wait()` now re-polls immediately after server long-polls while enforcing a 100 ms minimum interval when a server responds quickly.

`Client.query()`, `Statement.execute()`, and `StatementHandle.wait()` now accept `RequestOptions` (`{ signal?: AbortSignal }`):

| In 0.6                                                               | In 0.7                                           |
| -------------------------------------------------------------------- | ------------------------------------------------ |
| `import type { WaitOptions } from "scopedb"`                         | `import type { RequestOptions } from "scopedb"`  |
| `handle.wait({ initialDelayMs: 50, maxDelayMs: 1_000, signal })`     | `handle.wait({ signal })`                        |
| `client.query("SELECT 1", { initialDelayMs: 50, signal })`           | `client.query("SELECT 1", { signal })`           |

## Check retry safety

Replace checks of `error.serverRetryable` with `error.retryable` and honor `error.retryAfterMs` before retrying. Check `error.outcome` for appends and `error.catalogOutcome` for catalog mutations before replaying a write.
