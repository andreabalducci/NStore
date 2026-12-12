## Unreleased

- **Breaking change for SQL Server consumers ([#91](https://github.com/nstoredev/NStore/issues/91)).** NStore.Persistence.MsSql now uses `Microsoft.Data.SqlClient` 6.1.8 on `netstandard2.0`, `net8.0`, and `net10.0`. Migrate both the connection and transaction passed to `IMsSqlAsyncContext.Join` or `MsSqlContext`, update `SqlException` handlers to the new namespace, and recompile your application. The constructors on `MsSqlContext` still accept `DbConnection`, but `CreateCommand` casts it to `Microsoft.Data.SqlClient.SqlConnection` at runtime. Passing a legacy `System.Data.SqlClient.SqlConnection` therefore compiles and then throws `InvalidCastException` when creating a command. The driver enables encryption by default. Configure a trusted server certificate whose name matches the connection string.
- A reused lambda subscription clears `Failed` after a successful completion or consumer-requested stop. `LastError` and `FailedPosition` retain the most recent error for diagnostics. If `OnComplete` or `OnStop` throws or returns a faulted or cancelled task, the terminal call propagates the failure or cancellation and preserves the prior failure state.
- A multipartition subscription starts once and completes after the whole read, including empty requests. InMemory also reports completion for a missing partition. InMemory partition reads now route exceptions from the completion callback through `OnErrorAsync` at the partition index. Cancellation with the read token signals `StoppedAsync`. `OnNextAsync` callbacks are awaited serially within each read, including reads across partitions.
- SQL Server global reads report SQL Server errors encountered while opening the database through the subscription after retries, allowing the poller to try again. A voluntary stop during a partition read reports the partition index to `StoppedAsync` across providers.
- Global reads complete at zero for empty ranges or non-positive limits, and at the last delivered position otherwise. Cancellation reports the last delivered position, or zero before delivery. MongoDB checks for cancellation between buffered documents, including during BSON recovery. InMemory reports the attempted position if simulated I/O fails. Empty polls preserve the poller's acknowledged checkpoint when notifying the subscription.
- MongoDB global reads report the offending chunk position when payload deserialization fails, allowing polling to retry the failed chunk without replaying earlier successful deliveries. `OnErrorAsync` still receives every failure.
- For a duplicate stream index, an ordinary `WriteJob` records `WriteResult.DuplicatedIndex`. An `AsyncWriteJob` faults its task with `DuplicateStreamIndexException`, which callers of the batch decorator observe when awaiting the append. For a duplicate operation ID, the ordinary job records `WriteResult.DuplicatedOperation` and the async job returns `null`. The decorator faults writes left unresolved when a batch finishes.
- The public `PersistenceBatchAppendDecorator` constructor requires a positive `flushTimeout` or `Timeout.Infinite`. Zero and other negative values throw `ArgumentOutOfRangeException`. Once shutdown starts, new append submissions fail with `ObjectDisposedException`.
- **Behavioral change for `PersistenceBatchAppendDecorator` disposal:** Synchronous `Dispose()` no longer times out after five seconds with a warning log; it now waits synchronously for all accepted writes to drain and propagates shutdown errors. A stalled provider can block synchronous disposal indefinitely, and in environments with a `SynchronizationContext`, a custom provider that does not use `ConfigureAwait(false)` can deadlock synchronous disposal. Prefer `await using` (`DisposeAsync()`). Cancelling `ShutdownAsync(cancellationToken)` bounds only that wait. A later `Dispose()` still blocks until the shared shutdown completes.
- SQLite now rolls back failed batch appends and reports the error to callers. After a successful commit, the returned chunk contains the original payload object. SQLite still stores the serialized bytes. An invalid stream index submitted through the batch decorator fails only that append. MongoDB batch retries preserve results for writes that already committed.
- Repository loads now preserve tracked aggregates and their uncommitted changes. Repository and batch repository instances are explicitly scoped and not thread-safe: concurrent or overlapping calls to `GetByIdAsync`, `SaveAsync`, or `Clear` on the same `Repository` instance, or `GetManyByIdAsync`, `SaveManyAsync`, or `Clear` on the same `BatchRepository` instance, now fail fast with `InvalidOperationException`. Both repositories reject a different instance of an already tracked aggregate with `RepositoryMismatchException`. Failed or cancelled reads no longer leave partial aggregates in the cache. Batch saves capture and validate the batch size and writer limit at entry, and reconcile tracked state after failures. On a duplicate operation or duplicate position, `BatchRepository` evicts the affected tracked aggregate so the next load reads persisted state. Later changes to the options apply to subsequent calls.
- Parallel batch appends on `netstandard2.0` now match modern targets when cancellation overlaps a writer failure. Caller cancellation takes precedence. If a writer fails and cancels its siblings, the caller receives the original failure. Snapshot reads receive the loop token and wait for active reads to finish before propagating cancellation.
- A snapshot creation failure after events commit is logged and no longer interrupts reconciliation of the remaining aggregates in a batch save.
- `DefaultSnapshotBatchStore.AddManyAsync` completes when snapshots are queued. Writes may still be pending. Await `DisposeAsync` to drain accepted snapshot writes. Concurrent disposal calls now await the same drain operation. Snapshot writes remain best effort.
- In-memory persistence now releases locks correctly when simulated I/O fails or switches threads. For positions at or below zero, InMemory `ReadOneAsync` returns `null` and `ReplaceOneAsync` throws `InvalidOperationException` (“Chunk not found”). Single-chunk lookups by null operation ID return no chunk in InMemory, SQL, and MongoDB. SQL and MongoDB skip the database query.
- Calling `Stop()` immediately after `Start()` now completes even if the worker has yet to run. Calling `Stop()` before the first `Start()` can still wait indefinitely. The new `PollingClient.Start(Action<Exception>)` overload reports a terminal worker error once. Voluntary shutdown and recoverable subscription errors leave the callback silent. If the worker-fault callback itself throws, the poller logs that exception. The parameterless `Start()` remains available.
- Update structured log queries for detected and skipped polling holes. The former `Position` field identified the first chunk after the gap. `FirstMissingPosition` and `LastMissingPosition` now describe the inclusive missing range. Detection logs still include `Retries`.
- MongoDB extension benchmarks cap jobs per call with the configurable `MaxJobsPerExtensionCall` limit (default `1000`), validating measured and warm-up counts before allocation. CSV output distinguishes append-call throughput from overall throughput. Both MongoDB batch benchmarks now have a four-minute timeout per test.
- Docker and CI tests now use the Azure SQL Database container. CI also exercises the `netstandard2.0` parallel-operation fallback. NuGet publishing uses trusted publishing.

## 1.4.0

- **Breaking change for custom providers.** `IPersistence` now extends `IPartitionPersistenceSync`. Implement the four synchronous partition reads when upgrading a custom provider. Custom SQL persistence options must also implement `GetContext()` to create a synchronous SQL context.
- Added synchronous partition reads to the in-memory and SQL providers and forwarded them through the persistence decorators.
- Fixed MongoDB and SQL forward and backward partition reads with a non-positive limit. They now return no chunks.
- Updated dependencies, including the MongoDB driver to 3.9.0.

## 1.3.0

- **Breaking (delivery semantics):** `PollingClient` now advances its position only **after** `ISubscription.OnNextAsync` completes successfully. A faulted or cancelled `OnNextAsync` no longer advances the checkpoint, so the chunk is retained and redelivered on the next poll (and after a restart from the last acknowledged position). Previously the position was advanced *before* dispatch, which permanently skipped any chunk whose consumer threw.
- **Behavioral change to be aware of when upgrading:** consumers that previously threw from `OnNextAsync` had that chunk silently skipped and processing continued; they will now see the chunk retried instead. Delivery is **at least once** — make side effects idempotent using a stable chunk identity. A chunk that always fails will be retried indefinitely (there is no dead-letter/max-retry for consumer failures, unlike the existing five-attempt hole-skip policy), so a permanently failing chunk blocks the projection and re-invokes `OnErrorAsync` each poll.
- `Subscription.Stop` semantics are unchanged: the current chunk is acknowledged, then polling stops before the next chunk.
- `ISubscription` documentation updated to describe the acknowledgement contract; `OnErrorAsync` now explicitly states the failed chunk is not acknowledged and durable checkpoints must not be advanced from that callback.
- Added a Docker harness that runs provider tests against real backends on .NET 6 and .NET 10 and saves per-suite test results.

## 1.2.0

- Added `IPartitionPersistenceSync` and implemented it for MongoDB. Callers can read a partition forward or backward, find the last chunk at or below an index, or look up a chunk by operation ID synchronously.

## 1.1.0

- Added synchronous Mongo persistence initialization support with `Init()`, plus safer Mongo cleanup via `DropAsync()` when collection drop permissions are limited.
- Improved cancellation handling across persistence implementations so cancelled subscriptions stop cleanly instead of surfacing errors.
- Removed LiteDB persistence and related tests/build packaging from the solution.

## 1.0.0

- Improved aggregate validation and failure reporting in `BatchRepository`. The parallel batch append extension validates the batch size and writer limit. Its fallback waits for scheduled workers and rethrows the first recorded worker failure before any recorded cancellation.
- After committing events, `BatchRepository` logs failures from `ISnapshotBatchStore.AddManyAsync` and returns the save results. Exceptions from creating the snapshot with `GetSnapshot()` can still escape. The default batch store queues snapshot writes and drains them on the first `DisposeAsync()` call. A concurrent disposal can return before that drain finishes.
- Expanded MongoDB performance tests with configurable write scenarios.

### Migrating custom snapshot stores from 0.21.0 to 1.0.0

`ISnapshotBatchStore` now extends `IAsyncDisposable`. If you implemented the 0.21.0 interface, add `DisposeAsync()` and recompile your store against 1.0.0.

- **Store with a write queue.** Use the same synchronization for enqueue and shutdown. In `DisposeAsync()`, stop accepting new batches, signal the worker to drain all previously accepted batches, and `await` the worker. Release the queue's synchronization resources after the worker exits. Snapshot writes are best effort: draining waits for the write attempts to finish.
- **Store without a write queue.** If `AddManyAsync` already awaits the writes and the store owns no resources that need disposal, return a completed `ValueTask` with `public ValueTask DisposeAsync() => default;`. If the store owns resources, release them in `DisposeAsync()` and await any asynchronous cleanup.

The component that owns the store should use `await using` or await `DisposeAsync()` at shutdown. `BatchRepository` receives the store from its caller and leaves its lifetime to that owner.

## 0.21.0

- Introduced BatchRepository for batch operations.
- The batch append interface `IEnhancedPersistence` now extends `IPersistence`. Batch jobs can report a generic `WriteResult.Failed`.

## 0.20.2

- Fixed a potential memory Leak for missing dispose in CancellationTokenSource and ReaderWriterLockSlim.
- Fix usage of ReadWriteLockSlim to avoid potential deadlocks.


## 0.20.1

- Upgraded MongoDb Driver to 3.4.2.

## 0.20.0

- Upgraded MongoDb Driver to 3.1.0.

## 0.19.0

- Upgraded MongoDb Driver to 2.30 to easy transition to V3 https://github.com/mongodb/mongo-csharp-driver/releases/tag/v2.30.0

## 0.18.3

- Updated CI from `actions/upload-artifact@v2` to `@v4`.

## 0.18.2

- Updated MongoDB.Driver to 2.28.0.

## 0.18.1

- Better error message when race position happens.

## 0.18.0

- Updated Testing libraries.
- Updated System.Data.SqlClient
- Updated MongodbDrivers
- Centralized package management for nuget.
- Removed explicit full-debug-symbol settings from project files.

## 0.17.0

- Updated Mongodb Drivers to 2.23.1
- Updated some basic dependencies.

## 0.16.1

- Updated Mongodb driver to 2.21
- Updated libraries for test (xunit, test runner)

## 0.16.0

- Externalized creation of Mongodb client to allow the creation of a single MongoClient

## 0.15.1

- Forced Mongodb drivers to use LINQ 2 provider due to excessive number of bugs for LINQ 3
- Added support for symbol server outside of azure devops with internal builds.

## 0.15.0

- Updated MongoDB.Driver to 2.19.2.

## 0.14.0

- Added multipartition reads.

## 0.13.0

- Updated dependencies and enabled manual runs of the CodeQL workflow.

## 0.12.1

- Moved test projects from .NET 5 to .NET 6.

## 0.12.0

- Updated references
- Bumped full framework to 4.8

## 0.11.0

- Added ability to use a readonly connection on MongoDb persistence layer.

### Breaking Changes

- Removed the `AppendAsync(partitionId, payload)` extension that requested an automatically generated stream index. Supply an explicit index when appending through `IPersistence`, or use a stream to manage the index.

## 0.10.4

- Disabled xUnit test parallelism in the MongoDB test assembly.

## 0.10.3

- Updated MongoDB.Driver to 2.11.0.

## 0.10.2

- Added the GitHub Actions badge to the README.

## 0.10.1

- Fixed MongoDB sequence initialization when another process creates the counter concurrently.

## 0.10.0

- Updated MongoDB.Driver to 2.10.4 and enabled TLS 1.2 in the Cake build bootstrap script.

## 0.9.0

- Added stream truncation with `IStream.DeleteBeforeAsync`.

## 0.8.2

- Fix wrong merge.

## 0.8.1

- Updated MongoDB.Driver to 2.8.0.
- Updated Newtonsoft.Json references to 12.0.2.

## 0.8.0

- Added SQL Server transaction support.

## ...
