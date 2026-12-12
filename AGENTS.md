# Engineering Guidelines for NStore

Technology Stack: C#, .NET multi-targeted for `netstandard2.0`, `net8.0`, and `net10.0`.

## Architectural Invariants & Anti-Over-Engineering Rules

- **Concurrency & Unit-of-Work Contracts**: `Repository` and `BatchRepository` are stateful, scoped Units of Work and are **not** thread-safe. Reject concurrent or overlapping operations fail-fast (`InvalidOperationException`). Never add internal locks, semaphores, `ConcurrentDictionary`, or generation-swapping state to mask concurrent misuse of non-thread-safe types.
- **Layer Boundaries**: Persistence providers (`Mongo`, `MsSql`, `Sqlite`, `InMemory`) must remain stateless with respect to `ISubscription` instances. Do not add per-subscription state, caches, or log-throttling inside persistence providers; cross-cutting concerns (retry, throttling, observability) belong in callers (e.g., `PollingClient`) or the logging pipeline.
- **Public API Discipline**: Do not add new `public` types, `public static` helpers, or configuration options unless explicitly required. Prefer `internal` (with `InternalsVisibleTo` where needed) for helpers shared across NStore assemblies.
- **Simplicity Over Premature Micro-Optimization**: Prefer straightforward `async`/`await` over manual sync/async fast-path splitting (e.g., `TaskStatus.RanToCompletion` branches) unless justified by a benchmark on a proven hot path. Do not add defensive snapshots or clones for concurrent mutation of mutable POCO option classes on the public API.
- **Reject Out-of-Contract Scenarios**: When a scenario violates a class's documented contract, fail fast or document the boundary rather than inventing complex recovery machinery.

## Coding & Testing Conventions

- Document public types and members with XML comments.
- Maintain strong unit test coverage across all components.
- Common persistence behavior belongs in the shared persistence test base classes (`NStore.Persistence.Tests`); provider-specific tests belong in the respective provider test project.
- Preserve existing file line endings (CRLF/LF) to keep diffs clean.

## Pre-Completion Simplicity Check

Before completing any change, verify:
1. No unnecessary public APIs or configuration options were introduced.
2. No mutable state or synchronization was added to classes that should not hold it.
3. No workaround or micro-optimization is disproportionate to the scenario it solves.
