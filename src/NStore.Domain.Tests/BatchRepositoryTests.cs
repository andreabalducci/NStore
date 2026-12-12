using NStore.Core.InMemory;
using NStore.Core.Logging;
using NStore.Core.Persistence;
using NStore.Core.Snapshots;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace NStore.Domain.Tests
{
    public abstract class BaseBatchRepositoryTest
    {
        protected IPersistence _persistence;
        protected IPersistence Persistence => _persistence ?? (_persistence = CreatePersistence());
        protected IAggregateFactory AggregateFactory { get; set; }
        protected ISnapshotBatchStore SnapshotBatchStore { get; set; }
        private IBatchRepository _batchRepository;
        protected IBatchRepository BatchRepository => _batchRepository ?? (_batchRepository = CreateBatchRepository());

        protected BaseBatchRepositoryTest()
        {
            AggregateFactory = new DefaultAggregateFactory();
        }

        protected virtual IPersistence CreatePersistence()
        {
            return new InMemoryPersistence(new InMemoryPersistenceOptions());
        }

        protected virtual IBatchRepository CreateBatchRepository()
        {
            if (!(Persistence is IEnhancedPersistence enhancedPersistence))
            {
                throw new InvalidOperationException("Persistence must implement IEnhancedPersistence");
            }

            return new BatchRepository(
                AggregateFactory,
                enhancedPersistence,
                SnapshotBatchStore
            );
        }
    }

    public class batch_with_empty_store : BaseBatchRepositoryTest
    {
        private static readonly string[] EmptyIds = Array.Empty<string>();
        private static readonly string[] Counter1 = new[] { "Counter_1" };
        private static readonly string[] Ticket1 = new[] { "Ticket_1" };
        private static readonly string[] Ticket1And2 = new[] { "Ticket_1", "Ticket_2" };
        private static readonly string[] Ticket1And2And3 = new[] { "Ticket_1", "Ticket_2", "Ticket_3" };
        private static readonly IAggregate[] EmptyAggregates = Array.Empty<IAggregate>();

        [Fact]
        public async Task loading_empty_batch_should_return_empty_dictionary()
        {
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(EmptyIds).ConfigureAwait(false);

            Assert.NotNull(tickets);
            Assert.Empty(tickets);
        }

        [Fact]
        public async Task SaveManyAsync_should_report_invariant_failure_when_check_fails()
        {
            // Arrange - counter aggregate will return invalid invariant when decremented below zero
            var counters = await BatchRepository.GetManyByIdAsync<CounterAggregate>(Counter1).ConfigureAwait(false);
            counters["Counter_1"].Decrement(); // now invalid (value becomes -1)

            // Act
            var result = await BatchRepository.SaveManyAsync(counters.Values.ToList(), "inv_op").ConfigureAwait(false);

            // Assert
            Assert.NotNull(result);
            Assert.False(result.Success);
            Assert.True(result.HasFailures);
            Assert.Single(result.Results);
            var res = result.Results[0];
            Assert.Equal("Counter_1", res.AggregateId);
            Assert.False(res.Succeeded);
            Assert.Equal(AggregateSaveOutcome.InvariantFailure, res.Outcome);
            Assert.Null(res.Chunk);
        }

        [Fact]
        public async Task SaveManyAsync_should_remove_aggregate_from_tracking_after_invariant_failure()
        {
            var counters = await BatchRepository.GetManyByIdAsync<CounterAggregate>(Counter1).ConfigureAwait(false);
            var staleCounter = counters["Counter_1"];

            staleCounter.Decrement();
            var failure = await BatchRepository.SaveManyAsync(counters.Values.ToList(), "inv_op").ConfigureAwait(false);
            Assert.False(failure.Success);

            var reloadedCounters = await BatchRepository.GetManyByIdAsync<CounterAggregate>(Counter1).ConfigureAwait(false);
            var reloadedCounter = reloadedCounters["Counter_1"];
            Assert.NotSame(staleCounter, reloadedCounter);

            reloadedCounter.Increment();
            var retry = await BatchRepository.SaveManyAsync(reloadedCounters.Values.ToList(), "inv_retry").ConfigureAwait(false);
            Assert.True(retry.Success);

            var chunk = await Persistence.ReadSingleBackwardAsync("Counter_1").ConfigureAwait(false);
            var changeSet = Assert.IsType<Changeset>(chunk.Payload);
            Assert.Single(changeSet.Events);
            Assert.IsType<CounterIncremented>(changeSet.Events[0]);
        }

        [Fact]
        public async Task SaveManyAsync_should_throw_when_aggregate_is_not_event_sourced()
        {
            var aggregate = new NonEventSourcedAggregate("Legacy_1");

            var ex = await Assert.ThrowsAsync<ArgumentException>(() =>
                    BatchRepository.SaveManyAsync(new[] { (IAggregate)aggregate }, "legacy_op"))
                .ConfigureAwait(false);

            Assert.Contains("must implement IEventSourcedAggregate", ex.Message);
            Assert.Contains("Legacy_1", ex.Message);
        }

        private sealed class NonEventSourcedAggregate : IAggregate
        {
            public NonEventSourcedAggregate(string id)
            {
                Id = id;
                IsInitialized = true;
            }

            public string Id { get; private set; }
            public long Version => 0;
            public bool IsInitialized { get; private set; }
            public bool IsDirty => false;
            public bool IsNew => true;

            public void Init(string id)
            {
                Id = id;
                IsInitialized = true;
            }
        }

        [Fact]
        public async Task loading_multiple_aggregates_should_return_all_as_new()
        {
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1And2And3).ConfigureAwait(false);

            Assert.Equal(3, tickets.Count);
            Assert.All(tickets.Values.ToList(), t => Assert.True(t.IsNew()));
        }

        [Fact]
        public async Task saving_empty_batch_should_not_throw()
        {
            var result = await BatchRepository.SaveManyAsync(EmptyAggregates, "op_1").ConfigureAwait(false);
            Assert.NotNull(result);
            // Should complete without error
        }

        [Fact]
        public async Task SaveManyAsync_should_throw_when_duplicate_aggregates_passed()
        {
            // Arrange - load a single aggregate and duplicate it in the input list
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            var list = tickets.Values.ToList();
            list.Add(tickets["Ticket_1"]); // duplicate id in input

            // Act / Assert
            var ex = await Assert.ThrowsAsync<ArgumentException>(() => BatchRepository.SaveManyAsync(list, "dup_op")).ConfigureAwait(false);
            Assert.Contains("Duplicate aggregate id 'Ticket_1' passed to SaveManyAsync", ex.Message);
        }

        [Fact]
        public async Task saving_single_aggregate_should_persist_stream()
        {
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            tickets["Ticket_1"].Sale();

            var result = await BatchRepository.SaveManyAsync(tickets.Values.ToList(), "op_1").ConfigureAwait(false);
            Assert.NotNull(result);

            var chunk = await Persistence.ReadSingleBackwardAsync("Ticket_1").ConfigureAwait(false);
            Assert.NotNull(chunk);
            Assert.IsType<Changeset>(chunk.Payload);
        }

        [Fact]
        public async Task saving_multiple_aggregates_should_persist_all_streams()
        {
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1And2And3).ConfigureAwait(false);

            foreach (var ticket in tickets.Values)
            {
                ticket.Sale();
            }

            var result = await BatchRepository.SaveManyAsync(tickets.Values.ToList(), "op_1").ConfigureAwait(false);
            Assert.NotNull(result);

            foreach (var id in Ticket1And2And3)
            {
                var chunk = await Persistence.ReadSingleBackwardAsync(id).ConfigureAwait(false);
                Assert.NotNull(chunk);
                Assert.IsType<Changeset>(chunk.Payload);
            }
        }

        [Fact]
        public async Task saving_aggregates_with_no_changes_should_not_persist()
        {
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1And2).ConfigureAwait(false);

            var result = await BatchRepository.SaveManyAsync(   tickets.Values.ToList(), "op_1").ConfigureAwait(false);
            Assert.NotNull(result);

            var chunk1 = await Persistence.ReadSingleBackwardAsync("Ticket_1").ConfigureAwait(false);
            var chunk2 = await Persistence.ReadSingleBackwardAsync("Ticket_2").ConfigureAwait(false);
            Assert.Null(chunk1);
            Assert.Null(chunk2);
        }

        [Fact]
        public async Task saving_mixed_changed_and_unchanged_aggregates()
        {
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1And2And3).ConfigureAwait(false);

            tickets["Ticket_1"].Sale();
            // Ticket_2 unchanged
            tickets["Ticket_3"].Sale();

            var result = await BatchRepository.SaveManyAsync(       tickets.Values.ToList(), "op_1").ConfigureAwait(false);
            Assert.NotNull(result);

            Assert.NotNull(await Persistence.ReadSingleBackwardAsync("Ticket_1").ConfigureAwait(false));
            Assert.Null(await Persistence.ReadSingleBackwardAsync("Ticket_2").ConfigureAwait(false));
            Assert.NotNull(await Persistence.ReadSingleBackwardAsync("Ticket_3").ConfigureAwait(false));
        }

        [Fact]
        public async Task loading_same_aggregates_twice_should_return_cached_instances()
        {
            var tickets1 = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            var tickets2 = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);

            Assert.Same(tickets1["Ticket_1"], tickets2["Ticket_1"]);
        }
    }

    public class batch_with_populated_streams : BaseBatchRepositoryTest
    {
        private static readonly string[] Ticket1 = new[] { "Ticket_1" };
        private static readonly string[] Ticket1And2 = new[] { "Ticket_1", "Ticket_2" };
        private static readonly string[] Ticket1And2And3 = new[] { "Ticket_1", "Ticket_2", "Ticket_3" };
        private static readonly string[] Ticket1And3 = new[] { "Ticket_1", "Ticket_3" };

        public batch_with_populated_streams()
        {
            Persistence.AppendAsync("Ticket_1", 1, new Changeset(1, new object[] { new TicketSold() })).Wait();
            Persistence.AppendAsync("Ticket_1", 2, new Changeset(2, new object[] { new TicketRefunded() })).Wait();

            Persistence.AppendAsync("Ticket_2", 1, new Changeset(1, new object[] { new TicketSold() })).Wait();

            Persistence.AppendAsync("Ticket_3", 1, new Changeset(1, new object[] { new TicketSold() })).Wait();
            Persistence.AppendAsync("Ticket_3", 2, new Changeset(2, new object[] { new TicketRefunded() })).Wait();
            Persistence.AppendAsync("Ticket_3", 3, new Changeset(3, new object[] { new TicketSold() })).Wait();
        }

        [Fact]
        public async Task can_load_multiple_tickets_at_latest_versions()
        {
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1And2And3).ConfigureAwait(false);

            Assert.Equal(3, tickets.Count);
            Assert.Equal(2, tickets["Ticket_1"].Version);
            Assert.Equal(1, tickets["Ticket_2"].Version);
            Assert.Equal(3, tickets["Ticket_3"].Version);
        }

        [Fact]
        public async Task can_load_subset_of_tickets()
        {
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1And3).ConfigureAwait(false);

            Assert.Equal(2, tickets.Count);
            Assert.Equal(2, tickets["Ticket_1"].Version);
            Assert.Equal(3, tickets["Ticket_3"].Version);
        }

        [Fact]
        public async Task can_save_multiple_aggregates_after_load()
        {
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1And2).ConfigureAwait(false);

            tickets["Ticket_1"].DoSomething();
            tickets["Ticket_2"].Refund();

            var result = await BatchRepository.SaveManyAsync(tickets.Values.ToList(), "op_1").ConfigureAwait(false);
            Assert.NotNull(result);

            var chunk1 = await Persistence.ReadSingleBackwardAsync("Ticket_1").ConfigureAwait(false);
            var chunk2 = await Persistence.ReadSingleBackwardAsync("Ticket_2").ConfigureAwait(false);

            Assert.Equal(3, ((Changeset)chunk1.Payload).AggregateVersion);
            Assert.Equal(2, ((Changeset)chunk2.Payload).AggregateVersion);
        }

        [Fact]
        public async Task cannot_save_aggregate_loaded_by_another_batch_repository()
        {
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            tickets["Ticket_1"].DoSomething();

            var repo2 = CreateBatchRepository();

            await Assert.ThrowsAsync<RepositoryMismatchException>(() =>
                repo2.SaveManyAsync(tickets.Values.ToList(), Guid.NewGuid().ToString())
            ).ConfigureAwait(false);
        }
    }

    public class batch_with_concurrency_conflicts : BaseBatchRepositoryTest
    {
        private static readonly string[] Ticket1 = new[] { "Ticket_1" };
        private static readonly string[] Ticket1And2 = new[] { "Ticket_1", "Ticket_2" };
        private static readonly string[] Ticket1And2And3 = new[] { "Ticket_1", "Ticket_2", "Ticket_3" };

        [Fact]
        public async Task concurrent_modification_of_single_aggregate_should_throw_batch_concurrency_exception()
        {
            // Setup initial state
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            tickets["Ticket_1"].Sale();
            var initResult = await BatchRepository.SaveManyAsync(tickets.Values.ToList(), "initial").ConfigureAwait(false);
            Assert.NotNull(initResult);

            // Load same aggregate in two repositories
            var repo1 = CreateBatchRepository();
            var repo2 = CreateBatchRepository();

            var tickets1 = await repo1.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            var tickets2 = await repo2.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);

            // First repo saves successfully
            tickets1["Ticket_1"].DoSomething();
            var save1 = await repo1.SaveManyAsync(tickets1.Values.ToList(), Guid.NewGuid().ToString()).ConfigureAwait(false);
            Assert.NotNull(save1);

            // Second repo should report concurrency conflict in result
            tickets2["Ticket_1"].DoSomething();
            var result = await repo2.SaveManyAsync(tickets2.Values.ToList(), Guid.NewGuid().ToString()).ConfigureAwait(false);

            Assert.NotNull(result);
            Assert.False(result.Success);
            Assert.True(result.HasFailures);
            Assert.Single(result.Results);
            var failedResult = result.Results[0];
            Assert.Equal("Ticket_1", failedResult.AggregateId);
            Assert.False(failedResult.Succeeded);
            Assert.Equal(AggregateSaveOutcome.Concurrency, failedResult.Outcome);
            Assert.Null(failedResult.Chunk);
        }

        [Fact]
        public async Task concurrent_modification_in_batch_should_report_all_conflicts()
        {
            // Setup initial state
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1And2And3).ConfigureAwait(false);

            foreach (var ticket in tickets.Values)
            {
                ticket.Sale();
            }
            var initAll = await BatchRepository.SaveManyAsync(tickets.Values.ToList(), "initial").ConfigureAwait(false);
            Assert.NotNull(initAll);

            // Load in two repositories
            var repo1 = CreateBatchRepository();
            var repo2 = CreateBatchRepository();

            var tickets1 = await repo1.GetManyByIdAsync<Ticket>(Ticket1And2).ConfigureAwait(false);

            var tickets2 = await repo2.GetManyByIdAsync<Ticket>(Ticket1And2And3).ConfigureAwait(false);

            // Repo1 modifies Ticket_1 and Ticket_2
            tickets1["Ticket_1"].DoSomething();
            tickets1["Ticket_2"].DoSomething();
            var save2 = await repo1.SaveManyAsync(tickets1.Values.ToList(), Guid.NewGuid().ToString()).ConfigureAwait(false);
            Assert.NotNull(save2);

            // Repo2 tries to modify all three - should report partial success
            tickets2["Ticket_1"].DoSomething();
            tickets2["Ticket_2"].DoSomething();
            tickets2["Ticket_3"].DoSomething();

            var result = await repo2.SaveManyAsync(tickets2.Values.ToList(), Guid.NewGuid().ToString()).ConfigureAwait(false);

            Assert.NotNull(result);
            Assert.False(result.Success);
            Assert.True(result.HasFailures);
            Assert.Equal(3, result.Results.Count);

            var failed = result.Results.Where(r => !r.Succeeded).ToList();
            var succeeded = result.Results.Where(r => r.Succeeded).ToList();

            Assert.Equal(2, failed.Count); // Ticket_1 and Ticket_2 failed
            Assert.Contains(failed, f => f.AggregateId == "Ticket_1");
            Assert.Contains(failed, f => f.AggregateId == "Ticket_2");
            Assert.All(failed, f => Assert.Equal(AggregateSaveOutcome.Concurrency, f.Outcome));
            Assert.All(failed, f => Assert.Null(f.Chunk));

            // Ticket_3 should have succeeded
            Assert.Single(succeeded);
            Assert.Contains(succeeded, s => s.AggregateId == "Ticket_3");
            Assert.All(succeeded, s => Assert.NotNull(s.Chunk));
            Assert.All(succeeded, s => Assert.Null(s.Outcome));
        }

        [Fact]
        public async Task can_clear_and_retry_after_concurrency_exception()
        {
            // Setup initial state
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            tickets["Ticket_1"].Sale();
            var init = await BatchRepository.SaveManyAsync(tickets.Values.ToList(), "initial").ConfigureAwait(false);
            Assert.NotNull(init);

            var repo1 = CreateBatchRepository();
            var repo2 = CreateBatchRepository();

            var tickets1 = await repo1.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            var tickets2 = await repo2.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);

            tickets1["Ticket_1"].DoSomething();
            var save2 = await repo1.SaveManyAsync(tickets1.Values.ToList(), Guid.NewGuid().ToString()).ConfigureAwait(false);
            Assert.NotNull(save2);

            tickets2["Ticket_1"].DoSomething();
            var conflictResult = await repo2.SaveManyAsync(tickets2.Values.ToList(), Guid.NewGuid().ToString()).ConfigureAwait(false);
            Assert.False(conflictResult.Success); // Verify conflict happened

            // Clear and retry
            repo2.Clear();
            var tickets2Retry = await repo2.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            tickets2Retry["Ticket_1"].DoSomething();
            var retryResult = await repo2.SaveManyAsync(tickets2Retry.Values.ToList(), Guid.NewGuid().ToString()).ConfigureAwait(false);
            Assert.NotNull(retryResult);

            var chunk = await Persistence.ReadSingleBackwardAsync("Ticket_1").ConfigureAwait(false);
            Assert.Equal(3, ((Changeset)chunk.Payload).AggregateVersion);
        }

        [Fact]
        public async Task failed_aggregate_is_automatically_removed_from_tracking()
        {
            // Issue #8: Aggregate state after concurrency - failed aggregates should be removed from tracking
            // Setup initial state
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            tickets["Ticket_1"].Sale();
            var init = await BatchRepository.SaveManyAsync(tickets.Values.ToList(), "initial").ConfigureAwait(false);
            Assert.NotNull(init);

            var repo1 = CreateBatchRepository();
            var repo2 = CreateBatchRepository();

            var tickets1 = await repo1.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            var tickets2 = await repo2.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);

            tickets1["Ticket_1"].DoSomething();
            var save1 = await repo1.SaveManyAsync(tickets1.Values.ToList(), Guid.NewGuid().ToString()).ConfigureAwait(false);
            Assert.True(save1.Success);

            tickets2["Ticket_1"].DoSomething();
            var conflictResult = await repo2.SaveManyAsync(tickets2.Values.ToList(), Guid.NewGuid().ToString()).ConfigureAwait(false);
            Assert.False(conflictResult.Success); // Verify conflict happened

            // NO Clear() call - the fix should automatically remove failed aggregate from tracking
            // Now reload - should get fresh state from persistence, not the stale cached one
            var tickets2Retry = await repo2.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            tickets2Retry["Ticket_1"].DoSomething();
            var retryResult = await repo2.SaveManyAsync(tickets2Retry.Values.ToList(), Guid.NewGuid().ToString()).ConfigureAwait(false);
            
            // Should succeed because the failed aggregate was removed from tracking
            Assert.True(retryResult.Success);

            var chunk = await Persistence.ReadSingleBackwardAsync("Ticket_1").ConfigureAwait(false);
            Assert.Equal(3, ((Changeset)chunk.Payload).AggregateVersion);
        }

        [Fact]
        public async Task SaveMany_WhenConcurrencyFailure_ShouldRemoveFromTrackingSoRetryWithoutClearSucceeds()
        {
            // Setup initial state
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            tickets["Ticket_1"].Sale();
            var init = await BatchRepository.SaveManyAsync(tickets.Values.ToList(), "initial").ConfigureAwait(false);
            Assert.True(init.Success);

            var repo1 = CreateBatchRepository();
            var repo2 = CreateBatchRepository();

            var tickets1 = await repo1.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            var tickets2 = await repo2.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);

            tickets1["Ticket_1"].DoSomething();
            var save1 = await repo1.SaveManyAsync(tickets1.Values.ToList(), Guid.NewGuid().ToString()).ConfigureAwait(false);
            Assert.True(save1.Success);

            tickets2["Ticket_1"].DoSomething();
            var conflict = await repo2.SaveManyAsync(tickets2.Values.ToList(), Guid.NewGuid().ToString()).ConfigureAwait(false);
            Assert.False(conflict.Success);

            // Ensure the repository removed the failed aggregate from tracking, so reloading returns a new instance
            var tickets2Reload = await repo2.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            Assert.NotSame(tickets2["Ticket_1"], tickets2Reload["Ticket_1"]);

            tickets2Reload["Ticket_1"].DoSomething();
            var retry = await repo2.SaveManyAsync(tickets2Reload.Values.ToList(), Guid.NewGuid().ToString()).ConfigureAwait(false);
            Assert.True(retry.Success);
        }
    }

    public class batch_with_snapshots : BaseBatchRepositoryTest
    {
        private static readonly string[] Ticket1And2 = new[] { "Ticket_1", "Ticket_2" };

        private readonly DefaultSnapshotStore _snapshotStore;

        public batch_with_snapshots()
        {
            _snapshotStore = new DefaultSnapshotStore(new InMemoryPersistence(new InMemoryPersistenceOptions()));
            SnapshotBatchStore = new DefaultSnapshotBatchStore(_snapshotStore);

            Persistence.AppendAsync("Ticket_1", 1, new Changeset(1, new object[] { new TicketSold() })).Wait();
            Persistence.AppendAsync("Ticket_1", 2, new Changeset(2, new object[] { new TicketRefunded() })).Wait();

            Persistence.AppendAsync("Ticket_2", 1, new Changeset(1, new object[] { new TicketSold() })).Wait();
        }

        [Fact]
        public async Task can_load_without_snapshots()
        {
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1And2).ConfigureAwait(false);

            Assert.Equal(2, tickets["Ticket_1"].Version);
            Assert.Equal(1, tickets["Ticket_2"].Version);
        }

        [Fact]
        public async Task saving_should_create_snapshots()
        {
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1And2).ConfigureAwait(false);

            tickets["Ticket_1"].DoSomething();
            tickets["Ticket_2"].Refund();

            var saveSnapResult = await BatchRepository.SaveManyAsync(tickets.Values.ToList(), "save_snap").ConfigureAwait(false);
            Assert.NotNull(saveSnapResult);

            await SnapshotBatchStore.DisposeAsync().ConfigureAwait(false);

            var snapshot1 = await _snapshotStore.GetAsync("Ticket_1", int.MaxValue).ConfigureAwait(false);
            var snapshot2 = await _snapshotStore.GetAsync("Ticket_2", int.MaxValue).ConfigureAwait(false);

            Assert.NotNull(snapshot1);
            Assert.Equal(3, snapshot1.SourceVersion);

            Assert.NotNull(snapshot2);
            Assert.Equal(2, snapshot2.SourceVersion);
        }

        [Fact]
        public async Task loading_with_snapshots_should_reduce_event_replay()
        {
            // Create snapshots at version 2
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1And2).ConfigureAwait(false);

            tickets["Ticket_1"].DoSomething();
            tickets["Ticket_2"].Refund();
            var saveSnapResult2 = await BatchRepository.SaveManyAsync(tickets.Values.ToList(), "save_snap").ConfigureAwait(false);
            Assert.NotNull(saveSnapResult2);
            await SnapshotBatchStore.DisposeAsync().ConfigureAwait(false);

            // Add more events
            await Persistence.AppendAsync("Ticket_1", 4, new Changeset(4, new object[] { new TicketSomethingHappened() }));
            await Persistence.AppendAsync("Ticket_2", 3, new Changeset(3, new object[] { new TicketSomethingHappened() }));

            // Load in new repository - should use snapshots
            var repo2 = CreateBatchRepository();
            var ticketsWithSnap = await repo2.GetManyByIdAsync<Ticket>(Ticket1And2).ConfigureAwait(false);

            Assert.Equal(4, ticketsWithSnap["Ticket_1"].Version);
            Assert.Equal(3, ticketsWithSnap["Ticket_2"].Version);
        }
    }

    public class batch_with_mixed_aggregate_types : BaseBatchRepositoryTest
    {
        private static readonly string[] Ticket1 = new[] { "Ticket_1" };
        private static readonly string[] Counter1 = new[] { "Counter_1" };

        [Fact]
        public async Task can_save_different_aggregate_types()
        {
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            var counters = await BatchRepository.GetManyByIdAsync<CounterAggregate>(Counter1).ConfigureAwait(false);

            tickets["Ticket_1"].Sale();
            counters["Counter_1"].Increment();

            var result = await BatchRepository.SaveManyAsync(new IAggregate[] { tickets["Ticket_1"], counters["Counter_1"] }, "op_1").ConfigureAwait(false);
            Assert.NotNull(result);

            var chunk1 = await Persistence.ReadSingleBackwardAsync("Ticket_1").ConfigureAwait(false);
            var chunk2 = await Persistence.ReadSingleBackwardAsync("Counter_1").ConfigureAwait(false);

            Assert.NotNull(chunk1);
            Assert.NotNull(chunk2);
        }
    }

    public class batch_repository_should_persist_empty_changeset : BaseBatchRepositoryTest
    {
        private static readonly string[] Ticket1 = new[] { "Ticket_1" };

        [Fact]
        public async Task when_persist_empty_changeset_is_true()
        {
            ((BatchRepository)BatchRepository).PersistEmptyChangeset = true;

            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            var result = await BatchRepository.SaveManyAsync(tickets.Values.ToList(), "empty").ConfigureAwait(false);
            Assert.NotNull(result);

            var chunk = await Persistence.ReadSingleBackwardAsync("Ticket_1").ConfigureAwait(false);

            Assert.NotNull(chunk);
            Assert.IsType<Changeset>(chunk.Payload);
            Assert.True(((Changeset)chunk.Payload).IsEmpty());
        }
    }

    public class batch_idempotency_tests : BaseBatchRepositoryTest
    {
        private static readonly string[] Ticket1 = new[] { "Ticket_1" };

        [Fact]
        public async Task saving_with_same_operation_id_should_be_idempotent()
        {
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            tickets["Ticket_1"].Sale();

            // Save first time
            var first = await BatchRepository.SaveManyAsync(tickets.Values.ToList(), "op_123").ConfigureAwait(false);
            Assert.NotNull(first);

            // Create new repository and load
            var repo2 = CreateBatchRepository();
            var tickets2 = await repo2.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            tickets2["Ticket_1"].DoSomething();

            // Save with same operation ID - should not throw
            var second = await repo2.SaveManyAsync(tickets2.Values.ToList(), "op_123").ConfigureAwait(false);
            Assert.NotNull(second);
            Assert.Single(second.Results);
            var opResult = second.Results[0];
            Assert.True(opResult.Succeeded);
            Assert.Equal(AggregateSaveOutcome.DuplicatedOperation, opResult.Outcome);

            // Verify only one changeset was persisted
            var chunks = new List<IChunk>();
            await Persistence.ReadForwardAsync("Ticket_1", 0, new LambdaSubscription(c =>
            {
                chunks.Add(c);
                return Task.FromResult(true);
            }), long.MaxValue, int.MaxValue, default).ConfigureAwait(false);

            Assert.Single(chunks);
        }
    }

    public class batch_with_stale_snapshots : BaseBatchRepositoryTest
    {
        private static readonly string[] TicketStale = new[] { "Ticket_Stale" };
        private static readonly string[] TicketStaleInfo = new[] { "Ticket_Stale_Info" };

        private readonly DefaultSnapshotStore _snapshotStore;

        public batch_with_stale_snapshots()
        {
            _snapshotStore = new DefaultSnapshotStore(new InMemoryPersistence(new InMemoryPersistenceOptions()));
            SnapshotBatchStore = new DefaultSnapshotBatchStore(_snapshotStore);
        }

        [Fact]
        public async Task loading_aggregate_with_stale_snapshot_should_throw_StaleSnapshotException()
        {
            // Arrange: Create a snapshot for an aggregate that has no events in the stream
            // This simulates a scenario where the snapshot exists but events were deleted/corrupted
            var snapshotInfo = new SnapshotInfo(
                "Ticket_Stale",
                5, // snapshot claims version 5
                new TicketState(),
                "1"
            );
            await _snapshotStore.AddAsync("Ticket_Stale", snapshotInfo).ConfigureAwait(false);

            // Act & Assert: Loading should throw StaleSnapshotException
            // because snapshot version > 0 but no events are found
            await Assert.ThrowsAsync<StaleSnapshotException>(
                () => BatchRepository.GetManyByIdAsync<Ticket>(TicketStale)
            ).ConfigureAwait(false);
        }

        [Fact]
        public async Task StaleSnapshotException_should_contain_aggregate_info()
        {
            // Arrange
            var snapshotInfo = new SnapshotInfo(
                "Ticket_Stale_Info",
                10,
                new TicketState(),
                "1"
            );
            await _snapshotStore.AddAsync("Ticket_Stale_Info", snapshotInfo).ConfigureAwait(false);

            // Act & Assert
            var ex = await Assert.ThrowsAsync<StaleSnapshotException>(
                () => BatchRepository.GetManyByIdAsync<Ticket>(TicketStaleInfo)
            ).ConfigureAwait(false);

            Assert.Equal("Ticket_Stale_Info", ex.AggregateId);
            Assert.Equal(10, ex.AggregateVersion);
        }
    }

    public class batch_with_invalid_snapshots : BaseBatchRepositoryTest
    {
        private static readonly string[] TicketInvalid = new[] { "Ticket_Invalid" };
        private static readonly string[] TicketInvalidAnd2 = new[] { "Ticket_Invalid", "Ticket_2" };

        private readonly DefaultSnapshotStore _snapshotStore;

        public batch_with_invalid_snapshots()
        {
            _snapshotStore = new DefaultSnapshotStore(new InMemoryPersistence(new InMemoryPersistenceOptions()));
            SnapshotBatchStore = new DefaultSnapshotBatchStore(_snapshotStore);

            Persistence.AppendAsync("Ticket_Invalid", 1, new Changeset(1, new object[] { new TicketSold() })).Wait();
            Persistence.AppendAsync("Ticket_Invalid", 2, new Changeset(2, new object[] { new TicketRefunded() })).Wait();

            Persistence.AppendAsync("Ticket_2", 1, new Changeset(1, new object[] { new TicketSold() })).Wait();
        }

        [Fact]
        public async Task loading_with_incompatible_snapshot_should_recreate_aggregate_fresh()
        {
            // Arrange: Create snapshot with wrong schema version (Ticket.PreprocessSnapshot rejects schema != "1")
            var invalidSnapshot = new SnapshotInfo(
                "Ticket_Invalid",
                1,
                new TicketState(),
                "999" // wrong schema version - will be rejected by PreprocessSnapshot
            );
            await _snapshotStore.AddAsync("Ticket_Invalid", invalidSnapshot).ConfigureAwait(false);

            // Act: Load aggregate - should reject snapshot and rebuild from events
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(TicketInvalid).ConfigureAwait(false);

            // Assert: Aggregate should be loaded successfully from events, ignoring bad snapshot
            Assert.NotNull(tickets["Ticket_Invalid"]);
            Assert.Equal(2, tickets["Ticket_Invalid"].Version); // loaded all events
            Assert.False(tickets["Ticket_Invalid"].IsNew());
        }

        [Fact]
        public async Task loading_batch_with_mixed_valid_and_invalid_snapshots()
        {
            // Arrange: One valid snapshot, one invalid snapshot
            var invalidSnapshot = new SnapshotInfo(
                "Ticket_Invalid",
                1,
                new TicketState(),
                "999" // wrong schema
            );
            await _snapshotStore.AddAsync("Ticket_Invalid", invalidSnapshot).ConfigureAwait(false);

            var validSnapshot = new SnapshotInfo(
                "Ticket_2",
                1,
                new TicketState(),
                "1" // correct schema
            );
            await _snapshotStore.AddAsync("Ticket_2", validSnapshot).ConfigureAwait(false);

            // Act: Load both
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(TicketInvalidAnd2).ConfigureAwait(false);

            // Assert: Both should load correctly
            Assert.Equal(2, tickets["Ticket_Invalid"].Version); // rebuilt from all events
            Assert.Equal(1, tickets["Ticket_2"].Version); // restored from snapshot
        }
    }

    public class batch_with_headers : BaseBatchRepositoryTest
    {
        private static readonly string[] Ticket1 = new[] { "Ticket_1" };
        private static readonly string[] Ticket1And2 = new[] { "Ticket_1", "Ticket_2" };

        [Fact]
        public async Task SaveManyAsync_should_invoke_headers_callback()
        {
            // Arrange
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            tickets["Ticket_1"].Sale();

            // Act
            var result = await BatchRepository.SaveManyAsync(
                tickets.Values.ToList(),
                "op_headers",
                headers => headers.Add("CustomHeader", "CustomValue")
            ).ConfigureAwait(false);

            Assert.True(result.Success);

            // Assert - verify headers were added by reading the persisted chunk
            var chunk = await Persistence.ReadSingleBackwardAsync("Ticket_1").ConfigureAwait(false);
            Assert.NotNull(chunk);
            var changeset = (Changeset)chunk.Payload;
            Assert.True(changeset.Headers.TryGetValue("CustomHeader", out var headerValue));
            Assert.Equal("CustomValue", headerValue);
        }

        [Fact]
        public async Task SaveManyAsync_should_apply_headers_to_all_aggregates()
        {
            // Arrange
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1And2).ConfigureAwait(false);
            tickets["Ticket_1"].Sale();
            tickets["Ticket_2"].Sale();

            // Act
            await BatchRepository.SaveManyAsync(
                tickets.Values.ToList(),
                "op_headers_multi",
                headers => headers.Add("BatchId", "12345")
            ).ConfigureAwait(false);

            // Assert
            var chunk1 = await Persistence.ReadSingleBackwardAsync("Ticket_1").ConfigureAwait(false);
            var chunk2 = await Persistence.ReadSingleBackwardAsync("Ticket_2").ConfigureAwait(false);

            Assert.Equal("12345", ((Changeset)chunk1.Payload).Headers["BatchId"]);
            Assert.Equal("12345", ((Changeset)chunk2.Payload).Headers["BatchId"]);
        }
    }

    public class batch_with_null_operation_id : BaseBatchRepositoryTest
    {
        private static readonly string[] Ticket1 = new[] { "Ticket_1" };

        [Fact]
        public async Task SaveManyAsync_with_null_operationId_should_generate_unique_id()
        {
            // Arrange
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            tickets["Ticket_1"].Sale();

            // Act - pass null as operationId
            var result = await BatchRepository.SaveManyAsync(tickets.Values.ToList(), null).ConfigureAwait(false);

            // Assert - should succeed without throwing
            Assert.NotNull(result);
            Assert.True(result.Success);
            Assert.Single(result.Results);
            Assert.True(result.Results[0].Succeeded);

            // Verify data was persisted
            var chunk = await Persistence.ReadSingleBackwardAsync("Ticket_1").ConfigureAwait(false);
            Assert.NotNull(chunk);
        }

        [Fact]
        public async Task SaveManyAsync_with_null_operationId_should_not_be_idempotent()
        {
            // Arrange
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            tickets["Ticket_1"].Sale();

            // Act - save with null operationId twice
            var first = await BatchRepository.SaveManyAsync(tickets.Values.ToList(), null).ConfigureAwait(false);
            Assert.True(first.Success);

            // Load again and save with null - should create a new event (not idempotent)
            var repo2 = CreateBatchRepository();
            var tickets2 = await repo2.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            tickets2["Ticket_1"].DoSomething();

            var second = await repo2.SaveManyAsync(tickets2.Values.ToList(), null).ConfigureAwait(false);

            // Assert - both saves should succeed (different generated operation IDs)
            Assert.True(second.Success);

            // Verify two chunks were persisted
            var chunks = new List<IChunk>();
            await Persistence.ReadForwardAsync("Ticket_1", 0, new LambdaSubscription(c =>
            {
                chunks.Add(c);
                return Task.FromResult(true);
            }), long.MaxValue, int.MaxValue, default).ConfigureAwait(false);

            Assert.Equal(2, chunks.Count);
        }
    }

    public class batch_save_result_properties : BaseBatchRepositoryTest
    {
        private static readonly IAggregate[] EmptyAggregates = Array.Empty<IAggregate>();
        private static readonly string[] Ticket1And2 = new[] { "Ticket_1", "Ticket_2" };

        [Fact]
        public async Task BatchSaveResult_Empty_should_return_valid_empty_result()
        {
            // Act
            var result = await BatchRepository.SaveManyAsync(EmptyAggregates, "empty_op").ConfigureAwait(false);

            // Assert
            Assert.NotNull(result);
            Assert.Empty(result.Results);
            Assert.True(result.Success);
            Assert.False(result.HasFailures);
        }

        [Fact]
        public async Task BatchSaveResult_Success_should_be_true_when_all_aggregates_saved()
        {
            // Arrange
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1And2).ConfigureAwait(false);
            tickets["Ticket_1"].Sale();
            tickets["Ticket_2"].Sale();

            // Act
            var result = await BatchRepository.SaveManyAsync(tickets.Values.ToList(), "success_op").ConfigureAwait(false);

            // Assert
            Assert.True(result.Success);
            Assert.False(result.HasFailures);
            Assert.Equal(2, result.Results.Count);
            Assert.All(result.Results, r => Assert.True(r.Succeeded));
            Assert.All(result.Results, r => Assert.NotNull(r.Chunk));
            Assert.All(result.Results, r => Assert.Null(r.Outcome));
        }

        [Fact]
        public async Task BatchSaveResult_should_report_unchanged_aggregates()
        {
            // Arrange
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1And2).ConfigureAwait(false);
            tickets["Ticket_1"].Sale();
            // Ticket_2 unchanged

            // Act
            var result = await BatchRepository.SaveManyAsync(tickets.Values.ToList(), "mixed_op").ConfigureAwait(false);

            // Assert
            Assert.True(result.Success); // Unchanged is still considered success
            Assert.Equal(2, result.Results.Count);

            var changedResult = result.Results.First(r => r.AggregateId == "Ticket_1");
            var unchangedResult = result.Results.First(r => r.AggregateId == "Ticket_2");

            Assert.True(changedResult.Succeeded);
            Assert.NotNull(changedResult.Chunk);
            Assert.Null(changedResult.Outcome);

            Assert.True(unchangedResult.Succeeded);
            Assert.Null(unchangedResult.Chunk);
            Assert.Equal(AggregateSaveOutcome.Unchanged, unchangedResult.Outcome);
        }
    }

    public class batch_saving_new_aggregates_directly : BaseBatchRepositoryTest
    {
        private static readonly string[] DirectTicket2 = new[] { "Direct_Ticket_2" };
        private static readonly string[] LoadedTicket = new[] { "Loaded_Ticket" };

        [Fact]
        public async Task can_save_new_aggregate_without_loading_first()
        {
            // Arrange - create aggregate directly without loading via GetManyByIdAsync
            var ticket = Ticket.CreateNew("Direct_Ticket_1");
            ticket.Sale();

            // Act
            var result = await BatchRepository.SaveManyAsync(new[] { ticket }, "direct_save").ConfigureAwait(false);

            // Assert
            Assert.NotNull(result);
            Assert.True(result.Success);
            Assert.Single(result.Results);
            Assert.True(result.Results[0].Succeeded);

            // Verify persisted
            var chunk = await Persistence.ReadSingleBackwardAsync("Direct_Ticket_1").ConfigureAwait(false);
            Assert.NotNull(chunk);
        }

        [Fact]
        public async Task saving_new_aggregate_adds_it_to_tracking()
        {
            // Arrange
            var ticket = Ticket.CreateNew("Direct_Ticket_2");
            ticket.Sale();

            // Act - save the new aggregate
            await BatchRepository.SaveManyAsync(new[] { ticket }, "track_save").ConfigureAwait(false);

            // Now load it - should return the same instance from cache
            var loaded = await BatchRepository.GetManyByIdAsync<Ticket>(DirectTicket2).ConfigureAwait(false);

            // Assert - should be the same instance (tracked)
            Assert.Same(ticket, loaded["Direct_Ticket_2"]);
        }

        [Fact]
        public async Task can_save_mix_of_new_and_loaded_aggregates()
        {
            // Arrange
            var loadedTickets = await BatchRepository.GetManyByIdAsync<Ticket>(LoadedTicket).ConfigureAwait(false);
            loadedTickets["Loaded_Ticket"].Sale();

            var newTicket = Ticket.CreateNew("New_Ticket");
            newTicket.Sale();

            var aggregatesToSave = new IAggregate[] { loadedTickets["Loaded_Ticket"], newTicket };

            // Act
            var result = await BatchRepository.SaveManyAsync(aggregatesToSave, "mix_save").ConfigureAwait(false);

            // Assert
            Assert.True(result.Success);
            Assert.Equal(2, result.Results.Count);

            var chunk1 = await Persistence.ReadSingleBackwardAsync("Loaded_Ticket").ConfigureAwait(false);
            var chunk2 = await Persistence.ReadSingleBackwardAsync("New_Ticket").ConfigureAwait(false);
            Assert.NotNull(chunk1);
            Assert.NotNull(chunk2);
        }
    }

    public class batch_with_cancellation : BaseBatchRepositoryTest
    {
        private static readonly string[] Ticket1 = new[] { "Ticket_1" };
        private static readonly IAggregate[] EmptyAggregates = Array.Empty<IAggregate>();

        [Fact]
        public async Task GetManyByIdAsync_should_respect_cancellation_token()
        {
            // Arrange
            using var cts = new CancellationTokenSource();
            cts.Cancel(); // Cancel immediately

            // Act & Assert
            await Assert.ThrowsAsync<OperationCanceledException>(
                () => BatchRepository.GetManyByIdAsync<Ticket>(Ticket1, cts.Token)
            ).ConfigureAwait(false);
        }

        [Fact]
        public async Task SaveManyAsync_with_cancelled_token_should_complete_for_empty_batch()
        {
            // Arrange - with empty batch, cancellation doesn't matter since no actual work is done
            using var cts = new CancellationTokenSource();
            cts.Cancel(); // Cancel immediately

            // Act - empty batch returns immediately without checking cancellation
            var result = await BatchRepository.SaveManyAsync(EmptyAggregates, "cancel_op", cancellationToken: cts.Token).ConfigureAwait(false);

            // Assert - empty batch completes even with cancelled token
            Assert.NotNull(result);
            Assert.Empty(result.Results);
        }
    }

    public class batch_snapshots_on_partial_failure : BaseBatchRepositoryTest
    {
        private static readonly string[] Ticket1 = new[] { "Ticket_1" };
        private static readonly string[] Ticket1And2 = new[] { "Ticket_1", "Ticket_2" };

        private readonly DefaultSnapshotStore _snapshotStore;

        public batch_snapshots_on_partial_failure()
        {
            _snapshotStore = new DefaultSnapshotStore(new InMemoryPersistence(new InMemoryPersistenceOptions()));
            SnapshotBatchStore = new DefaultSnapshotBatchStore(_snapshotStore);

            // Setup initial data
            Persistence.AppendAsync("Ticket_1", 1, new Changeset(1, new object[] { new TicketSold() })).Wait();
            Persistence.AppendAsync("Ticket_2", 1, new Changeset(1, new object[] { new TicketSold() })).Wait();
        }

        [Fact]
        public async Task snapshots_should_only_be_saved_for_successful_aggregates()
        {
            // Arrange - load in two repositories
            var repo1 = CreateBatchRepository();
            var repo2 = CreateBatchRepository();

            var tickets1 = await repo1.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            var tickets2 = await repo2.GetManyByIdAsync<Ticket>(Ticket1And2).ConfigureAwait(false);

            // Repo1 modifies Ticket_1 only
            tickets1["Ticket_1"].DoSomething();
            await repo1.SaveManyAsync(tickets1.Values.ToList(), Guid.NewGuid().ToString()).ConfigureAwait(false);

            // Repo2 tries to modify both - Ticket_1 will fail (concurrency), Ticket_2 will succeed
            tickets2["Ticket_1"].DoSomething();
            tickets2["Ticket_2"].DoSomething();
            var result = await repo2.SaveManyAsync(tickets2.Values.ToList(), Guid.NewGuid().ToString()).ConfigureAwait(false);

            // Assert - partial failure
            Assert.False(result.Success);

            await SnapshotBatchStore.DisposeAsync().ConfigureAwait(false);

            // Check snapshots - only Ticket_2 should have a snapshot from repo2
            // Note: repo1 also saved a snapshot for Ticket_1 at version 2
            var snap1 = await _snapshotStore.GetAsync("Ticket_1", int.MaxValue).ConfigureAwait(false);
            var snap2 = await _snapshotStore.GetAsync("Ticket_2", int.MaxValue).ConfigureAwait(false);

            // Ticket_1 snapshot should be from repo1 (version 2)
            Assert.NotNull(snap1);
            Assert.Equal(2, snap1.SourceVersion);

            // Ticket_2 snapshot should be from repo2 (version 2)
            Assert.NotNull(snap2);
            Assert.Equal(2, snap2.SourceVersion);
        }
    }

    public class batch_snapshot_failures_are_best_effort : BaseBatchRepositoryTest
    {
        private static readonly string[] Ticket1 = new[] { "Ticket_1" };

        private readonly ThrowingSnapshotBatchStore _snapshotBatchStore = new ThrowingSnapshotBatchStore();
        private readonly RecordingLoggerFactory _loggerFactory = new RecordingLoggerFactory();

        public batch_snapshot_failures_are_best_effort()
        {
            SnapshotBatchStore = _snapshotBatchStore;
        }

        protected override IBatchRepository CreateBatchRepository()
        {
            if (!(Persistence is IEnhancedPersistence enhancedPersistence))
            {
                throw new InvalidOperationException("Persistence must implement IEnhancedPersistence");
            }

            return new BatchRepository(
                AggregateFactory,
                enhancedPersistence,
                SnapshotBatchStore,
                _loggerFactory
            );
        }

        [Fact]
        public async Task SaveManyAsync_should_succeed_when_snapshot_store_throws()
        {
            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            tickets["Ticket_1"].Sale();

            var result = await BatchRepository.SaveManyAsync(tickets.Values.ToList(), "snapshot_failure").ConfigureAwait(false);

            Assert.True(result.Success);
            Assert.Equal(1, _snapshotBatchStore.AddManyCallCount);
            Assert.Single(_loggerFactory.Logger.WarningMessages);
            Assert.Contains("Snapshot persistence failed", _loggerFactory.Logger.WarningMessages[0]);
            Assert.Single(_loggerFactory.Logger.WarningArgs);
            Assert.Equal("InvalidOperationException", _loggerFactory.Logger.WarningArgs[0][2]);

            var chunk = await Persistence.ReadSingleBackwardAsync("Ticket_1").ConfigureAwait(false);
            Assert.NotNull(chunk);
            Assert.IsType<Changeset>(chunk.Payload);
        }

        [Fact]
        public async Task SaveManyAsync_should_succeed_when_snapshot_store_throws_cancellation()
        {
            _snapshotBatchStore.ThrowCancellation = true;

            var tickets = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);
            tickets["Ticket_1"].Sale();

            var result = await BatchRepository.SaveManyAsync(tickets.Values.ToList(), "snapshot_cancel").ConfigureAwait(false);

            Assert.True(result.Success);
            Assert.Equal(1, _snapshotBatchStore.AddManyCallCount);
            Assert.Single(_loggerFactory.Logger.WarningMessages);
            Assert.Contains("Snapshot persistence failed", _loggerFactory.Logger.WarningMessages[0]);
            Assert.Single(_loggerFactory.Logger.WarningArgs);
            Assert.Equal("OperationCanceledException", _loggerFactory.Logger.WarningArgs[0][2]);

            var chunk = await Persistence.ReadSingleBackwardAsync("Ticket_1").ConfigureAwait(false);
            Assert.NotNull(chunk);
            Assert.IsType<Changeset>(chunk.Payload);
        }

        [Fact]
        public async Task SaveManyAsync_should_persist_the_second_snapshot_when_the_first_cannot_be_created()
        {
            var snapshots = new DefaultSnapshotStore(new InMemoryPersistence());
            var first = new TicketWithFailingSnapshot();
            first.Init("Ticket_1");
            var second = Ticket.CreateNew("Ticket_2");
            first.Sale();
            second.Sale();

            await using (var batchStore = new DefaultSnapshotBatchStore(snapshots))
            {
                SnapshotBatchStore = batchStore;
                var result = await BatchRepository.SaveManyAsync(new[] { first, second }, "snapshot_creation_failure");

                Assert.True(result.Success);
                Assert.Equal(2, result.Results.Count);
                foreach (var ticket in new[] { first, second })
                {
                    Assert.Equal(1, ticket.Version);
                    Assert.False(ticket.IsDirty);
                    var chunk = await Persistence.ReadSingleBackwardAsync(ticket.Id);
                    var changeset = Assert.IsType<Changeset>(chunk.Payload);
                    Assert.IsType<TicketSold>(Assert.Single(changeset.Events));
                }
            }

            Assert.Null(await snapshots.GetLastAsync(first.Id, CancellationToken.None));
            var snapshot = await snapshots.GetLastAsync(second.Id, CancellationToken.None);
            Assert.NotNull(snapshot);
            Assert.Equal(second.Id, snapshot.SourceId);
            Assert.Equal(second.Version, snapshot.SourceVersion);
            Assert.True(Assert.IsType<TicketState>(snapshot.Payload).HasBeenSold);
            Assert.Contains(first.Id, Assert.Single(_loggerFactory.Logger.WarningArgs));
        }

        private sealed class TicketWithFailingSnapshot : Ticket
        {
            protected override string StateSignature => throw new InvalidOperationException("Cannot create snapshot");
        }

        private sealed class ThrowingSnapshotBatchStore : ISnapshotBatchStore
        {
            public int AddManyCallCount { get; private set; }
            public bool ThrowCancellation { get; set; }

            public Task<IReadOnlyDictionary<string, SnapshotInfo>> GetManyAsync(
                IEnumerable<string> snapshotPartitionIds,
                CancellationToken cancellationToken)
            {
                return Task.FromResult<IReadOnlyDictionary<string, SnapshotInfo>>(new Dictionary<string, SnapshotInfo>());
            }

            public Task AddManyAsync(
                IReadOnlyDictionary<string, SnapshotInfo> snapshots,
                CancellationToken cancellationToken)
            {
                AddManyCallCount++;

                if (ThrowCancellation)
                {
                    throw new OperationCanceledException(cancellationToken);
                }

                throw new InvalidOperationException("Simulated snapshot write failure.");
            }

            public ValueTask DisposeAsync()
            {
                return default;
            }
        }

        private sealed class RecordingLoggerFactory : INStoreLoggerFactory
        {
            public RecordingLogger Logger { get; } = new RecordingLogger();

            public INStoreLogger CreateLogger(string categoryName)
            {
                return Logger;
            }
        }

        private sealed class RecordingLogger : INStoreLogger
        {
            private sealed class NoopScope : IDisposable
            {
                public void Dispose()
                {
                }
            }

            private static readonly IDisposable Scope = new NoopScope();

            public List<string> WarningMessages { get; } = new List<string>();
            public List<object[]> WarningArgs { get; } = new List<object[]>();

            public bool IsDebugEnabled => false;
            public bool IsWarningEnabled => true;
            public bool IsInformationEnabled => false;

            public void LogDebug(string message, params object[] args)
            {
            }

            public void LogWarning(string message, params object[] args)
            {
                WarningMessages.Add(message);
                WarningArgs.Add(args ?? Array.Empty<object>());
            }

            public void LogInformation(string message, params object[] args)
            {
            }

            public void LogError(string message, params object[] args)
            {
            }

            public IDisposable BeginScope<TState>(TState state)
            {
                return Scope;
            }
        }
    }

    public class batch_constructor_validation : BaseBatchRepositoryTest
    {
        [Fact]
        public void constructor_should_throw_on_null_factory()
        {
            var enhancedPersistence = (IEnhancedPersistence)Persistence;

            Assert.Throws<ArgumentNullException>(() => new BatchRepository(
                null,
                enhancedPersistence,
                null
            ));
        }

        [Fact]
        public void constructor_should_throw_on_null_persistence()
        {
            Assert.Throws<ArgumentNullException>(() => new BatchRepository(
                AggregateFactory,
                null,
                null
            ));
        }

        [Fact]
        public void constructor_should_allow_null_snapshot_store()
        {
            var enhancedPersistence = (IEnhancedPersistence)Persistence;

            // Should not throw
            var repo = new BatchRepository(
                AggregateFactory,
                enhancedPersistence,
                null
            );

            Assert.NotNull(repo);
        }
    }

    public class batch_concurrent_loading : BaseBatchRepositoryTest
    {
        private static readonly string[] Ticket1 = new[] { "Ticket_1" };
        private static readonly string[] Ticket1And2 = new[] { "Ticket_1", "Ticket_2" };

        public batch_concurrent_loading()
        {
            Persistence.AppendAsync("Ticket_1", 1, new Changeset(1, new object[] { new TicketSold() })).Wait();
            Persistence.AppendAsync("Ticket_2", 1, new Changeset(1, new object[] { new TicketSold() })).Wait();
        }

        [Fact]
        public async Task concurrent_GetManyByIdAsync_with_overlapping_ids_should_return_same_instances()
        {
            // Arrange - start two parallel loads with overlapping IDs
            var task1 = BatchRepository.GetManyByIdAsync<Ticket>(Ticket1And2);
            var task2 = BatchRepository.GetManyByIdAsync<Ticket>(Ticket1);

            // Act
            await Task.WhenAll(task1, task2).ConfigureAwait(false);

            var result1 = await task1;
            var result2 = await task2;

            // Assert - Ticket_1 should be the same instance in both results
            Assert.Same(result1["Ticket_1"], result2["Ticket_1"]);
        }

        [Fact]
        public async Task loading_with_mix_of_cached_and_new_ids()
        {
            // Arrange - first load
            var first = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1).ConfigureAwait(false);

            // Act - second load with mix of cached (Ticket_1) and new (Ticket_2)
            var second = await BatchRepository.GetManyByIdAsync<Ticket>(Ticket1And2).ConfigureAwait(false);

            // Assert
            Assert.Same(first["Ticket_1"], second["Ticket_1"]); // Cached
            Assert.NotNull(second["Ticket_2"]); // Newly loaded
            Assert.Equal(1, second["Ticket_2"].Version);
        }
    }

    public class batch_repository_append_failure
    {
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task SaveManyAsync_should_reconcile_tracked_aggregates_when_append_throws(bool useParallelBatches)
        {
            using var persistence = new FailingBatchPersistence();
            var repository = new BatchRepository(new DefaultAggregateFactory(), persistence, null);
            var ids = new[] { "committed-ticket", "rejected-ticket" };
            var tickets = await repository.GetManyByIdAsync<Ticket>(ids);
            var committed = tickets[ids[0]];
            var rejected = tickets[ids[1]];
            committed.Sale();
            rejected.Sale();

            var options = useParallelBatches ? new ParallelBatchAppendOptions { BatchSize = 1, MaxWriters = 2 } : null;
            var failure = await Assert.ThrowsAsync<InvalidOperationException>(
                () => repository.SaveManyAsync(new[] { committed, rejected }, "attempt", parallelBatchAppendOptions: options));

            Assert.Same(persistence.AppendFailure, failure);
            var reloaded = await repository.GetManyByIdAsync<Ticket>(ids);
            Assert.NotSame(rejected, reloaded[rejected.Id]);
            Assert.False(reloaded[rejected.Id].ExposedStateForTest.HasBeenSold);

            if (useParallelBatches)
            {
                Assert.Same(committed, reloaded[committed.Id]);
                Assert.Equal(1, committed.Version);
                Assert.True(committed.ExposePendingChangesForTestInspection().IsEmpty());
            }
            else
            {
                Assert.NotSame(committed, reloaded[committed.Id]);
                Assert.False(reloaded[committed.Id].ExposedStateForTest.HasBeenSold);
            }

            var retry = reloaded[rejected.Id];
            retry.Sale();
            var retryResult = await repository.SaveManyAsync(new[] { retry }, "retry");
            Assert.True(retryResult.Success);
        }

        [Theory]
        [InlineData(0, 2)]
        [InlineData(-1, 2)]
        [InlineData(2, 0)]
        [InlineData(2, -1)]
        public async Task SaveManyAsync_with_invalid_parallel_options_should_not_evict_tracked_aggregate_and_allow_retry(
            int batchSize,
            int maxWriters)
        {
            using var persistence = new InMemoryPersistence(new InMemoryPersistenceOptions());
            await persistence.AppendAsync("Ticket_1", 1, new Changeset(1, new object[] { new TicketSold() }), "seed", CancellationToken.None);

            var repository = new BatchRepository(new DefaultAggregateFactory(), persistence, null);
            var tickets = await repository.GetManyByIdAsync<Ticket>(new[] { "Ticket_1" });
            var ticket = tickets["Ticket_1"];
            Assert.False(ticket.IsNew);

            ticket.DoSomething();

            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => repository.SaveManyAsync(
                new[] { ticket },
                "op-invalid",
                parallelBatchAppendOptions: new ParallelBatchAppendOptions
                {
                    BatchSize = batchSize,
                    MaxWriters = maxWriters
                }));

            var retryResult = await repository.SaveManyAsync(
                new[] { ticket },
                "op-valid",
                parallelBatchAppendOptions: new ParallelBatchAppendOptions
                {
                    BatchSize = 1,
                    MaxWriters = 2
                });

            Assert.True(retryResult.Success);
            Assert.Equal(2, ticket.Version);

            var reloaded = await repository.GetManyByIdAsync<Ticket>(new[] { "Ticket_1" });
            Assert.Same(ticket, reloaded["Ticket_1"]);
        }

        private sealed class FailingBatchPersistence : InMemoryPersistence, IEnhancedPersistence
        {
            private readonly TaskCompletionSource<bool> _committed =
                new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            public InvalidOperationException AppendFailure { get; } = new InvalidOperationException("Batch append failed");

            public FailingBatchPersistence() : base(new InMemoryPersistenceOptions())
            {
            }

            async Task IEnhancedPersistence.AppendBatchAsync(WriteJob[] queue, CancellationToken cancellationToken)
            {
                if (queue.Length > 1)
                {
                    throw AppendFailure;
                }

                var job = queue[0];
                if (job.PartitionId == "rejected-ticket" && job.OperationId == "attempt")
                {
                    await _committed.Task.WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
                    throw AppendFailure;
                }

                await AppendBatchAsync(queue, cancellationToken);
                if (job.PartitionId == "committed-ticket")
                {
                    _committed.SetResult(true);
                }
            }
        }
    }

    public class batch_repository_parallel_append : BaseBatchRepositoryTest
    {
        private static readonly int[] ExpectedSingleBatchSizes = { 10 };
        private static readonly int[] ExpectedSplitBatchSizes = { 1, 3, 3, 3 };

        private readonly TrackingEnhancedPersistence _trackingPersistence = new TrackingEnhancedPersistence();

        protected override IPersistence CreatePersistence()
        {
            return _trackingPersistence;
        }

        [Fact]
        public async Task SaveManyAsync_should_use_single_append_call_when_parallel_batch_options_are_not_configured()
        {
            var repository = (BatchRepository)BatchRepository;
            var aggregates = CreateChangedTickets(10);

            var result = await repository.SaveManyAsync(aggregates, "single_call").ConfigureAwait(false);

            Assert.True(result.Success);
            Assert.Equal(1, _trackingPersistence.AppendBatchCallCount);
            Assert.Equal(ExpectedSingleBatchSizes, _trackingPersistence.ObservedBatchSizes.OrderBy(x => x).ToArray());
        }

        [Fact]
        public async Task SaveManyAsync_should_use_single_append_call_when_batch_does_not_exceed_configured_batch_size()
        {
            var repository = (BatchRepository)BatchRepository;
            var options = new ParallelBatchAppendOptions
            {
                BatchSize = 10,
                MaxWriters = 4
            };

            var aggregates = CreateChangedTickets(10);
            var result = await repository
                .SaveManyAsync(aggregates, "no_split", parallelBatchAppendOptions: options)
                .ConfigureAwait(false);

            Assert.True(result.Success);
            Assert.Equal(1, _trackingPersistence.AppendBatchCallCount);
            Assert.Equal(ExpectedSingleBatchSizes, _trackingPersistence.ObservedBatchSizes.OrderBy(x => x).ToArray());
        }

        [Fact]
        public async Task SaveManyAsync_should_split_batches_when_parallel_batch_options_are_configured()
        {
            var repository = (BatchRepository)BatchRepository;
            var options = new ParallelBatchAppendOptions
            {
                BatchSize = 3,
                MaxWriters = 2
            };

            var aggregates = CreateChangedTickets(10);
            var result = await repository
                .SaveManyAsync(aggregates, "split_call", parallelBatchAppendOptions: options)
                .ConfigureAwait(false);

            Assert.True(result.Success);
            Assert.Equal(4, _trackingPersistence.AppendBatchCallCount);
            Assert.Equal(ExpectedSplitBatchSizes, _trackingPersistence.ObservedBatchSizes.OrderBy(x => x).ToArray());
        }

        [Theory]
        [InlineData(100, 2)]
        [InlineData(3, 1)]
        public async Task SaveManyAsync_uses_initial_options_when_headers_callback_changes_them(int batchSize, int maxWriters)
        {
            var options = new ParallelBatchAppendOptions { BatchSize = 3, MaxWriters = 2 };
            var result = await BatchRepository.SaveManyAsync(CreateChangedTickets(10), "change_options", _ =>
            {
                options.BatchSize = batchSize;
                options.MaxWriters = maxWriters;
            }, options);

            Assert.True(result.Success);
            Assert.Equal(ExpectedSplitBatchSizes, _trackingPersistence.ObservedBatchSizes.OrderBy(x => x).ToArray());
        }

        private static List<IAggregate> CreateChangedTickets(int count)
        {
            var aggregates = new List<IAggregate>(count);
            for (var i = 0; i < count; i++)
            {
                var ticket = Ticket.CreateNew($"Parallel_{i}");
                ticket.Sale();
                aggregates.Add(ticket);
            }

            return aggregates;
        }

        private sealed class TrackingEnhancedPersistence : NullPersistence, IEnhancedPersistence
        {
            private int _appendBatchCallCount;

            public int AppendBatchCallCount => Volatile.Read(ref _appendBatchCallCount);
            public ConcurrentBag<int> ObservedBatchSizes { get; } = new ConcurrentBag<int>();

            public Task AppendBatchAsync(WriteJob[] queue, CancellationToken cancellationToken)
            {
                Interlocked.Increment(ref _appendBatchCallCount);
                ObservedBatchSizes.Add(queue.Length);

                foreach (var writeJob in queue)
                {
                    writeJob.Succeeded();
                }

                return Task.CompletedTask;
            }
        }
    }

    public class batch_repository_cache_and_tracking_regression_tests : BaseBatchRepositoryTest
    {
        private RecordingEnhancedPersistence _recordingPersistence;
        private readonly AlwaysThrowsNetworkSimulator _networkSimulator = new AlwaysThrowsNetworkSimulator();

        protected override IPersistence CreatePersistence()
        {
            var options = new InMemoryPersistenceOptions
            {
                NetworkSimulator = _networkSimulator
            };
            _recordingPersistence = new RecordingEnhancedPersistence(new InMemoryPersistence(options));
            return _recordingPersistence;
        }

        [Fact]
        public async Task GetManyByIdAsync_with_cached_and_uncached_ids_should_only_query_uncached_and_preserve_uncommitted_state()
        {
            await Persistence.AppendAsync("Ticket_A", 1, new Changeset(1, new object[] { new TicketSold() })).ConfigureAwait(false);
            await Persistence.AppendAsync("Ticket_B", 1, new Changeset(1, new object[] { new TicketSold() })).ConfigureAwait(false);

            var initial = await BatchRepository.GetManyByIdAsync<Ticket>(new[] { "Ticket_A" }).ConfigureAwait(false);
            var ticketA = initial["Ticket_A"];
            Assert.Equal(1, ticketA.Version);

            // Mutate cached aggregate in memory without saving
            ticketA.Refund();
            Assert.True(ticketA.IsDirty);

            _recordingPersistence.RecordedReadRequests.Clear();

            // Mixed cached ("Ticket_A") + uncached ("Ticket_B", duplicated)
            var mixed = await BatchRepository.GetManyByIdAsync<Ticket>(new[] { "Ticket_A", "Ticket_B", "Ticket_B" }).ConfigureAwait(false);

            Assert.Single(_recordingPersistence.RecordedReadRequests);
            Assert.Equal("Ticket_B", _recordingPersistence.RecordedReadRequests[0].PartitionId);
            Assert.Same(ticketA, mixed["Ticket_A"]);
            Assert.True(ticketA.IsDirty);
            Assert.Single(ticketA.ExposePendingChangesForTestInspection().Events);
            Assert.Equal(1, mixed["Ticket_B"].Version);
        }

        [Fact]
        public async Task GetManyByIdAsync_when_read_fails_should_not_poison_tracking_cache()
        {
            await Persistence.AppendAsync("Ticket_1", 1, new Changeset(1, new object[] { new TicketSold() })).ConfigureAwait(false);

            _networkSimulator.ShouldThrow = true;
            await Assert.ThrowsAsync<RepositoryReadException>(() =>
                BatchRepository.GetManyByIdAsync<Ticket>(new[] { "Ticket_1" })).ConfigureAwait(false);

            _networkSimulator.ShouldThrow = false;
            var reloaded = await BatchRepository.GetManyByIdAsync<Ticket>(new[] { "Ticket_1" }).ConfigureAwait(false);

            Assert.True(reloaded["Ticket_1"].IsInitialized);
            Assert.Equal(1, reloaded["Ticket_1"].Version);
            Assert.True(reloaded["Ticket_1"].ExposedStateForTest.HasBeenSold);
        }

        [Fact]
        public async Task GetManyByIdAsync_when_stale_snapshot_throws_should_not_poison_tracking_cache()
        {
            var snapshotStore = new DefaultSnapshotStore(new InMemoryPersistence(new InMemoryPersistenceOptions()));
            await snapshotStore.AddAsync("Ticket_1", new SnapshotInfo("Ticket_1", 2, new TicketState(), "1")).ConfigureAwait(false);
            var snapshotBatchStore = new DefaultSnapshotBatchStore(snapshotStore);
            SnapshotBatchStore = snapshotBatchStore;

            try
            {
                await Assert.ThrowsAsync<StaleSnapshotException>(() =>
                    BatchRepository.GetManyByIdAsync<Ticket>(new[] { "Ticket_1" })).ConfigureAwait(false);

                // Persist event at version 2 so the snapshot is no longer stale
                await Persistence.AppendAsync("Ticket_1", 1, new Changeset(1, new object[] { new TicketSold() })).ConfigureAwait(false);
                await Persistence.AppendAsync("Ticket_1", 2, new Changeset(2, new object[] { new TicketSomethingHappened() })).ConfigureAwait(false);

                var reloaded = await BatchRepository.GetManyByIdAsync<Ticket>(new[] { "Ticket_1" }).ConfigureAwait(false);

                Assert.True(reloaded["Ticket_1"].IsInitialized);
                Assert.Equal(2, reloaded["Ticket_1"].Version);
            }
            finally
            {
                await snapshotBatchStore.DisposeAsync().ConfigureAwait(false);
            }
        }

        [Fact]
        public async Task GetManyByIdAsync_when_cancelled_mid_read_should_throw_and_not_poison_tracking_cache()
        {
            using var cts = new CancellationTokenSource();
            var simulator = new CancellingNetworkSimulator(cts, cancelOnWaitFastCall: 2);
            using var persistence = new InMemoryPersistence(new InMemoryPersistenceOptions
            {
                NetworkSimulator = simulator
            });

            await persistence.AppendAsync("Ticket_1", 1, new Changeset(1, new object[] { new TicketSold() }), "op1", CancellationToken.None).ConfigureAwait(false);
            await persistence.AppendAsync("Ticket_1", 2, new Changeset(2, new object[] { new TicketRefunded() }), "op2", CancellationToken.None).ConfigureAwait(false);

            var repository = new BatchRepository(new DefaultAggregateFactory(), persistence, null);
            simulator.Arm();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                repository.GetManyByIdAsync<Ticket>(new[] { "Ticket_1" }, cts.Token)).ConfigureAwait(false);

            var reloaded = await repository.GetManyByIdAsync<Ticket>(new[] { "Ticket_1" }, CancellationToken.None).ConfigureAwait(false);
            Assert.True(reloaded["Ticket_1"].IsInitialized);
            Assert.Equal(2, reloaded["Ticket_1"].Version);
            Assert.True(reloaded["Ticket_1"].ExposedStateForTest.HasBeenSold);
        }

        private sealed class CancellingNetworkSimulator : INetworkSimulator
        {
            private readonly CancellationTokenSource _cts;
            private readonly int _cancelOnWaitFastCall;
            private int _armed;
            private int _waitFastCalls;

            public CancellingNetworkSimulator(CancellationTokenSource cts, int cancelOnWaitFastCall)
            {
                _cts = cts;
                _cancelOnWaitFastCall = cancelOnWaitFastCall;
            }

            public void Arm() => Volatile.Write(ref _armed, 1);

            public Task<long> WaitFast()
            {
                if (Volatile.Read(ref _armed) == 1 && Interlocked.Increment(ref _waitFastCalls) == _cancelOnWaitFastCall)
                {
                    _cts.Cancel();
                }

                return Task.FromResult(0L);
            }

            public Task<long> Wait() => Task.FromResult(0L);
        }

        [Fact]
        public async Task GetManyByIdAsync_when_overlapping_operations_occur_should_throw_invalid_operation_exception()
        {
            var network = new PausedReadSimulator();
            using var persistence = new InMemoryPersistence(new InMemoryPersistenceOptions { NetworkSimulator = network });
            await persistence.AppendAsync("Ticket_1", 1, new Changeset(1, new object[] { new TicketSold() })).ConfigureAwait(false);
            var repository = new BatchRepository(new DefaultAggregateFactory(), persistence, null);

            var firstRead = repository.GetManyByIdAsync<Ticket>(new[] { "Ticket_1" });
            try
            {
                await network.ReadStarted.WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
                await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    repository.GetManyByIdAsync<Ticket>(new[] { "Ticket_1" })).ConfigureAwait(false);
                await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    repository.SaveManyAsync(Array.Empty<IAggregate>(), "op_during_read")).ConfigureAwait(false);
            }
            finally
            {
                network.Resume();
            }

            var loaded = await firstRead.ConfigureAwait(false);
            Assert.Equal(1, loaded["Ticket_1"].Version);

            var cached = await repository.GetManyByIdAsync<Ticket>(new[] { "Ticket_1" }).ConfigureAwait(false);
            Assert.Same(loaded["Ticket_1"], cached["Ticket_1"]);
        }

        [Fact]
        public async Task Clear_during_in_flight_GetManyByIdAsync_should_throw_invalid_operation_exception()
        {
            var network = new PausedReadSimulator();
            using var persistence = new InMemoryPersistence(new InMemoryPersistenceOptions { NetworkSimulator = network });
            await persistence.AppendAsync("Ticket_1", 1, new Changeset(1, new object[] { new TicketSold() })).ConfigureAwait(false);
            var repository = new BatchRepository(new DefaultAggregateFactory(), persistence, null);

            var loading = repository.GetManyByIdAsync<Ticket>(new[] { "Ticket_1" });
            try
            {
                await network.ReadStarted.WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
                Assert.Throws<InvalidOperationException>(() => repository.Clear());
            }
            finally
            {
                network.Resume();
            }

            var loaded = await loading.ConfigureAwait(false);
            Assert.Equal(1, loaded["Ticket_1"].Version);

            repository.Clear();
            var reloaded = await repository.GetManyByIdAsync<Ticket>(new[] { "Ticket_1" }).ConfigureAwait(false);
            Assert.NotSame(loaded["Ticket_1"], reloaded["Ticket_1"]);
        }

        [Fact]
        public async Task SaveManyAsync_when_overlapping_operations_occur_should_throw_invalid_operation_exception()
        {
            var appendStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var resumeAppend = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var inner = new InMemoryPersistence(new InMemoryPersistenceOptions());
            var recordingPersistence = new RecordingEnhancedPersistence(inner)
            {
                AppendBatchOverride = async (queue, ct) =>
                {
                    appendStarted.TrySetResult();
                    await resumeAppend.Task.ConfigureAwait(false);
                    await inner.AppendBatchAsync(queue, ct).ConfigureAwait(false);
                }
            };

            var repository = new BatchRepository(new DefaultAggregateFactory(), recordingPersistence, null);
            var ticket = Ticket.CreateNew("Ticket_SaveOverlap");
            ticket.Sale();

            var saveTask = repository.SaveManyAsync(new[] { (IAggregate)ticket }, "op_overlap");
            try
            {
                await appendStarted.Task.WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
                await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    repository.GetManyByIdAsync<Ticket>(new[] { "Ticket_SaveOverlap" })).ConfigureAwait(false);
                await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    repository.SaveManyAsync(Array.Empty<IAggregate>(), "op_second")).ConfigureAwait(false);
                Assert.Throws<InvalidOperationException>(() => repository.Clear());
            }
            finally
            {
                resumeAppend.TrySetResult();
            }

            var result = await saveTask.ConfigureAwait(false);
            Assert.True(result.Success);

            var loaded = await repository.GetManyByIdAsync<Ticket>(new[] { "Ticket_SaveOverlap" }).ConfigureAwait(false);
            Assert.Same(ticket, loaded["Ticket_SaveOverlap"]);
        }

        private sealed class PausedReadSimulator : INetworkSimulator
        {
            private readonly TaskCompletionSource<long> _resume = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly TaskCompletionSource _readStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            public Task ReadStarted => _readStarted.Task;
            public void Resume() => _resume.TrySetResult(0L);

            public Task<long> WaitFast()
            {
                _readStarted.TrySetResult();
                return _resume.Task;
            }

            public Task<long> Wait() => Task.FromResult(0L);
        }

        [Fact]
        public async Task SaveManyAsync_should_evict_from_tracking_cache_on_DuplicatedOperation_and_DuplicatedPosition()
        {
            await Persistence.AppendAsync("Ticket_Op", 1, new Changeset(1, new object[] { new TicketSold() })).ConfigureAwait(false);
            await Persistence.AppendAsync("Ticket_Pos", 1, new Changeset(1, new object[] { new TicketSold() })).ConfigureAwait(false);

            var loaded = await BatchRepository.GetManyByIdAsync<Ticket>(new[] { "Ticket_Op", "Ticket_Pos" }).ConfigureAwait(false);
            var ticketOp = loaded["Ticket_Op"];
            var ticketPos = loaded["Ticket_Pos"];

            ticketOp.DoSomething();
            ticketPos.DoSomething();

            _recordingPersistence.AppendBatchOverride = (queue, ct) =>
            {
                foreach (var job in queue)
                {
                    if (job.PartitionId == "Ticket_Op")
                    {
                        job.Failed(WriteJob.WriteResult.DuplicatedOperation);
                    }
                    else if (job.PartitionId == "Ticket_Pos")
                    {
                        job.Failed(WriteJob.WriteResult.DuplicatedPosition);
                    }
                }
                return Task.CompletedTask;
            };

            var saveResult = await BatchRepository.SaveManyAsync(new IAggregate[] { ticketOp, ticketPos }, "op_dup").ConfigureAwait(false);
            Assert.False(saveResult.Success);

            _recordingPersistence.AppendBatchOverride = null;

            var reloaded = await BatchRepository.GetManyByIdAsync<Ticket>(new[] { "Ticket_Op", "Ticket_Pos" }).ConfigureAwait(false);
            Assert.NotSame(ticketOp, reloaded["Ticket_Op"]);
            Assert.NotSame(ticketPos, reloaded["Ticket_Pos"]);
            Assert.False(reloaded["Ticket_Op"].IsDirty);
            Assert.False(reloaded["Ticket_Pos"].IsDirty);
            Assert.Equal(1, reloaded["Ticket_Op"].Version);
            Assert.Equal(1, reloaded["Ticket_Pos"].Version);
        }

        private sealed class RecordingEnhancedPersistence : IEnhancedPersistence
        {
            private readonly InMemoryPersistence _inner;

            public List<PartitionReadRequest> RecordedReadRequests { get; } = new List<PartitionReadRequest>();
            public Func<WriteJob[], CancellationToken, Task> AppendBatchOverride { get; set; }

            public RecordingEnhancedPersistence(InMemoryPersistence inner)
            {
                _inner = inner;
            }

            public bool SupportsFillers => _inner.SupportsFillers;

            public Task ReadForwardAsync(string partitionId, long fromLowerIndexInclusive, ISubscription subscription, long toUpperIndexInclusive = long.MaxValue, int limit = int.MaxValue, CancellationToken cancellationToken = default)
                => _inner.ReadForwardAsync(partitionId, fromLowerIndexInclusive, subscription, toUpperIndexInclusive, limit, cancellationToken);

            public Task ReadBackwardAsync(string partitionId, long fromUpperIndexInclusive, ISubscription subscription, long toLowerIndexInclusive = 0, int limit = int.MaxValue, CancellationToken cancellationToken = default)
                => _inner.ReadBackwardAsync(partitionId, fromUpperIndexInclusive, subscription, toLowerIndexInclusive, limit, cancellationToken);

            public Task<IChunk> ReadSingleBackwardAsync(string partitionId, long fromUpperIndexInclusive = long.MaxValue, CancellationToken cancellationToken = default)
                => _inner.ReadSingleBackwardAsync(partitionId, fromUpperIndexInclusive, cancellationToken);

            public Task<IChunk> AppendAsync(string partitionId, long index, object payload, string operationId = null, CancellationToken cancellationToken = default)
                => _inner.AppendAsync(partitionId, index, payload, operationId, cancellationToken);

            public Task<IChunk> ReadByOperationIdAsync(string partitionId, string operationId, CancellationToken cancellationToken = default)
                => _inner.ReadByOperationIdAsync(partitionId, operationId, cancellationToken);

            public IReadOnlyList<IChunk> ReadForward(string partitionId, long fromLowerIndexInclusive = 0, long toUpperIndexInclusive = long.MaxValue, int limit = int.MaxValue)
                => _inner.ReadForward(partitionId, fromLowerIndexInclusive, toUpperIndexInclusive, limit);

            public IReadOnlyList<IChunk> ReadBackward(string partitionId, long fromUpperIndexInclusive = long.MaxValue, long toLowerIndexInclusive = 0, int limit = int.MaxValue)
                => _inner.ReadBackward(partitionId, fromUpperIndexInclusive, toLowerIndexInclusive, limit);

            public IChunk ReadSingleBackward(string partitionId, long fromUpperIndexInclusive = long.MaxValue)
                => _inner.ReadSingleBackward(partitionId, fromUpperIndexInclusive);

            public IChunk ReadByOperationId(string partitionId, string operationId)
                => _inner.ReadByOperationId(partitionId, operationId);

            public Task ReadAllByOperationIdAsync(string operationId, ISubscription subscription, CancellationToken cancellationToken = default)
                => _inner.ReadAllByOperationIdAsync(operationId, subscription, cancellationToken);

            public Task<IChunk> ReplaceOneAsync(long position, string partitionId, long index, object payload, string operationId = null, CancellationToken cancellationToken = default)
                => _inner.ReplaceOneAsync(position, partitionId, index, payload, operationId, cancellationToken);

            public Task<IChunk> ReadOneAsync(long position, CancellationToken cancellationToken = default)
                => _inner.ReadOneAsync(position, cancellationToken);

            public Task DeleteAsync(string partitionId, long fromLowerIndexInclusive = 0, long toUpperIndexInclusive = long.MaxValue, CancellationToken cancellationToken = default)
                => _inner.DeleteAsync(partitionId, fromLowerIndexInclusive, toUpperIndexInclusive, cancellationToken);

            public Task ReadAllAsync(long fromPositionInclusive, ISubscription subscription, int limit = int.MaxValue, CancellationToken cancellationToken = default)
                => _inner.ReadAllAsync(fromPositionInclusive, subscription, limit, cancellationToken);

            public Task<long> ReadLastPositionAsync(CancellationToken cancellationToken = default)
                => _inner.ReadLastPositionAsync(cancellationToken);

            public Task AppendBatchAsync(WriteJob[] queue, CancellationToken cancellationToken)
                => AppendBatchOverride != null ? AppendBatchOverride(queue, cancellationToken) : _inner.AppendBatchAsync(queue, cancellationToken);

            public Task ReadForwardMultiplePartitionsAsync(IEnumerable<string> partitionIds, long fromLowerIndexInclusive, ISubscription subscription, long toUpperIndexInclusive = long.MaxValue, CancellationToken cancellationToken = default)
                => _inner.ReadForwardMultiplePartitionsAsync(partitionIds, fromLowerIndexInclusive, subscription, toUpperIndexInclusive, cancellationToken);

            public IAsyncEnumerable<IChunk> ReadForwardMultiplePartitionsAsyncEnumerable(IEnumerable<string> partitionIds, long fromLowerIndexInclusive = 0, long toUpperIndexInclusive = long.MaxValue, CancellationToken cancellationToken = default)
                => _inner.ReadForwardMultiplePartitionsAsyncEnumerable(partitionIds, fromLowerIndexInclusive, toUpperIndexInclusive, cancellationToken);

            public Task ReadForwardMultiplePartitionsWithRangesAsync(IEnumerable<PartitionReadRequest> partitionRequests, ISubscription subscription, CancellationToken cancellationToken = default)
            {
                var list = partitionRequests.ToList();
                RecordedReadRequests.AddRange(list);
                return _inner.ReadForwardMultiplePartitionsWithRangesAsync(list, subscription, cancellationToken);
            }

            public IAsyncEnumerable<IChunk> ReadForwardMultiplePartitionsWithRangesAsync(IEnumerable<PartitionReadRequest> partitionRequests, CancellationToken cancellationToken = default)
            {
                var list = partitionRequests.ToList();
                RecordedReadRequests.AddRange(list);
                return _inner.ReadForwardMultiplePartitionsWithRangesAsync(list, cancellationToken);
            }

            public Task ReadManyBackwardAsync(IEnumerable<PartitionReadRequest> partitionRequests, ISubscription subscription, CancellationToken cancellationToken = default)
                => _inner.ReadManyBackwardAsync(partitionRequests, subscription, cancellationToken);

            public IAsyncEnumerable<IChunk> ReadManyBackwardAsync(IEnumerable<PartitionReadRequest> partitionRequests, CancellationToken cancellationToken = default)
                => _inner.ReadManyBackwardAsync(partitionRequests, cancellationToken);

            public Task<IReadOnlyDictionary<string, IChunk>> ReadLastChunkForPartitionsAsync(IEnumerable<string> partitionIds, CancellationToken cancellationToken = default)
                => _inner.ReadLastChunkForPartitionsAsync(partitionIds, cancellationToken);
        }
    }
}
