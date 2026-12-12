using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using NStore.Core.InMemory;
using NStore.Core.Persistence;
using Xunit;

namespace NStore.Core.Tests.InMemory
{
    public class InMemoryPersistenceTests
    {
        private class TestNetworkSimulator : INetworkSimulator
        {
            public int WaitCountFast;
            public int WaitCount;

            public Task<long> WaitFast()
            {
                Interlocked.Increment(ref WaitCountFast);
                return Task.FromResult(0L);
            }

            public Task<long> Wait()
            {
                Interlocked.Increment(ref WaitCount);
                return Task.FromResult(0L);
            }
        }

        private class Payload
        {
            public string Name { get; set; }
        }

        [Fact]
        public async Task Ctor_WithNetworkSimulator_IsUsedByOperations()
        {
            var simulator = new TestNetworkSimulator();
            var persistence = new InMemoryPersistence(simulator);

            // Append should call Wait on the provided simulator
            var chunk = await persistence.AppendAsync("p1", 0, new Payload { Name = "a" }, null, CancellationToken.None);
            Assert.NotNull(chunk);
            Assert.True(simulator.WaitCount > 0 || simulator.WaitCountFast > 0);
        }

        [Fact]
        public async Task Ctor_WithCloneFunc_UsesProvidedCloneFunction()
        {
            Func<object, object> cloneFunc = o => new Payload { Name = "cloned-" + ((Payload)o).Name };

            var persistence = new InMemoryPersistence(cloneFunc);

            var original = new Payload { Name = "x" };
            await persistence.AppendAsync("p2", 0, original, null, CancellationToken.None);

            var read = await persistence.ReadOneAsync(1, CancellationToken.None);
            var payload = Assert.IsType<Payload>(read.Payload);
            // clone func is applied both during Append (payload cloned into chunk) and when chunks are cloned on read,
            // so final payload observed by callers will have clone applied twice.
            Assert.Equal("cloned-cloned-x", payload.Name);
            // ensure we did not mutate original
            Assert.Equal("x", original.Name);
        }

        [Fact]
        public async Task PartitionIds_ContainsPartitions_And_ExcludesEmpty()
        {
            var persistence = new InMemoryPersistence();

            // first write succeeds
            await persistence.AppendAsync("p3", 0, "a", null, CancellationToken.None);

            // second write with same index triggers DuplicateStreamIndexException and writes an empty chunk
            await Assert.ThrowsAsync<DuplicateStreamIndexException>(() => persistence.AppendAsync("p3", 0, "b", null, CancellationToken.None));

            var ids = persistence.PartitionIds.ToList();
            Assert.Contains("p3", ids);
            Assert.DoesNotContain("::empty", ids);
        }

        private class DummySubscription : ISubscription
        {
            public Task OnStartAsync(long indexOrPosition) => Task.CompletedTask;
            public Task<bool> OnNextAsync(IChunk chunk) => Task.FromResult(true);
            public Task CompletedAsync(long indexOrPosition) => Task.CompletedTask;
            public Task StoppedAsync(long indexOrPosition) => Task.CompletedTask;
            public Task OnErrorAsync(long indexOrPosition, Exception ex) => Task.CompletedTask;
        }

        [Fact]
        public async Task ReadForwardMultiplePartitionsAsync_NullList_ThrowsArgumentNull()
        {
            var persistence = new InMemoryPersistence();
            await Assert.ThrowsAsync<ArgumentNullException>(() =>
                persistence.ReadForwardMultiplePartitionsAsync(null, 0, new DummySubscription(), long.MaxValue, CancellationToken.None));
        }
    }

    /// <summary>
    /// Tests for InMemoryPersistence optimizations - see GitHub issue #124
    /// </summary>
    public class InMemoryPersistenceMultiPartitionTests
    {
        private readonly InMemoryPersistence _persistence;

        public InMemoryPersistenceMultiPartitionTests()
        {
            _persistence = new InMemoryPersistence();
        }

        private Task ReadPartitions(int mode, LambdaSubscription subscription, CancellationToken token, PartitionReadRequest[] requests)
        {
            if (mode == 0)
                return _persistence.ReadForwardMultiplePartitionsAsync(requests.Select(r => r.PartitionId), 1, subscription, long.MaxValue, token);
            if (mode == 1)
                return _persistence.ReadForwardMultiplePartitionsWithRangesAsync(requests, subscription, token);
            return _persistence.ReadManyBackwardAsync(requests, subscription, token);
        }

        [Theory]
        [InlineData(0)]
        [InlineData(1)]
        [InlineData(2)]
        public async Task empty_final_partition_or_range_should_keep_last_delivered_index(int mode)
        {
            await _persistence.AppendAsync("a", 3, "a", "a", CancellationToken.None);
            await _persistence.AppendAsync("b", 0, "b", "b", CancellationToken.None);
            long completedPosition = -1;
            var subscription = new LambdaSubscription(_ => Task.FromResult(true))
            {
                OnComplete = position => { completedPosition = position; return Task.CompletedTask; }
            };

            await ReadPartitions(mode, subscription, CancellationToken.None, new[]
            {
                new PartitionReadRequest("a", 3, 3),
                new PartitionReadRequest("b", 100, 200)
            });

            Assert.Equal(3L, completedPosition);
        }

        [Theory]
        [InlineData(1)]
        [InlineData(2)]
        public async Task logical_ranged_read_should_preserve_order_deduplication_and_terminal_index(int mode)
        {
            foreach (var partition in new[] { "a", "b" })
                for (var index = 1; index <= 3; index++)
                    await _persistence.AppendAsync(partition, index, partition + index, partition + index, CancellationToken.None);
            var delivered = new System.Collections.Generic.List<string>();
            var starts = 0;
            var completions = 0;
            long startPosition = -1;
            long completedPosition = -1;
            var subscription = new LambdaSubscription(chunk =>
            {
                delivered.Add(chunk.PartitionId + chunk.Index);
                return Task.FromResult(true);
            })
            {
                OnStart = position => { starts++; startPosition = position; return Task.CompletedTask; },
                OnComplete = position => { completions++; completedPosition = position; return Task.CompletedTask; }
            };

            await ReadPartitions(mode, subscription, CancellationToken.None, new[]
            {
                new PartitionReadRequest("a", 2, 3),
                new PartitionReadRequest("a", 1, 2),
                new PartitionReadRequest("b", 0, 4),
                new PartitionReadRequest("b", 2, 2)
            });

            Assert.Equal(mode == 1
                ? new[] { "a1", "a2", "a3", "b1", "b2", "b3" }
                : new[] { "a3", "a2", "a1", "b3", "b2", "b1" }, delivered);
            Assert.Equal(1, starts);
            Assert.Equal(1, completions);
            Assert.Equal(mode == 1 ? 0L : 4L, startPosition);
            Assert.Equal(mode == 1 ? 3L : 1L, completedPosition);
        }

        [Theory]
        [InlineData(0, false)]
        [InlineData(1, false)]
        [InlineData(2, false)]
        [InlineData(0, true)]
        [InlineData(1, true)]
        [InlineData(2, true)]
        public async Task logical_read_should_preserve_failure_until_all_partitions_succeed(int mode, bool cancel)
        {
            await _persistence.AppendAsync("a", 3, "a", "a", CancellationToken.None);
            await _persistence.AppendAsync("b", 7, "b", "b", CancellationToken.None);
            await _persistence.AppendAsync("c", 9, "c", "c", CancellationToken.None);
            var requests = new[]
            {
                new PartitionReadRequest("a", 3, 3),
                new PartitionReadRequest("b", 7, 7),
                new PartitionReadRequest("c", 9, 9)
            };
            using var cancellation = new CancellationTokenSource();
            var previousError = new TimeoutException("Previous failure");
            var processorError = new InvalidOperationException("Later partition failure");
            var starts = 0;
            var completions = 0;
            var stops = 0;
            var errors = 0;
            var processed = 0;
            var fail = true;
            long terminalPosition = -1;
            LambdaSubscription subscription = null;
            subscription = new LambdaSubscription(chunk =>
            {
                processed++;
                if (fail)
                {
                    Assert.True(subscription.Failed);
                    if (chunk.PartitionId == "b")
                    {
                        if (cancel)
                            cancellation.Cancel();
                        else
                            throw processorError;
                    }
                }
                return Task.FromResult(true);
            })
            {
                OnStart = _ => { starts++; return Task.CompletedTask; },
                OnComplete = position => { completions++; terminalPosition = position; return Task.CompletedTask; },
                OnStop = position => { stops++; terminalPosition = position; return Task.CompletedTask; },
                OnError = (position, _) => { errors++; terminalPosition = position; return Task.CompletedTask; }
            };
            await subscription.OnErrorAsync(42, previousError);
            errors = 0;

            await ReadPartitions(mode, subscription, cancellation.Token, requests);

            Assert.Equal(1, starts);
            Assert.Equal(0, completions);
            Assert.Equal(cancel ? 1 : 0, stops);
            Assert.Equal(cancel ? 0 : 1, errors);
            Assert.Equal(2, processed);
            Assert.Equal(7L, terminalPosition);
            Assert.True(subscription.Failed);
            Assert.Same(cancel ? previousError : processorError, subscription.LastError);
            var failedPosition = cancel ? 42L : 7L;
            Assert.Equal(failedPosition, subscription.FailedPosition);

            fail = false;
            processed = 0;
            await ReadPartitions(mode, subscription, CancellationToken.None, requests);

            Assert.Equal(2, starts);
            Assert.Equal(1, completions);
            Assert.Equal(3, processed);
            Assert.Equal(9L, terminalPosition);
            Assert.False(subscription.Failed);
            Assert.Same(cancel ? previousError : processorError, subscription.LastError);
            Assert.Equal(failedPosition, subscription.FailedPosition);
        }

        [Theory]
        [InlineData(0, false)]
        [InlineData(1, false)]
        [InlineData(2, false)]
        [InlineData(0, true)]
        [InlineData(1, true)]
        [InlineData(2, true)]
        public async Task empty_logical_read_should_complete_once_and_recover(int mode, bool missing)
        {
            var starts = 0;
            var completions = 0;
            long completedPosition = -1;
            var subscription = new LambdaSubscription(_ => throw new InvalidOperationException("No chunks expected"))
            {
                OnStart = _ => { starts++; return Task.CompletedTask; },
                OnComplete = position => { completions++; completedPosition = position; return Task.CompletedTask; }
            };
            var error = new TimeoutException("Previous failure");
            await subscription.OnErrorAsync(42, error);
            var requests = missing
                ? new[] { new PartitionReadRequest("missing", 4, 8) }
                : Array.Empty<PartitionReadRequest>();

            await ReadPartitions(mode, subscription, CancellationToken.None, requests);

            Assert.Equal(1, starts);
            Assert.Equal(1, completions);
            Assert.Equal(0L, completedPosition);
            Assert.False(subscription.Failed);
            Assert.Same(error, subscription.LastError);
            Assert.Equal(42L, subscription.FailedPosition);
        }

        [Theory]
        [InlineData(0)]
        [InlineData(1)]
        [InlineData(2)]
        public async Task voluntary_stop_should_emit_one_logical_lifecycle(int mode)
        {
            await _persistence.AppendAsync("a", 3, "a", "a", CancellationToken.None);
            await _persistence.AppendAsync("b", 7, "b", "b", CancellationToken.None);
            var starts = 0;
            var completions = 0;
            var stops = 0;
            var processed = 0;
            long stopPosition = -1;
            var subscription = new LambdaSubscription(chunk =>
            {
                processed++;
                return Task.FromResult(chunk.PartitionId != "b");
            })
            {
                OnStart = _ => { starts++; return Task.CompletedTask; },
                OnComplete = _ => { completions++; return Task.CompletedTask; },
                OnStop = position => { stops++; stopPosition = position; return Task.CompletedTask; }
            };
            await subscription.OnErrorAsync(42, new TimeoutException());

            await ReadPartitions(mode, subscription, CancellationToken.None, new[]
            {
                new PartitionReadRequest("a", 3, 3),
                new PartitionReadRequest("b", 7, 7),
                new PartitionReadRequest("a", 3, 3)
            });

            Assert.Equal(1, starts);
            Assert.Equal(0, completions);
            Assert.Equal(1, stops);
            Assert.Equal(2, processed);
            Assert.Equal(7L, stopPosition);
            Assert.False(subscription.Failed);
        }

        [Theory]
        [InlineData(0)]
        [InlineData(1)]
        [InlineData(2)]
        public async Task multiple_partition_read_should_stop_on_processor_failure_and_recover_on_retry(int readMode)
        {
            await _persistence.AppendAsync("partition-a", 1, "a1", "op1", CancellationToken.None);
            await _persistence.AppendAsync("partition-a", 2, "a2", "op2", CancellationToken.None);
            await _persistence.AppendAsync("partition-b", 1, "b1", "op3", CancellationToken.None);
            var error = new InvalidOperationException("Processor failed");
            var fail = true;
            var processed = 0;
            var subscription = new LambdaSubscription(chunk =>
            {
                processed++;
                return fail && processed == 1 ? Task.FromException<bool>(error) : Task.FromResult(true);
            });
            var requests = new[]
            {
                new PartitionReadRequest("partition-a", 1, 1),
                new PartitionReadRequest("partition-a", 2, 2),
                new PartitionReadRequest("partition-b", 1, 1)
            };
            Task Read()
            {
                if (readMode == 0)
                    return _persistence.ReadForwardMultiplePartitionsAsync(
                        new[] { "partition-a", "partition-b" }, 1, subscription, long.MaxValue, CancellationToken.None);
                if (readMode == 1)
                    return _persistence.ReadForwardMultiplePartitionsWithRangesAsync(requests, subscription, CancellationToken.None);
                return _persistence.ReadManyBackwardAsync(requests, subscription, CancellationToken.None);
            }

            await Read();

            Assert.Equal(1, processed);
            Assert.True(subscription.Failed);
            Assert.Same(error, subscription.LastError);
            var failedIndex = readMode == 2 ? 2L : 1L;
            Assert.Equal(failedIndex, subscription.FailedPosition);

            fail = false;
            processed = 0;
            await Read();

            Assert.Equal(3, processed);
            Assert.False(subscription.Failed);
            Assert.Same(error, subscription.LastError);
            Assert.Equal(failedIndex, subscription.FailedPosition);
        }

        [Fact]
        public async Task read_multiple_partitions_should_return_only_existing_partitions()
        {
            // Arrange - create only some of the partitions we'll request
            await _persistence.AppendAsync("partition-a", 1, "payload-a1", "op1", CancellationToken.None);
            await _persistence.AppendAsync("partition-a", 2, "payload-a2", "op2", CancellationToken.None);
            await _persistence.AppendAsync("partition-b", 1, "payload-b1", "op3", CancellationToken.None);

            var recorder = new Recorder();

            // Act - request existing and non-existing partitions
            await _persistence.ReadForwardMultiplePartitionsAsync(
                new[] { "partition-a", "partition-nonexistent", "partition-b", "another-missing" },
                1,
                recorder,
                long.MaxValue,
                CancellationToken.None
            );

            // Assert - should only return chunks from existing partitions
            Assert.Equal(3, recorder.Length);
        }

        [Fact]
        public async Task read_multiple_partitions_with_all_nonexistent_should_return_empty()
        {
            // Arrange - create a partition that won't be queried
            await _persistence.AppendAsync("existing-partition", 1, "payload", "op1", CancellationToken.None);

            var recorder = new Recorder();

            // Act - request only non-existing partitions
            await _persistence.ReadForwardMultiplePartitionsAsync(
                new[] { "nonexistent-a", "nonexistent-b", "nonexistent-c" },
                1,
                recorder,
                long.MaxValue,
                CancellationToken.None
            );

            // Assert - should return no chunks
            Assert.Equal(0, recorder.Length);
        }

        [Fact]
        public async Task read_multiple_partitions_preserves_partition_order()
        {
            // Arrange - create partitions
            await _persistence.AppendAsync("partition-z", 1, "z-payload", "op1", CancellationToken.None);
            await _persistence.AppendAsync("partition-a", 1, "a-payload", "op2", CancellationToken.None);
            await _persistence.AppendAsync("partition-m", 1, "m-payload", "op3", CancellationToken.None);

            var recorder = new Recorder();

            // Act - request in specific order
            await _persistence.ReadForwardMultiplePartitionsAsync(
                new[] { "partition-a", "partition-z", "partition-m" },
                1,
                recorder,
                long.MaxValue,
                CancellationToken.None
            );

            // Assert - should return chunks in partition request order
            var chunks = recorder.Chunks.ToList();
            Assert.Equal(3, recorder.Length);
            Assert.Equal("partition-a", chunks[0].PartitionId);
            Assert.Equal("partition-z", chunks[1].PartitionId);
            Assert.Equal("partition-m", chunks[2].PartitionId);
        }
    }
}
