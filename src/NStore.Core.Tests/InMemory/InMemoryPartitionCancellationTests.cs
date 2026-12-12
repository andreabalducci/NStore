using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Moq;
using NStore.Core.InMemory;
using NStore.Core.Persistence;
using Xunit;

namespace NStore.Core.Tests.InMemory
{
    public class InMemoryPartitionCancellationTests : IDisposable
    {
        private readonly CancellationTokenSource _cancellation = new();
        private readonly Mock<INetworkSimulator> _simulator = new();
        private readonly InMemoryPersistence _store;
        private readonly List<long> _delivered = new();
        private readonly List<long> _stops = new();
        private readonly List<long> _completions = new();

        public InMemoryPartitionCancellationTests()
        {
            _store = new InMemoryPersistence(_simulator.Object);
        }

        [Theory]
        [InlineData(false, 1, 0)]
        [InlineData(false, 2, 3)]
        [InlineData(true, 1, 0)]
        [InlineData(true, 2, 7)]
        public async Task cancellation_during_partition_io_stops_at_last_acknowledged_index(
            bool backward, int cancelAtWait, long expectedCheckpoint)
        {
            await AppendTwoChunks();
            var waits = 0;
            _simulator.Setup(s => s.WaitFast()).Returns(() =>
            {
                if (++waits == cancelAtWait)
                    _cancellation.Cancel();
                return Task.FromResult(0L);
            });
            var subscription = Subscribe(_ => Task.FromResult(true));

            await ReadPartition(backward, subscription);

            Assert.Equal(cancelAtWait == 1 ? Array.Empty<long>() : new[] { expectedCheckpoint }, _delivered);
            AssertStopped(subscription, expectedCheckpoint);
        }

        [Theory]
        [InlineData(true, 3)]
        [InlineData(false, 7)]
        public async Task cancellation_in_last_callback_only_acknowledges_successful_processing(
            bool cancelCallback, long expectedCheckpoint)
        {
            await AppendTwoChunks();
            var subscription = Subscribe(chunk =>
            {
                if (chunk.Index == 7)
                {
                    _cancellation.Cancel();
                    if (cancelCallback)
                        return Task.FromCanceled<bool>(_cancellation.Token);
                }
                return Task.FromResult(true);
            });

            await ReadPartition(false, subscription);

            Assert.Equal(new long[] { 3, 7 }, _delivered);
            AssertStopped(subscription, expectedCheckpoint);
        }

        [Fact]
        public async Task cancelled_callback_in_next_partition_preserves_previous_partition_checkpoint()
        {
            await _store.AppendAsync("a", 3, "first", null, CancellationToken.None);
            await _store.AppendAsync("b", 7, "second", null, CancellationToken.None);
            var subscription = Subscribe(chunk =>
            {
                if (chunk.PartitionId == "a")
                    return Task.FromResult(true);
                _cancellation.Cancel();
                return Task.FromCanceled<bool>(_cancellation.Token);
            });

            await _store.ReadForwardMultiplePartitionsAsync(new[] { "a", "b" }, 0, subscription, long.MaxValue, _cancellation.Token);

            Assert.Equal(new long[] { 3, 7 }, _delivered);
            AssertStopped(subscription, 3);
        }

        private async Task AppendTwoChunks()
        {
            await _store.AppendAsync("a", 3, "first", null, CancellationToken.None);
            await _store.AppendAsync("a", 7, "second", null, CancellationToken.None);
        }

        private Task ReadPartition(bool backward, ISubscription subscription) => backward
            ? _store.ReadBackwardAsync("a", long.MaxValue, subscription, 0, 2, _cancellation.Token)
            : _store.ReadForwardAsync("a", 0, subscription, long.MaxValue, 2, _cancellation.Token);

        private LambdaSubscription Subscribe(Func<IChunk, Task<bool>> process) =>
            new LambdaSubscription(chunk =>
            {
                _delivered.Add(chunk.Index);
                return process(chunk);
            })
            {
                OnStop = index => { _stops.Add(index); return Task.CompletedTask; },
                OnComplete = index => { _completions.Add(index); return Task.CompletedTask; }
            };

        private void AssertStopped(LambdaSubscription subscription, long checkpoint)
        {
            Assert.Equal(new[] { checkpoint }, _stops);
            Assert.Empty(_completions);
            Assert.False(subscription.Failed);
        }

        public void Dispose()
        {
            _store.Dispose();
            _cancellation.Dispose();
        }
    }
}
