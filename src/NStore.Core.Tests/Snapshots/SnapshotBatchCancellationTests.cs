using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Moq;
using NStore.Core.Logging;
using NStore.Core.Snapshots;
using Xunit;

namespace NStore.Core.Tests.Snapshots
{
    public class SnapshotBatchCancellationTests
    {
        [TwoProcessorFact(Timeout = 10000)]
        public async Task add_many_should_finish_an_active_write_when_another_write_times_out()
        {
            var healthyStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var failureLogged = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var logger = new Mock<INStoreLogger>();
            logger.Setup(l => l.LogError(It.IsAny<string>(), It.IsAny<object[]>()))
                .Callback(() => failureLogged.TrySetResult(true));
            var factory = Mock.Of<INStoreLoggerFactory>(f => f.CreateLogger(It.IsAny<string>()) == logger.Object);

            var healthy = new SnapshotInfo("healthy", 1, "payload", "v1");
            SnapshotInfo saved = null;
            var store = new Mock<ISnapshotStore>();
            store.Setup(s => s.AddAsync("healthy", healthy, It.IsAny<CancellationToken>()))
                .Returns(async (string _, SnapshotInfo snapshot, CancellationToken token) =>
                {
                    healthyStarted.SetResult(true);
                    await failureLogged.Task.WaitAsync(token);
                    saved = snapshot;
                });
            store.Setup(s => s.AddAsync("timeout", It.IsAny<SnapshotInfo>(), It.IsAny<CancellationToken>()))
                .Returns(async () =>
                {
                    await healthyStarted.Task;
                    throw new OperationCanceledException("Store write timed out");
                });

            await using var batch = new DefaultSnapshotBatchStore(store.Object, factory);
            await batch.AddManyAsync(new Dictionary<string, SnapshotInfo>
            {
                ["healthy"] = healthy,
                ["timeout"] = new SnapshotInfo("timeout", 1, "payload", "v1")
            }, CancellationToken.None);
            await batch.DisposeAsync();

            Assert.Same(healthy, saved);
        }

        [Fact(Timeout = 10000)]
        public Task get_many_should_wait_for_an_active_read_after_caller_cancellation()
            => AssertReadIsDrainedAsync(cancelFromCaller: true);

        [TwoProcessorFact(Timeout = 10000)]
        public Task get_many_should_wait_for_an_active_read_after_another_partition_cancels()
            => AssertReadIsDrainedAsync(cancelFromCaller: false);

        private sealed class TwoProcessorFactAttribute : FactAttribute
        {
            public TwoProcessorFactAttribute()
            {
                if (Environment.ProcessorCount < 2)
                    Skip = "The snapshot store processes only one partition at a time on a single processor.";
            }
        }

        private static async Task AssertReadIsDrainedAsync(bool cancelFromCaller)
        {
            using var caller = new CancellationTokenSource();
            var entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var cancelled = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var store = new Mock<ISnapshotStore>();
            store.Setup(s => s.GetLastAsync("active", It.IsAny<CancellationToken>()))
                .Returns(async (string _, CancellationToken token) =>
                {
                    using var registration = token.Register(() => cancelled.TrySetResult(true));
                    entered.SetResult(true);
                    await release.Task;
                    return (SnapshotInfo)null;
                });
            store.Setup(s => s.GetLastAsync("cancels", It.IsAny<CancellationToken>()))
                .Returns(async () =>
                {
                    await entered.Task;
                    throw new OperationCanceledException("Partition read cancelled");
                });
            await using var batch = new DefaultSnapshotBatchStore(store.Object);
            var partitions = cancelFromCaller ? new[] { "active" } : new[] { "active", "cancels" };
            var read = batch.GetManyAsync(partitions, caller.Token);
            try
            {
                await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                if (cancelFromCaller)
                    caller.Cancel();
                await cancelled.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.False(read.IsCompleted);
            }
            finally
            {
                release.TrySetResult(true);
            }

            var error = await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => read.WaitAsync(TimeSpan.FromSeconds(5)));
            if (cancelFromCaller)
                Assert.Equal(caller.Token, error.CancellationToken);
            else
                Assert.False(caller.IsCancellationRequested);
        }

        [Fact]
        public async Task get_many_should_cancel_the_other_partition_token_when_a_read_cancels()
        {
            using var caller = new CancellationTokenSource();
            var otherPartitionToken = new TaskCompletionSource<CancellationToken>(
                TaskCreationOptions.RunContinuationsAsynchronously);
            var store = new Mock<ISnapshotStore>();
            store.Setup(s => s.GetLastAsync("first", It.IsAny<CancellationToken>()))
                .Returns((string _, CancellationToken token) =>
                {
                    otherPartitionToken.SetResult(token);
                    return Task.FromResult<SnapshotInfo>(null);
                });
            store.Setup(s => s.GetLastAsync("second", It.IsAny<CancellationToken>()))
                .Returns(async () =>
                {
                    await otherPartitionToken.Task;
                    throw new OperationCanceledException("Partition read cancelled");
                });
            await using var batch = new DefaultSnapshotBatchStore(store.Object);

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                batch.GetManyAsync(new[] { "first", "second" }, caller.Token));

            Assert.True((await otherPartitionToken.Task).IsCancellationRequested);
            Assert.False(caller.IsCancellationRequested);
        }
    }
}
