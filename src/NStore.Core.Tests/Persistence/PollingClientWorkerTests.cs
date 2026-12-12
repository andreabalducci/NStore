using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Moq;
using NStore.Core.InMemory;
using NStore.Core.Logging;
using NStore.Core.Persistence;
using Xunit;

namespace NStore.Core.Tests.Persistence
{
    public class PollingClientWorkerTests
    {
        private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(5);

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task terminal_fault_notifies_once_with_the_original_exception(bool unexpectedCancellation)
        {
            Exception failure = unexpectedCancellation
                ? new OperationCanceledException()
                : new InvalidOperationException("Read failed");
            var store = new Mock<IPersistence>();
            store.Setup(s => s.ReadAllAsync(1, It.IsAny<ISubscription>(), int.MaxValue, It.IsAny<CancellationToken>()))
                .ThrowsAsync(failure);
            var poller = new PollingClient(store.Object, 0, new LambdaSubscription(_ => Subscription.Continue),
                NStoreNullLoggerFactory.Instance);
            var notified = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
            int calls = 0;

            poller.Start(error =>
            {
                Interlocked.Increment(ref calls);
                notified.TrySetResult(error);
            });
            try
            {
                Assert.Same(failure, await notified.Task.WaitAsync(TestTimeout));
                Assert.False(poller.IsActive);
            }
            finally
            {
                await poller.Stop().WaitAsync(TestTimeout);
            }
            Assert.Equal(1, calls);
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task stop_during_a_read_finishes_without_fault_notification(bool useCallback)
        {
            var reading = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var store = new Mock<IPersistence>();
            store.Setup(s => s.ReadAllAsync(1, It.IsAny<ISubscription>(), int.MaxValue, It.IsAny<CancellationToken>()))
                .Returns((long start, ISubscription subscription, int limit, CancellationToken token) =>
                {
                    var read = Task.Delay(Timeout.Infinite, token);
                    reading.SetResult();
                    return read;
                });
            var poller = new PollingClient(store.Object, 0, new LambdaSubscription(_ => Subscription.Continue),
                NStoreNullLoggerFactory.Instance);
            int calls = 0;

            // Binding to Action also checks that the original zero-parameter overload exists.
            Action startPolling = poller.Start;
            if (useCallback)
                poller.Start(_ => Interlocked.Increment(ref calls));
            else
                startPolling();
            try
            {
                await reading.Task.WaitAsync(TestTimeout);
            }
            finally
            {
                await poller.Stop().WaitAsync(TestTimeout);
            }
            Assert.False(poller.IsActive);
            Assert.Equal(0, calls);
        }

        [Fact]
        public async Task retried_subscription_errors_only_notify_on_error()
        {
            using var store = new InMemoryPersistence();
            var chunk = await store.AppendAsync("stream", 1, "payload");
            var failure = new InvalidOperationException("Retry this chunk");
            int attempts = 0;
            var errors = new List<(long Position, Exception Error)>();
            int workerFaults = 0;
            var recovered = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
            var subscription = new LambdaSubscription(_ => ++attempts <= 3 ? throw failure : Subscription.Continue)
            {
                OnError = (position, error) =>
                {
                    errors.Add((position, error));
                    return Task.CompletedTask;
                },
                OnComplete = position =>
                {
                    recovered.TrySetResult(position);
                    return Task.CompletedTask;
                }
            };
            var poller = new PollingClient(store, 0, subscription, NStoreNullLoggerFactory.Instance)
            {
                PollingIntervalMilliseconds = 1
            };

            poller.Start(_ => Interlocked.Increment(ref workerFaults));
            try
            {
                Assert.Equal(chunk.Position, await recovered.Task.WaitAsync(TestTimeout));
                Assert.True(poller.IsActive);
            }
            finally
            {
                await poller.Stop().WaitAsync(TestTimeout);
            }
            Assert.Equal(4, attempts);
            Assert.Equal(3, errors.Count);
            Assert.All(errors, reported =>
            {
                Assert.Equal(chunk.Position, reported.Position);
                Assert.Same(failure, reported.Error);
            });
            Assert.Equal(0, workerFaults);
            Assert.Equal(chunk.Position, poller.Position);
        }
    }
}
