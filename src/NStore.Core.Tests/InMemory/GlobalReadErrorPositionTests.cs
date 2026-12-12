using NStore.Core.InMemory;
using NStore.Core.Persistence;
using System;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace NStore.Core.Tests.InMemory
{
    public class GlobalReadErrorPositionTests
    {
        private sealed class Network : INetworkSimulator
        {
            public int Remaining;
            public Task<long> WaitFast() => Task.FromResult(0L);
            public Task<long> Wait() => --Remaining == 0 ? Task.FromException<long>(new InvalidOperationException("IO")) : WaitFast();
        }

        [Theory]
        [InlineData(1)]
        [InlineData(2)]
        public async Task Error_reports_attempted_position(int failure)
        {
            var network = new Network();
            using var store = new InMemoryPersistence(network);
            await store.AppendAsync("p", 1, "v1", "op1", CancellationToken.None);
            await store.AppendAsync("p", 2, "v2", "op2", CancellationToken.None);
            network.Remaining = failure;
            int delivered = 0;
            var subscription = new LambdaSubscription(_ => { delivered++; return Task.FromResult(true); });
            await store.ReadAllAsync(1, subscription, 2, CancellationToken.None);
            Assert.Equal("IO", subscription.LastError.Message);
            Assert.Equal(failure - 1, delivered);
            Assert.Equal((long)failure, subscription.FailedPosition);
        }
    }
}
