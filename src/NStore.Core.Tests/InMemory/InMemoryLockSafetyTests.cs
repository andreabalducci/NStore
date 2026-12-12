using System;
using System.Threading;
using System.Threading.Tasks;
using NStore.Core.InMemory;
using NStore.Core.Persistence;
using Xunit;

namespace NStore.Core.Tests.InMemory
{
    public class InMemoryLockSafetyTests
    {
        private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(5);

        private sealed class ControlledNetworkSimulator : INetworkSimulator
        {
            private readonly TaskCompletionSource<long> _response =
                new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
            private int _waitsUntilPause;

            public void PauseSecondWait() => Interlocked.Exchange(ref _waitsUntilPause, 2);

            public void ResumeSecondWait() => _response.TrySetResult(0L);

            public Task<long> WaitFast() => Task.FromResult(0L);

            public Task<long> Wait()
            {
                return Interlocked.Decrement(ref _waitsUntilPause) == 0 ? _response.Task : WaitFast();
            }
        }

        private sealed class CustomSimulatorException : Exception
        {
            public CustomSimulatorException() : base("Simulated network failure")
            {
            }
        }

        private sealed class ToggleThrowingNetworkSimulator : INetworkSimulator
        {
            public bool ShouldThrow { get; set; }

            public Task<long> WaitFast()
            {
                if (ShouldThrow)
                {
                    throw new CustomSimulatorException();
                }

                return Task.FromResult(0L);
            }

            public Task<long> Wait()
            {
                if (ShouldThrow)
                {
                    throw new CustomSimulatorException();
                }

                return Task.FromResult(0L);
            }
        }

        [Fact]
        public async Task ReplaceOneAsync_WithThreadSwitchingSimulator_ReleasesWriteLockCleanly()
        {
            var simulator = new ControlledNetworkSimulator();
            using var persistence = new InMemoryPersistence(simulator);
            var appended = await persistence.AppendAsync("p1", 1, "v1", "op1", CancellationToken.None);

            simulator.PauseSecondWait();
            var submitted = new TaskCompletionSource<Task<IChunk>>(TaskCreationOptions.RunContinuationsAsynchronously);
            // A dedicated caller thread cannot run the continuation queued by the simulator.
            var thread = new Thread(() =>
                submitted.SetResult(persistence.ReplaceOneAsync(
                    appended.Position, "p2", 1, "v2", "op2", CancellationToken.None)))
            { IsBackground = true };
            thread.Start();

            Task<IChunk> replacement;
            try
            {
                replacement = await submitted.Task.WaitAsync(TestTimeout);
                Assert.False(replacement.IsCompleted);
            }
            finally
            {
                simulator.ResumeSecondWait();
            }

            var result = await replacement.WaitAsync(TestTimeout);
            Assert.Equal("v2", result.Payload);

            var second = Task.Run(() => persistence.AppendAsync("p1", 2, "v3", "op3", CancellationToken.None));
            Assert.NotNull(await second.WaitAsync(TestTimeout));

            var replaced = await persistence.ReadOneAsync(appended.Position, CancellationToken.None);
            Assert.NotNull(replaced);
            Assert.Equal("v2", replaced.Payload);
        }

        [Fact]
        public async Task ReadOneAsync_WhenSimulatorThrows_PropagatesOriginalExceptionAndAllowsSubsequentWrites()
        {
            var simulator = new ToggleThrowingNetworkSimulator();
            using var persistence = new InMemoryPersistence(simulator);
            var first = await persistence.AppendAsync("p1", 1, "v1", "op1", CancellationToken.None);

            simulator.ShouldThrow = true;
            await Assert.ThrowsAsync<CustomSimulatorException>(
                () => persistence.ReadOneAsync(first.Position, CancellationToken.None));

            simulator.ShouldThrow = false;
            var second = await persistence.AppendAsync("p1", 2, "v2", "op2", CancellationToken.None);
            Assert.NotNull(second);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ReadByOperationId_WithNullOperationId_ReturnsNullWithoutLeakingReadLock(bool useAsync)
        {
            var simulator = new ToggleThrowingNetworkSimulator();
            using var persistence = new InMemoryPersistence(simulator);
            await persistence.AppendAsync("p1", 1, "v1", "op1", CancellationToken.None);

            simulator.ShouldThrow = true;
            var found = useAsync
                ? await persistence.ReadByOperationIdAsync("p1", null, CancellationToken.None)
                : persistence.ReadByOperationId("p1", null);
            Assert.Null(found);

            simulator.ShouldThrow = false;
            var appendTask = Task.Run(() => persistence.AppendAsync("p1", 2, "v2", "op2", CancellationToken.None));
            Assert.NotNull(await appendTask.WaitAsync(TestTimeout));
        }

        [Theory]
        [InlineData(0)]
        [InlineData(-1)]
        public async Task ReadOneAsync_WithNonPositivePosition_ReturnsNull(long position)
        {
            using var persistence = new InMemoryPersistence();
            await persistence.AppendAsync("p1", 1, "v1", "op1", CancellationToken.None);

            var chunk = await persistence.ReadOneAsync(position, CancellationToken.None);
            Assert.Null(chunk);
        }
    }
}
