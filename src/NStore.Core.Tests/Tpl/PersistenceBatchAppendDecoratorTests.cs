using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Moq;
using NStore.Core.Logging;
using NStore.Core.Persistence;
using NStore.Tpl;
using Xunit;

namespace NStore.Core.Tests.Tpl
{
    public class PersistenceBatchAppendDecoratorTests : IDisposable
    {
        private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(10);
        private readonly TestEnhancedPersistence _persistence;
        private readonly Mock<INStoreLogger> _loggerMock;
        private PersistenceBatchAppendDecorator _decorator;

        public PersistenceBatchAppendDecoratorTests()
        {
            _persistence = new TestEnhancedPersistence();
            _loggerMock = new Mock<INStoreLogger>();
        }

        public void Dispose()
        {
            _decorator?.Dispose();
        }

        [Fact]
        public async Task AppendAsync_SingleWrite_ShouldSucceed()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 10, flushTimeout: 100);

            // Act
            var chunk = await _decorator.AppendAsync("partition1", 1, "payload1", "op1", CancellationToken.None);

            // Assert
            Assert.NotNull(chunk);
            Assert.Equal("partition1", chunk.PartitionId);
            Assert.Equal(1, chunk.Index);
            Assert.Equal("payload1", chunk.Payload);
            Assert.Equal("op1", chunk.OperationId);
        }

        [Fact]
        public async Task AppendAsync_MultipleWrites_ShouldBatchAndSucceed()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 5, flushTimeout: 100);

            // Act
            var tasks = new List<Task<IChunk>>();
            for (int i = 1; i <= 10; i++)
            {
                tasks.Add(_decorator.AppendAsync($"partition{i % 3}", i, $"payload{i}", $"op{i}", CancellationToken.None));
            }

            var chunks = await Task.WhenAll(tasks);

            // Assert
            Assert.Equal(10, chunks.Length);
            Assert.All(chunks, chunk => Assert.NotNull(chunk));
            
            // Verify all chunks were written
            var lastPosition = await _persistence.ReadLastPositionAsync(CancellationToken.None);
            Assert.Equal(10, lastPosition);
        }

        [Fact]
        public async Task AppendAsync_TriggersBatchBySize_ShouldFlushWhenBatchSizeReached()
        {
            // Arrange
            var batchSize = 3;
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: batchSize, flushTimeout: 5000);

            // Act
            var tasks = new List<Task<IChunk>>();
            for (int i = 1; i <= batchSize; i++)
            {
                tasks.Add(_decorator.AppendAsync("partition1", i, $"payload{i}", null, CancellationToken.None));
            }

            var chunks = await Task.WhenAll(tasks);

            // Assert
            Assert.Equal(batchSize, chunks.Length);
            Assert.All(chunks, chunk => Assert.NotNull(chunk));
        }

        [Fact]
        public async Task AppendAsync_TriggersBatchByTimeout_ShouldFlushAfterTimeout()
        {
            // Arrange
            var flushTimeout = 50; // 50ms
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 100, flushTimeout: flushTimeout);

            // Act
            var chunk = await _decorator.AppendAsync("partition1", 1, "payload1", null, CancellationToken.None);

            // Give time for timeout-based flush
            await Task.Delay(flushTimeout * 3);

            // Assert
            Assert.NotNull(chunk);
            var lastPosition = await _persistence.ReadLastPositionAsync(CancellationToken.None);
            Assert.Equal(1, lastPosition);
        }

        [Fact]
        public async Task AppendAsync_DuplicateIndex_ShouldThrowDuplicateStreamIndexException()
        {
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 1, flushTimeout: Timeout.Infinite);
            Assert.NotNull(await _decorator.AppendAsync("partition1", 1, "first", null, CancellationToken.None).WaitAsync(TestTimeout));

            var exception = await Assert.ThrowsAsync<DuplicateStreamIndexException>(() =>
                _decorator.AppendAsync("partition1", 1, "second", null, CancellationToken.None).WaitAsync(TestTimeout));

            Assert.Equal("partition1", exception.StreamId);
            Assert.Equal(1, exception.StreamIndex);
        }

        [Fact]
        public async Task AppendAsync_DuplicateOperationId_ShouldReturnNull()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 1, flushTimeout: Timeout.Infinite);

            // Act
            var chunk1 = await _decorator.AppendAsync("partition1", 1, "payload1", "op1", CancellationToken.None).WaitAsync(TestTimeout);
            var chunk2 = await _decorator.AppendAsync("partition1", 2, "payload2", "op1", CancellationToken.None).WaitAsync(TestTimeout);

            // Assert
            Assert.NotNull(chunk1);
            Assert.Null(chunk2); // Duplicate operation ID should return null
        }

        [Fact]
        public async Task AppendAsync_ConcurrentWrites_ShouldHandleCorrectly()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 10, flushTimeout: 100);
            var writeCount = 50;

            // Act
            var tasks = Enumerable.Range(1, writeCount)
                .Select(i => _decorator.AppendAsync($"partition{i % 5}", i, $"payload{i}", $"op{i}", CancellationToken.None))
                .ToList();

            var chunks = await Task.WhenAll(tasks);

            // Assert
            Assert.Equal(writeCount, chunks.Length);
            Assert.All(chunks, chunk => Assert.NotNull(chunk));
            
            var lastPosition = await _persistence.ReadLastPositionAsync(CancellationToken.None);
            Assert.Equal(writeCount, lastPosition);
        }

        [Fact]
        public async Task ShutdownAsync_ShouldFlushPendingWrites()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 100, flushTimeout: 10000);

            // Act
            var writeTask = _decorator.AppendAsync("partition1", 1, "payload1", null, CancellationToken.None);
            await _decorator.ShutdownAsync(CancellationToken.None);
            var chunk = await writeTask;

            // Assert
            Assert.NotNull(chunk);
            var lastPosition = await _persistence.ReadLastPositionAsync(CancellationToken.None);
            Assert.Equal(1, lastPosition);
        }

        [Fact]
        public async Task Dispose_ShouldFlushPendingWrites()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 100, flushTimeout: 10000);

            // Act
            var writeTask = _decorator.AppendAsync("partition1", 1, "payload1", null, CancellationToken.None);
            _decorator.Dispose();
            var chunk = await writeTask;

            // Assert
            Assert.NotNull(chunk);
            var lastPosition = await _persistence.ReadLastPositionAsync(CancellationToken.None);
            Assert.Equal(1, lastPosition);
        }

        [Fact]
        public async Task DisposeAsync_ShouldFlushPendingWrites()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 100, flushTimeout: 10000);

            // Act
            var writeTask = _decorator.AppendAsync("partition1", 1, "payload1", null, CancellationToken.None);
            await _decorator.DisposeAsync();
            var chunk = await writeTask;

            // Assert
            Assert.NotNull(chunk);
            var lastPosition = await _persistence.ReadLastPositionAsync(CancellationToken.None);
            Assert.Equal(1, lastPosition);
        }

        [Fact]
        public async Task ReadForwardAsync_ShouldDelegateToUnderlyingPersistence()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 10, flushTimeout: 100);
            await _persistence.AppendAsync("partition1", 1, "payload1", null, CancellationToken.None);
            await _persistence.AppendAsync("partition1", 2, "payload2", null, CancellationToken.None);

            var recorder = new Recorder();

            // Act
            await _decorator.ReadForwardAsync("partition1", 0, recorder, long.MaxValue, int.MaxValue, CancellationToken.None);

            // Assert
            Assert.Equal(2, recorder.Length);
        }

        [Fact]
        public async Task ReadBackwardAsync_ShouldDelegateToUnderlyingPersistence()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 10, flushTimeout: 100);
            await _persistence.AppendAsync("partition1", 1, "payload1", null, CancellationToken.None);
            await _persistence.AppendAsync("partition1", 2, "payload2", null, CancellationToken.None);

            var recorder = new Recorder();

            // Act
            await _decorator.ReadBackwardAsync("partition1", long.MaxValue, recorder, 0, int.MaxValue, CancellationToken.None);

            // Assert
            Assert.Equal(2, recorder.Length);
            Assert.Equal(2L, recorder[0].Index);
            Assert.Equal(1L, recorder[1].Index);
        }

        [Fact]
        public async Task ReadSingleBackwardAsync_ShouldDelegateToUnderlyingPersistence()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 10, flushTimeout: 100);
            await _persistence.AppendAsync("partition1", 1, "payload1", null, CancellationToken.None);

            // Act
            var chunk = await _decorator.ReadSingleBackwardAsync("partition1", 1, CancellationToken.None);

            // Assert
            Assert.NotNull(chunk);
            Assert.Equal("payload1", chunk.Payload);
        }

        [Fact]
        public async Task ReadForward_ShouldDelegateToUnderlyingPersistence()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 10, flushTimeout: 100);
            await _persistence.AppendAsync("partition1", 1, "payload1", null, CancellationToken.None);
            await _persistence.AppendAsync("partition1", 2, "payload2", null, CancellationToken.None);

            // Act
            var chunks = _decorator.ReadForward("partition1", 0, long.MaxValue, int.MaxValue);

            // Assert
            Assert.Equal(2, chunks.Count);
            Assert.Equal(1L, chunks[0].Index);
            Assert.Equal(2L, chunks[1].Index);
        }

        [Fact]
        public async Task ReadBackward_ShouldDelegateToUnderlyingPersistence()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 10, flushTimeout: 100);
            await _persistence.AppendAsync("partition1", 1, "payload1", null, CancellationToken.None);
            await _persistence.AppendAsync("partition1", 2, "payload2", null, CancellationToken.None);

            // Act
            var chunks = _decorator.ReadBackward("partition1", long.MaxValue, 0, int.MaxValue);

            // Assert
            Assert.Equal(2, chunks.Count);
            Assert.Equal(2L, chunks[0].Index);
            Assert.Equal(1L, chunks[1].Index);
        }

        [Fact]
        public async Task ReadSingleBackward_ShouldDelegateToUnderlyingPersistence()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 10, flushTimeout: 100);
            await _persistence.AppendAsync("partition1", 1, "payload1", null, CancellationToken.None);

            // Act
            var chunk = _decorator.ReadSingleBackward("partition1", 1);

            // Assert
            Assert.NotNull(chunk);
            Assert.Equal("payload1", chunk.Payload);
        }

        [Fact]
        public async Task ReadByOperationId_ShouldDelegateToUnderlyingPersistence()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 10, flushTimeout: 100);
            await _persistence.AppendAsync("partition1", 1, "payload1", "operation1", CancellationToken.None);

            // Act
            var chunk = _decorator.ReadByOperationId("partition1", "operation1");

            // Assert
            Assert.NotNull(chunk);
            Assert.Equal("payload1", chunk.Payload);
        }

        [Fact]
        public async Task AsyncPartitionReads_ShouldNotObserveQueuedWritesBeforeBatchFlush()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 100, flushTimeout: 10000);
            var writeTask = _decorator.AppendAsync("partition1", 1, "payload1", "operation1", CancellationToken.None);
            await Task.Delay(50);

            Assert.False(writeTask.IsCompleted);

            var forward = new Recorder();
            var backward = new Recorder();

            // Act
            await _decorator.ReadForwardAsync("partition1", 0, forward, long.MaxValue, int.MaxValue, CancellationToken.None);
            await _decorator.ReadBackwardAsync("partition1", long.MaxValue, backward, 0, int.MaxValue, CancellationToken.None);
            var single = await _decorator.ReadSingleBackwardAsync("partition1", long.MaxValue, CancellationToken.None);
            var byOperation = await _decorator.ReadByOperationIdAsync("partition1", "operation1", CancellationToken.None);

            // Assert
            Assert.Equal(0, forward.Length);
            Assert.Equal(0, backward.Length);
            Assert.Null(single);
            Assert.Null(byOperation);

            await _decorator.DisposeAsync();
            _decorator = null;
            Assert.NotNull(await writeTask);
        }

        [Fact]
        public async Task SyncPartitionReads_ShouldNotObserveQueuedWritesBeforeBatchFlush()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 100, flushTimeout: 10000);
            var writeTask = _decorator.AppendAsync("partition1", 1, "payload1", "operation1", CancellationToken.None);
            await Task.Delay(50);

            Assert.False(writeTask.IsCompleted);

            // Act
            var forward = _decorator.ReadForward("partition1", 0, long.MaxValue, int.MaxValue);
            var backward = _decorator.ReadBackward("partition1", long.MaxValue, 0, int.MaxValue);
            var single = _decorator.ReadSingleBackward("partition1", long.MaxValue);
            var byOperation = _decorator.ReadByOperationId("partition1", "operation1");

            // Assert
            Assert.Empty(forward);
            Assert.Empty(backward);
            Assert.Null(single);
            Assert.Null(byOperation);

            await _decorator.DisposeAsync();
            _decorator = null;
            Assert.NotNull(await writeTask);
        }

        [Fact]
        public async Task ReadAllAsync_ShouldDelegateToUnderlyingPersistence()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 10, flushTimeout: 100);
            await _persistence.AppendAsync("partition1", 1, "payload1", null, CancellationToken.None);
            await _persistence.AppendAsync("partition2", 1, "payload2", null, CancellationToken.None);

            var recorder = new AllPartitionsRecorder();

            // Act
            await _decorator.ReadAllAsync(0, recorder, int.MaxValue, CancellationToken.None);

            // Assert
            Assert.Equal(2, recorder.Length);
        }

        [Fact]
        public async Task ReadLastPositionAsync_ShouldDelegateToUnderlyingPersistence()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 10, flushTimeout: 100);
            await _persistence.AppendAsync("partition1", 1, "payload1", null, CancellationToken.None);

            // Act
            var position = await _decorator.ReadLastPositionAsync(CancellationToken.None);

            // Assert
            Assert.Equal(1, position);
        }

        [Fact]
        public async Task DeleteAsync_ShouldDelegateToUnderlyingPersistence()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 10, flushTimeout: 100);
            await _persistence.AppendAsync("partition1", 1, "payload1", null, CancellationToken.None);
            await _persistence.AppendAsync("partition1", 2, "payload2", null, CancellationToken.None);

            // Act
            await _decorator.DeleteAsync("partition1", 0, long.MaxValue, CancellationToken.None);

            // Assert
            var recorder = new Recorder();
            await _decorator.ReadForwardAsync("partition1", 0, recorder, long.MaxValue, int.MaxValue, CancellationToken.None);
            Assert.Equal(0, recorder.Length);
        }

        [Fact]
        public async Task ReplaceOneAsync_ShouldDelegateToUnderlyingPersistence()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 10, flushTimeout: 100);
            var original = await _persistence.AppendAsync("partition1", 1, "payload1", null, CancellationToken.None);

            // Act
            var replaced = await _decorator.ReplaceOneAsync(original.Position, "partition1", 1, "newPayload", null, CancellationToken.None);

            // Assert
            Assert.NotNull(replaced);
            Assert.Equal("newPayload", replaced.Payload);
        }

        [Fact]
        public async Task ReadOneAsync_ShouldDelegateToUnderlyingPersistence()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 10, flushTimeout: 100);
            var chunk = await _persistence.AppendAsync("partition1", 1, "payload1", null, CancellationToken.None);

            // Act
            var read = await _decorator.ReadOneAsync(chunk.Position, CancellationToken.None);

            // Assert
            Assert.NotNull(read);
            Assert.Equal("payload1", read.Payload);
        }

        [Fact]
        public async Task ReadByOperationIdAsync_ShouldDelegateToUnderlyingPersistence()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 10, flushTimeout: 100);
            await _persistence.AppendAsync("partition1", 1, "payload1", "op1", CancellationToken.None);

            // Act
            var chunk = await _decorator.ReadByOperationIdAsync("partition1", "op1", CancellationToken.None);

            // Assert
            Assert.NotNull(chunk);
            Assert.Equal("payload1", chunk.Payload);
        }

        [Fact]
        public async Task ReadAllByOperationIdAsync_ShouldDelegateToUnderlyingPersistence()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 10, flushTimeout: 100);
            await _persistence.AppendAsync("partition1", 1, "payload1", "op1", CancellationToken.None);
            await _persistence.AppendAsync("partition2", 1, "payload2", "op1", CancellationToken.None);

            var recorder = new Recorder();

            // Act
            await _decorator.ReadAllByOperationIdAsync("op1", recorder, CancellationToken.None);

            // Assert
            Assert.Equal(2, recorder.Length);
        }

        [Fact]
        public void SupportsFillers_ShouldReturnUnderlyingPersistenceValue()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 10, flushTimeout: 100);

            // Act
            var supportsFillers = _decorator.SupportsFillers;

            // Assert
            Assert.Equal(_persistence.SupportsFillers, supportsFillers);
        }

        [Fact]
        public async Task AppendAsync_WithCancellationToken_ShouldRespectCancellation()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 100, flushTimeout: 10000);
            using var cts = new CancellationTokenSource();
            cts.Cancel();

            // Act & Assert
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await _decorator.AppendAsync("partition1", 1, "payload1", null, cts.Token));
        }

        [Fact]
        public async Task AppendAsync_PositionConflictRetried_ShouldReturnCommittedChunk()
        {
            var chunk = Mock.Of<IChunk>();
            CreateBatchDecorator(jobs =>
            {
                var job = Assert.Single(jobs);
                job.Failed(WriteJob.WriteResult.DuplicatedPosition);
                job.Failed(WriteJob.WriteResult.None);
                job.Succeeded(chunk);
                return Task.CompletedTask;
            });

            Assert.Same(chunk, await _decorator.AppendAsync("a", 1, "payload", null, CancellationToken.None).WaitAsync(TestTimeout));
        }

        [Theory]
        [InlineData(WriteJob.WriteResult.None)]
        [InlineData(WriteJob.WriteResult.DuplicatedPosition)]
        [InlineData(WriteJob.WriteResult.Failed)]
        public async Task AppendAsync_UnsuccessfulBatchResult_ShouldFault(WriteJob.WriteResult result)
        {
            CreateBatchDecorator(jobs =>
            {
                Assert.Single(jobs).Failed(result);
                return Task.CompletedTask;
            });

            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                _decorator.AppendAsync("a", 1, "payload", null, CancellationToken.None).WaitAsync(TestTimeout));
        }

        [Fact]
        public async Task AppendAsync_PartiallyCommittedBatch_ShouldPropagateExceptionToPendingWrites()
        {
            var failure = new InvalidOperationException("Provider failed");
            var committed = Mock.Of<IChunk>();
            CreateBatchDecorator(jobs =>
            {
                jobs[0].Succeeded(committed);
                jobs[1].Failed(WriteJob.WriteResult.DuplicatedPosition);
                return Task.FromException(failure);
            }, batchSize: 3);

            var first = _decorator.AppendAsync("a", 1, "first", null, CancellationToken.None);
            var second = _decorator.AppendAsync("a", 2, "second", null, CancellationToken.None);
            var third = _decorator.AppendAsync("a", 3, "third", null, CancellationToken.None);

            Assert.Same(committed, await first.WaitAsync(TestTimeout));
            Assert.Same(failure, await Assert.ThrowsAsync<InvalidOperationException>(() => second.WaitAsync(TestTimeout)));
            Assert.Same(failure, await Assert.ThrowsAsync<InvalidOperationException>(() => third.WaitAsync(TestTimeout)));
        }

        [Fact]
        public async Task AppendAsync_AfterShutdown_ShouldThrowObjectDisposedException()
        {
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 1, flushTimeout: Timeout.Infinite);
            await _decorator.ShutdownAsync().WaitAsync(TestTimeout);

            await Assert.ThrowsAsync<ObjectDisposedException>(() =>
                _decorator.AppendAsync("a", 1, "payload", null, CancellationToken.None).WaitAsync(TestTimeout));
        }

        [Theory]
        [InlineData(0)]
        [InlineData(-2)]
        public void Constructor_RejectsInvalidFlushTimeout(int timeout)
        {
            Assert.Throws<ArgumentOutOfRangeException>("flushTimeout", () =>
                new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, 1, timeout));
        }

        [Theory]
        [InlineData(WriteJob.WriteResult.None)]
        [InlineData(WriteJob.WriteResult.DuplicatedPosition)]
        public async Task StandaloneJob_CompletesWhenProviderReportsConflict(WriteJob.WriteResult result)
        {
            var persistence = new Mock<IEnhancedPersistence>();
            persistence.Setup(p => p.AppendBatchAsync(It.IsAny<WriteJob[]>(), CancellationToken.None))
                .Returns((WriteJob[] jobs, CancellationToken _) =>
                {
                    Assert.Single(jobs).Failed(result);
                    return Task.CompletedTask;
                });
            var job = new AsyncWriteJob("a", 1, "payload", null);
            await persistence.Object.AppendBatchAsync(new[] { job }, CancellationToken.None);
            Assert.Null(await job.Task.WaitAsync(TestTimeout));
        }

        [Fact]
        public async Task ShutdownAsync_ConcurrentCallsAndDisposeAsync_ShouldWaitForPendingWrites()
        {
            var entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var chunk = Mock.Of<IChunk>();
            CreateBatchDecorator(async jobs =>
            {
                entered.SetResult(true);
                await release.Task.WaitAsync(TestTimeout);
                Assert.Single(jobs).Succeeded(chunk);
            });

            var write = _decorator.AppendAsync("a", 1, "payload", null, CancellationToken.None);
            await entered.Task.WaitAsync(TestTimeout);
            var first = _decorator.ShutdownAsync();
            var second = _decorator.ShutdownAsync();
            var disposal = _decorator.DisposeAsync().AsTask();
            try
            {
                using var cancellation = new CancellationTokenSource();
                var cancellableWait = _decorator.ShutdownAsync(cancellation.Token);
                cancellation.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancellableWait.WaitAsync(TestTimeout));
                Assert.False(first.IsCompleted);
                Assert.False(second.IsCompleted);
                Assert.False(disposal.IsCompleted);
            }
            finally
            {
                release.SetResult(true);
            }

            await Task.WhenAll(first, second, disposal).WaitAsync(TestTimeout);
            Assert.Same(chunk, await write.WaitAsync(TestTimeout));
        }

        [Fact]
        public async Task Dispose_WaitsForTheProviderToFinishTheFinalPartialBatch()
        {
            var entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var chunk = Mock.Of<IChunk>();
            CreateBatchDecorator(async jobs =>
            {
                entered.SetResult(true);
                await release.Task.WaitAsync(TestTimeout);
                Assert.Single(jobs).Succeeded(chunk);
            }, batchSize: 2);

            var write = _decorator.AppendAsync("a", 1, "payload", null, CancellationToken.None);
            var disposal = Task.Run(_decorator.Dispose);
            try
            {
                // With the timer disabled, only Dispose can flush this partial batch.
                await entered.Task.WaitAsync(TestTimeout);
                Assert.False(disposal.IsCompleted);
            }
            finally
            {
                release.SetResult(true);
            }
            await disposal.WaitAsync(TestTimeout);
            Assert.Same(chunk, await write.WaitAsync(TestTimeout));
        }

        [Fact]
        public async Task ShutdownAsync_ThenDispose_ShouldCompleteCleanly()
        {
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 1, flushTimeout: Timeout.Infinite);
            await _decorator.ShutdownAsync().WaitAsync(TestTimeout);

            _decorator.Dispose();

            _loggerMock.VerifyNoOtherCalls();
        }

        private void CreateBatchDecorator(Func<WriteJob[], Task> appendBatch, int batchSize = 1)
        {
            var persistence = new Mock<IEnhancedPersistence>();
            persistence.Setup(p => p.AppendBatchAsync(It.IsAny<WriteJob[]>(), CancellationToken.None))
                .Returns((WriteJob[] jobs, CancellationToken _) => appendBatch(jobs));
            _decorator = new PersistenceBatchAppendDecorator(persistence.Object, _loggerMock.Object, batchSize, Timeout.Infinite);
        }

        [Fact]
        public async Task BatchProcessing_UnderLoad_ShouldMaintainPerformance()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 50, flushTimeout: 50);
            var writeCount = 1000;

            // Act
            var stopwatch = System.Diagnostics.Stopwatch.StartNew();
            
            var tasks = Enumerable.Range(1, writeCount)
                .Select(i => _decorator.AppendAsync($"partition{i % 10}", i, $"payload{i}", $"op{i}", CancellationToken.None))
                .ToList();

            var chunks = await Task.WhenAll(tasks);
            stopwatch.Stop();

            // Assert
            Assert.Equal(writeCount, chunks.Length);
            Assert.All(chunks, chunk => Assert.NotNull(chunk));
            
            var lastPosition = await _persistence.ReadLastPositionAsync(CancellationToken.None);
            Assert.Equal(writeCount, lastPosition);
            
            // Performance assertion - should complete within reasonable time
            Assert.True(stopwatch.ElapsedMilliseconds < 5000, $"Batch processing took {stopwatch.ElapsedMilliseconds}ms");
        }

        [Fact]
        public async Task ReadForwardMultiplePartitionsAsync_ShouldDelegateToUnderlyingPersistence()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 10, flushTimeout: 100);
            await _persistence.AppendAsync("partition1", 1, "payload1", null, CancellationToken.None);
            await _persistence.AppendAsync("partition2", 1, "payload2", null, CancellationToken.None);
            await _persistence.AppendAsync("partition3", 1, "payload3", null, CancellationToken.None);

            var recorder = new Recorder();
            var partitions = new[] { "partition1", "partition2" };

            // Act
            await _decorator.ReadForwardMultiplePartitionsAsync(partitions, 0, recorder, long.MaxValue, CancellationToken.None);

            // Assert
            Assert.Equal(2, recorder.Length);
        }

        [Fact]
        public async Task ReadForwardMultiplePartitionsWithRangesAsync_ShouldDelegateToUnderlyingPersistence()
        {
            // Arrange
            _decorator = new PersistenceBatchAppendDecorator(_persistence, _loggerMock.Object, batchSize: 10, flushTimeout: 100);
            await _persistence.AppendAsync("partition1", 1, "payload1", null, CancellationToken.None);
            await _persistence.AppendAsync("partition1", 2, "payload2", null, CancellationToken.None);
            await _persistence.AppendAsync("partition2", 1, "payload3", null, CancellationToken.None);
            await _persistence.AppendAsync("partition2", 2, "payload4", null, CancellationToken.None);
            await _persistence.AppendAsync("partition3", 1, "payload5", null, CancellationToken.None);

            var recorder = new Recorder();
            var requests = new[]
            {
                new PartitionReadRequest("partition1", 1, 1), // Only index 1 from partition1
                new PartitionReadRequest("partition2", 0, 2)  // indices 0-2 from partition2
            };

            // Act
            await _decorator.ReadForwardMultiplePartitionsWithRangesAsync(requests, recorder, CancellationToken.None);

            // Assert
            Assert.Equal(3, recorder.Length); // 1 from partition1 + 2 from partition2
            Assert.Contains(recorder.Chunks, c => c.PartitionId == "partition1" && c.Index == 1L);
            Assert.Contains(recorder.Chunks, c => c.PartitionId == "partition2" && c.Index == 1L);
            Assert.Contains(recorder.Chunks, c => c.PartitionId == "partition2" && c.Index == 2L);
        }

        // Helper class that implements both IPersistence and IEnhancedPersistence for testing
        private class TestEnhancedPersistence : IPersistence, IEnhancedPersistence
        {
            private readonly List<TestChunk> _chunks = new List<TestChunk>();
            private long _position = 0;
            private readonly object _lock = new object();

            public bool SupportsFillers => true;

            public Task<IChunk> AppendAsync(string partitionId, long index, object payload, string operationId, CancellationToken cancellationToken)
            {
                lock (_lock)
                {
                    // Check for duplicate index
                    if (_chunks.Any(c => c.PartitionId == partitionId && c.Index == index))
                    {
                        throw new DuplicateStreamIndexException(partitionId, index);
                    }

                    // Check for duplicate operation ID
                    if (operationId != null && _chunks.Any(c => c.PartitionId == partitionId && c.OperationId == operationId))
                    {
                        throw new DuplicateStreamIndexException(partitionId, index);
                    }

                    _position++;
                    var chunk = new TestChunk
                    {
                        Position = _position,
                        PartitionId = partitionId,
                        Index = index,
                        Payload = payload,
                        OperationId = operationId
                    };
                    _chunks.Add(chunk);
                    return Task.FromResult<IChunk>(chunk);
                }
            }

            public async Task AppendBatchAsync(WriteJob[] jobs, CancellationToken cancellationToken)
            {
                foreach (var job in jobs)
                {
                    try
                    {
                        var chunk = await AppendAsync(job.PartitionId, job.Index, job.Payload, job.OperationId, cancellationToken);
                        job.Succeeded(chunk);
                    }
                    catch (DuplicateStreamIndexException)
                    {
                        if (_chunks.Any(c => c.PartitionId == job.PartitionId && c.Index == job.Index))
                        {
                            job.Failed(WriteJob.WriteResult.DuplicatedIndex);
                        }
                        else if (job.OperationId != null && _chunks.Any(c => c.PartitionId == job.PartitionId && c.OperationId == job.OperationId))
                        {
                            job.Failed(WriteJob.WriteResult.DuplicatedOperation);
                        }
                    }
                }
            }

            public Task ReadForwardAsync(string partitionId, long fromLowerIndexInclusive, ISubscription subscription, long toUpperIndexInclusive, int limit, CancellationToken cancellationToken)
            {
                lock (_lock)
                {
                    var items = _chunks
                        .Where(c => c.PartitionId == partitionId && c.Index >= fromLowerIndexInclusive && c.Index <= toUpperIndexInclusive)
                        .OrderBy(c => c.Index)
                        .Take(limit);

                    foreach (var item in items)
                    {
                        subscription.OnNextAsync(item).GetAwaiter().GetResult();
                    }
                }
                return Task.CompletedTask;
            }

            public Task ReadForwardMultiplePartitionsAsync(IEnumerable<string> partitionIdsList, long fromLowerIndexInclusive, ISubscription subscription, long toUpperIndexInclusive, CancellationToken cancellationToken)
            {
                lock (_lock)
                {
                    var items = _chunks
                        .Where(c => partitionIdsList.Contains(c.PartitionId) && c.Index >= fromLowerIndexInclusive && c.Index <= toUpperIndexInclusive)
                        .OrderBy(c => c.Index);

                    foreach (var item in items)
                    {
                        subscription.OnNextAsync(item).GetAwaiter().GetResult();
                    }
                }
                return Task.CompletedTask;
            }

            public Task ReadBackwardAsync(string partitionId, long fromUpperIndexInclusive, ISubscription subscription, long toLowerIndexInclusive, int limit, CancellationToken cancellationToken)
            {
                lock (_lock)
                {
                    var items = _chunks
                        .Where(c => c.PartitionId == partitionId && c.Index <= fromUpperIndexInclusive && c.Index >= toLowerIndexInclusive)
                        .OrderByDescending(c => c.Index)
                        .Take(limit);

                    foreach (var item in items)
                    {
                        subscription.OnNextAsync(item).GetAwaiter().GetResult();
                    }
                }
                return Task.CompletedTask;
            }

            public Task<IChunk> ReadSingleBackwardAsync(string partitionId, long fromUpperIndexInclusive, CancellationToken cancellationToken)
            {
                lock (_lock)
                {
                    var chunk = _chunks
                        .Where(c => c.PartitionId == partitionId && c.Index <= fromUpperIndexInclusive)
                        .OrderByDescending(c => c.Index)
                        .FirstOrDefault();
                    return Task.FromResult<IChunk>(chunk);
                }
            }

            public Task ReadAllAsync(long fromPositionInclusive, ISubscription subscription, int limit, CancellationToken cancellationToken)
            {
                lock (_lock)
                {
                    var items = _chunks
                        .Where(c => c.Position >= fromPositionInclusive)
                        .OrderBy(c => c.Position)
                        .Take(limit);

                    foreach (var item in items)
                    {
                        subscription.OnNextAsync(item).GetAwaiter().GetResult();
                    }
                }
                return Task.CompletedTask;
            }

            public Task<long> ReadLastPositionAsync(CancellationToken cancellationToken)
            {
                lock (_lock)
                {
                    return Task.FromResult(_position);
                }
            }

            public Task<IChunk> ReplaceOneAsync(long position, string partitionId, long index, object payload, string operationId, CancellationToken cancellationToken)
            {
                lock (_lock)
                {
                    var chunk = _chunks.FirstOrDefault(c => c.Position == position);
                    if (chunk != null)
                    {
                        chunk.Payload = payload;
                        chunk.OperationId = operationId;
                    }
                    return Task.FromResult<IChunk>(chunk);
                }
            }

            public Task<IChunk> ReadOneAsync(long position, CancellationToken cancellationToken)
            {
                lock (_lock)
                {
                    var chunk = _chunks.FirstOrDefault(c => c.Position == position);
                    return Task.FromResult<IChunk>(chunk);
                }
            }

            public Task DeleteAsync(string partitionId, long fromLowerIndexInclusive, long toUpperIndexInclusive, CancellationToken cancellationToken)
            {
                lock (_lock)
                {
                    _chunks.RemoveAll(c => c.PartitionId == partitionId && c.Index >= fromLowerIndexInclusive && c.Index <= toUpperIndexInclusive);
                }
                return Task.CompletedTask;
            }

            public Task<IChunk> ReadByOperationIdAsync(string partitionId, string operationId, CancellationToken cancellationToken)
            {
                lock (_lock)
                {
                    var chunk = _chunks.FirstOrDefault(c => c.PartitionId == partitionId && c.OperationId == operationId);
                    return Task.FromResult<IChunk>(chunk);
                }
            }

            public Task ReadAllByOperationIdAsync(string operationId, ISubscription subscription, CancellationToken cancellationToken)
            {
                lock (_lock)
                {
                    var items = _chunks.Where(c => c.OperationId == operationId);

                    foreach (var item in items)
                    {
                        subscription.OnNextAsync(item).GetAwaiter().GetResult();
                    }
                }
                return Task.CompletedTask;
            }

            public Task ReadForwardMultiplePartitionsWithRangesAsync(IEnumerable<PartitionReadRequest> partitionRequests, ISubscription subscription, CancellationToken cancellationToken)
            {
                lock (_lock)
                {
                    var items = partitionRequests
                        .SelectMany(request => _chunks
                            .Where(c => c.PartitionId == request.PartitionId &&
                                       c.Index >= request.FromPartitionIndexInclusive &&
                                       c.Index <= request.ToPartitionIndexInclusive))
                        .OrderBy(c => c.Index)
                        .ToList();

                    foreach (var item in items)
                    {
                        subscription.OnNextAsync(item).GetAwaiter().GetResult();
                    }
                }
                return Task.CompletedTask;
            }

            public Task ReadManyBackwardAsync(IEnumerable<PartitionReadRequest> partitionRequests, ISubscription subscription, CancellationToken cancellationToken)
            {
                lock (_lock)
                {
                    var items = partitionRequests
                        .SelectMany(request => _chunks
                            .Where(c => c.PartitionId == request.PartitionId &&
                                       c.Index >= request.FromPartitionIndexInclusive &&
                                       c.Index <= request.ToPartitionIndexInclusive))
                        .OrderByDescending(c => c.Index)
                        .ToList();

                    foreach (var item in items)
                    {
                        subscription.OnNextAsync(item).GetAwaiter().GetResult();
                    }
                }
                return Task.CompletedTask;
            }

            public Task<IReadOnlyDictionary<string, IChunk>> ReadLastChunkForPartitionsAsync(
                IEnumerable<string> partitionIds,
                CancellationToken cancellationToken)
            {
                lock (_lock)
                {
                    var result = new Dictionary<string, IChunk>();
                    foreach (var partitionId in partitionIds.Where(p => !string.IsNullOrWhiteSpace(p)).Distinct())
                    {
                        var lastChunk = _chunks
                            .Where(c => c.PartitionId == partitionId)
                            .OrderByDescending(c => c.Index)
                            .FirstOrDefault();
                        if (lastChunk != null)
                        {
                            result[partitionId] = lastChunk;
                        }
                    }
                    return Task.FromResult<IReadOnlyDictionary<string, IChunk>>(result);
                }
            }

#if NET8_0_OR_GREATER
            public async IAsyncEnumerable<IChunk> ReadForwardMultiplePartitionsWithRangesAsync(
                IEnumerable<PartitionReadRequest> partitionRequests,
                [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
            {
                List<TestChunk> items;
                lock (_lock)
                {
                    items = partitionRequests
                        .SelectMany(request => _chunks
                            .Where(c => c.PartitionId == request.PartitionId &&
                                       c.Index >= request.FromPartitionIndexInclusive &&
                                       c.Index <= request.ToPartitionIndexInclusive))
                        .OrderBy(c => c.Index)
                        .ToList();
                }

                await Task.Delay(0, cancellationToken);
                foreach (var item in items)
                {
                    yield return item;
                }
            }

            public async IAsyncEnumerable<IChunk> ReadForwardMultiplePartitionsAsyncEnumerable(
                IEnumerable<string> partitionIdsList,
                long fromLowerIndexInclusive,
                long toUpperIndexInclusive,
                [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
            {
                var items = new List<TestChunk>();
                lock (_lock)
                {
                    items = _chunks
                        .Where(c => partitionIdsList.Contains(c.PartitionId) && c.Index >= fromLowerIndexInclusive && c.Index <= toUpperIndexInclusive)
                        .OrderBy(c => c.Index)
                        .ToList();
                }

                await Task.Delay(0, cancellationToken);
                foreach (var item in items)
                {
                    yield return item;
                }
            }

            public async IAsyncEnumerable<IChunk> ReadManyBackwardAsync(
                IEnumerable<PartitionReadRequest> partitionRequests,
                [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
            {
                List<TestChunk> items;
                lock (_lock)
                {
                    items = partitionRequests
                        .SelectMany(request => _chunks
                            .Where(c => c.PartitionId == request.PartitionId &&
                                       c.Index >= request.FromPartitionIndexInclusive &&
                                       c.Index <= request.ToPartitionIndexInclusive))
                        .OrderByDescending(c => c.Index)
                        .ToList();
                }

                await Task.Delay(0, cancellationToken);
                foreach (var item in items)
                {
                    yield return item;
                }
            }
#endif

            public IReadOnlyList<IChunk> ReadForward(string partitionId, long fromLowerIndexInclusive, long toUpperIndexInclusive, int limit)
            {
                lock (_lock)
                {
                    return _chunks
                        .Where(c => c.PartitionId == partitionId && c.Index >= fromLowerIndexInclusive && c.Index <= toUpperIndexInclusive)
                        .OrderBy(c => c.Index)
                        .Take(limit)
                        .Cast<IChunk>()
                        .ToList();
                }
            }

            public IReadOnlyList<IChunk> ReadBackward(string partitionId, long fromUpperIndexInclusive, long toLowerIndexInclusive, int limit)
            {
                lock (_lock)
                {
                    return _chunks
                        .Where(c => c.PartitionId == partitionId && c.Index <= fromUpperIndexInclusive && c.Index >= toLowerIndexInclusive)
                        .OrderByDescending(c => c.Index)
                        .Take(limit)
                        .Cast<IChunk>()
                        .ToList();
                }
            }

            public IChunk ReadSingleBackward(string partitionId, long fromUpperIndexInclusive)
            {
                lock (_lock)
                {
                    return _chunks
                        .Where(c => c.PartitionId == partitionId && c.Index <= fromUpperIndexInclusive)
                        .OrderByDescending(c => c.Index)
                        .FirstOrDefault();
                }
            }

            public IChunk ReadByOperationId(string partitionId, string operationId)
            {
                lock (_lock)
                {
                    return _chunks
                        .FirstOrDefault(c => c.PartitionId == partitionId && c.OperationId == operationId);
                }
            }

            private class TestChunk : IChunk
            {
                public long Position { get; set; }
                public string PartitionId { get; set; }
                public long Index { get; set; }
                public object Payload { get; set; }
                public string OperationId { get; set; }
            }
        }
    }
}
