using NStore.Core.Logging;
using NStore.Core.Persistence;
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Tasks.Dataflow;

namespace NStore.Tpl
{
    /// <summary>
    /// Decorator that batches write operations for improved performance.
    /// Prefer asynchronous disposal (<c>await using</c> / <see cref="DisposeAsync"/>).
    /// To bound only the caller's wait, use <see cref="ShutdownAsync(CancellationToken)"/>.
    /// </summary>
    public class PersistenceBatchAppendDecorator : IPersistence, IDisposable, IAsyncDisposable
    {
        private readonly IPersistence _persistence;
        private readonly INStoreLogger _nStoreLogger;
        private readonly BatchBlock<AsyncWriteJob> _batch;
        private readonly ActionBlock<AsyncWriteJob[]> _processor;
        private readonly CancellationTokenSource _flushCancellation;
        private readonly Task _flushTask;
        private readonly object _shutdownLock = new object();
        private Task _shutdownTask;

        public PersistenceBatchAppendDecorator(
            IPersistence persistence,
            INStoreLogger nStoreLogger,
            int batchSize,
            int flushTimeout)
        {
            if (flushTimeout != Timeout.Infinite && flushTimeout <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(flushTimeout));
            }

            _flushCancellation = new CancellationTokenSource();
            var batcher = (IEnhancedPersistence)persistence;
            _batch = new BatchBlock<AsyncWriteJob>(batchSize);
            _flushTask = FlushPeriodicallyAsync(flushTimeout, _flushCancellation.Token);

            _processor = new ActionBlock<AsyncWriteJob[]>
            (
                async queue =>
                {
                    Exception failure = null;
                    try
                    {
                        await batcher.AppendBatchAsync(queue, CancellationToken.None).ConfigureAwait(false);
                    }
                    catch (Exception exception)
                    {
                        failure = exception;
                    }

                    foreach (var job in queue)
                    {
                        if (!job.Task.IsCompleted)
                        {
                            job.Fault(failure ?? new InvalidOperationException(
                                "Batch append completed without a terminal result for this job."));
                        }
                    }

                    if (failure != null)
                    {
                        _nStoreLogger?.LogError("Batch append failed: {0}", failure);
                    }
                },
                new ExecutionDataflowBlockOptions()
                {
                    MaxDegreeOfParallelism = Environment.ProcessorCount,
                    BoundedCapacity = 1024
                }
            );

            _batch.LinkTo(_processor, new DataflowLinkOptions()
            {
                PropagateCompletion = true,
            });

            _persistence = persistence;
            _nStoreLogger = nStoreLogger;
        }

        private async Task FlushPeriodicallyAsync(int flushTimeout, CancellationToken cancellationToken)
        {
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    await Task.Delay(flushTimeout, cancellationToken).ConfigureAwait(false);
                    _batch.TriggerBatch();
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
        }

        public bool SupportsFillers => _persistence.SupportsFillers;

        public Task ReadForwardAsync(string partitionId, long fromLowerIndexInclusive, ISubscription subscription,
            long toUpperIndexInclusive, int limit, CancellationToken cancellationToken)
        {
            return _persistence.ReadForwardAsync(partitionId, fromLowerIndexInclusive, subscription,
                toUpperIndexInclusive, limit, cancellationToken);
        }

        public Task ReadForwardMultiplePartitionsAsync(
            IEnumerable<string> partitionIdsList,
            long fromLowerIndexInclusive,
            ISubscription subscription,
            long toUpperIndexInclusive,
            CancellationToken cancellationToken)
        {
            return _persistence.ReadForwardMultiplePartitionsAsync(
                partitionIdsList,
                fromLowerIndexInclusive,
                subscription,
                toUpperIndexInclusive,
                cancellationToken);
        }

        public Task ReadForwardMultiplePartitionsWithRangesAsync(
            IEnumerable<PartitionReadRequest> partitionRequests,
            ISubscription subscription,
            CancellationToken cancellationToken)
        {
            return _persistence.ReadForwardMultiplePartitionsWithRangesAsync(partitionRequests, subscription, cancellationToken);
        }

#if NET8_0_OR_GREATER
        public IAsyncEnumerable<IChunk> ReadForwardMultiplePartitionsAsyncEnumerable(
            IEnumerable<string> partitionIdsList,
            long fromLowerIndexInclusive,
            long toUpperIndexInclusive,
            CancellationToken cancellationToken)
        {
            return _persistence.ReadForwardMultiplePartitionsAsyncEnumerable(
                partitionIdsList,
                fromLowerIndexInclusive,
                toUpperIndexInclusive,
                cancellationToken);
        }


        public IAsyncEnumerable<IChunk> ReadForwardMultiplePartitionsWithRangesAsync(
            IEnumerable<PartitionReadRequest> partitionRequests,
            CancellationToken cancellationToken = default)
        {
            return _persistence.ReadForwardMultiplePartitionsWithRangesAsync(partitionRequests, cancellationToken);
        }
#endif

        public Task ReadManyBackwardAsync(
            IEnumerable<PartitionReadRequest> partitionRequests,
            ISubscription subscription,
            CancellationToken cancellationToken)
        {
            return _persistence.ReadManyBackwardAsync(partitionRequests, subscription, cancellationToken);
        }

#if NET8_0_OR_GREATER
        public IAsyncEnumerable<IChunk> ReadManyBackwardAsync(
            IEnumerable<PartitionReadRequest> partitionRequests,
            CancellationToken cancellationToken = default)
        {
            return _persistence.ReadManyBackwardAsync(partitionRequests, cancellationToken);
        }
#endif

        public Task<IReadOnlyDictionary<string, IChunk>> ReadLastChunkForPartitionsAsync(
            IEnumerable<string> partitionIds,
            CancellationToken cancellationToken)
        {
            return _persistence.ReadLastChunkForPartitionsAsync(partitionIds, cancellationToken);
        }

        public Task ReadBackwardAsync(string partitionId, long fromUpperIndexInclusive, ISubscription subscription,
            long toLowerIndexInclusive, int limit, CancellationToken cancellationToken)
        {
            return _persistence.ReadBackwardAsync(partitionId, fromUpperIndexInclusive, subscription,
                toLowerIndexInclusive, limit, cancellationToken);
        }

        public Task<IChunk> ReadSingleBackwardAsync(string partitionId, long fromUpperIndexInclusive,
            CancellationToken cancellationToken)
        {
            return _persistence.ReadSingleBackwardAsync(partitionId, fromUpperIndexInclusive, cancellationToken);
        }

        public Task ReadAllAsync(long fromPositionInclusive, ISubscription subscription, int limit,
            CancellationToken cancellationToken)
        {
            return _persistence.ReadAllAsync(fromPositionInclusive, subscription, limit, cancellationToken);
        }

        public Task<long> ReadLastPositionAsync(CancellationToken cancellationToken)
        {
            return _persistence.ReadLastPositionAsync(cancellationToken);
        }

        public async Task<IChunk> AppendAsync(string partitionId, long index, object payload, string operationId,
            CancellationToken cancellationToken)
        {
            if (index < 0)
            {
                throw new InvalidStreamIndexException(partitionId, index);
            }

            var job = new AsyncWriteJob(partitionId, index, payload, operationId, batchOwnsCompletion: true);

            if (!await _batch.SendAsync(job, cancellationToken).ConfigureAwait(false))
            {
                throw new ObjectDisposedException(nameof(PersistenceBatchAppendDecorator),
                    "Batch append pipeline is no longer accepting writes.");
            }

            return await job.Task.ConfigureAwait(false);
        }

        public Task<IChunk> ReplaceOneAsync(long position, string partitionId, long index, object payload,
            string operationId,
            CancellationToken cancellationToken)
        {
            return _persistence.ReplaceOneAsync(position, partitionId, index, payload, operationId, cancellationToken);
        }

        public Task<IChunk> ReadOneAsync(long position, CancellationToken cancellationToken)
        {
            return _persistence.ReadOneAsync(position, cancellationToken);
        }

        public Task DeleteAsync(string partitionId, long fromLowerIndexInclusive, long toUpperIndexInclusive,
            CancellationToken cancellationToken)
        {
            return _persistence.DeleteAsync(partitionId, fromLowerIndexInclusive, toUpperIndexInclusive,
                cancellationToken);
        }

        public Task<IChunk> ReadByOperationIdAsync(string partitionId, string operationId, CancellationToken cancellationToken)
        {
            return _persistence.ReadByOperationIdAsync(partitionId, operationId, cancellationToken);
        }

        public Task ReadAllByOperationIdAsync(string operationId, ISubscription subscription, CancellationToken cancellationToken)
        {
            return _persistence.ReadAllByOperationIdAsync(operationId, subscription, cancellationToken);
        }

        /// <summary>
        /// Gracefully shuts down the batching pipeline by completing the batch queue
        /// and waiting for all accepted writes to drain. Concurrent and subsequent calls
        /// await the same shared shutdown operation.
        /// If the wait is cancelled, a subsequent <see cref="Dispose()"/> or
        /// <see cref="DisposeAsync"/> still waits for the drain to finish.
        /// </summary>
        /// <param name="cancellationToken">
        /// Cancellation token that ends only the caller's wait; the shared shutdown continues
        /// draining accepted writes in the background.
        /// </param>
        /// <returns>A task representing the async shutdown operation.</returns>
        public Task ShutdownAsync(CancellationToken cancellationToken = default)
        {
            Task shutdown;
            lock (_shutdownLock)
            {
                shutdown = _shutdownTask ?? (_shutdownTask = ShutdownCoreAsync());
            }

            if (!cancellationToken.CanBeCanceled || shutdown.IsCompleted)
            {
                return shutdown;
            }

#if NET8_0_OR_GREATER
            return shutdown.WaitAsync(cancellationToken);
#else
            return WaitForShutdownAsync(shutdown, cancellationToken);
#endif
        }

#if !NET8_0_OR_GREATER
        private static async Task WaitForShutdownAsync(Task shutdown, CancellationToken cancellationToken)
        {
            var cancelled = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            using (cancellationToken.Register(() => cancelled.TrySetCanceled(cancellationToken)))
            {
                var completed = await Task.WhenAny(shutdown, cancelled.Task).ConfigureAwait(false);
                await completed.ConfigureAwait(false);
            }
        }

#endif

        private async Task ShutdownCoreAsync()
        {
            _batch.Complete();
            using (_flushCancellation)
            {
                try
                {
                    await _processor.Completion.ConfigureAwait(false);
                }
                finally
                {
                    _flushCancellation.Cancel();
                    await _flushTask.ConfigureAwait(false);
                }
            }
        }

        /// <summary>
        /// Synchronously waits for all accepted writes to drain and propagates any shutdown errors.
        /// Unlike earlier versions that gave up after a 5-second timeout, a stalled provider can
        /// block disposal indefinitely, and on threads with a <see cref="SynchronizationContext"/>,
        /// an underlying provider that does not use <c>ConfigureAwait(false)</c> may deadlock.
        /// Prefer <see cref="DisposeAsync"/> (<c>await using</c>). Cancelling a previous
        /// <see cref="ShutdownAsync(CancellationToken)"/> wait does not limit this method's wait.
        /// </summary>
        public void Dispose()
        {
            Dispose(true);
            GC.SuppressFinalize(this);
        }

        /// <summary>
        /// Asynchronously disposes the resources, ensuring all pending operations complete gracefully.
        /// </summary>
        public async ValueTask DisposeAsync()
        {
            await DisposeAsyncCore().ConfigureAwait(false);
            Dispose(false); // Don't dispose managed resources again
            GC.SuppressFinalize(this);
        }

        /// <summary>
        /// Performs the async disposal work.
        /// </summary>
        protected virtual async ValueTask DisposeAsyncCore()
        {
            await ShutdownAsync(CancellationToken.None).ConfigureAwait(false);
        }

        /// <summary>
        /// Disposes managed resources synchronously.
        /// </summary>
        /// <param name="disposing">True if called from Dispose(), false if called from finalizer.</param>
        protected virtual void Dispose(bool disposing)
        {
            if (disposing)
            {
                ShutdownAsync(CancellationToken.None).GetAwaiter().GetResult();
            }
        }

        public IReadOnlyList<IChunk> ReadForward(string partitionId, long fromLowerIndexInclusive, long toUpperIndexInclusive, int limit)
        {
            return _persistence.ReadForward(partitionId, fromLowerIndexInclusive, toUpperIndexInclusive, limit);
        }

        public IReadOnlyList<IChunk> ReadBackward(string partitionId, long fromUpperIndexInclusive, long toLowerIndexInclusive, int limit)
        {
            return _persistence.ReadBackward(partitionId, fromUpperIndexInclusive, toLowerIndexInclusive, limit);
        }

        public IChunk ReadSingleBackward(string partitionId, long fromUpperIndexInclusive)
        {
            return _persistence.ReadSingleBackward(partitionId, fromUpperIndexInclusive);
        }

        public IChunk ReadByOperationId(string partitionId, string operationId)
        {
            return _persistence.ReadByOperationId(partitionId, operationId);
        }
    }
}
