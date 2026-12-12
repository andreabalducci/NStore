using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using NStore.Core.Persistence;

namespace NStore.Core.InMemory
{
    internal class InMemoryPartition : IDisposable
    {
        private readonly ReaderWriterLockSlim _lockSlim = new ReaderWriterLockSlim();
        private bool _disposed;

        public InMemoryPartition(string partitionId, INetworkSimulator networkSimulator, Func<MemoryChunk, MemoryChunk> clone)
        {
            this.Id = partitionId;
            _networkSimulator = networkSimulator;
            Clone = clone;
        }

        private Func<MemoryChunk, MemoryChunk> Clone { get; }
        public string Id { get; set; }
        private IEnumerable<MemoryChunk> Chunks => _sortedChunks.Values;

        private readonly SortedDictionary<long, MemoryChunk> _sortedChunks =
            new SortedDictionary<long, MemoryChunk>();

        private readonly IDictionary<string, MemoryChunk> _operations = new Dictionary<string, MemoryChunk>();
        private readonly INetworkSimulator _networkSimulator;

        public async Task ReadForward(
            long fromLowerIndexInclusive,
            ISubscription subscription,
            long toUpperIndexInclusive,
            int limit,
            CancellationToken cancellationToken)
        {
            if (limit <= 0)
            {
                await CompleteEmptyReadAsync(fromLowerIndexInclusive, subscription, cancellationToken).ConfigureAwait(false);
                return;
            }

            MemoryChunk[] result;
            _lockSlim.EnterReadLock();
            try
            {
                result = Chunks
                    .Where(x => x.Index >= fromLowerIndexInclusive && x.Index <= toUpperIndexInclusive)
                    .Take(limit)
                    .ToArray();
            }
            finally
            {
                _lockSlim.ExitReadLock();
            }
            await PushToSubscriber(fromLowerIndexInclusive, subscription, result, cancellationToken).ConfigureAwait(false);
        }
        
        public Task ReadBackward(
            long fromUpperIndexInclusive,
            ISubscription subscription,
            long toLowerIndexInclusive,
            int limit,
            CancellationToken cancellationToken
        )
        {
            if (limit <= 0)
            {
                return CompleteEmptyReadAsync(fromUpperIndexInclusive, subscription, cancellationToken);
            }

            MemoryChunk[] result;
            _lockSlim.EnterReadLock();
            try
            {
                result = Chunks.Reverse()
                    .Where(x => x.Index <= fromUpperIndexInclusive && x.Index >= toLowerIndexInclusive)
                    .Take(limit)
                    .ToArray();
            }
            finally
            {
                _lockSlim.ExitReadLock();
            }

            return PushToSubscriber(fromUpperIndexInclusive, subscription, result, cancellationToken);
        }

        public Task<IChunk> Peek(long maxValue, CancellationToken cancellationToken)
        {
            MemoryChunk chunk;
            _lockSlim.EnterReadLock();
            try
            {
                chunk = Chunks.Reverse()
                    .Where(x => x.Index <= maxValue)
                    .Take(1)
                    .SingleOrDefault();
            }
            finally
            {
                _lockSlim.ExitReadLock();
            }

            return Task.FromResult((IChunk)Clone(chunk));
        }

        public MemoryChunk GetLastChunk()
        {
            _lockSlim.EnterReadLock();
            try
            {
                return _sortedChunks.Count > 0 ? _sortedChunks.Values.Last() : null;
            }
            finally
            {
                _lockSlim.ExitReadLock();
            }
        }

        internal Task CompleteEmptyReadAsync(long start, ISubscription subscription, CancellationToken cancellationToken)
        {
            return PushToSubscriber(start, subscription, Array.Empty<MemoryChunk>(), cancellationToken);
        }

        private async Task PushToSubscriber(
            long start,
            ISubscription subscription,
            IEnumerable<MemoryChunk> chunks,
            CancellationToken cancellationToken)
        {
            long attemptedIndex = 0;
            long acknowledgedIndex = 0;

            await subscription.OnStartAsync(start).ConfigureAwait(false);

            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                foreach (var chunk in chunks)
                {
                    attemptedIndex = chunk.Index;
                    await _networkSimulator.WaitFast().ConfigureAwait(false);
                    cancellationToken.ThrowIfCancellationRequested();

                    var shouldContinue = await subscription.OnNextAsync(Clone(chunk)).ConfigureAwait(false);
                    acknowledgedIndex = attemptedIndex;
                    if (!shouldContinue)
                    {
                        await subscription.StoppedAsync(acknowledgedIndex).ConfigureAwait(false);
                        return;
                    }
                    cancellationToken.ThrowIfCancellationRequested();
                }

                await subscription.CompletedAsync(acknowledgedIndex).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                await subscription.StoppedAsync(acknowledgedIndex).ConfigureAwait(false);
                return;
            }
            catch (Exception e)
            {
                await subscription.OnErrorAsync(attemptedIndex, e).ConfigureAwait(false);
                return;
            }
        }

        public Boolean Write(MemoryChunk chunk)
        {
            _lockSlim.EnterWriteLock();
            try
            {
                if (_operations.ContainsKey(chunk.OperationId))
                    return false;

                if (_sortedChunks.ContainsKey(chunk.Index))
                {
                    throw new DuplicateStreamIndexException(this.Id, chunk.Index);
                }

                _operations.Add(chunk.OperationId, chunk);
                _sortedChunks.Add(chunk.Index, chunk);
            }
            finally
            {
                _lockSlim.ExitWriteLock();
            }
            return true;
        }

        public MemoryChunk[] Delete(long fromIndex, long toIndex)
        {
            _lockSlim.EnterWriteLock();
            try
            {
                var toDelete = Chunks.Where(x => x.Index >= fromIndex && x.Index <= toIndex).ToArray();
                foreach (var chunk in toDelete)
                {
                    this._sortedChunks.Remove(chunk.Index);
                    this._operations.Remove(chunk.OperationId);
                }
                return toDelete;
            }
            finally
            {
                _lockSlim.ExitWriteLock();
            }
        }

        public IReadOnlyList<IChunk> ReadForwardSync(
            long fromLowerIndexInclusive,
            long toUpperIndexInclusive,
            int limit,
            Func<MemoryChunk, MemoryChunk> clone)
        {
            _lockSlim.EnterReadLock();
            try
            {
                return Chunks
                    .Where(x => x.Index >= fromLowerIndexInclusive && x.Index <= toUpperIndexInclusive)
                    .Take(limit)
                    .Select(x => (IChunk)clone(x))
                    .ToList();
            }
            finally
            {
                _lockSlim.ExitReadLock();
            }
        }

        public IReadOnlyList<IChunk> ReadBackwardSync(
            long fromUpperIndexInclusive,
            long toLowerIndexInclusive,
            int limit,
            Func<MemoryChunk, MemoryChunk> clone)
        {
            _lockSlim.EnterReadLock();
            try
            {
                return Chunks.Reverse()
                    .Where(x => x.Index <= fromUpperIndexInclusive && x.Index >= toLowerIndexInclusive)
                    .Take(limit)
                    .Select(x => (IChunk)clone(x))
                    .ToList();
            }
            finally
            {
                _lockSlim.ExitReadLock();
            }
        }

        public IChunk PeekSync(long maxValue, Func<MemoryChunk, MemoryChunk> clone)
        {
            _lockSlim.EnterReadLock();
            try
            {
                var chunk = Chunks.Reverse()
                    .Where(x => x.Index <= maxValue)
                    .Take(1)
                    .SingleOrDefault();
                return clone(chunk);
            }
            finally
            {
                _lockSlim.ExitReadLock();
            }
        }

        public IChunk GetByOperationIdSync(string operationId, Func<MemoryChunk, MemoryChunk> clone)
        {
            _lockSlim.EnterReadLock();
            try
            {
                _operations.TryGetValue(operationId, out MemoryChunk chunk);
                return clone(chunk);
            }
            finally
            {
                _lockSlim.ExitReadLock();
            }
        }

        public Task<IChunk> GetByOperationId(string operationId)
        {
            MemoryChunk chunk;
            _lockSlim.EnterReadLock();
            try
            {
                _operations.TryGetValue(operationId, out chunk);
            }
            finally
            {
                _lockSlim.ExitReadLock();
            }

            return Task.FromResult((IChunk)Clone(chunk));
        }

        protected virtual void Dispose(bool disposing)
        {
            if (_disposed) return;

            if (disposing)
            {
                _lockSlim?.Dispose();
            }

            _disposed = true;
        }

        public void Dispose()
        {
            Dispose(true);
            GC.SuppressFinalize(this);
        }
    }
}
