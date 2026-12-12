using System;
using System.Threading.Tasks;
using NStore.Core.Persistence;

namespace NStore.Tpl
{
    public class AsyncWriteJob : WriteJob
    {
        private readonly TaskCompletionSource<IChunk> _completionSource =
            new TaskCompletionSource<IChunk>(TaskCreationOptions.RunContinuationsAsynchronously);

        private readonly bool _batchOwnsCompletion;

        public Task<IChunk> Task => _completionSource.Task;

        public AsyncWriteJob(string partitionId, long index, object payload, string operationId) :
            this(partitionId, index, payload, operationId, batchOwnsCompletion: false)
        {
        }

        internal AsyncWriteJob(string partitionId, long index, object payload, string operationId, bool batchOwnsCompletion) :
            base(partitionId, index, payload, operationId)
        {
            _batchOwnsCompletion = batchOwnsCompletion;
        }

        public override void Succeeded()
        {
            base.Succeeded();
            _completionSource.TrySetResult(Chunk);
        }

        public override void Failed(WriteResult result)
        {
            base.Failed(result);
            switch (result)
            {
                case WriteResult.None:
                case WriteResult.DuplicatedPosition:
                    // Only the decorator can settle an unresolved job when the batch ends.
                    if (!_batchOwnsCompletion)
                    {
                        _completionSource.TrySetResult(null);
                    }
                    break;
                case WriteResult.DuplicatedOperation:
                    _completionSource.TrySetResult(null);
                    break;
                case WriteResult.DuplicatedIndex:
                    _completionSource.TrySetException(new DuplicateStreamIndexException(PartitionId, Index));
                    break;
                default:
                    _completionSource.TrySetException(new InvalidOperationException(
                        $"Batch write failed for partition '{PartitionId}' at index {Index}."));
                    break;
            }
        }

        internal void Fault(Exception exception)
        {
            base.Failed(WriteResult.Failed);
            _completionSource.TrySetException(exception);
        }
    }
}
