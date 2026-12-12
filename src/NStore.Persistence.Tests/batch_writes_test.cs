using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using NStore.Core.Persistence;
using NStore.Tpl;
using Xunit;

#pragma warning disable S101 // Types should be named in camel case
#pragma warning disable IDE1006 // Naming Styles

// ReSharper disable InconsistentNaming
namespace NStore.Persistence.Tests
{
    public class batch_writes_test : BasePersistenceTest
    {
#if NO_BATCHER_SUPPORT
        private const string BatcherSkipReason = "Batch append tests require an IEnhancedPersistence implementation.";
#else
        private const string BatcherSkipReason = null;
#endif

        [Fact(Skip = BatcherSkipReason)]
        public async Task should_add_many()
        {
            var batcher = Batcher;
            Assert.NotNull(batcher);

            var jobs = new[]
            {
                new WriteJob("a", 1, "first", null),
                new WriteJob("a", 2, "second", null),
            };

            await batcher.AppendBatchAsync(jobs, CancellationToken.None).ConfigureAwait(false);

            Assert.InRange(jobs[0].Position, 1, 2);
            Assert.InRange(jobs[1].Position, 1, 2);
        }

        [Fact(Skip = BatcherSkipReason)]
        public async Task should_fail_on_adding_many()
        {
            var batcher = Batcher;
            Assert.NotNull(batcher);

            var jobs = new[]
            {
                new WriteJob("a", 1, "call me maybe", null),
                new WriteJob("a", 1, "call me maybe", null),
                new WriteJob("a", 2, "me too", "fail"),
                new WriteJob("a", 3, "me too", "fail"),
            };

            await batcher.AppendBatchAsync(jobs, CancellationToken.None);

            Assert.All(jobs, job => Assert.Equal(job.Result == WriteJob.WriteResult.Committed, job.Position != 0));

            var firstIndexResults = new[] { jobs[0].Result, jobs[1].Result };

            Assert.Contains(firstIndexResults, result => result == WriteJob.WriteResult.Committed);
            Assert.Contains(firstIndexResults, result => result == WriteJob.WriteResult.DuplicatedIndex);

            var secondIndexResults = new[] { jobs[2].Result, jobs[3].Result };
            Assert.Contains(secondIndexResults, result => result == WriteJob.WriteResult.Committed);
            Assert.Contains(secondIndexResults, result => result == WriteJob.WriteResult.DuplicatedOperation);

            var a1 = await Store.ReadSingleBackwardAsync("a", 1, CancellationToken.None);
            var committedOperation = Assert.Single(jobs, job => job.OperationId == "fail" && job.Result == WriteJob.WriteResult.Committed);
            var a2 = await Store.ReadSingleBackwardAsync("a", committedOperation.Index, CancellationToken.None);

            Assert.NotNull(a1);
            Assert.NotNull(a2);

            Assert.Equal<object>("call me maybe", a1.Payload);
            Assert.Equal<object>("me too", a2.Payload);
        }

        [Fact(Skip = BatcherSkipReason)]
        public async Task async_write_jobs()
        {
            var batcher = Batcher;
            Assert.NotNull(batcher);

            var jobs = new[]
            {
                new AsyncWriteJob("a", 1, "first", null),
                new AsyncWriteJob("a", 1, "fail here", null),
                new AsyncWriteJob("a", 2, "second", "fail"),
                new AsyncWriteJob("a", 3, "fail here too", "fail"),
            };

            var appendTask = batcher.AppendBatchAsync(jobs, CancellationToken.None);

            var timeout = System.TimeSpan.FromSeconds(10);
            await appendTask.WaitAsync(timeout);

            var indexPair = jobs.Take(2);
            var indexWinner = Assert.Single(indexPair, job => job.Result == WriteJob.WriteResult.Committed);
            var duplicateIndex = Assert.Single(indexPair, job => job.Result == WriteJob.WriteResult.DuplicatedIndex);
            Assert.NotNull(await indexWinner.Task.WaitAsync(timeout));
            await Assert.ThrowsAsync<DuplicateStreamIndexException>(() => duplicateIndex.Task.WaitAsync(timeout));

            var operationPair = jobs.Skip(2);
            var operationWinner = Assert.Single(operationPair, job => job.Result == WriteJob.WriteResult.Committed);
            var duplicateOperation = Assert.Single(operationPair, job => job.Result == WriteJob.WriteResult.DuplicatedOperation);
            Assert.NotNull(await operationWinner.Task.WaitAsync(timeout));
            Assert.Null(await duplicateOperation.Task.WaitAsync(timeout));
        }

        [Fact(Skip = BatcherSkipReason)]
        public async Task write_with_batcher()
        {
            using var cts = new CancellationTokenSource(10_000);
            await using var batcher = new PersistenceBatchAppendDecorator(_persistence, _logger, 512, 10);
            //            batcher.Cancel(10_000);

            await batcher.AppendAsync("a", 1, "first", null, cts.Token);
            //            await Assert.ThrowsAsync<DuplicateStreamIndexException>(() => batcher.AppendAsync("a", 1, "fail here"));

            var lastPos = await Store.ReadLastPositionAsync(cancellationToken: cts.Token);

            Assert.Equal(1, lastPos);
        }

        [Fact(Skip = BatcherSkipReason)]
        public async Task should_add_many_with_parallel_batch_extension()
        {
            var batcher = Batcher;
            Assert.NotNull(batcher);

            var jobs = Enumerable.Range(0, 200)
                .Select(i => new WriteJob(
                    partitionId: $"p{i % 5}",
                    index: i / 5 + 1,
                    payload: $"payload-{i}",
                    operationId: $"op-{i}"))
                .ToArray();

            var options = new ParallelBatchAppendOptions
            {
                BatchSize = 17,
                MaxWriters = 4,
            };

            await batcher.AppendBatchAsync(jobs, options, CancellationToken.None).ConfigureAwait(false);

            Assert.All(jobs, job =>
            {
                Assert.Equal(WriteJob.WriteResult.Committed, job.Result);
                Assert.NotEqual(0, job.Position);
            });

            var lastPosition = await Store.ReadLastPositionAsync(CancellationToken.None).ConfigureAwait(false);
            Assert.Equal(jobs.Length, lastPosition);
        }
    }
}
