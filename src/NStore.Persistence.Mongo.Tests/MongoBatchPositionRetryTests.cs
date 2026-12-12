using System;
using System.Threading;
using System.Threading.Tasks;
using NStore.Core.Persistence;
using NStore.Persistence.Mongo;
using NStore.Tpl;
using Xunit;

namespace NStore.Persistence.Tests
{
    public class MongoBatchPositionRetryTests : BasePersistenceTest
    {
        [Fact]
        public async Task Decorator_returns_committed_chunks_after_a_partial_position_conflict()
        {
            // Both stores have initialized their local sequence before the other writer takes position 1.
            var otherWriter = Create(false);
            await otherWriter.AppendAsync("other", 1, "taken", null, CancellationToken.None);

            await using var decorator = new PersistenceBatchAppendDecorator(_persistence, _logger, 2, 60_000);
            var retried = decorator.AppendAsync("retried", 1, "first", null, CancellationToken.None);
            var unaffected = decorator.AppendAsync("unaffected", 1, "second", "op", CancellationToken.None);
            var chunks = await Task.WhenAll(retried, unaffected).WaitAsync(TimeSpan.FromSeconds(15));

            Assert.Equal(3, chunks[0].Position);
            Assert.False(string.IsNullOrEmpty(chunks[0].OperationId));
            Assert.Equal(2, chunks[1].Position);
            var stored = await Store.ReadByOperationIdAsync("retried", chunks[0].OperationId, CancellationToken.None);
            Assert.Equal(chunks[0].Position, stored.Position);
            Assert.Equal("first", stored.Payload);
        }
    }

    public class MongoBatchPositionRetryLimitTests : BasePersistenceTest
    {
        protected internal override MongoPersistenceOptions GetMongoPersistenceOptions()
        {
            var options = base.GetMongoPersistenceOptions();
            options.BatchAppendMaxRetries = 1;
            return options;
        }

        [Fact]
        public async Task Decorator_faults_only_the_conflicting_append_when_retries_are_exhausted()
        {
            var otherWriter = Create(false);
            await otherWriter.AppendAsync("other", 1, "taken", null, CancellationToken.None);

            await using var decorator = new PersistenceBatchAppendDecorator(_persistence, _logger, 2, 60_000);
            var conflicting = decorator.AppendAsync("conflict", 1, "first", null, CancellationToken.None);
            var unaffected = decorator.AppendAsync("unaffected", 1, "second", null, CancellationToken.None);

            var exception = await Assert.ThrowsAsync<BatchRetryLimitExceededException>(
                () => conflicting.WaitAsync(TimeSpan.FromSeconds(15)));
            Assert.Equal(1, exception.FailedJobsCount);
            Assert.Equal(2, (await unaffected.WaitAsync(TimeSpan.FromSeconds(15))).Position);
            Assert.Null(await Store.ReadSingleBackwardAsync("conflict", 1, CancellationToken.None));
        }
    }
}
