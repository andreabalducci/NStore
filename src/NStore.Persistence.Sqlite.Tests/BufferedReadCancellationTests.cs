using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;
using NStore.BaseSqlPersistence;
using NStore.Core.Logging;
using NStore.Core.Persistence;
using Xunit;

namespace NStore.Persistence.Sqlite.Tests
{
    public class BufferedReadCancellationTests
    {
        private sealed class CountingOptions : SqlitePersistenceOptions
        {
            public int OpenCount { get; private set; }

            public CountingOptions() : base(NStoreNullLoggerFactory.Instance)
            {
                ConnectionString = $"Data Source={Guid.NewGuid():N};Mode=Memory;Cache=Shared;Pooling=False";
                Serializer = new JsonSqliteSerializer();
            }

            public override Task<AbstractSqlContext> GetContextAsync(CancellationToken cancellationToken)
            {
                OpenCount++;
                return base.GetContextAsync(cancellationToken);
            }
        }

        [Theory]
        [InlineData(2, true)]
        [InlineData(1, true)]
        [InlineData(2, false)]
        public async Task cancelling_after_acknowledgement_stops_at_that_chunk(int limit, bool hasAnotherChunk)
        {
            var options = new CountingOptions();
            using var keepAlive = new SqliteConnection(options.ConnectionString);
            await keepAlive.OpenAsync();
            using var store = new SqlitePersistence(options);
            await store.InitAsync(CancellationToken.None);
            await store.AppendAsync("a", 1, "before range");
            var first = await store.AppendAsync("a", 2, "first in range");
            if (hasAnotherChunk)
                await store.AppendAsync("a", 3, "next in buffer");

            using var cancellation = new CancellationTokenSource();
            var events = new List<string>();
            Task Record(string value)
            {
                events.Add(value);
                return Task.CompletedTask;
            }
            var subscription = new LambdaSubscription(chunk =>
            {
                events.Add($"next {chunk.Position}");
                cancellation.Cancel();
                return Task.FromResult(true);
            })
            {
                OnStart = p => Record($"start {p}"),
                OnStop = p => Record($"stop {p}"),
                OnComplete = p => Record($"complete {p}"),
                OnError = (p, ex) => Record($"error {p} {ex.Message}")
            };

            var opensBeforeRead = options.OpenCount;
            await store.ReadAllAsync(first.Position, subscription, limit, cancellation.Token);

            Assert.Equal(opensBeforeRead + 1, options.OpenCount);
            Assert.Equal(new[] { $"start {first.Position}", $"next {first.Position}", $"stop {first.Position}" }, events);
        }
    }
}
