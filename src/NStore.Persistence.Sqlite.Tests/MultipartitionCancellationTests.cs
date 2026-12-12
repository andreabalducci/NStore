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
    public class MultipartitionCancellationTests
    {
        public enum ReadKind { Forward, ForwardRanges, BaseForwardRanges, BackwardRanges }

        private static Task Read(SqlitePersistence store, ReadKind kind, ISubscription subscription, CancellationToken token)
        {
            var requests = new[] { new PartitionReadRequest("a", 5, 8), new PartitionReadRequest("b", 3, 10) };
            return kind switch
            {
                ReadKind.Forward => store.ReadForwardMultiplePartitionsAsync(new[] { "a", "b" }, 4, subscription, 12, token),
                ReadKind.ForwardRanges => ((IPersistence)store).ReadForwardMultiplePartitionsWithRangesAsync(requests, subscription, token),
                ReadKind.BaseForwardRanges => ((AbstractSqlPersistence)store).ReadForwardMultiplePartitionsWithRangesAsync(requests, subscription, token),
                ReadKind.BackwardRanges => store.ReadManyBackwardAsync(requests, subscription, token),
                _ => throw new ArgumentOutOfRangeException(nameof(kind))
            };
        }

        [Theory]
        [InlineData(ReadKind.Forward, 4)]
        [InlineData(ReadKind.ForwardRanges, 3)]
        [InlineData(ReadKind.BaseForwardRanges, 3)]
        [InlineData(ReadKind.BackwardRanges, 10)]
        public async Task cancelled_open_starts_then_stops_before_delivery(ReadKind kind, long start)
        {
            using var store = new SqlitePersistence(new SqlitePersistenceOptions(NStoreNullLoggerFactory.Instance)
            {
                ConnectionString = "Data Source=:memory:",
                Serializer = new JsonSqliteSerializer()
            });
            var events = new List<string>();
            Task Record(string value)
            {
                events.Add(value);
                return Task.CompletedTask;
            }
            var subscription = new LambdaSubscription(_ =>
            {
                events.Add("next");
                return Task.FromResult(true);
            })
            {
                OnStart = index => Record($"start {index}"),
                OnStop = index => Record($"stop {index}"),
                OnComplete = index => Record($"complete {index}"),
                OnError = (index, error) => Record($"error {index} {error.Message}")
            };

            await Read(store, kind, subscription, new CancellationToken(true));

            Assert.Equal(new[] { $"start {start}", "stop 0" }, events);
        }

        private sealed class FailingOpenOptions : SqlitePersistenceOptions
        {
            private readonly CancellationTokenSource _source;
            public readonly SqliteException Error = new SqliteException("database is locked", 5);

            public FailingOpenOptions(CancellationTokenSource source) : base(NStoreNullLoggerFactory.Instance)
            {
                _source = source;
                Serializer = new JsonSqliteSerializer();
            }

            public override Task<AbstractSqlContext> GetContextAsync(CancellationToken cancellationToken)
            {
                _source.Cancel();
                return Task.FromException<AbstractSqlContext>(Error);
            }
        }

        [Theory]
        [InlineData(ReadKind.Forward)]
        [InlineData(ReadKind.ForwardRanges)]
        [InlineData(ReadKind.BaseForwardRanges)]
        [InlineData(ReadKind.BackwardRanges)]
        public async Task provider_open_error_propagates_even_when_caller_cancels(ReadKind kind)
        {
            using var source = new CancellationTokenSource();
            var options = new FailingOpenOptions(source);
            using var store = new SqlitePersistence(options);

            var error = await Assert.ThrowsAsync<SqliteException>(() =>
                Read(store, kind, new LambdaSubscription(_ => Task.FromResult(true)), source.Token));

            Assert.Same(options.Error, error);
        }
    }
}
