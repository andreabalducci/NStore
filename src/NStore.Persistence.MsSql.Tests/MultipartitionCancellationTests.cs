using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using NStore.BaseSqlPersistence;
using NStore.Core.Logging;
using NStore.Core.Persistence;
using Xunit;

namespace NStore.Persistence.MsSql.Tests;

public class MultipartitionCancellationTests
{
    private sealed class CancelDuringOpenOptions : MsSqlPersistenceOptions
    {
        private readonly CancellationTokenSource _source;

        public CancelDuringOpenOptions(CancellationTokenSource source) : base(NStoreNullLoggerFactory.Instance)
        {
            _source = source;
            Serializer = new JsonMsSqlSerializer();
        }

        public override Task<AbstractSqlContext> GetContextAsync(CancellationToken cancellationToken)
        {
            _source.Cancel();
            return Task.FromCanceled<AbstractSqlContext>(cancellationToken);
        }
    }

    [Fact]
    public async Task forward_ranges_cancelled_during_open_start_then_stop()
    {
        using var source = new CancellationTokenSource();
        IPersistence store = new MsSqlPersistence(new CancelDuringOpenOptions(source));
        var events = new List<string>();
        Task Record(string value)
        {
            events.Add(value);
            return Task.CompletedTask;
        }
        var subscription = new LambdaSubscription(_ =>
        {
            events.Add("next");
            return Subscription.Continue;
        })
        {
            OnStart = index => Record($"start {index}"),
            OnStop = index => Record($"stop {index}"),
            OnComplete = index => Record($"complete {index}"),
            OnError = (index, error) => Record($"error {index} {error.Message}")
        };

        await store.ReadForwardMultiplePartitionsWithRangesAsync(
            new[] { new PartitionReadRequest("a", 5, 8), new PartitionReadRequest("b", 3, 10) },
            subscription, source.Token);

        Assert.Equal(new[] { "start 3", "stop 0" }, events);
    }
}
