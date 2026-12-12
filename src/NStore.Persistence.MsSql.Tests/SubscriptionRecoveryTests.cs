using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using NStore.Core.Persistence;
using NStore.Persistence.Tests;
using Xunit;

namespace NStore.Persistence.MsSql.Tests;

public class SubscriptionRecoveryTests : BasePersistenceTest
{
    [Fact]
    public async Task database_open_failure_reaches_the_subscription_and_allows_the_next_poll()
    {
        var options = CreateOptions();
        var originalConnection = options.ConnectionString;
        var unavailable = new Microsoft.Data.SqlClient.SqlConnectionStringBuilder(originalConnection)
        {
            InitialCatalog = "nstore_missing_" + System.Guid.NewGuid().ToString("N")
        };
        options.ConnectionString = unavailable.ConnectionString;
        options.MaxRetryAttempts = 0;
        var persistence = new MsSqlPersistence(options);
        var subscription = new LambdaSubscription(_ => Subscription.Continue);
        var starts = new List<long>();
        var errors = 0;
        subscription.OnStart = position =>
        {
            starts.Add(position);
            return Task.CompletedTask;
        };
        subscription.OnError = (_, __) =>
        {
            errors++;
            return Task.CompletedTask;
        };
        var poller = new PollingClient(persistence, 0, subscription, LoggerFactory);

        var escaped = await Record.ExceptionAsync(() => poller.Poll());
        var reported = subscription.LastError;
        var failed = subscription.Failed;
        var startsOnFailure = starts.ToArray();
        var errorsOnFailure = errors;
        options.ConnectionString = originalConnection;
        var chunk = await Store.AppendAsync("a", 1, "first");
        await poller.Poll();

        Assert.Equal(chunk.Position, poller.Position);
        Assert.Null(escaped);
        Assert.True(failed);
        Assert.IsType<Microsoft.Data.SqlClient.SqlException>(reported);
        Assert.Equal(0, subscription.FailedPosition);
        Assert.Equal(new long[] { 1 }, startsOnFailure);
        Assert.Equal(1, errorsOnFailure);
        Assert.False(subscription.Failed);
        Assert.Same(reported, subscription.LastError);
    }

    [Fact]
    public async Task same_subscription_recovers_when_the_store_becomes_available()
    {
        var delivered = new List<long>();
        var subscription = new LambdaSubscription(chunk =>
        {
            delivered.Add(chunk.Position);
            return Subscription.Continue;
        });
        var poller = new PollingClient(Store, 0, subscription, LoggerFactory);

        var sql = (MsSqlPersistence)_persistence;
        await sql.DestroyAllAsync(CancellationToken.None);
        await poller.Poll();
        Assert.True(subscription.Failed);
        var error = Assert.IsType<Microsoft.Data.SqlClient.SqlException>(subscription.LastError);
        Assert.Equal(208, error.Number); // SQL Server: invalid object name (the fixture's table).
        Assert.Empty(delivered);

        await sql.InitAsync(CancellationToken.None);
        var first = await Store.AppendAsync("a", 1, "first");
        await poller.Poll();

        Assert.Equal(new[] { first.Position }, delivered);
        Assert.False(subscription.Failed);
        Assert.Same(error, subscription.LastError);
    }
}
