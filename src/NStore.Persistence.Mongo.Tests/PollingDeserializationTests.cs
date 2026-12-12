using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using MongoDB.Bson;
using MongoDB.Driver;
using MongoDB.Driver.Core.Events;
using NStore.Core.Persistence;
using NStore.Persistence.Tests;
using Xunit;

namespace NStore.Persistence.Mongo.Tests;

public class PollingDeserializationTests : BasePersistenceTest
{
    private sealed class PayloadSerializer : IMongoPayloadSerializer
    {
        public bool RejectReads { get; set; }

        public object Serialize(object payload) => payload;

        public object Deserialize(object payload) =>
            RejectReads ? throw new FormatException("Invalid test payload") : payload;
    }

    private PayloadSerializer _serializer;
    private readonly ConcurrentQueue<int> _findLimits = new();

    protected override IMongoPersistence CreatePersistence(MongoPersistenceOptions options)
    {
        _serializer = new PayloadSerializer();
        options.MongoPayloadSerializer = _serializer;
        options.CursorBatchSize = 2;
        options.CustomizePartitionClientSettings = settings => settings.ClusterConfigurator = cluster =>
            cluster.Subscribe<CommandStartedEvent>(command =>
            {
                if (command.CommandName == "find")
                    _findLimits.Enqueue(command.Command.GetValue("limit", 0).ToInt32());
            });
        return new MongoPersistence<MongoChunk>(options);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task unreadable_chunk_reports_its_global_position(bool invalidBsonPayload, bool pollFromBeginning)
    {
        var previous = await Store.AppendAsync("previous", 1, "ok");
        var unreadable = await Store.AppendAsync("unreadable", 1, "payload");
        Assert.True(unreadable.Position > unreadable.Index);

        if (invalidBsonPayload)
        {
            await SetUnknownPayloadType(unreadable.Position);
        }
        else
        {
            _serializer.RejectReads = true;
        }

        var deliveries = new List<long>();
        var subscription = new LambdaSubscription(chunk =>
        {
            deliveries.Add(chunk.Position);
            return Subscription.Continue;
        });
        var poller = new PollingClient(Store, pollFromBeginning ? 0 : previous.Position, subscription, LoggerFactory);

        _findLimits.Clear();
        await poller.Poll();

        Assert.True(subscription.Failed);
        Assert.IsType<FormatException>(subscription.LastError);
        Assert.Equal(pollFromBeginning ? new[] { previous.Position } : Array.Empty<long>(), deliveries);
        Assert.Equal(previous.Position, poller.Position);
        Assert.Equal(unreadable.Position, subscription.FailedPosition);
        Assert.Equal(invalidBsonPayload ? 2 : 1, _findLimits.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task recovery_after_a_completed_batch_respects_position_limit_and_stop(bool stopBeforeError)
    {
        for (int i = 1; i <= 5; i++)
            await Store.AppendAsync("stream", i, "payload");
        await SetUnknownPayloadType(4);
        var deliveries = new List<long>();
        var subscription = new LambdaSubscription(chunk =>
        {
            deliveries.Add(chunk.Position);
            return stopBeforeError && chunk.Position == 3 ? Subscription.Stop : Subscription.Continue;
        });
        long? stoppedAt = null;
        subscription.OnStop = position =>
        {
            stoppedAt = position;
            return Task.CompletedTask;
        };

        _findLimits.Clear();
        await Store.ReadAllAsync(1, subscription, 4);

        Assert.Equal(new long[] { 1, 2, 3 }, deliveries);
        Assert.Equal(new[] { 4, 2 }, _findLimits.ToArray());
        Assert.Equal(!stopBeforeError, subscription.Failed);
        if (stopBeforeError)
            Assert.Equal(3L, stoppedAt);
        else
        {
            Assert.Null(stoppedAt);
            Assert.Equal(4L, subscription.FailedPosition);
            Assert.IsType<FormatException>(subscription.LastError);
        }
    }

    [Fact]
    public async Task recovery_stops_before_decoding_the_next_document_after_cancellation()
    {
        var first = await Store.AppendAsync("stream", 1, "ok");
        var unreadable = await Store.AppendAsync("stream", 2, "bad");
        await SetUnknownPayloadType(unreadable.Position);
        using var cancellation = new CancellationTokenSource();
        var stops = new List<long>();
        var subscription = new LambdaSubscription(_ =>
        {
            cancellation.Cancel();
            return Subscription.Continue;
        })
        {
            OnStop = position => { stops.Add(position); return Task.CompletedTask; }
        };

        _findLimits.Clear();
        await Store.ReadAllAsync(first.Position, subscription, 2, cancellation.Token);

        Assert.Equal(2, _findLimits.Count);
        Assert.Null(subscription.LastError);
        Assert.Equal(first.Position, Assert.Single(stops));
    }

    [Fact]
    public async Task consumer_format_error_does_not_retry_the_query()
    {
        var chunk = await Store.AppendAsync("stream", 1, "payload");
        var failure = new FormatException("Consumer rejected payload");
        var subscription = new LambdaSubscription(_ => throw failure);
        _findLimits.Clear();

        await Store.ReadAllAsync(chunk.Position, subscription, 1);

        Assert.Single(_findLimits);
        Assert.Same(failure, subscription.LastError);
        Assert.Equal(chunk.Position, subscription.FailedPosition);
    }

    private async Task SetUnknownPayloadType(long position)
    {
        var chunks = GetCollection<MongoChunk>();
        var documents = chunks.Database.GetCollection<BsonDocument>(chunks.CollectionNamespace.CollectionName);
        var result = await documents.UpdateOneAsync(
            Builders<BsonDocument>.Filter.Eq("_id", position),
            Builders<BsonDocument>.Update.Set("Payload", new BsonDocument("_t", "UnknownTestPayloadType")));
        Assert.Equal(1L, result.ModifiedCount);
    }
}
