using System;
using System.Threading;
using System.Threading.Tasks;
using NStore.Core.Persistence;
using NStore.Persistence.Mongo;

namespace NStore.Persistence.Tests;

public static class ConcurrentWriter
{
    public const int DuplicateIndex = 2;
    public const string StreamId = "shared-stream";
    public const int Index = 1;

    public static MongoPersistence OpenStore(string connectionString, string scope)
    {
        return new MongoPersistence(new MongoPersistenceOptions
        {
            PartitionsConnectionString = connectionString,
            PartitionsCollectionName = "chunks_" + scope,
            SequenceCollectionName = "seq_" + scope
        });
    }

    private static async Task<int> Main(string[] args)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var store = OpenStore(Environment.GetEnvironmentVariable("NSTORE_MONGODB"), args[0]);
        await store.InitAsync(timeout.Token);
        Console.WriteLine("ready");
        if (await Console.In.ReadLineAsync(timeout.Token) != "append")
            throw new InvalidOperationException("The parent did not release the writer.");

        try
        {
            await store.AppendAsync(StreamId, Index, args[1], args[2], timeout.Token);
            return 0;
        }
        catch (DuplicateStreamIndexException ex) when (ex.StreamId == StreamId && ex.StreamIndex == Index)
        {
            return DuplicateIndex;
        }
    }
}
