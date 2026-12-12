using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using NStore.Core.Persistence;
using Xunit;

namespace NStore.Persistence.Tests;

public class MongoProcessConcurrencyTests : BasePersistenceTest
{
    public MongoProcessConcurrencyTests() : base(autoCreateStore: false) { }

    [Fact]
    public async Task Concurrent_processes_appending_at_the_same_index_persist_only_the_winner()
    {
        var scope = Guid.NewGuid().ToString("N");
        var connectionString = GetMongoPersistenceOptions().PartitionsConnectionString;
        var reader = ConcurrentWriter.OpenStore(connectionString, scope);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var writers = new List<Process>();
        try
        {
            await reader.InitAsync(timeout.Token);
            for (int i = 0; i < 2; i++)
            {
                var start = new ProcessStartInfo(Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") ?? "dotnet")
                {
                    UseShellExecute = false,
                    RedirectStandardInput = true,
                    RedirectStandardOutput = true,
                    ArgumentList = { typeof(ConcurrentWriter).Assembly.Location, scope, $"payload-{i}", $"operation-{i}" }
                };
                start.Environment["NSTORE_MONGODB"] = connectionString;
                writers.Add(Process.Start(start));
            }

            foreach (var writer in writers)
                Assert.Equal("ready", await writer.StandardOutput.ReadLineAsync(timeout.Token));

            foreach (var writer in writers)
                await writer.StandardInput.WriteLineAsync("append");

            await Task.WhenAll(writers[0].WaitForExitAsync(timeout.Token), writers[1].WaitForExitAsync(timeout.Token));
            int winner = writers.FindIndex(writer => writer.ExitCode == 0);
            Assert.InRange(winner, 0, 1);
            Assert.Equal(ConcurrentWriter.DuplicateIndex, writers[1 - winner].ExitCode);

            var events = new Recorder();
            await reader.ReadForwardAsync(ConcurrentWriter.StreamId, 0, events, long.MaxValue, int.MaxValue, timeout.Token);
            var chunk = Assert.Single(events.Chunks);
            Assert.Equal(ConcurrentWriter.Index, chunk.Index);
            Assert.Equal($"payload-{winner}", chunk.Payload);
            Assert.Equal($"operation-{winner}", chunk.OperationId);
        }
        finally
        {
            try
            {
                await Task.WhenAll(writers.ConvertAll(StopWriterAsync));
            }
            finally
            {
                using var cleanup = new CancellationTokenSource(TimeSpan.FromSeconds(10));
                await reader.DropAsync(cleanup.Token);
            }
        }
    }

    private static async Task StopWriterAsync(Process writer)
    {
        using (writer)
        {
            if (!writer.HasExited)
            {
                writer.Kill(entireProcessTree: true);
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
                await writer.WaitForExitAsync(timeout.Token);
            }
        }
    }
}
