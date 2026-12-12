using System;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using NStore.Core.InMemory;
using NStore.Core.Persistence;
using Xunit;

namespace NStore.Persistence.Mongo.Tests
{
    public partial class mongodb_parallel_extension_batch_insert_performance_tests
    {
        [Theory]
        [InlineData(5, 1, 0, 4, "measured call", 5)]
        [InlineData(4, 2, 3, 4, "warm-up", 6)]
        [InlineData(1, int.MaxValue, 2, 4, "warm-up", 4294967294L)]
        [InlineData(long.MaxValue, 0, 0, 4, "measured call", long.MaxValue)]
        public async Task extension_job_limit_rejects_oversized_calls_before_preparation(
            long measured, int warmup, int batchOverride, int limit, string phase, long requested)
        {
            var scenario = new PerfTestConfiguration { Name = "limit", TotalChunks = measured, BatchSize = 2, Writers = 1 };
            var error = await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
                RunExtensionScenarioAsync(null, scenario, 1, warmup, limit, null, null, null,
                    new ParallelBatchAppendOptions { BatchSize = batchOverride }, CancellationToken.None));

            Assert.Equal(requested, Assert.IsType<long>(error.ActualValue));
            Assert.Contains(phase, error.Message);
        }

        [Theory]
        [InlineData(0)]
        [InlineData(-1)]
        public void extension_job_limit_requires_a_positive_value(int limit)
        {
            var scenario = new PerfTestConfiguration { Name = "limit", TotalChunks = 1, BatchSize = 1 };
            var error = Assert.Throws<ArgumentOutOfRangeException>(() => ValidateJobCounts(scenario, 0, 0, limit));
            Assert.Equal(limit, error.ActualValue);
        }

        [Theory]
        [InlineData(0)]
        [InlineData(1)]
        public async Task extension_job_limit_accepts_boundary_and_excludes_warmup_from_result(int warmup)
        {
            var path = Path.GetTempFileName();
            try
            {
                using var store = new CountingPersistence();
                var scenario = new PerfTestConfiguration { Name = "boundary", TotalChunks = 4, BatchSize = 4, Writers = 1 };
                var result = await RunExtensionScenarioAsync(store, scenario, 1, warmup, 4, null, "in-memory", path,
                    new ParallelBatchAppendOptions { BatchSize = 0, MaxWriters = 1 }, CancellationToken.None);

                // Each phase fits in one provider batch, so splitting the measured call is observable.
                Assert.Equal(1 + warmup, store.AppendCalls);
                Assert.Equal(4 + warmup * 4, await store.ReadLastPositionAsync(CancellationToken.None));
                Assert.Equal(4L, result.TotalChunks);
                Assert.InRange(result.AppendCallElapsedSeconds.Value, double.Epsilon, result.TotalElapsedSeconds);
                Assert.Contains("append_call_throughput_items_per_sec=", File.ReadLines(path).Last());
            }
            finally
            {
                File.Delete(path);
            }
        }

        private sealed class CountingPersistence : InMemoryPersistence, IEnhancedPersistence
        {
            public int AppendCalls { get; private set; }

            Task IEnhancedPersistence.AppendBatchAsync(WriteJob[] jobs, CancellationToken token)
            {
                AppendCalls++;
                return base.AppendBatchAsync(jobs, token);
            }
        }

        [Fact]
        public async Task extension_csv_distinguishes_call_and_end_to_end_rates()
        {
            var path = Path.GetTempFileName();
            try
            {
                var result = new PerfRunResult
                {
                    ScenarioName = "csv", TotalChunks = 120, TotalElapsedSeconds = 6,
                    OverallThroughputItemsPerSecond = 20, AppendCallElapsedSeconds = 2, ScenarioLogFile = "scenario.csv"
                };
                await using (var csv = await PerfCsvWriter.CreateSuiteAsync(path, "in-memory", "test", 2, 1, 0, null))
                {
                    await csv.WriteSuiteResultAsync(result);
                    result.AppendCallElapsedSeconds = null;
                    await csv.WriteSuiteResultAsync(result);
                }

                var lines = File.ReadLines(path).Where(line => !line.StartsWith("#")).ToArray();
                var header = lines[0].Split(',');
                var call = Array.IndexOf(header, "append_call_throughput_items_per_sec");
                var overall = Array.IndexOf(header, "overall_throughput_items_per_sec");
                Assert.Equal("60", lines[1].Split(',')[call]);
                Assert.Equal("20", lines[1].Split(',')[overall]);
                Assert.Equal("", lines[2].Split(',')[call]);
            }
            finally
            {
                File.Delete(path);
            }
        }
    }
}
