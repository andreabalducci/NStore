using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using NStore.Core.Persistence;
using NStore.Core.Snapshots;
using Xunit;

namespace NStore.Persistence.Tests
{
    public class State
    {
        public string Value { get; set; }

        public State()
        {
        }

        public State(State source)
        {
            Value = source.Value;
        }
    }
    
    public class DefaultSnapshotStoreTests : BasePersistenceTest
    {
        private readonly ISnapshotStore _snapshots;

        public DefaultSnapshotStoreTests() : base()
        {
            _snapshots = new DefaultSnapshotStore(Store);
        }

        [Fact]
        public async Task loading_missing_snapshot_should_return_empty()
        {
            var snapshot = await _snapshots.GetAsync("no-one", 1).ConfigureAwait(false);
            Assert.Null(snapshot);
        }

        [Fact]
        public async Task empty_snapshot_is_not_persisted()
        {
            var nullSnapshot = new SnapshotInfo("empty", 0, null, string.Empty);
            await _snapshots.AddAsync("empty", nullSnapshot).ConfigureAwait(false);

            var tape = new Recorder();
            await Store.ReadForwardAsync("empty", 0, tape).ConfigureAwait(false);

            Assert.True(tape.IsEmpty);
        }

        [Fact]
        public async Task snapshot_data_should_be_different_across_write_and_reads()
        {
            var input = new SnapshotInfo("Aggregate_1", 1, new State(), string.Empty);

            await _snapshots.AddAsync("Aggregate_1", input).ConfigureAwait(false);
            var output = await _snapshots.GetAsync("Aggregate_1", Int32.MaxValue).ConfigureAwait(false);

            Assert.NotSame(input.Payload, output.Payload);
        }

        [Fact]
        public async Task batch_with_duplicate_snapshot_should_preserve_original_and_save_new_snapshot()
        {
            var original = new SnapshotInfo("Order-A", 1, new State { Value = "original" }, "v1");
            var duplicate = new SnapshotInfo(original.SourceId, original.SourceVersion, new State { Value = "replacement" }, "v2");
            var fresh = new SnapshotInfo("Order-B", 1, new State { Value = "new" }, "v1");
            await _snapshots.AddAsync(original.SourceId, original);

            await using (var batch = new DefaultSnapshotBatchStore(_snapshots))
            {
                await batch.AddManyAsync(new Dictionary<string, SnapshotInfo>
                {
                    [duplicate.SourceId] = duplicate,
                    [fresh.SourceId] = fresh
                });
            }

            var retained = await _snapshots.GetLastAsync(original.SourceId);
            Assert.NotNull(retained);
            Assert.Equal(original.SourceId, retained.SourceId);
            Assert.Equal(original.SourceVersion, retained.SourceVersion);
            Assert.Equal(original.SchemaVersion, retained.SchemaVersion);
            Assert.Equal("original", Assert.IsType<State>(retained.Payload).Value);

            var saved = await _snapshots.GetLastAsync(fresh.SourceId);
            Assert.NotNull(saved);
            Assert.Equal(fresh.SourceId, saved.SourceId);
            Assert.Equal(fresh.SourceVersion, saved.SourceVersion);
            Assert.Equal(fresh.SchemaVersion, saved.SchemaVersion);
            Assert.Equal("new", Assert.IsType<State>(saved.Payload).Value);
        }

        [Fact]
        public async Task snapshots_can_be_deleted()
        {
            var input = new SnapshotInfo("Aggregate_1", 1, new State(), string.Empty);
            await _snapshots.AddAsync("Aggregate_1", input).ConfigureAwait(false);

            await _snapshots.DeleteAsync("Aggregate_1").ConfigureAwait(false);

            var tape = new Recorder();
            await Store.ReadForwardAsync("Aggregate_1", 0, tape).ConfigureAwait(false);

            Assert.True(tape.IsEmpty);
        }
    }
}
