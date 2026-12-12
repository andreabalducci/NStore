using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;
using NStore.Core.Logging;
using NStore.Core.Persistence;
using NStore.Tpl;
using Xunit;

namespace NStore.Persistence.Sqlite.Tests
{
    public sealed class SqlitePersistenceBatchErrorTests : IDisposable
    {
        private sealed class TestPayload
        {
            public string Name { get; set; }
            public int Value { get; set; }
        }

        private readonly string _dbPath;
        private readonly string _connectionString;
        private readonly string _tableName;
        private readonly SqlitePersistence _persistence;

        public SqlitePersistenceBatchErrorTests()
        {
            var id = Guid.NewGuid().ToString("N");
            _dbPath = Path.Combine(Path.GetTempPath(), $"nstore_sqlite_batch_{id}.db");
            _connectionString = $"Data Source={_dbPath}";
            _tableName = $"streams_{id}";

            var options = new SqlitePersistenceOptions(NStoreNullLoggerFactory.Instance)
            {
                ConnectionString = _connectionString,
                StreamsTableName = _tableName,
                Serializer = new JsonSqliteSerializer()
            };

            _persistence = new SqlitePersistence(options);
            _persistence.InitAsync(CancellationToken.None).GetAwaiter().GetResult();
        }

        public void Dispose()
        {
            _persistence.Dispose();
            SqliteConnection.ClearAllPools();
            if (File.Exists(_dbPath))
            {
                File.Delete(_dbPath);
            }
        }

        [Fact]
        public async Task append_batch_rethrows_non_duplicate_sqlite_exception_and_rolls_back()
        {
            await RejectFailPartitionAsync();

            var jobs = new[]
            {
                new WriteJob("ok-partition", 1, "first", "op-1"),
                new WriteJob("fail-partition", 1, "second", "op-2")
            };

            var ex = await Assert.ThrowsAsync<SqliteException>(
                () => _persistence.AppendBatchAsync(jobs, CancellationToken.None));

            Assert.Contains("simulated failure", ex.Message);
            Assert.NotEqual(WriteJob.WriteResult.Committed, jobs[0].Result);
            Assert.NotEqual(WriteJob.WriteResult.Committed, jobs[1].Result);

            var committedFirst = await _persistence.ReadSingleBackwardAsync("ok-partition", 1, CancellationToken.None);
            Assert.Null(committedFirst);
        }

        [Theory]
        [InlineData(1, "op-2")]
        [InlineData(2, "op-1")]
        public async Task append_batch_does_not_publish_rolled_back_duplicates(long index, string operationId)
        {
            await RejectFailPartitionAsync();
            var first = new WriteJob("ok-partition", 1, "first", "op-1");
            var duplicate = new WriteJob("ok-partition", index, "retry", operationId);
            var failing = new WriteJob("fail-partition", 1, "failure", "op-3");

            await Assert.ThrowsAsync<SqliteException>(
                () => _persistence.AppendBatchAsync(new[] { first, duplicate, failing }, CancellationToken.None));

            Assert.Equal(WriteJob.WriteResult.None, duplicate.Result);
            Assert.Null(await _persistence.ReadSingleBackwardAsync("ok-partition", index, CancellationToken.None));

            await _persistence.AppendBatchAsync(new[] { duplicate }, CancellationToken.None);

            Assert.Equal(WriteJob.WriteResult.Committed, duplicate.Result);
            Assert.NotNull(duplicate.Chunk);
            var stored = await _persistence.ReadSingleBackwardAsync("ok-partition", index, CancellationToken.None);
            Assert.Equal("retry", stored.Payload);
        }

        [Fact]
        public async Task decorated_append_faults_the_rolled_back_batch_and_processes_the_next_batch()
        {
            await RejectFailPartitionAsync();
            var timeout = TimeSpan.FromSeconds(5);
            using var decorator = new PersistenceBatchAppendDecorator(
                _persistence, NStoreNullLoggerFactory.Instance.CreateLogger(nameof(SqlitePersistenceBatchErrorTests)),
                batchSize: 2, flushTimeout: 60_000);

            var rolledBack = decorator.AppendAsync("ok-partition", 1, "first", "op-1", CancellationToken.None);
            var rejected = decorator.AppendAsync("fail-partition", 1, "failure", "op-2", CancellationToken.None);

            var exception = await Assert.ThrowsAsync<SqliteException>(() => rejected.WaitAsync(timeout));
            Assert.Contains("simulated failure", exception.Message);
            await Assert.ThrowsAsync<SqliteException>(() => rolledBack.WaitAsync(timeout));
            Assert.Null(await _persistence.ReadSingleBackwardAsync("ok-partition", 1, CancellationToken.None));

            var retry = decorator.AppendAsync("ok-partition", 1, "retry", "op-1", CancellationToken.None);
            var next = decorator.AppendAsync("next-partition", 1, "next", "op-3", CancellationToken.None);

            var chunks = await Task.WhenAll(retry, next).WaitAsync(timeout);
            Assert.Equal("retry", chunks[0].Payload);
            Assert.Equal("next", chunks[1].Payload);
        }

        [Fact]
        public async Task decorated_append_rejects_only_the_caller_with_a_negative_index()
        {
            using var decorator = new PersistenceBatchAppendDecorator(
                _persistence, NStoreNullLoggerFactory.Instance.CreateLogger(nameof(SqlitePersistenceBatchErrorTests)),
                batchSize: 2, flushTimeout: 60_000);
            var timeout = TimeSpan.FromSeconds(5);
            var first = decorator.AppendAsync("first", 1, "one", null, CancellationToken.None);
            var invalid = decorator.AppendAsync("invalid", -1, "bad", null, CancellationToken.None);
            var second = decorator.AppendAsync("second", 1, "two", null, CancellationToken.None);

            var error = await Assert.ThrowsAsync<InvalidStreamIndexException>(() => invalid.WaitAsync(timeout));
            Assert.Equal("invalid", error.StreamId);
            Assert.Equal(-1, error.StreamIndex);
            var chunks = await Task.WhenAll(first, second).WaitAsync(timeout);
            Assert.Equal("one", (await _persistence.ReadOneAsync(chunks[0].Position, CancellationToken.None)).Payload);
            Assert.Equal("two", (await _persistence.ReadOneAsync(chunks[1].Position, CancellationToken.None)).Payload);
        }

        [Fact]
        public async Task append_batch_preserves_unserialized_payload_on_chunk()
        {
            var payload = new TestPayload { Name = "item", Value = 42 };
            var jobs = new[]
            {
                new WriteJob("payload-partition", 1, payload, "op-payload")
            };

            await _persistence.AppendBatchAsync(jobs, CancellationToken.None);

            Assert.Equal(WriteJob.WriteResult.Committed, jobs[0].Result);
            Assert.NotNull(jobs[0].Chunk);
            Assert.True(jobs[0].Chunk.Position > 0);
            Assert.False(jobs[0].Chunk.Payload is byte[]);
            Assert.Same(payload, jobs[0].Chunk.Payload);
        }

        [Fact]
        public async Task append_batch_throws_on_negative_index()
        {
            var jobs = new[]
            {
                new WriteJob("neg-partition", -1, "invalid", "op-neg")
            };

            await Assert.ThrowsAsync<InvalidStreamIndexException>(
                () => _persistence.AppendBatchAsync(jobs, CancellationToken.None));
        }

        [Fact]
        public async Task append_batch_still_marks_duplicate_index_and_duplicate_operation()
        {
            var jobs = new[]
            {
                new WriteJob("dup-partition", 1, "first", "op-1"),
                new WriteJob("dup-partition", 1, "duplicate-index", "op-2"),
                new WriteJob("dup-partition", 2, "second", "op-dup"),
                new WriteJob("dup-partition", 3, "duplicate-op", "op-dup")
            };

            await _persistence.AppendBatchAsync(jobs, CancellationToken.None);

            Assert.Equal(WriteJob.WriteResult.Committed, jobs[0].Result);
            Assert.Equal(WriteJob.WriteResult.DuplicatedIndex, jobs[1].Result);
            Assert.Equal(WriteJob.WriteResult.Committed, jobs[2].Result);
            Assert.Equal(WriteJob.WriteResult.DuplicatedOperation, jobs[3].Result);
        }

        private async Task RejectFailPartitionAsync()
        {
            using var connection = new SqliteConnection(_connectionString);
            await connection.OpenAsync();
            using var command = connection.CreateCommand();
            command.CommandText =
                $@"CREATE TRIGGER trg_fail_insert_{_tableName}
                   BEFORE INSERT ON {_tableName}
                   WHEN NEW.PartitionId = 'fail-partition'
                   BEGIN
                       SELECT RAISE(ABORT, 'simulated failure');
                   END;";
            await command.ExecuteNonQueryAsync();
        }
    }
}
