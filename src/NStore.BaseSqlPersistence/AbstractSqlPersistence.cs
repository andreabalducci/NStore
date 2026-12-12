using NStore.Core.Logging;
using NStore.Core.Persistence;
using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace NStore.BaseSqlPersistence
{
    public abstract class AbstractSqlPersistence
    {
        private readonly INStoreLogger _logger;

        private BaseSqlPersistenceOptions Options { get; }

        protected AbstractSqlPersistence(BaseSqlPersistenceOptions options)
        {
            Options = options;
            _logger = options.LoggerFactory.CreateLogger($"{GetType().FullName}-{options.StreamsTableName}");
        }

        protected abstract bool IsDuplicatedStreamOperation(Exception exception);
        protected abstract bool IsDuplicatedStreamIndex(Exception exception);


        public async Task<long> ReadLastPositionAsync(CancellationToken cancellationToken)
        {
            var sql = Options.GetSelectLastPositionSql();

            using var context = await Options.GetContextAsync(cancellationToken).ConfigureAwait(false);
            using var command = context.CreateCommand(sql);
            var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            if (result == null)
                return 0;

            return (long)result;
        }

        protected async Task<IChunk> ReadSingleChunk(DbCommand command, CancellationToken cancellationToken)
        {
            using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (!reader.HasRows)
                return null;

            await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
            return ReadChunk(reader);
        }

        protected IChunk ReadChunk(DbDataReader reader)
        {
            var chunk = new SqlChunk
            {
                Position = reader.GetInt64(0),
                PartitionId = reader.GetString(1),
                Index = reader.GetInt64(2),
                OperationId = reader.IsDBNull(4) ? null : reader.GetString(4),
                SerializerInfo = reader.GetString(5),
            };

            chunk.Payload = Options.Serializer.Deserialize
            (
                reader.GetFieldValue<byte[]>(3),
                chunk.SerializerInfo
            );

            return chunk;
        }

        public async Task<IChunk> ReadSingleBackwardAsync(
            string partitionId,
            long fromUpperIndexInclusive,
            CancellationToken cancellationToken)
        {
            using var context = await Options.GetContextAsync(cancellationToken).ConfigureAwait(false);
            using var command = context.CreateCommand(Options.GetSelectLastChunkSql());
            context.AddParam(command, "@PartitionId", partitionId);
            context.AddParam(command, "@toUpperIndexInclusive", fromUpperIndexInclusive);

            return await ReadSingleChunk(command, cancellationToken).ConfigureAwait(false);
        }

        public async Task DeleteAsync(
            string partitionId,
            long fromLowerIndexInclusive,
            long toUpperIndexInclusive,
            CancellationToken cancellationToken)
        {
            using var context = await Options.GetContextAsync(cancellationToken).ConfigureAwait(false);
            using var command = context.CreateCommand(Options.GetDeleteStreamChunksSql());
            context.AddParam(command, "@PartitionId", partitionId);
            context.AddParam(command, "@fromLowerIndexInclusive", fromLowerIndexInclusive);
            context.AddParam(command, "@toUpperIndexInclusive", toUpperIndexInclusive);

            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        public async Task<IChunk> ReadByOperationIdAsync(
            string partitionId,
            string operationId,
            CancellationToken cancellationToken
        )
        {
            if (operationId == null)
            {
                return null;
            }

            using var context = await Options.GetContextAsync(cancellationToken).ConfigureAwait(false);
            using var command = context.CreateCommand(Options.GetSelectChunkByStreamAndOperation());
            context.AddParam(command, "@PartitionId", partitionId);
            context.AddParam(command, "@OperationId", operationId);

            return await ReadSingleChunk(command, cancellationToken).ConfigureAwait(false);
        }

        public async Task ReadAllByOperationIdAsync(string operationId, ISubscription subscription,
            CancellationToken cancellationToken)
        {
            using var context = await Options.GetContextAsync(cancellationToken).ConfigureAwait(false);
            using var command = context.CreateCommand(Options.GetSelectAllChunksByOperationSql());
            context.AddParam(command, "@OperationId", operationId);
            await PushToSubscriber(command, 0, subscription, true, cancellationToken).ConfigureAwait(false);
        }

        protected async Task PushToSubscriber(
            DbCommand command,
            long start,
            ISubscription subscription,
            bool broadcastPosition,
            CancellationToken cancellationToken)
        {
            long attemptedIndexOrPosition = 0;
            long acknowledgedIndexOrPosition = 0;
            await subscription.OnStartAsync(start).ConfigureAwait(false);

            try
            {
                using (var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
                {
                    while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    {
                        var chunk = ReadChunk(reader);
                        attemptedIndexOrPosition = broadcastPosition ? chunk.Position : chunk.Index;

                        var shouldContinue = await subscription.OnNextAsync(chunk).ConfigureAwait(false);
                        acknowledgedIndexOrPosition = attemptedIndexOrPosition;
                        if (!shouldContinue)
                        {
                            await subscription.StoppedAsync(acknowledgedIndexOrPosition).ConfigureAwait(false);
                            return;
                        }
                    }
                }

                await subscription.CompletedAsync(acknowledgedIndexOrPosition).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                await subscription.StoppedAsync(acknowledgedIndexOrPosition).ConfigureAwait(false);
            }
            catch (Exception e)
            {
                await subscription.OnErrorAsync(attemptedIndexOrPosition, e).ConfigureAwait(false);
            }
        }

        protected static async Task CompleteEmptySubscription(
            long start,
            ISubscription subscription,
            CancellationToken cancellationToken)
        {
            await subscription.OnStartAsync(start).ConfigureAwait(false);

            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                await subscription.CompletedAsync(0).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                await subscription.StoppedAsync(0).ConfigureAwait(false);
            }
            catch (Exception e)
            {
                await subscription.OnErrorAsync(0, e).ConfigureAwait(false);
            }
        }

        public async Task<IChunk> AppendAsync(
            string partitionId,
            long index,
            object payload,
            string operationId,
            CancellationToken cancellationToken)
        {
            if (index < 0)
            {
                throw new InvalidStreamIndexException(partitionId, index);
            }

            try
            {
                var chunk = new SqlChunk()
                {
                    PartitionId = partitionId,
                    Index = index,
                    Payload = payload,
                    OperationId = operationId
                };

                if (chunk.OperationId == null && Options.StreamIdempotencyEnabled)
                {
                    chunk.OperationId = Guid.NewGuid().ToString();
                }

                var bytes = Options.Serializer.Serialize(payload, out string serializerInfo);
                chunk.SerializerInfo = serializerInfo;
                var sql = Options.GetInsertChunkSql();

                using (var context = await Options.GetContextAsync(cancellationToken).ConfigureAwait(false))
                {
                    using var command = context.CreateCommand(sql);
                    context.AddParam(command, "@PartitionId", partitionId);
                    context.AddParam(command, "@Index", index);
                    if (chunk.OperationId == null)
                    {
                        context.AddParam(command, "@OperationId", DBNull.Value);
                    }
                    else
                    {
                        context.AddParam(command, "@OperationId", chunk.OperationId);
                    }
                    context.AddParam(command, "@Payload", bytes);
                    context.AddParam(command, "@SerializerInfo", serializerInfo);

                    chunk.Position =
                        (long)await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                }

                return chunk;
            }
            catch (Exception ex)
            {
                if (IsDuplicatedStreamIndex(ex))
                {
                    throw new DuplicateStreamIndexException(partitionId, index);
                }

                if (IsDuplicatedStreamOperation(ex))
                {
                    _logger.LogInformation(
                        $"Skipped duplicated chunk on '{partitionId}' by operation id '{operationId}'");
                    return null;
                }

                _logger.LogError(ex.Message);
                throw;
            }
        }

        public async Task<IChunk> ReplaceOneAsync(
            long position,
            string partitionId,
            long index,
            object payload,
            string operationId,
            CancellationToken cancellationToken)
        {
            if (index < 0)
            {
                throw new InvalidStreamIndexException(partitionId, index);
            }

            try
            {
                var chunk = new SqlChunk()
                {
                    Position = position,
                    PartitionId = partitionId,
                    Index = index,
                    Payload = payload,
                    OperationId = operationId
                };

                if (chunk.OperationId == null && Options.StreamIdempotencyEnabled)
                {
                    chunk.OperationId = Guid.NewGuid().ToString();
                }

                var bytes = Options.Serializer.Serialize(payload, out string serializerInfo);
                chunk.SerializerInfo = serializerInfo;
                var sql = Options.GetReplaceChunkSql();

                using (var context = await Options.GetContextAsync(cancellationToken).ConfigureAwait(false))
                {
                    using var command = context.CreateCommand(sql);
                    context.AddParam(command, "@Position", position);
                    context.AddParam(command, "@PartitionId", partitionId);
                    context.AddParam(command, "@Index", index);
                    if (chunk.OperationId == null)
                    {
                        context.AddParam(command, "@OperationId", DBNull.Value);
                    }
                    else
                    {
                        context.AddParam(command, "@OperationId", chunk.OperationId);
                    }
                    context.AddParam(command, "@Payload", bytes);
                    context.AddParam(command, "@SerializerInfo", serializerInfo);

                    await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                }

                return chunk;
            }
            catch (Exception ex)
            {
                if (IsDuplicatedStreamIndex(ex))
                {
                    throw new DuplicateStreamIndexException(partitionId, index);
                }

                if (IsDuplicatedStreamOperation(ex))
                {
                    _logger.LogInformation(
                        $"Skipped duplicated chunk on '{partitionId}' by operation id '{operationId}'");
                    return null;
                }

                _logger.LogError(ex.Message);
                throw;
            }
        }

        protected async Task EnsureTable(CancellationToken cancellationToken)
        {
            var sql = Options.GetCreateTableIfMissingSql();

            using var context = await Options.GetContextAsync(cancellationToken).ConfigureAwait(false);
            using var cmd = context.CreateCommand(sql);
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        protected static async Task<AbstractSqlContext> OpenSubscriptionContextAsync(
            Func<CancellationToken, Task<AbstractSqlContext>> openContext,
            long start,
            ISubscription subscription,
            CancellationToken cancellationToken)
        {
            try
            {
                return await openContext(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                await CompleteEmptySubscription(start, subscription, cancellationToken).ConfigureAwait(false);
                return null;
            }
        }

        protected async Task ScanRange(
            string partitionId,
            long lowerIndexInclusive,
            long upperIndexInclusive,
            int limit,
            bool descending,
            ISubscription subscription,
            CancellationToken cancellationToken)
        {
            var start = descending ? upperIndexInclusive : lowerIndexInclusive;
            if (limit <= 0)
            {
                await CompleteEmptySubscription(start, subscription, cancellationToken).ConfigureAwait(false);
                return;
            }

            var sql = Options.GetRangeSelectChunksSql(
                lowerIndexInclusive: lowerIndexInclusive,
                upperIndexInclusive: upperIndexInclusive,
                limit: limit,
                descending: descending);

            using var context = await OpenSubscriptionContextAsync(Options.GetContextAsync, start, subscription, cancellationToken).ConfigureAwait(false);
            if (context == null) return;

            using var command = context.CreateCommand(sql);
            context.AddParam(command, "@PartitionId", partitionId);

            if (lowerIndexInclusive > 0 && lowerIndexInclusive != Int64.MaxValue)
            {
                context.AddParam(command, "@lowerIndexInclusive", lowerIndexInclusive);
            }

            if (upperIndexInclusive > 0 && upperIndexInclusive != Int64.MaxValue)
            {
                context.AddParam(command, "@upperIndexInclusive", upperIndexInclusive);
            }

            await PushToSubscriber(command, start,
                    subscription, false, cancellationToken)
                .ConfigureAwait(false);
        }

        public async Task ReadForwardAsync(
            string partitionId,
            long fromLowerIndexInclusive,
            ISubscription subscription,
            long toUpperIndexInclusive,
            int limit,
            CancellationToken cancellationToken)
        {
            await ScanRange(
                partitionId: partitionId,
                lowerIndexInclusive: fromLowerIndexInclusive,
                upperIndexInclusive: toUpperIndexInclusive,
                limit: limit,
                @descending: false,
                subscription: subscription,
                cancellationToken: cancellationToken
            ).ConfigureAwait(false);
        }

        protected async Task ScanRange(
            IEnumerable<string> partitionIdsList,
            long lowerIndexInclusive,
            long upperIndexInclusive,
            bool descending,
            ISubscription subscription,
            CancellationToken cancellationToken)
        {
            var sql = Options.GetRangeMultiplePartitionSelectChunksSql(
                partitionIdsList,
                lowerIndexInclusive: lowerIndexInclusive,
                upperIndexInclusive: upperIndexInclusive,
                descending: descending);

            var start = descending ? upperIndexInclusive : lowerIndexInclusive;
            using var context = await OpenSubscriptionContextAsync(Options.GetContextAsync, start, subscription, cancellationToken).ConfigureAwait(false);
            if (context == null) return;
            using var command = context.CreateCommand(sql);
            int i = 1;
            foreach (var id in partitionIdsList)
            {
                context.AddParam(command, $"@p{i++}", id);
            }

            if (lowerIndexInclusive > 0 && lowerIndexInclusive != Int64.MaxValue)
            {
                context.AddParam(command, "@lowerIndexInclusive", lowerIndexInclusive);
            }

            if (upperIndexInclusive > 0 && upperIndexInclusive != Int64.MaxValue)
            {
                context.AddParam(command, "@upperIndexInclusive", upperIndexInclusive);
            }

            await PushToSubscriber(command, start,
                    subscription, false, cancellationToken)
                .ConfigureAwait(false);
        }

        public async Task ReadForwardMultiplePartitionsAsync(
            IEnumerable<string> partitionIdsList,
            long fromLowerIndexInclusive,
            ISubscription subscription,
            long toUpperIndexInclusive,
            CancellationToken cancellationToken)
        {
            if (partitionIdsList is null)
            {
                throw new ArgumentNullException(nameof(partitionIdsList));
            }

            var partitionIds = partitionIdsList.ToList();
            if (!partitionIds.Any())
            {
                await CompleteEmptySubscription(fromLowerIndexInclusive, subscription, cancellationToken).ConfigureAwait(false);
                return;
            }

            await ScanRange(
                    partitionIdsList: partitionIds,
                    lowerIndexInclusive: fromLowerIndexInclusive,
                    upperIndexInclusive: toUpperIndexInclusive,

                    @descending: false,
                    subscription: subscription,
                    cancellationToken: cancellationToken
            ).ConfigureAwait(false);
        }

#if NET8_0_OR_GREATER
        public async IAsyncEnumerable<IChunk> ReadForwardMultiplePartitionsAsyncEnumerable(
            IEnumerable<string> partitionIdsList,
            long fromLowerIndexInclusive,
            long toUpperIndexInclusive,
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(partitionIdsList);

            var partitionsList = partitionIdsList.ToList();
            if (!partitionsList.Any())
            {
                yield break;
            }

            var sql = Options.GetRangeMultiplePartitionSelectChunksSql(
                partitionsList,
                lowerIndexInclusive: fromLowerIndexInclusive,
                upperIndexInclusive: toUpperIndexInclusive,
                descending: false);

            using var context = await Options.GetContextAsync(cancellationToken).ConfigureAwait(false);
            using var command = context.CreateCommand(sql);
            int i = 1;
            foreach (var id in partitionsList)
            {
                context.AddParam(command, $"@p{i++}", id);
            }

            if (fromLowerIndexInclusive > 0 && fromLowerIndexInclusive != Int64.MaxValue)
            {
                context.AddParam(command, "@lowerIndexInclusive", fromLowerIndexInclusive);
            }

            if (toUpperIndexInclusive > 0 && toUpperIndexInclusive != Int64.MaxValue)
            {
                context.AddParam(command, "@upperIndexInclusive", toUpperIndexInclusive);
            }

            using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                yield return ReadChunk(reader);
            }
        }
#endif

        public async Task ReadForwardMultiplePartitionsWithRangesAsync(
            IEnumerable<PartitionReadRequest> partitionRequests,
            ISubscription subscription,
            CancellationToken cancellationToken)
        {
            if (partitionRequests is null)
            {
                throw new ArgumentNullException(nameof(partitionRequests));
            }

            var requests = partitionRequests.ToList();
            if (!requests.Any())
            {
                await CompleteEmptySubscription(0, subscription, cancellationToken).ConfigureAwait(false);
                return;
            }

            var sql = Options.GetRangeMultiplePartitionWithRangesSelectChunksSql(requests);
            var startIndex = requests.Min(r => r.FromPartitionIndexInclusive);

            using var context = await OpenSubscriptionContextAsync(Options.GetContextAsync, startIndex, subscription, cancellationToken).ConfigureAwait(false);
            if (context == null) return;
            using var command = context.CreateCommand(sql);

            for (int i = 0; i < requests.Count; i++)
            {
                var request = requests[i];
                context.AddParam(command, $"@p{i}", request.PartitionId);

                if (request.FromPartitionIndexInclusive > 0)
                {
                    context.AddParam(command, $"@from{i}", request.FromPartitionIndexInclusive);
                }

                if (request.ToPartitionIndexInclusive != long.MaxValue)
                {
                    context.AddParam(command, $"@to{i}", request.ToPartitionIndexInclusive);
                }
            }

            await PushToSubscriber(command, startIndex, subscription, false, cancellationToken)
                .ConfigureAwait(false);
        }

#if NET8_0_OR_GREATER
        public async IAsyncEnumerable<IChunk> ReadForwardMultiplePartitionsWithRangesAsync(
            IEnumerable<PartitionReadRequest> partitionRequests,
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            if (partitionRequests is null)
            {
                throw new ArgumentNullException(nameof(partitionRequests));
            }

            var requests = partitionRequests.ToList();
            if (!requests.Any())
            {
                yield break;
            }

            var sql = Options.GetRangeMultiplePartitionWithRangesSelectChunksSql(requests);

            using var context = await Options.GetContextAsync(cancellationToken).ConfigureAwait(false);
            using var command = context.CreateCommand(sql);

            for (int i = 0; i < requests.Count; i++)
            {
                var request = requests[i];
                context.AddParam(command, $"@p{i}", request.PartitionId);

                if (request.FromPartitionIndexInclusive > 0)
                {
                    context.AddParam(command, $"@from{i}", request.FromPartitionIndexInclusive);
                }

                if (request.ToPartitionIndexInclusive != long.MaxValue)
                {
                    context.AddParam(command, $"@to{i}", request.ToPartitionIndexInclusive);
                }
            }

            using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                yield return ReadChunk(reader);
            }
        }
#endif

        public async Task ReadManyBackwardAsync(
            IEnumerable<PartitionReadRequest> partitionRequests,
            ISubscription subscription,
            CancellationToken cancellationToken)
        {
            if (partitionRequests is null)
            {
                throw new ArgumentNullException(nameof(partitionRequests));
            }

            var requests = partitionRequests.ToList();
            if (!requests.Any())
            {
                await CompleteEmptySubscription(0, subscription, cancellationToken).ConfigureAwait(false);
                return;
            }

            var sql = Options.GetRangeMultiplePartitionWithRangesSelectChunksSqlBackward(requests);
            var startIndex = requests.Max(r => r.ToPartitionIndexInclusive);

            using var context = await OpenSubscriptionContextAsync(Options.GetContextAsync, startIndex, subscription, cancellationToken).ConfigureAwait(false);
            if (context == null) return;
            using var command = context.CreateCommand(sql);

            for (int i = 0; i < requests.Count; i++)
            {
                var request = requests[i];
                context.AddParam(command, $"@p{i}", request.PartitionId);

                if (request.FromPartitionIndexInclusive > 0)
                {
                    context.AddParam(command, $"@from{i}", request.FromPartitionIndexInclusive);
                }

                if (request.ToPartitionIndexInclusive != long.MaxValue)
                {
                    context.AddParam(command, $"@to{i}", request.ToPartitionIndexInclusive);
                }
            }

            await PushToSubscriber(command, startIndex, subscription, false, cancellationToken)
                .ConfigureAwait(false);
        }

#if NET8_0_OR_GREATER
        public async IAsyncEnumerable<IChunk> ReadManyBackwardAsync(
            IEnumerable<PartitionReadRequest> partitionRequests,
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            if (partitionRequests is null)
            {
                throw new ArgumentNullException(nameof(partitionRequests));
            }

            var requests = partitionRequests.ToList();
            if (!requests.Any())
            {
                yield break;
            }

            var sql = Options.GetRangeMultiplePartitionWithRangesSelectChunksSqlBackward(requests);

            using var context = await Options.GetContextAsync(cancellationToken).ConfigureAwait(false);
            using var command = context.CreateCommand(sql);

            for (int i = 0; i < requests.Count; i++)
            {
                var request = requests[i];
                context.AddParam(command, $"@p{i}", request.PartitionId);

                if (request.FromPartitionIndexInclusive > 0)
                {
                    context.AddParam(command, $"@from{i}", request.FromPartitionIndexInclusive);
                }

                if (request.ToPartitionIndexInclusive != long.MaxValue)
                {
                    context.AddParam(command, $"@to{i}", request.ToPartitionIndexInclusive);
                }
            }

            using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                yield return ReadChunk(reader);
            }
        }
#endif

        public async Task ReadBackwardAsync(
            string partitionId,
            long fromUpperIndexInclusive,
            ISubscription subscription,
            long toLowerIndexInclusive,
            int limit,
            CancellationToken cancellationToken)
        {
            await ScanRange(
                partitionId: partitionId,
                lowerIndexInclusive: toLowerIndexInclusive,
                upperIndexInclusive: fromUpperIndexInclusive,
                limit: limit,
                @descending: true,
                subscription: subscription,
                cancellationToken: cancellationToken
            ).ConfigureAwait(false);
        }

        public async Task<IReadOnlyDictionary<string, IChunk>> ReadLastChunkForPartitionsAsync(
            IEnumerable<string> partitionIds,
            CancellationToken cancellationToken)
        {
            if (partitionIds is null)
            {
                throw new ArgumentNullException(nameof(partitionIds));
            }

            var partitionList = partitionIds.Where(p => !string.IsNullOrWhiteSpace(p)).Distinct().ToList();
            if (!partitionList.Any())
            {
                return new Dictionary<string, IChunk>();
            }

            var sql = Options.GetLastChunkForPartitionsSql(partitionList);

            using var context = await Options.GetContextAsync(cancellationToken).ConfigureAwait(false);
            using var command = context.CreateCommand(sql);

            for (int i = 0; i < partitionList.Count; i++)
            {
                context.AddParam(command, $"@p{i}", partitionList[i]);
            }

            var result = new Dictionary<string, IChunk>();

            using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var chunk = ReadChunk(reader);
                result[chunk.PartitionId] = chunk;
            }

            return result;
        }

        public async Task<IChunk> ReadOneAsync(long position, CancellationToken cancellationToken)
        {
            using var context = await Options.GetContextAsync(cancellationToken).ConfigureAwait(false);
            using var command = context.CreateCommand(Options.GetChunkByPositionSql());
            context.AddParam(command, "@Position", position);
            using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var chunk = ReadChunk(reader);
                return chunk;
            }

            return null;
        }

        #region IPartitionPersistenceSync

        public IReadOnlyList<IChunk> ReadForward(
            string partitionId,
            long fromLowerIndexInclusive,
            long toUpperIndexInclusive,
            int limit)
        {
            if (limit <= 0)
            {
                return Array.Empty<IChunk>();
            }

            var sql = Options.GetRangeSelectChunksSql(
                lowerIndexInclusive: fromLowerIndexInclusive,
                upperIndexInclusive: toUpperIndexInclusive,
                limit: limit,
                descending: false);

            using var context = Options.GetContext();
            using var command = context.CreateCommand(sql);
            context.AddParam(command, "@PartitionId", partitionId);

            if (fromLowerIndexInclusive > 0 && fromLowerIndexInclusive != long.MaxValue)
            {
                context.AddParam(command, "@lowerIndexInclusive", fromLowerIndexInclusive);
            }

            if (toUpperIndexInclusive > 0 && toUpperIndexInclusive != long.MaxValue)
            {
                context.AddParam(command, "@upperIndexInclusive", toUpperIndexInclusive);
            }

            return ReadChunks(command);
        }

        public IReadOnlyList<IChunk> ReadBackward(
            string partitionId,
            long fromUpperIndexInclusive,
            long toLowerIndexInclusive,
            int limit)
        {
            if (limit <= 0)
            {
                return Array.Empty<IChunk>();
            }

            var sql = Options.GetRangeSelectChunksSql(
                lowerIndexInclusive: toLowerIndexInclusive,
                upperIndexInclusive: fromUpperIndexInclusive,
                limit: limit,
                descending: true);

            using var context = Options.GetContext();
            using var command = context.CreateCommand(sql);
            context.AddParam(command, "@PartitionId", partitionId);

            if (toLowerIndexInclusive > 0 && toLowerIndexInclusive != long.MaxValue)
            {
                context.AddParam(command, "@lowerIndexInclusive", toLowerIndexInclusive);
            }

            if (fromUpperIndexInclusive > 0 && fromUpperIndexInclusive != long.MaxValue)
            {
                context.AddParam(command, "@upperIndexInclusive", fromUpperIndexInclusive);
            }

            return ReadChunks(command);
        }

        public IChunk ReadSingleBackward(
            string partitionId,
            long fromUpperIndexInclusive)
        {
            using var context = Options.GetContext();
            using var command = context.CreateCommand(Options.GetSelectLastChunkSql());
            context.AddParam(command, "@PartitionId", partitionId);
            context.AddParam(command, "@toUpperIndexInclusive", fromUpperIndexInclusive);

            using var reader = command.ExecuteReader();
            if (!reader.HasRows)
                return null;

            reader.Read();
            return ReadChunk(reader);
        }

        public IChunk ReadByOperationId(
            string partitionId,
            string operationId)
        {
            if (operationId == null)
            {
                return null;
            }

            using var context = Options.GetContext();
            using var command = context.CreateCommand(Options.GetSelectChunkByStreamAndOperation());
            context.AddParam(command, "@PartitionId", partitionId);
            context.AddParam(command, "@OperationId", operationId);

            using var reader = command.ExecuteReader();
            if (!reader.HasRows)
                return null;

            reader.Read();
            return ReadChunk(reader);
        }

        private IReadOnlyList<IChunk> ReadChunks(DbCommand command)
        {
            var result = new List<IChunk>();
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                result.Add(ReadChunk(reader));
            }
            return result;
        }

        #endregion
    }
}
