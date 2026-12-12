using System;

namespace NStore.Core.Persistence;

public sealed class ParallelBatchAppendOptions
{
    public int BatchSize { get; set; } = 1000;

    public int MaxWriters { get; set; } = 4;

    /// <summary>Reads the batch size and writer limit once and validates the values for one append operation.</summary>
    internal static (int BatchSize, int MaxWriters) GetValidatedValues(ParallelBatchAppendOptions options)
    {
        if (options == null) throw new ArgumentNullException(nameof(options));

        var batchSize = options.BatchSize;
        var maxWriters = options.MaxWriters;
        if (batchSize <= 0)
            throw new ArgumentOutOfRangeException(nameof(options), batchSize, "BatchSize must be greater than zero.");
        if (maxWriters <= 0)
            throw new ArgumentOutOfRangeException(nameof(options), maxWriters, "MaxWriters must be greater than zero.");

        return (batchSize, maxWriters);
    }
}
