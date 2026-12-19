using NRedisStack.RedisStackCommands;
using NRedisStack.Tdigest.DataTypes;
using RESPite;
using RESPite.Messages;
using StackExchange.Redis;
using StackExchange.Redis.Protocol;

namespace NRedisStack;

/// <summary>
/// The t-digest commands, as extension methods on <see cref="RespTDigest"/>.
/// </summary>
/// <remarks>
/// Each command renders its request in one internal <c>XxxFrame</c> method: the group sends that frame, and the
/// obsolete <see cref="TdigestCommandBuilder"/> reads the same frame back, so the two cannot disagree. Estimates
/// on an empty sketch are <see cref="double.NaN"/>, and ranks beyond either end are infinite, as the server reports them.
/// </remarks>
public static partial class TDigestGroup
{
    /// <summary>The fields of a <c>TDIGEST.INFO</c> reply; anything else (a newer server's additions) is skipped.</summary>
    internal enum TDigestInfoField
    {
        [AsciiHash("")] Unknown = 0,
        [AsciiHash("Compression")] Compression,
        [AsciiHash("Capacity")] Capacity,
        [AsciiHash("Merged nodes")] MergedNodes,
        [AsciiHash("Unmerged nodes")] UnmergedNodes,
        [AsciiHash("Merged weight")] MergedWeight,
        [AsciiHash("Unmerged weight")] UnmergedWeight,
        [AsciiHash("Observations")] Observations,
        [AsciiHash("Total compressions")] TotalCompressions,
        [AsciiHash("Memory usage")] MemoryUsage,
    }

    [AsciiHash]
    private static partial bool TryParse(ReadOnlySpan<byte> value, out TDigestInfoField field);

    [Resp("TDIGEST.ADD")]
    private static partial RespCommand Add { get; }

    [Resp("TDIGEST.BYRANK")]
    private static partial RespCommand ByRank { get; }

    [Resp("TDIGEST.BYREVRANK")]
    private static partial RespCommand ByRevRank { get; }

    [Resp("TDIGEST.CDF")]
    private static partial RespCommand Cdf { get; }

    [Resp("TDIGEST.CREATE")]
    private static partial RespCommand Create { get; }

    [Resp("TDIGEST.INFO")]
    private static partial RespCommand Info { get; }

    [Resp("TDIGEST.MAX")]
    private static partial RespCommand Max { get; }

    [Resp("TDIGEST.MERGE")]
    private static partial RespCommand Merge { get; }

    [Resp("TDIGEST.MIN")]
    private static partial RespCommand Min { get; }

    [Resp("TDIGEST.QUANTILE")]
    private static partial RespCommand Quantile { get; }

    [Resp("TDIGEST.RANK")]
    private static partial RespCommand Rank { get; }

    [Resp("TDIGEST.RESET")]
    private static partial RespCommand Reset { get; }

    [Resp("TDIGEST.REVRANK")]
    private static partial RespCommand RevRank { get; }

    [Resp("TDIGEST.TRIMMED_MEAN")]
    private static partial RespCommand TrimmedMean { get; }

    [Resp("COMPRESSION")]
    private static partial RespFragment CompressionToken { get; }

    [Resp("OVERRIDE")]
    private static partial RespFragment OverrideToken { get; }

    /// <summary>
    /// Adds one or more observations to a t-digest sketch.
    /// </summary>
    /// <param name="tdigest">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="values">The observations to add.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/tdigest.add"/></remarks>
    public static ValueTask AddAsync(this RespTDigest tdigest, RedisKey key, ReadOnlySpan<double> values,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = AddFrame(tdigest.Context, key, values);
        return tdigest.Context.SendVoidAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken);
    }

    internal static RespRequestFrame AddFrame(RespContext context, RedisKey key, ReadOnlySpan<double> values)
        => Values(context.Compose($"{Add}{key}"), values);

    /// <summary>
    /// Estimates the fraction of observations at or below each of several values: the cumulative distribution.
    /// </summary>
    /// <param name="tdigest">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="values">The values to estimate for.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each value in the order given, the estimated fraction, between 0 and 1.</returns>
    /// <remarks><seealso href="https://redis.io/commands/tdigest.cdf"/></remarks>
    public static ValueTask<double[]> CdfAsync(this RespTDigest tdigest, RedisKey key, ReadOnlySpan<double> values,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = CdfFrame(tdigest.Context, key, values);
        return tdigest.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), DoublesHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame CdfFrame(RespContext context, RedisKey key, ReadOnlySpan<double> values)
        => Values(context.Compose($"{Cdf}{key}"), values);

    /// <summary>
    /// Creates an empty t-digest sketch.
    /// </summary>
    /// <param name="tdigest">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="compression">Trades accuracy for memory: higher is more accurate; the server's default (100) when <see langword="null"/>.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/tdigest.create"/></remarks>
    public static ValueTask CreateAsync(this RespTDigest tdigest, RedisKey key, long? compression = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = CreateFrame(tdigest.Context, key, compression);
        return tdigest.Context.SendVoidAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken);
    }

    internal static RespRequestFrame CreateFrame(RespContext context, RedisKey key, long? compression)
        => context.Render($"{Create}{key}{CompressionToken.When(compression)}{compression}");

    /// <summary>
    /// Returns information about a t-digest sketch.
    /// </summary>
    /// <param name="tdigest">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/tdigest.info"/></remarks>
    public static ValueTask<TdigestInformation> InfoAsync(this RespTDigest tdigest, RedisKey key,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = InfoFrame(tdigest.Context, key);
        return tdigest.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), TdigestInformationHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame InfoFrame(RespContext context, RedisKey key)
        => context.Render($"{Info}{key}");

    /// <summary>
    /// Returns the largest observation in a t-digest sketch.
    /// </summary>
    /// <param name="tdigest">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The largest observation, or <see cref="double.NaN"/> when the sketch is empty.</returns>
    /// <remarks><seealso href="https://redis.io/commands/tdigest.max"/></remarks>
    public static ValueTask<double> MaxAsync(this RespTDigest tdigest, RedisKey key,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = MaxFrame(tdigest.Context, key);
        return tdigest.Context.SendAsync<double>(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame MaxFrame(RespContext context, RedisKey key)
        => context.Render($"{Max}{key}");

    /// <summary>
    /// Merges several t-digest sketches into one.
    /// </summary>
    /// <param name="tdigest">The command group.</param>
    /// <param name="destination">The name of the destination sketch; created if it does not exist.</param>
    /// <param name="sources">The names of the source sketches. They must share a hash slot with the destination.</param>
    /// <param name="compression">The compression of the destination; when <see langword="null"/>, the largest of the sources'.</param>
    /// <param name="override">Replace the destination rather than merging into it, when it already exists.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <exception cref="ArgumentException">No sources were given.</exception>
    /// <remarks><seealso href="https://redis.io/commands/tdigest.merge"/></remarks>
    public static ValueTask MergeAsync(this RespTDigest tdigest, RedisKey destination, ReadOnlySpan<RedisKey> sources,
        long? compression = null, bool @override = false,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = MergeFrame(tdigest.Context, destination, sources, compression, @override);
        return tdigest.Context.SendVoidAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken);
    }

    internal static RespRequestFrame MergeFrame(RespContext context, RedisKey destination, ReadOnlySpan<RedisKey> sources,
        long? compression, bool @override)
    {
        if (sources.IsEmpty) throw new ArgumentException("At least one source sketch is required.", nameof(sources));
        return context.Render($"{Merge}{destination}{sources.Length}{sources}{CompressionToken.When(compression)}{compression}{OverrideToken.When(@override)}");
    }

    /// <summary>
    /// Returns the smallest observation in a t-digest sketch.
    /// </summary>
    /// <param name="tdigest">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The smallest observation, or <see cref="double.NaN"/> when the sketch is empty.</returns>
    /// <remarks><seealso href="https://redis.io/commands/tdigest.min"/></remarks>
    public static ValueTask<double> MinAsync(this RespTDigest tdigest, RedisKey key,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = MinFrame(tdigest.Context, key);
        return tdigest.Context.SendAsync<double>(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame MinFrame(RespContext context, RedisKey key)
        => context.Render($"{Min}{key}");

    /// <summary>
    /// Estimates the value at each of several quantiles.
    /// </summary>
    /// <param name="tdigest">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="quantiles">The quantiles, each between 0 and 1.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each quantile in the order given, the estimated value.</returns>
    /// <remarks><seealso href="https://redis.io/commands/tdigest.quantile"/></remarks>
    public static ValueTask<double[]> QuantileAsync(this RespTDigest tdigest, RedisKey key, ReadOnlySpan<double> quantiles,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (quantiles.IsEmpty) return new([]);
        var frame = QuantileFrame(tdigest.Context, key, quantiles);
        return tdigest.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), DoublesHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame QuantileFrame(RespContext context, RedisKey key, ReadOnlySpan<double> quantiles)
        => Values(context.Compose($"{Quantile}{key}"), quantiles);

    /// <summary>
    /// Estimates the rank of each of several values: how many observations are smaller, plus half of those equal.
    /// </summary>
    /// <param name="tdigest">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="values">The values to rank.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>
    /// For each value in the order given, its estimated rank: -1 below the smallest observation, or the number of
    /// observations above the largest, and -2 when the sketch is empty. Dispose it. Empty when no values were
    /// given, without a round trip.
    /// </returns>
    /// <remarks><seealso href="https://redis.io/commands/tdigest.rank"/></remarks>
    public static ValueTask<ReadOnlyLease<long>> RankAsync(this RespTDigest tdigest, RedisKey key, ReadOnlySpan<double> values,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (values.IsEmpty) return new(ReadOnlyLease<long>.Empty);
        var frame = RankFrame(tdigest.Context, key, values);
        return tdigest.Context.SendAsync<ReadOnlyLease<long>>(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame RankFrame(RespContext context, RedisKey key, ReadOnlySpan<double> values)
        => Values(context.Compose($"{Rank}{key}"), values);

    /// <summary>
    /// Estimates the reverse rank of each of several values: how many observations are larger, plus half of those equal.
    /// </summary>
    /// <param name="tdigest">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="values">The values to rank.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each value in the order given, its estimated reverse rank (see <see cref="RankAsync"/>); dispose it. Empty when no values were given, without a round trip.</returns>
    /// <remarks><seealso href="https://redis.io/commands/tdigest.revrank"/></remarks>
    public static ValueTask<ReadOnlyLease<long>> RevRankAsync(this RespTDigest tdigest, RedisKey key, ReadOnlySpan<double> values,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (values.IsEmpty) return new(ReadOnlyLease<long>.Empty);
        var frame = RevRankFrame(tdigest.Context, key, values);
        return tdigest.Context.SendAsync<ReadOnlyLease<long>>(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame RevRankFrame(RespContext context, RedisKey key, ReadOnlySpan<double> values)
        => Values(context.Compose($"{RevRank}{key}"), values);

    /// <summary>
    /// Estimates the value at each of several ranks.
    /// </summary>
    /// <param name="tdigest">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="ranks">The ranks, from 0 for the smallest observation.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each rank in the order given, the estimated value; <see cref="double.PositiveInfinity"/> beyond the largest observation.</returns>
    /// <remarks><seealso href="https://redis.io/commands/tdigest.byrank"/></remarks>
    public static ValueTask<double[]> ByRankAsync(this RespTDigest tdigest, RedisKey key, ReadOnlySpan<long> ranks,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (ranks.IsEmpty) return new([]);
        var frame = ByRankFrame(tdigest.Context, key, ranks);
        return tdigest.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), DoublesHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame ByRankFrame(RespContext context, RedisKey key, ReadOnlySpan<long> ranks)
        => Values(context.Compose($"{ByRank}{key}"), ranks);

    /// <summary>
    /// Estimates the value at each of several reverse ranks.
    /// </summary>
    /// <param name="tdigest">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="ranks">The reverse ranks, from 0 for the largest observation.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each rank in the order given, the estimated value; <see cref="double.NegativeInfinity"/> beyond the smallest observation.</returns>
    /// <remarks><seealso href="https://redis.io/commands/tdigest.byrevrank"/></remarks>
    public static ValueTask<double[]> ByRevRankAsync(this RespTDigest tdigest, RedisKey key, ReadOnlySpan<long> ranks,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (ranks.IsEmpty) return new([]);
        var frame = ByRevRankFrame(tdigest.Context, key, ranks);
        return tdigest.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), DoublesHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame ByRevRankFrame(RespContext context, RedisKey key, ReadOnlySpan<long> ranks)
        => Values(context.Compose($"{ByRevRank}{key}"), ranks);

    /// <summary>
    /// Empties a t-digest sketch, keeping its compression.
    /// </summary>
    /// <param name="tdigest">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/tdigest.reset"/></remarks>
    public static ValueTask ResetAsync(this RespTDigest tdigest, RedisKey key,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ResetFrame(tdigest.Context, key);
        return tdigest.Context.SendVoidAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteLastWins), cancellationToken);
    }

    internal static RespRequestFrame ResetFrame(RespContext context, RedisKey key)
        => context.Render($"{Reset}{key}");

    /// <summary>
    /// Estimates the mean of the observations between two quantiles, excluding the rest.
    /// </summary>
    /// <param name="tdigest">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="lowCutQuantile">The lower quantile, between 0 and 1.</param>
    /// <param name="highCutQuantile">The upper quantile, between 0 and 1, and above <paramref name="lowCutQuantile"/>.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The estimated mean, or <see cref="double.NaN"/> when the sketch is empty.</returns>
    /// <remarks><seealso href="https://redis.io/commands/tdigest.trimmed_mean"/></remarks>
    public static ValueTask<double> TrimmedMeanAsync(this RespTDigest tdigest, RedisKey key, double lowCutQuantile, double highCutQuantile,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = TrimmedMeanFrame(tdigest.Context, key, lowCutQuantile, highCutQuantile);
        return tdigest.Context.SendAsync<double>(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame TrimmedMeanFrame(RespContext context, RedisKey key, double lowCutQuantile, double highCutQuantile)
        => context.Render($"{TrimmedMean}{key}{lowCutQuantile}{highCutQuantile}");

    // appends a run of numbers to a started command, and completes it
    private static RespRequestFrame Values(RespRequestBuilder cmd, ReadOnlySpan<double> values)
    {
        try
        {
            foreach (var value in values)
            {
                cmd.AppendFormatted(value);
            }
        }
        catch
        {
            cmd.Dispose();
            throw;
        }

        return cmd.Complete();
    }

    private static RespRequestFrame Values(RespRequestBuilder cmd, ReadOnlySpan<long> values)
    {
        try
        {
            foreach (var value in values)
            {
                cmd.AppendFormatted(value);
            }
        }
        catch
        {
            cmd.Dispose();
            throw;
        }

        return cmd.Complete();
    }

    /// <summary>Reads an array of doubles, including <c>nan</c> and <c>inf</c>.</summary>
    private sealed class DoublesHandler : IRespHandler<double[]>
    {
        public static readonly DoublesHandler Instance = new();

        public double[] Parse(ref RespReader reader)
        {
            var result = new double[reader.AggregateLength()];
            var iter = reader.AggregateChildren();
            for (int i = 0; i < result.Length && iter.MoveNext(); i++)
            {
                result[i] = iter.Value.ReadDouble();
            }
            return result;
        }
    }

    /// <summary>Reads the <c>TDIGEST.INFO</c> reply: label/value pairs, as an array (RESP2) or a map (RESP3).</summary>
    private sealed class TdigestInformationHandler : IRespHandler<TdigestInformation>
    {
        public static readonly TdigestInformationHandler Instance = new();

        public TdigestInformation Parse(ref RespReader reader)
        {
            long compression = -1, capacity = -1, mergedNodes = -1, unmergedNodes = -1, totalCompressions = -1, memoryUsage = -1;
            double mergedWeight = -1, unmergedWeight = -1, observations = -1;
            var iter = reader.AggregateChildren();
            while (iter.MoveNext())
            {
                var label = iter.Value;
                if (!iter.MoveNext()) break;
                var value = iter.Value;

                switch (RespFields.Read<TDigestInfoField>(label, TryParse))
                {
                    case TDigestInfoField.Compression: compression = value.ReadInt64(); break;
                    case TDigestInfoField.Capacity: capacity = value.ReadInt64(); break;
                    case TDigestInfoField.MergedNodes: mergedNodes = value.ReadInt64(); break;
                    case TDigestInfoField.UnmergedNodes: unmergedNodes = value.ReadInt64(); break;
                    case TDigestInfoField.MergedWeight: mergedWeight = value.ReadDouble(); break;
                    case TDigestInfoField.UnmergedWeight: unmergedWeight = value.ReadDouble(); break;
                    case TDigestInfoField.Observations: observations = value.ReadDouble(); break;
                    case TDigestInfoField.TotalCompressions: totalCompressions = value.ReadInt64(); break;
                    case TDigestInfoField.MemoryUsage: memoryUsage = value.ReadInt64(); break;
                }
            }

            return new(compression, capacity, mergedNodes, unmergedNodes, mergedWeight, unmergedWeight, observations, totalCompressions, memoryUsage);
        }
    }
}
