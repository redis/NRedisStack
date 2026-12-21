using NRedisStack.Literals.Enums;
using RESPite;
using StackExchange.Redis.Protocol;

namespace NRedisStack;

// The fixed vocabulary of the time series commands, both ways: the enum values we send, as pre-framed [Resp]
// fragments, and the names we read back, matched by [AsciiHash] without allocating a string to compare.
public static partial class TimeSeriesGroup
{
    #region Sent: aggregators, policies, reducers, bucket timestamps

    [Resp("avg")] private static partial RespFragment AggregationAvg { get; }
    [Resp("sum")] private static partial RespFragment AggregationSum { get; }
    [Resp("min")] private static partial RespFragment AggregationMin { get; }
    [Resp("max")] private static partial RespFragment AggregationMax { get; }
    [Resp("range")] private static partial RespFragment AggregationRange { get; }
    [Resp("count")] private static partial RespFragment AggregationCount { get; }
    [Resp("first")] private static partial RespFragment AggregationFirst { get; }
    [Resp("last")] private static partial RespFragment AggregationLast { get; }
    [Resp("std.p")] private static partial RespFragment AggregationStdP { get; }
    [Resp("std.s")] private static partial RespFragment AggregationStdS { get; }
    [Resp("var.p")] private static partial RespFragment AggregationVarP { get; }
    [Resp("var.s")] private static partial RespFragment AggregationVarS { get; }
    [Resp("twa")] private static partial RespFragment AggregationTwa { get; }
    [Resp("countnan")] private static partial RespFragment AggregationCountNan { get; }
    [Resp("countall")] private static partial RespFragment AggregationCountAll { get; }

    internal static RespFragment Token(TsAggregation aggregation) => aggregation switch
    {
        TsAggregation.Avg => AggregationAvg,
        TsAggregation.Sum => AggregationSum,
        TsAggregation.Min => AggregationMin,
        TsAggregation.Max => AggregationMax,
        TsAggregation.Range => AggregationRange,
        TsAggregation.Count => AggregationCount,
        TsAggregation.First => AggregationFirst,
        TsAggregation.Last => AggregationLast,
        TsAggregation.StdP => AggregationStdP,
        TsAggregation.StdS => AggregationStdS,
        TsAggregation.VarP => AggregationVarP,
        TsAggregation.VarS => AggregationVarS,
        TsAggregation.Twa => AggregationTwa,
        TsAggregation.CountNan => AggregationCountNan,
        TsAggregation.CountAll => AggregationCountAll,
        _ => throw new ArgumentOutOfRangeException(nameof(aggregation), "Invalid aggregation type"),
    };

    [Resp("BLOCK")] private static partial RespFragment PolicyBlock { get; }
    [Resp("FIRST")] private static partial RespFragment PolicyFirst { get; }
    [Resp("LAST")] private static partial RespFragment PolicyLast { get; }
    [Resp("MIN")] private static partial RespFragment PolicyMin { get; }
    [Resp("MAX")] private static partial RespFragment PolicyMax { get; }
    [Resp("SUM")] private static partial RespFragment PolicySum { get; }

    internal static RespFragment Token(TsDuplicatePolicy policy) => policy switch
    {
        TsDuplicatePolicy.BLOCK => PolicyBlock,
        TsDuplicatePolicy.FIRST => PolicyFirst,
        TsDuplicatePolicy.LAST => PolicyLast,
        TsDuplicatePolicy.MIN => PolicyMin,
        TsDuplicatePolicy.MAX => PolicyMax,
        TsDuplicatePolicy.SUM => PolicySum,
        _ => throw new ArgumentOutOfRangeException(nameof(policy), "Invalid policy type"),
    };

    // the reducers share their spelling with the policies where they overlap, so those fragments are reused
    [Resp("AVG")] private static partial RespFragment ReduceAvg { get; }
    [Resp("RANGE")] private static partial RespFragment ReduceRange { get; }
    [Resp("COUNT")] private static partial RespFragment ReduceCount { get; }
    [Resp("STD.P")] private static partial RespFragment ReduceStdP { get; }
    [Resp("STD.S")] private static partial RespFragment ReduceStdS { get; }
    [Resp("VAR.P")] private static partial RespFragment ReduceVarP { get; }
    [Resp("VAR.S")] private static partial RespFragment ReduceVarS { get; }

    internal static RespFragment Token(TsReduce reduce) => reduce switch
    {
        TsReduce.Sum => PolicySum,
        TsReduce.Min => PolicyMin,
        TsReduce.Max => PolicyMax,
        TsReduce.Avg => ReduceAvg,
        TsReduce.Range => ReduceRange,
        TsReduce.Count => ReduceCount,
        TsReduce.StdP => ReduceStdP,
        TsReduce.StdS => ReduceStdS,
        TsReduce.VarP => ReduceVarP,
        TsReduce.VarS => ReduceVarS,
        _ => throw new ArgumentOutOfRangeException(nameof(reduce), "Invalid Reduce type"),
    };

    [Resp("-")] private static partial RespFragment BucketLow { get; }
    [Resp("~")] private static partial RespFragment BucketMid { get; }
    [Resp("+")] private static partial RespFragment BucketHigh { get; }

    internal static RespFragment Token(TsBucketTimestamps bt) => bt switch
    {
        TsBucketTimestamps.low => BucketLow,
        TsBucketTimestamps.mid => BucketMid,
        TsBucketTimestamps.high => BucketHigh,
        _ => throw new ArgumentOutOfRangeException(nameof(bt), "Invalid TsBucketTimestamps type"),
    };

    #endregion

    #region Read: reply field names and values

    /// <summary>The fields of a <c>TS.INFO</c> reply; anything else (a newer server's additions) is skipped.</summary>
    internal enum InfoField
    {
        [AsciiHash("")] Unknown = 0,
        [AsciiHash("totalSamples")] TotalSamples,
        [AsciiHash("memoryUsage")] MemoryUsage,
        [AsciiHash("retentionTime")] RetentionTime,
        [AsciiHash("chunkCount")] ChunkCount,
        [AsciiHash("chunkSize")] ChunkSize,
        [AsciiHash("firstTimestamp")] FirstTimestamp,
        [AsciiHash("lastTimestamp")] LastTimestamp,
        [AsciiHash("labels")] Labels,
        [AsciiHash("sourceKey")] SourceKey,
        [AsciiHash("rules")] Rules,
        [AsciiHash("duplicatePolicy")] DuplicatePolicy,
        [AsciiHash("keySelfName")] KeySelfName,
        [AsciiHash("Chunks")] Chunks,
    }

    /// <summary>The fields of one chunk in a <c>TS.INFO DEBUG</c> reply.</summary>
    internal enum ChunkField
    {
        [AsciiHash("")] Unknown = 0,
        [AsciiHash("startTimestamp")] StartTimestamp,
        [AsciiHash("endTimestamp")] EndTimestamp,
        [AsciiHash("samples")] Samples,
        [AsciiHash("size")] Size,
        [AsciiHash("bytesPerSample")] BytesPerSample,
    }

    /// <summary>The metadata a RESP3 <c>TS.MRANGE</c> reply carries beside the labels.</summary>
    internal enum RangeMetadataField
    {
        [AsciiHash("")] Unknown = 0,
        [AsciiHash("group")] Group,
        [AsciiHash("reducers")] Reducers,
        [AsciiHash("sources")] Sources,
    }

    [AsciiHash]
    private static partial bool TryParse(scoped ReadOnlySpan<byte> value, out InfoField field);

    [AsciiHash]
    private static partial bool TryParse(scoped ReadOnlySpan<byte> value, out ChunkField field);

    [AsciiHash]
    private static partial bool TryParse(scoped ReadOnlySpan<byte> value, out RangeMetadataField field);

    // the server reports these in its own casing (RESP3 policies are lower case), so they match either way
    [AsciiHash(CaseSensitive = false)]
    private static partial bool TryParse(scoped ReadOnlySpan<byte> value, out TsDuplicatePolicy policy);

    [AsciiHash(CaseSensitive = false)]
    private static partial bool TryParse(scoped ReadOnlySpan<byte> value, out TsAggregation aggregation);

    #endregion
}
