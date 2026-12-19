using NRedisStack.DataTypes;
using NRedisStack.Literals.Enums;
using NRedisStack.RedisStackCommands;
using StackExchange.Redis;

namespace NRedisStack;

// The adaptations the original surface needs to reach the group: collections to spans, and the original
// argument checks where they were stricter than the group's.
public static partial class TimeSeriesGroup
{
    internal static TimeSeriesRangeFlags ToRangeFlags(bool latest, bool? withLabels, bool empty)
    {
        var flags = TimeSeriesRangeFlags.None;
        if (latest) flags |= TimeSeriesRangeFlags.Latest;
        if (empty) flags |= TimeSeriesRangeFlags.Empty;
        if (withLabels == true) flags |= TimeSeriesRangeFlags.WithLabels;
        return flags;
    }

    internal static string[] Strings(IReadOnlyCollection<string>? values) => values is null ? [] : [.. values];

    // the original surface distinguishes "no filter" (null) from an empty one, which it rejects
    internal static TimeStamp[] TimeStamps(IReadOnlyCollection<TimeStamp>? filter)
    {
        if (filter is null) return [];
        if (filter.Count == 0)
        {
            throw new ArgumentException("filterByTs must contain at least one timestamp; pass null for no timestamp filter");
        }
        return [.. filter];
    }

    internal static RedisKey[] Keys(IReadOnlyList<string> keys)
    {
        var result = new RedisKey[keys.Count];
        for (var i = 0; i < result.Length; i++) result[i] = keys[i];
        return result;
    }

    internal static TsAggregations[] Aggregations(IReadOnlyList<TsAggregations>? aggregations)
        => aggregations is null ? [] : [.. aggregations];

    internal static (RedisKey Key, TimeStamp Timestamp, double Value)[] ToSamples(IReadOnlyCollection<(string key, TimeStamp timestamp, double value)> sequence)
    {
        var result = new (RedisKey Key, TimeStamp Timestamp, double Value)[sequence.Count];
        var i = 0;
        foreach (var (key, timestamp, value) in sequence) result[i++] = (key, timestamp, value);
        return result;
    }

    internal static TimeSeriesLabel[] Labels(IReadOnlyCollection<TimeSeriesLabel>? labels)
        => labels is null ? [] : [.. labels];

    // ALTER distinguishes "leave the labels alone" (null) from "clear them" (empty)
    internal static TimeSeriesLabel[]? LabelsOrNull(IReadOnlyCollection<TimeSeriesLabel>? labels)
        => labels is null ? null : [.. labels];

    // the Ts...Params overloads of the original surface; internal, because the group's own methods take the
    // options as arguments

    internal static ValueTask CreateAsync(this RespTimeSeries timeSeries, RedisKey key, TsCreateParams parameters)
    {
        var frame = CreateFrame(timeSeries.Context, key, parameters.Options, parameters.Labels, writeEmptyLabels: false);
        return timeSeries.Context.SendVoidAsync(ref frame, CommandFlags.None.WithRetryCategory(CommandCategories.WriteAccumulating), default);
    }

    internal static ValueTask AlterAsync(this RespTimeSeries timeSeries, RedisKey key, TsAlterParams parameters)
    {
        var frame = AlterFrame(timeSeries.Context, key, parameters.Options, parameters.Labels, writeEmptyLabels: parameters.Labels is not null);
        return timeSeries.Context.SendVoidAsync(ref frame, CommandFlags.None.WithRetryCategory(CommandCategories.WriteLastWins), default);
    }

    internal static ValueTask<TimeStamp> AddAsync(this RespTimeSeries timeSeries, RedisKey key, TsAddParams parameters)
    {
        var frame = AddFrame(timeSeries.Context, key, parameters.Timestamp, parameters.Value, parameters.Options, parameters.Labels);
        return timeSeries.Context.SendAsync(ref frame, CommandFlags.None.WithRetryCategory(parameters.Category), TimeStampHandler.Instance, default);
    }

    internal static ValueTask<TimeStamp> IncrByAsync(this RespTimeSeries timeSeries, RedisKey key, TsIncrByParams parameters)
    {
        // TsDecrByParams derives from TsIncrByParams; the original surface sends each through its own method
        var frame = IncrByFrame(timeSeries.Context, decrement: false, key, parameters.Value, parameters.Timestamp, parameters.Options, parameters.Labels);
        return timeSeries.Context.SendAsync(ref frame, CommandFlags.None.WithRetryCategory(CommandCategories.WriteAccumulating), TimeStampHandler.Instance, default);
    }

    internal static ValueTask<TimeStamp> DecrByAsync(this RespTimeSeries timeSeries, RedisKey key, TsDecrByParams parameters)
    {
        var frame = IncrByFrame(timeSeries.Context, decrement: true, key, parameters.Value, parameters.Timestamp, parameters.Options, parameters.Labels);
        return timeSeries.Context.SendAsync(ref frame, CommandFlags.None.WithRetryCategory(CommandCategories.WriteAccumulating), TimeStampHandler.Instance, default);
    }
}
