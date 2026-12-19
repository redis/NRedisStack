using NRedisStack.Literals.Enums;
using NRedisStack.DataTypes;
using NRedisStack.RedisStackCommands;
using StackExchange.Redis;
using System.ComponentModel;
using System.Runtime.CompilerServices;
using static NRedisStack.TimeSeriesGroup;

namespace NRedisStack;

/// <summary>
/// The time series commands as <see cref="SerializedCommand"/> values.
/// </summary>
/// <remarks>
/// Superseded by the <c>db.TimeSeries</c> command group. Each builder renders the group's own request and reads
/// it back (see <see cref="LegacyCommand"/>), so what it describes is exactly what the group sends.
/// </remarks>
[Obsolete("The command builders are superseded by the command groups (db.TimeSeries); they will be removed in a future version.")]
public static class TimeSeriesCommandsBuilder
{
    #region Create

    [Obsolete()]
    public static SerializedCommand Create(string key, long? retentionTime = null, IReadOnlyCollection<TimeSeriesLabel>? labels = null, bool? uncompressed = null, long? chunkSizeBytes = null, TsDuplicatePolicy? duplicatePolicy = null)
        => Create(key, new TsCreateParams(new(retentionTime, uncompressed, chunkSizeBytes, duplicatePolicy, null, null), labels));

    public static SerializedCommand Create(string key, TsCreateParams parameters)
    {
        var frame = CreateFrame(LegacyCommand.Context, key, parameters.Options, parameters.Labels, writeEmptyLabels: false);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    #endregion

    #region Update

    [Obsolete()]
    public static SerializedCommand Alter(string key, long? retentionTime = null, long? chunkSizeBytes = null, TsDuplicatePolicy? duplicatePolicy = null, IReadOnlyCollection<TimeSeriesLabel>? labels = null)
        => Alter(key, new TsAlterParams(new(retentionTime, null, chunkSizeBytes, duplicatePolicy, null, null), labels));

    public static SerializedCommand Alter(string key, TsAlterParams parameters)
    {
        var frame = AlterFrame(LegacyCommand.Context, key, parameters.Options, parameters.Labels, writeEmptyLabels: parameters.Labels is not null);
        return LegacyCommand.From(CommandCategories.WriteLastWins, ref frame);
    }

    [Obsolete()]
    public static SerializedCommand Add(string key, TimeStamp timestamp, double value, long? retentionTime = null,
        IReadOnlyCollection<TimeSeriesLabel>? labels = null, bool? uncompressed = null,
        long? chunkSizeBytes = null, TsDuplicatePolicy? duplicatePolicy = null)
        => Add(key, new TsAddParams(timestamp, value, new(retentionTime, uncompressed, chunkSizeBytes, duplicatePolicy, null, null), labels));

    public static SerializedCommand Add(string key, TsAddParams parameters)
    {
        var frame = AddFrame(LegacyCommand.Context, key, parameters.Timestamp, parameters.Value, parameters.Options, parameters.Labels);
        return LegacyCommand.From(parameters.Category, ref frame);
    }

    // TS.MADD has no per-sample ON_DUPLICATE, so the effective duplicate policy is always whatever each
    // series was created with - server-side state we cannot see, and possibly SUM. Unlike TS.ADD there is
    // therefore no call shape we can narrow this to; see TsAddParams.ResolveCategory.
    public static SerializedCommand MAdd(IReadOnlyCollection<(string key, TimeStamp timestamp, double value)> sequence)
    {
        var frame = MAddFrame(LegacyCommand.Context, ToSamples(sequence));
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    [Obsolete()]
    public static SerializedCommand IncrBy(string key, double value, TimeStamp? timestamp = null, long? retentionTime = null, IReadOnlyCollection<TimeSeriesLabel>? labels = null, bool? uncompressed = null, long? chunkSizeBytes = null)
        => IncrBy(key, new TsIncrByParams(value, timestamp, new(retentionTime, uncompressed, chunkSizeBytes, null, null, null), labels));

    public static SerializedCommand IncrBy(string key, TsIncrByParams parameters)
    {
        var frame = IncrByFrame(LegacyCommand.Context, decrement: false, key, parameters.Value, parameters.Timestamp, parameters.Options, parameters.Labels);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    [Obsolete()]
    public static SerializedCommand DecrBy(string key, double value, TimeStamp? timestamp = null, long? retentionTime = null, IReadOnlyCollection<TimeSeriesLabel>? labels = null, bool? uncompressed = null, long? chunkSizeBytes = null)
        => DecrBy(key, new TsDecrByParams(value, timestamp, new(retentionTime, uncompressed, chunkSizeBytes, null, null, null), labels));

    public static SerializedCommand DecrBy(string key, TsDecrByParams parameters)
    {
        var frame = IncrByFrame(LegacyCommand.Context, decrement: true, key, parameters.Value, parameters.Timestamp, parameters.Options, parameters.Labels);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand Del(string key, TimeStamp fromTimeStamp, TimeStamp toTimeStamp)
    {
        var frame = DelFrame(LegacyCommand.Context, key, fromTimeStamp, toTimeStamp);
        return LegacyCommand.From(CommandCategories.WriteLastWins, ref frame);
    }

    #endregion

    #region Aggregation, Compaction, Downsampling

    public static SerializedCommand CreateRule(string sourceKey, TimeSeriesRule rule, long alignTimestamp = 0)
    {
        var frame = CreateRuleFrame(LegacyCommand.Context, sourceKey, rule, alignTimestamp);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand DeleteRule(string sourceKey, string destKey)
    {
        var frame = DeleteRuleFrame(LegacyCommand.Context, sourceKey, destKey);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    #endregion

    #region Query

    public static SerializedCommand Get(string key, bool latest = false)
    {
        var frame = GetFrame(LegacyCommand.Context, key, latest);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand MGet(IReadOnlyCollection<string> filter, bool latest = false,
        bool? withLabels = null, IReadOnlyCollection<string>? selectedLabels = null)
    {
        var frame = MGetFrame(LegacyCommand.Context, Strings(filter), latest, withLabels == true, Strings(selectedLabels));
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    [OverloadResolutionPriority(1)]
    public static SerializedCommand Range(string key,
        TimeStamp fromTimeStamp,
        TimeStamp toTimeStamp,
        bool latest = false,
        IReadOnlyCollection<TimeStamp>? filterByTs = null,
        (double, double)? filterByValue = null,
        long? count = null,
        TimeStamp? align = null,
        TsAggregations aggregation = default,
        long? timeBucket = null,
        TsBucketTimestamps? bt = null,
        bool empty = false)
    {
        var frame = RangeFrame(LegacyCommand.Context, reverse: false, key, fromTimeStamp, toTimeStamp, latest,
            TimeStamps(filterByTs), filterByValue, count, align, aggregation, timeBucket, bt, empty);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    // retained for binary compatibility with 1.4.0-1.6.0 (filterByValue was (long, long)); de-prioritised
    // and hidden so the (double, double) overload always wins overload resolution for new callers.
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public static SerializedCommand Range(string key,
        TimeStamp fromTimeStamp,
        TimeStamp toTimeStamp,
        bool latest = false,
        IReadOnlyCollection<TimeStamp>? filterByTs = null,
        (long, long)? filterByValue = null,
        long? count = null,
        TimeStamp? align = null,
        TsAggregations aggregation = default,
        long? timeBucket = null,
        TsBucketTimestamps? bt = null,
        bool empty = false) =>
        Range(key, fromTimeStamp, toTimeStamp, latest, filterByTs, filterByValue, count, align, aggregation, timeBucket, bt, empty);

    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public static SerializedCommand Range(string key,
        TimeStamp fromTimeStamp,
        TimeStamp toTimeStamp,
        bool latest = false,
        IReadOnlyCollection<TimeStamp>? filterByTs = null,
        (long, long)? filterByValue = null,
        long? count = null,
        TimeStamp? align = null,
        TsAggregation? aggregation = null,
        long? timeBucket = null,
        TsBucketTimestamps? bt = null,
        bool empty = false) =>
        Range(key, fromTimeStamp, toTimeStamp, latest, filterByTs, filterByValue, count, align, (TsAggregations)aggregation, timeBucket, bt, empty);

    [OverloadResolutionPriority(1)]
    public static SerializedCommand RevRange(string key,
        TimeStamp fromTimeStamp,
        TimeStamp toTimeStamp,
        bool latest = false,
        IReadOnlyCollection<TimeStamp>? filterByTs = null,
        (double, double)? filterByValue = null,
        long? count = null,
        TimeStamp? align = null,
        TsAggregations aggregation = default,
        long? timeBucket = null,
        TsBucketTimestamps? bt = null,
        bool empty = false)
    {
        var frame = RangeFrame(LegacyCommand.Context, reverse: true, key, fromTimeStamp, toTimeStamp, latest,
            TimeStamps(filterByTs), filterByValue, count, align, aggregation, timeBucket, bt, empty);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    // retained for binary compatibility with 1.4.0-1.6.0 (filterByValue was (long, long)); de-prioritised
    // and hidden so the (double, double) overload always wins overload resolution for new callers.
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public static SerializedCommand RevRange(string key,
        TimeStamp fromTimeStamp,
        TimeStamp toTimeStamp,
        bool latest = false,
        IReadOnlyCollection<TimeStamp>? filterByTs = null,
        (long, long)? filterByValue = null,
        long? count = null,
        TimeStamp? align = null,
        TsAggregations aggregation = default,
        long? timeBucket = null,
        TsBucketTimestamps? bt = null,
        bool empty = false) =>
        RevRange(key, fromTimeStamp, toTimeStamp, latest, filterByTs, filterByValue, count, align, aggregation, timeBucket, bt, empty);

    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public static SerializedCommand RevRange(string key,
        TimeStamp fromTimeStamp,
        TimeStamp toTimeStamp,
        bool latest = false,
        IReadOnlyCollection<TimeStamp>? filterByTs = null,
        (long, long)? filterByValue = null,
        long? count = null,
        TimeStamp? align = null,
        TsAggregation? aggregation = null,
        long? timeBucket = null,
        TsBucketTimestamps? bt = null,
        bool empty = false) =>
        RevRange(key, fromTimeStamp, toTimeStamp, latest, filterByTs, filterByValue, count, align, (TsAggregations)aggregation, timeBucket, bt, empty);

    [OverloadResolutionPriority(2)]
    public static SerializedCommand MRange(
        TimeStamp fromTimeStamp,
        TimeStamp toTimeStamp,
        IReadOnlyCollection<string> filter,
        TimeSeriesRangeFlags flags = TimeSeriesRangeFlags.None,
        IReadOnlyCollection<TimeStamp>? filterByTs = null,
        (double, double)? filterByValue = null,
        IReadOnlyCollection<string>? selectLabels = null,
        long? count = null,
        TimeStamp? align = null,
        TsAggregations aggregation = default,
        long? timeBucket = null,
        TsBucketTimestamps? bt = null,
        (string, TsReduce)? groupbyTuple = null)
    {
        var frame = MRangeFrame(LegacyCommand.Context, reverse: false, fromTimeStamp, toTimeStamp, Strings(filter), flags,
            TimeStamps(filterByTs), filterByValue, Strings(selectLabels), count, align, aggregation, timeBucket, bt, groupbyTuple);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    [OverloadResolutionPriority(1)]
    public static SerializedCommand MRange(
        TimeStamp fromTimeStamp,
        TimeStamp toTimeStamp,
        IReadOnlyCollection<string> filter,
        bool latest = false,
        IReadOnlyCollection<TimeStamp>? filterByTs = null,
        (double, double)? filterByValue = null,
        bool? withLabels = null,
        IReadOnlyCollection<string>? selectLabels = null,
        long? count = null,
        TimeStamp? align = null,
        TsAggregations aggregation = default,
        long? timeBucket = null,
        TsBucketTimestamps? bt = null,
        bool empty = false,
        (string, TsReduce)? groupbyTuple = null)
    {
        return MRange(fromTimeStamp, toTimeStamp, filter, ToRangeFlags(latest, withLabels, empty),
            filterByTs, filterByValue, selectLabels, count, align, aggregation, timeBucket, bt, groupbyTuple);
    }

    // retained for binary compatibility with 1.4.0-1.6.0 (filterByValue was (long, long)); de-prioritised
    // and hidden so the (double, double) overload always wins overload resolution for new callers.
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public static SerializedCommand MRange(
        TimeStamp fromTimeStamp,
        TimeStamp toTimeStamp,
        IReadOnlyCollection<string> filter,
        bool latest = false,
        IReadOnlyCollection<TimeStamp>? filterByTs = null,
        (long, long)? filterByValue = null,
        bool? withLabels = null,
        IReadOnlyCollection<string>? selectLabels = null,
        long? count = null,
        TimeStamp? align = null,
        TsAggregations aggregation = default,
        long? timeBucket = null,
        TsBucketTimestamps? bt = null,
        bool empty = false,
        (string, TsReduce)? groupbyTuple = null) =>
        MRange(fromTimeStamp, toTimeStamp, filter, latest, filterByTs, filterByValue, withLabels, selectLabels, count, align, aggregation, timeBucket, bt, empty, groupbyTuple);

    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public static SerializedCommand MRange(
        TimeStamp fromTimeStamp,
        TimeStamp toTimeStamp,
        IReadOnlyCollection<string> filter,
        bool latest = false,
        IReadOnlyCollection<TimeStamp>? filterByTs = null,
        (long, long)? filterByValue = null,
        bool? withLabels = null,
        IReadOnlyCollection<string>? selectLabels = null,
        long? count = null,
        TimeStamp? align = null,
        TsAggregation? aggregation = null,
        long? timeBucket = null,
        TsBucketTimestamps? bt = null,
        bool empty = false,
        (string, TsReduce)? groupbyTuple = null) =>
        MRange(fromTimeStamp, toTimeStamp, filter, latest, filterByTs, filterByValue, withLabels, selectLabels, count, align, (TsAggregations)aggregation, timeBucket, bt, empty, groupbyTuple);

    [OverloadResolutionPriority(2)]
    public static SerializedCommand MRevRange(
        TimeStamp fromTimeStamp,
        TimeStamp toTimeStamp,
        IReadOnlyCollection<string> filter,
        TimeSeriesRangeFlags flags = TimeSeriesRangeFlags.None,
        IReadOnlyCollection<TimeStamp>? filterByTs = null,
        (double, double)? filterByValue = null,
        IReadOnlyCollection<string>? selectLabels = null,
        long? count = null,
        TimeStamp? align = null,
        TsAggregations aggregation = default,
        long? timeBucket = null,
        TsBucketTimestamps? bt = null,
        (string, TsReduce)? groupbyTuple = null)
    {
        var frame = MRangeFrame(LegacyCommand.Context, reverse: true, fromTimeStamp, toTimeStamp, Strings(filter), flags,
            TimeStamps(filterByTs), filterByValue, Strings(selectLabels), count, align, aggregation, timeBucket, bt, groupbyTuple);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    [OverloadResolutionPriority(1)]
    public static SerializedCommand MRevRange(
        TimeStamp fromTimeStamp,
        TimeStamp toTimeStamp,
        IReadOnlyCollection<string> filter,
        bool latest = false,
        IReadOnlyCollection<TimeStamp>? filterByTs = null,
        (double, double)? filterByValue = null,
        bool? withLabels = null,
        IReadOnlyCollection<string>? selectLabels = null,
        long? count = null,
        TimeStamp? align = null,
        TsAggregations aggregation = default,
        long? timeBucket = null,
        TsBucketTimestamps? bt = null,
        bool empty = false,
        (string, TsReduce)? groupbyTuple = null)
    {
        return MRevRange(fromTimeStamp, toTimeStamp, filter, ToRangeFlags(latest, withLabels, empty),
            filterByTs, filterByValue, selectLabels, count, align, aggregation, timeBucket, bt, groupbyTuple);
    }

    // retained for binary compatibility with 1.4.0-1.6.0 (filterByValue was (long, long)); de-prioritised
    // and hidden so the (double, double) overload always wins overload resolution for new callers.
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public static SerializedCommand MRevRange(
        TimeStamp fromTimeStamp,
        TimeStamp toTimeStamp,
        IReadOnlyCollection<string> filter,
        bool latest = false,
        IReadOnlyCollection<TimeStamp>? filterByTs = null,
        (long, long)? filterByValue = null,
        bool? withLabels = null,
        IReadOnlyCollection<string>? selectLabels = null,
        long? count = null,
        TimeStamp? align = null,
        TsAggregations aggregation = default,
        long? timeBucket = null,
        TsBucketTimestamps? bt = null,
        bool empty = false,
        (string, TsReduce)? groupbyTuple = null) =>
        MRevRange(fromTimeStamp, toTimeStamp, filter, latest, filterByTs, filterByValue, withLabels, selectLabels, count, align, aggregation, timeBucket, bt, empty, groupbyTuple);

    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public static SerializedCommand MRevRange(
        TimeStamp fromTimeStamp,
        TimeStamp toTimeStamp,
        IReadOnlyCollection<string> filter,
        bool latest = false,
        IReadOnlyCollection<TimeStamp>? filterByTs = null,
        (long, long)? filterByValue = null,
        bool? withLabels = null,
        IReadOnlyCollection<string>? selectLabels = null,
        long? count = null,
        TimeStamp? align = null,
        TsAggregation? aggregation = null,
        long? timeBucket = null,
        TsBucketTimestamps? bt = null,
        bool empty = false,
        (string, TsReduce)? groupbyTuple = null) =>
        MRevRange(fromTimeStamp, toTimeStamp, filter, latest, filterByTs, filterByValue, withLabels, selectLabels, count, align, (TsAggregations)aggregation, timeBucket, bt, empty, groupbyTuple);

    #endregion

    #region General

    public static SerializedCommand Info(string key, bool debug = false)
    {
        var frame = InfoFrame(LegacyCommand.Context, key, debug);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand QueryIndex(IReadOnlyCollection<string> filter)
    {
        var frame = QueryIndexFrame(LegacyCommand.Context, Strings(filter));
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    // FILTER is optional for TS.QUERYLABELS (omitting it queries all indexed series); an empty collection is
    // treated the same as "no filter" so we never emit a bare FILTER keyword (which the server rejects).
    public static SerializedCommand QueryLabelNames(IReadOnlyCollection<string>? filter = null)
    {
        var frame = QueryLabelsFrame(LegacyCommand.Context, label: null, Strings(filter));
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand QueryLabelValues(string label, IReadOnlyCollection<string>? filter = null)
    {
        var frame = QueryLabelsFrame(LegacyCommand.Context, label, Strings(filter));
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand NRange(
        IReadOnlyList<string> keys,
        TimeStamp fromTimeStamp,
        TimeStamp toTimeStamp,
        TimeSeriesRangeFlags flags = TimeSeriesRangeFlags.None,
        IReadOnlyCollection<TimeStamp>? filterByTs = null,
        (double, double)? filterByValue = null,
        long? count = null,
        TimeStamp? align = null,
        IReadOnlyList<TsAggregations>? aggregations = null,
        long? timeBucket = null,
        TsBucketTimestamps? bt = null)
    {
        var frame = NRangeFrame(LegacyCommand.Context, reverse: false, Keys(keys), fromTimeStamp, toTimeStamp, flags,
            TimeStamps(filterByTs), filterByValue, count, align, Aggregations(aggregations), timeBucket, bt);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand NRevRange(
        IReadOnlyList<string> keys,
        TimeStamp fromTimeStamp,
        TimeStamp toTimeStamp,
        TimeSeriesRangeFlags flags = TimeSeriesRangeFlags.None,
        IReadOnlyCollection<TimeStamp>? filterByTs = null,
        (double, double)? filterByValue = null,
        long? count = null,
        TimeStamp? align = null,
        IReadOnlyList<TsAggregations>? aggregations = null,
        long? timeBucket = null,
        TsBucketTimestamps? bt = null)
    {
        var frame = NRangeFrame(LegacyCommand.Context, reverse: true, Keys(keys), fromTimeStamp, toTimeStamp, flags,
            TimeStamps(filterByTs), filterByValue, count, align, Aggregations(aggregations), timeBucket, bt);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    // Note: the server's BLOCK group is intentionally not exposed - blocking does not compose with the
    // SE.Redis multiplexer - so this only ever builds the immediate-return form.
    public static SerializedCommand Read(string key, TimeStamp timestamp, long? maxCount = null)
    {
        var frame = ReadFrame(LegacyCommand.Context, key, timestamp, maxCount);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    #endregion
}
