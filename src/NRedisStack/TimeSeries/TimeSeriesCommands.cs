using StackExchange.Redis;
using NRedisStack.Literals.Enums;
using NRedisStack.DataTypes;
using System.ComponentModel;
using System.Runtime.CompilerServices;
using static NRedisStack.RedisStackCommands.LegacyResults;
using static NRedisStack.TimeSeriesGroup;

namespace NRedisStack;

/// <summary>
/// The original synchronous time series surface, served from the <see cref="RespTimeSeries"/> group.
/// </summary>
/// <remarks>
/// These methods send through a <b>blocking</b> context (<c>db.Context.Blocking()</c>), so every
/// <see cref="ValueTask"/> comes back already completed and reading it is not a wait.
/// </remarks>
public class TimeSeriesCommands : TimeSeriesCommandsAsync, ITimeSeriesCommands
{
    private readonly IDatabase _db;
    private readonly RespTimeSeries _blocking;

    public TimeSeriesCommands(IDatabase db) : base(db)
    {
        _db = db;
        _blocking = db.Context.Blocking().TimeSeries;
    }

    private RespTimeSeries Group
    {
        get
        {
            _db.SetLibraryInfoOnce();
            return _blocking;
        }
    }

    #region Create

    /// <inheritdoc/>
    [Obsolete("Please use the other method with TsCreateParams and check related builder TsCreateParamsBuilder to build parameters.")]
    public bool Create(string key, long? retentionTime = null, IReadOnlyCollection<TimeSeriesLabel>? labels = null, bool? uncompressed = null, long? chunkSizeBytes = null, TsDuplicatePolicy? duplicatePolicy = null)
    {
        return True(Group.CreateAsync(key, retentionTime, Labels(labels), uncompressed, chunkSizeBytes, duplicatePolicy));
    }

    /// <inheritdoc/>
    public bool Create(string key, TsCreateParams parameters) => True(Group.CreateAsync(key, parameters));

    #endregion

    #region Update

    /// <inheritdoc/>
    [Obsolete("Please use the other method with TsAlterParams and check related builder TsAlterParamsBuilder to build parameters.")]
    public bool Alter(string key, long? retentionTime = null, long? chunkSizeBytes = null, TsDuplicatePolicy? duplicatePolicy = null, IReadOnlyCollection<TimeSeriesLabel>? labels = null)
    {
        return True(Group.AlterAsync(key, retentionTime, chunkSizeBytes, duplicatePolicy, LabelsOrNull(labels)));
    }

    /// <inheritdoc/>
    public bool Alter(string key, TsAlterParams parameters) => True(Group.AlterAsync(key, parameters));

    /// <inheritdoc/>
    [Obsolete("Please use the other method with TsAddParams and check related builder TsAddParamsBuilder to build parameters.")]
    public TimeStamp Add(string key, TimeStamp timestamp, double value, long? retentionTime = null,
        IReadOnlyCollection<TimeSeriesLabel>? labels = null, bool? uncompressed = null,
        long? chunkSizeBytes = null, TsDuplicatePolicy? duplicatePolicy = null)
    {
        return Result(Group.AddAsync(key, timestamp, value, retentionTime, Labels(labels), uncompressed, chunkSizeBytes, duplicatePolicy));
    }

    /// <inheritdoc/>
    public TimeStamp Add(string key, TsAddParams parameters) => Result(Group.AddAsync(key, parameters));

    /// <inheritdoc/>
    public IReadOnlyList<TimeStamp> MAdd(IReadOnlyCollection<(string key, TimeStamp timestamp, double value)> sequence)
    {
        return AsList(Group.MAddAsync(ToSamples(sequence)));
    }

    /// <inheritdoc/>
    [Obsolete("Please use the other method with TsIncrByParams and check related builder TsIncryByParamsBuilder to build parameters.")]
    public TimeStamp IncrBy(string key, double value, TimeStamp? timestamp = null, long? retentionTime = null, IReadOnlyCollection<TimeSeriesLabel>? labels = null, bool? uncompressed = null, long? chunkSizeBytes = null)
    {
        return Result(Group.IncrByAsync(key, value, timestamp, retentionTime, Labels(labels), uncompressed, chunkSizeBytes));
    }

    /// <inheritdoc/>
    public TimeStamp IncrBy(string key, TsIncrByParams parameters) => Result(Group.IncrByAsync(key, parameters));

    /// <inheritdoc/>
    [Obsolete("Please use the other method with TsDecrByParams and check related builder TsDecryByParamsBuilder to build parameters.")]
    public TimeStamp DecrBy(string key, double value, TimeStamp? timestamp = null, long? retentionTime = null, IReadOnlyCollection<TimeSeriesLabel>? labels = null, bool? uncompressed = null, long? chunkSizeBytes = null)
    {
        return Result(Group.DecrByAsync(key, value, timestamp, retentionTime, Labels(labels), uncompressed, chunkSizeBytes));
    }

    /// <inheritdoc/>
    public TimeStamp DecrBy(string key, TsDecrByParams parameters) => Result(Group.DecrByAsync(key, parameters));

    /// <inheritdoc/>
    public long Del(string key, TimeStamp fromTimeStamp, TimeStamp toTimeStamp)
    {
        return Result(Group.DelAsync(key, fromTimeStamp, toTimeStamp));
    }

    #endregion

    #region Aggregation, Compaction, Downsampling

    /// <inheritdoc/>
    public bool CreateRule(string sourceKey, TimeSeriesRule rule, long alignTimestamp = 0)
    {
        return True(Group.CreateRuleAsync(sourceKey, rule, alignTimestamp));
    }

    /// <inheritdoc/>
    public bool DeleteRule(string sourceKey, string destKey)
    {
        return True(Group.DeleteRuleAsync(sourceKey, destKey));
    }

    #endregion

    #region Query

    /// <inheritdoc/>
    public TimeSeriesTuple? Get(string key, bool latest = false)
    {
        return Result(Group.GetAsync(key, latest));
    }

    /// <inheritdoc/>
    public IReadOnlyList<(string key, IReadOnlyList<TimeSeriesLabel> labels, TimeSeriesTuple value)> MGet(IReadOnlyCollection<string> filter, bool latest = false,
        bool? withLabels = null, IReadOnlyCollection<string>? selectedLabels = null)
    {
        return AsList(Group.MGetAsync(Strings(filter), latest, withLabels == true, Strings(selectedLabels)));
    }

    /// <inheritdoc/>
    [OverloadResolutionPriority(1)]
    public IReadOnlyList<TimeSeriesTuple> Range(string key,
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
        return AsList(Group.RangeAsync(key, fromTimeStamp, toTimeStamp, latest, TimeStamps(filterByTs), filterByValue, count, align, aggregation, timeBucket, bt, empty));
    }

    /// <inheritdoc/>
    // retained for binary compatibility with 1.4.0-1.6.0 (filterByValue was (long, long)); de-prioritised
    // and hidden so the (double, double) overload always wins overload resolution for new callers.
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public IReadOnlyList<TimeSeriesTuple> Range(string key,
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
        bool empty = false)
    {
        return Range(key, fromTimeStamp, toTimeStamp, latest, filterByTs, filterByValue, count, align, aggregation, timeBucket, bt, empty);
    }

    /// <inheritdoc/>
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public IReadOnlyList<TimeSeriesTuple> Range(string key,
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
        bool empty = false)
    {
        return Range(key, fromTimeStamp, toTimeStamp, latest, filterByTs, filterByValue, count, align, (TsAggregations)aggregation, timeBucket, bt, empty);
    }

    /// <inheritdoc/>
    [OverloadResolutionPriority(1)]
    public IReadOnlyList<TimeSeriesTuple> RevRange(string key,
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
        return AsList(Group.RevRangeAsync(key, fromTimeStamp, toTimeStamp, latest, TimeStamps(filterByTs), filterByValue, count, align, aggregation, timeBucket, bt, empty));
    }

    /// <inheritdoc/>
    // retained for binary compatibility with 1.4.0-1.6.0 (filterByValue was (long, long)); de-prioritised
    // and hidden so the (double, double) overload always wins overload resolution for new callers.
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public IReadOnlyList<TimeSeriesTuple> RevRange(string key,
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
        bool empty = false)
    {
        return RevRange(key, fromTimeStamp, toTimeStamp, latest, filterByTs, filterByValue, count, align, aggregation, timeBucket, bt, empty);
    }

    /// <inheritdoc/>
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public IReadOnlyList<TimeSeriesTuple> RevRange(string key,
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
        bool empty = false)
    {
        return RevRange(key, fromTimeStamp, toTimeStamp, latest, filterByTs, filterByValue, count, align, (TsAggregations)aggregation, timeBucket, bt, empty);
    }

    /// <inheritdoc/>
    [OverloadResolutionPriority(2)]
    public IReadOnlyList<(string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)> MRange(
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
        return AsList(Group.MRangeAsync(fromTimeStamp, toTimeStamp, Strings(filter), flags, TimeStamps(filterByTs), filterByValue, Strings(selectLabels), count, align, aggregation, timeBucket, bt, groupbyTuple));
    }

    /// <inheritdoc/>
    [OverloadResolutionPriority(1)]
    public IReadOnlyList<(string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)> MRange(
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
        return AsList(Group.MRangeAsync(fromTimeStamp, toTimeStamp, Strings(filter), ToRangeFlags(latest, withLabels, empty), TimeStamps(filterByTs), filterByValue, Strings(selectLabels), count, align, aggregation, timeBucket, bt, groupbyTuple));
    }

    /// <inheritdoc/>
    // retained for binary compatibility with 1.4.0-1.6.0 (filterByValue was (long, long)); de-prioritised
    // and hidden so the (double, double) overload always wins overload resolution for new callers.
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public IReadOnlyList<(string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)> MRange(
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
        (string, TsReduce)? groupbyTuple = null)
    {
        return MRange(fromTimeStamp, toTimeStamp, filter, latest, filterByTs, filterByValue, withLabels, selectLabels, count, align, aggregation, timeBucket, bt, empty, groupbyTuple);
    }

    /// <inheritdoc/>
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public IReadOnlyList<(string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)> MRange(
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
        (string, TsReduce)? groupbyTuple = null)
    {
        return MRange(fromTimeStamp, toTimeStamp, filter, latest, filterByTs, filterByValue, withLabels, selectLabels, count, align, (TsAggregations)aggregation, timeBucket, bt, empty, groupbyTuple);
    }

    /// <inheritdoc/>
    [OverloadResolutionPriority(2)]
    public IReadOnlyList<(string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)> MRevRange(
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
        return AsList(Group.MRevRangeAsync(fromTimeStamp, toTimeStamp, Strings(filter), flags, TimeStamps(filterByTs), filterByValue, Strings(selectLabels), count, align, aggregation, timeBucket, bt, groupbyTuple));
    }

    /// <inheritdoc/>
    [OverloadResolutionPriority(1)]
    public IReadOnlyList<(string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)> MRevRange(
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
        return AsList(Group.MRevRangeAsync(fromTimeStamp, toTimeStamp, Strings(filter), ToRangeFlags(latest, withLabels, empty), TimeStamps(filterByTs), filterByValue, Strings(selectLabels), count, align, aggregation, timeBucket, bt, groupbyTuple));
    }

    /// <inheritdoc/>
    // retained for binary compatibility with 1.4.0-1.6.0 (filterByValue was (long, long)); de-prioritised
    // and hidden so the (double, double) overload always wins overload resolution for new callers.
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public IReadOnlyList<(string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)> MRevRange(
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
        (string, TsReduce)? groupbyTuple = null)
    {
        return MRevRange(fromTimeStamp, toTimeStamp, filter, latest, filterByTs, filterByValue, withLabels, selectLabels, count, align, aggregation, timeBucket, bt, empty, groupbyTuple);
    }

    /// <inheritdoc/>
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public IReadOnlyList<(string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)> MRevRange(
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
        (string, TsReduce)? groupbyTuple = null)
    {
        return MRevRange(fromTimeStamp, toTimeStamp, filter, latest, filterByTs, filterByValue, withLabels, selectLabels, count, align, (TsAggregations)aggregation, timeBucket, bt, empty, groupbyTuple);
    }

    #endregion

    #region General

    /// <inheritdoc/>
    public TimeSeriesInformation Info(string key, bool debug = false)
    {
        return Result(Group.InfoAsync(key, debug));
    }

    /// <inheritdoc/>
    public IReadOnlyList<string> QueryIndex(IReadOnlyCollection<string> filter)
    {
        return AsList(Group.QueryIndexAsync(Strings(filter)));
    }

    /// <inheritdoc/>
    public IReadOnlyList<string> QueryLabelNames(IReadOnlyCollection<string>? filter = null)
    {
        return AsList(Group.QueryLabelNamesAsync(Strings(filter)));
    }

    /// <inheritdoc/>
    public IReadOnlyList<string> QueryLabelValues(string label, IReadOnlyCollection<string>? filter = null)
    {
        return AsList(Group.QueryLabelValuesAsync(label, Strings(filter)));
    }

    /// <inheritdoc/>
    public IReadOnlyList<TimeSeriesPivotRow> NRange(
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
        return AsList(Group.NRangeAsync(Keys(keys), fromTimeStamp, toTimeStamp, flags, TimeStamps(filterByTs), filterByValue, count, align, Aggregations(aggregations), timeBucket, bt));
    }

    /// <inheritdoc/>
    public IReadOnlyList<TimeSeriesPivotRow> NRevRange(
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
        return AsList(Group.NRevRangeAsync(Keys(keys), fromTimeStamp, toTimeStamp, flags, TimeStamps(filterByTs), filterByValue, count, align, Aggregations(aggregations), timeBucket, bt));
    }

    /// <inheritdoc/>
    public IReadOnlyList<TimeSeriesTuple> Read(string key, TimeStamp timestamp, long? maxCount = null)
    {
        return AsList(Group.ReadAsync(key, timestamp, maxCount));
    }

    /// <inheritdoc/>
    public IEnumerable<TimeSeriesTuple> ReadEnumerable(string key, TimeStamp fromTimeStamp, long? batchSize = null)
    {
        TimeStamp cursor = fromTimeStamp;
        while (true)
        {
            var batch = Read(key, cursor, batchSize);
            if (batch.Count == 0) yield break;
            foreach (var tuple in batch) yield return tuple;
            // stop when the page is not full (drained); otherwise advance the cursor past the last sample.
            if (batchSize is not { } size || batch.Count < size) yield break;
            long last = batch[batch.Count - 1].Time;
            // a full page ending at the max timestamp is drained: nothing can exist beyond it, and last + 1
            // would overflow to a negative cursor and issue an invalid TS.READ. Terminate cleanly instead.
            if (last == long.MaxValue) yield break;
            cursor = last + 1;
        }
    }

    #endregion
}
