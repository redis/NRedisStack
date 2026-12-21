using StackExchange.Redis;
using NRedisStack.Literals.Enums;
using NRedisStack.DataTypes;
using System.ComponentModel;
using System.Runtime.CompilerServices;
using static NRedisStack.RedisStackCommands.LegacyResults;
using static NRedisStack.TimeSeriesGroup;

namespace NRedisStack;

/// <summary>
/// The original time series surface, served from the <see cref="RespTimeSeries"/> group.
/// </summary>
/// <remarks>
/// Every method here is a thin proxy: <c>db.TimeSeries.XxxAsync(...)</c> plus whatever adaptation the old signature
/// needs. New code should use the group, whose <see cref="ValueTask"/> methods take a flags argument and a
/// cancellation token.
/// </remarks>
public class TimeSeriesCommandsAsync : ITimeSeriesCommandsAsync
{
    private readonly IDatabaseAsync _db;
    private readonly RespTimeSeries _group;

    public TimeSeriesCommandsAsync(IDatabaseAsync db)
    {
        _db = db;
        _group = db.TimeSeries;
    }

    private RespTimeSeries Group
    {
        get
        {
            _db.SetLibraryInfoOnce();
            return _group;
        }
    }

    #region Create

    /// <inheritdoc/>
    [Obsolete("Please use the other method with TsCreateParams and check related builder TsCreateParamsBuilder to build parameters.")]
    public Task<bool> CreateAsync(string key, long? retentionTime = null, IReadOnlyCollection<TimeSeriesLabel>? labels = null, bool? uncompressed = null, long? chunkSizeBytes = null, TsDuplicatePolicy? duplicatePolicy = null)
    {
        return _db.AsTask(TrueAsync(Group.CreateAsync(key, retentionTime, Labels(labels), uncompressed, chunkSizeBytes, duplicatePolicy)));
    }

    /// <inheritdoc/>
    public Task<bool> CreateAsync(string key, TsCreateParams parameters) => _db.AsTask(TrueAsync(Group.CreateAsync(key, parameters)));

    #endregion

    #region Update

    /// <inheritdoc/>
    [Obsolete("Please use the other method with TsAlterParams and check related builder TsAlterParamsBuilder to build parameters.")]
    public Task<bool> AlterAsync(string key, long? retentionTime = null, long? chunkSizeBytes = null, TsDuplicatePolicy? duplicatePolicy = null, IReadOnlyCollection<TimeSeriesLabel>? labels = null)
    {
        return _db.AsTask(TrueAsync(Group.AlterAsync(key, retentionTime, chunkSizeBytes, duplicatePolicy, LabelsOrNull(labels))));
    }

    /// <inheritdoc/>
    public Task<bool> AlterAsync(string key, TsAlterParams parameters) => _db.AsTask(TrueAsync(Group.AlterAsync(key, parameters)));

    /// <inheritdoc/>
    [Obsolete("Please use the other method with TsAddParams and check related builder TsAddParamsBuilder to build parameters.")]
    public Task<TimeStamp> AddAsync(string key, TimeStamp timestamp, double value, long? retentionTime = null, IReadOnlyCollection<TimeSeriesLabel>? labels = null, bool? uncompressed = null, long? chunkSizeBytes = null, TsDuplicatePolicy? duplicatePolicy = null)
    {
        return _db.AsTask(Group.AddAsync(key, timestamp, value, retentionTime, Labels(labels), uncompressed, chunkSizeBytes, duplicatePolicy));
    }

    /// <inheritdoc/>
    public Task<TimeStamp> AddAsync(string key, TsAddParams parameters) => _db.AsTask(Group.AddAsync(key, parameters));

    /// <inheritdoc/>
    public Task<IReadOnlyList<TimeStamp>> MAddAsync(IReadOnlyCollection<(string key, TimeStamp timestamp, double value)> sequence)
    {
        return _db.AsTask(AsListAsync(Group.MAddAsync(ToSamples(sequence))));
    }

    /// <inheritdoc/>
    [Obsolete("Please use the other method with TsIncrByParams and check related builder TsIncryByParamsBuilder to build parameters.")]
    public Task<TimeStamp> IncrByAsync(string key, double value, TimeStamp? timestamp = null, long? retentionTime = null, IReadOnlyCollection<TimeSeriesLabel>? labels = null, bool? uncompressed = null, long? chunkSizeBytes = null)
    {
        return _db.AsTask(Group.IncrByAsync(key, value, timestamp, retentionTime, Labels(labels), uncompressed, chunkSizeBytes));
    }


    public Task<TimeStamp> IncrByAsync(string key, TsIncrByParams parameters) => _db.AsTask(Group.IncrByAsync(key, parameters));


    /// <inheritdoc/>
    [Obsolete("Please use the other method with TsDecrByParams and check related builder TsDecryByParamsBuilder to build parameters.")]
    public Task<TimeStamp> DecrByAsync(string key, double value, TimeStamp? timestamp = null, long? retentionTime = null, IReadOnlyCollection<TimeSeriesLabel>? labels = null, bool? uncompressed = null, long? chunkSizeBytes = null)
    {
        return _db.AsTask(Group.DecrByAsync(key, value, timestamp, retentionTime, Labels(labels), uncompressed, chunkSizeBytes));
    }

    public Task<TimeStamp> DecrByAsync(string key, TsDecrByParams parameters) => _db.AsTask(Group.DecrByAsync(key, parameters));

    /// <inheritdoc/>
    public Task<long> DelAsync(string key, TimeStamp fromTimeStamp, TimeStamp toTimeStamp)
    {
        return _db.AsTask(Group.DelAsync(key, fromTimeStamp, toTimeStamp));
    }

    #endregion

    #region Aggregation, Compaction, Downsampling

    /// <inheritdoc/>
    public Task<bool> CreateRuleAsync(string sourceKey, TimeSeriesRule rule, long alignTimestamp = 0)
    {
        return _db.AsTask(TrueAsync(Group.CreateRuleAsync(sourceKey, rule, alignTimestamp)));
    }

    /// <inheritdoc/>
    public Task<bool> DeleteRuleAsync(string sourceKey, string destKey)
    {
        return _db.AsTask(TrueAsync(Group.DeleteRuleAsync(sourceKey, destKey)));
    }

    #endregion

    #region Query

    /// <inheritdoc/>
    public Task<TimeSeriesTuple?> GetAsync(string key, bool latest = false)
    {
        return _db.AsTask(Group.GetAsync(key, latest));
    }

    /// <inheritdoc/>
    public Task<IReadOnlyList<(string key, IReadOnlyList<TimeSeriesLabel> labels, TimeSeriesTuple value)>> MGetAsync(IReadOnlyCollection<string> filter, bool latest = false,
        bool? withLabels = null, IReadOnlyCollection<string>? selectedLabels = null)
    {
        return _db.AsTask(AsListAsync(Group.MGetAsync(Strings(filter), latest, withLabels == true, Strings(selectedLabels))));
    }

    /// <inheritdoc/>
    [OverloadResolutionPriority(1)]
    public Task<IReadOnlyList<TimeSeriesTuple>> RangeAsync(string key,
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
        return _db.AsTask(AsListAsync(Group.RangeAsync(key, fromTimeStamp, toTimeStamp, latest, TimeStamps(filterByTs), filterByValue, count, align, aggregation, timeBucket, bt, empty)));
    }

    /// <inheritdoc/>
    // retained for binary compatibility with 1.4.0-1.6.0 (filterByValue was (long, long)); de-prioritised
    // and hidden so the (double, double) overload always wins overload resolution for new callers.
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public async Task<IReadOnlyList<TimeSeriesTuple>> RangeAsync(string key,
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
        return await RangeAsync(key, fromTimeStamp, toTimeStamp, latest, filterByTs, filterByValue, count, align, aggregation, timeBucket, bt, empty);
    }

    /// <inheritdoc/>
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public async Task<IReadOnlyList<TimeSeriesTuple>> RangeAsync(string key,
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
        return await RangeAsync(key, fromTimeStamp, toTimeStamp, latest, filterByTs, filterByValue, count, align, (TsAggregations)aggregation, timeBucket, bt, empty);
    }

    /// <inheritdoc/>
    [OverloadResolutionPriority(1)]
    public Task<IReadOnlyList<TimeSeriesTuple>> RevRangeAsync(string key,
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
        return _db.AsTask(AsListAsync(Group.RevRangeAsync(key, fromTimeStamp, toTimeStamp, latest, TimeStamps(filterByTs), filterByValue, count, align, aggregation, timeBucket, bt, empty)));
    }

    /// <inheritdoc/>
    // retained for binary compatibility with 1.4.0-1.6.0 (filterByValue was (long, long)); de-prioritised
    // and hidden so the (double, double) overload always wins overload resolution for new callers.
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public async Task<IReadOnlyList<TimeSeriesTuple>> RevRangeAsync(string key,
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
        return await RevRangeAsync(key, fromTimeStamp, toTimeStamp, latest, filterByTs, filterByValue, count, align, aggregation, timeBucket, bt, empty);
    }

    /// <inheritdoc/>
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public async Task<IReadOnlyList<TimeSeriesTuple>> RevRangeAsync(string key,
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
        return await RevRangeAsync(key, fromTimeStamp, toTimeStamp, latest, filterByTs, filterByValue, count, align, (TsAggregations)aggregation, timeBucket, bt, empty);
    }

    /// <inheritdoc/>
    [OverloadResolutionPriority(2)]
    public Task<IReadOnlyList<(string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)>> MRangeAsync(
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
        return _db.AsTask(AsListAsync(Group.MRangeAsync(fromTimeStamp, toTimeStamp, Strings(filter), flags, TimeStamps(filterByTs), filterByValue, Strings(selectLabels), count, align, aggregation, timeBucket, bt, groupbyTuple)));
    }

    /// <inheritdoc/>
    [OverloadResolutionPriority(1)]
    public Task<IReadOnlyList<(string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)>> MRangeAsync(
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
        return _db.AsTask(AsListAsync(Group.MRangeAsync(fromTimeStamp, toTimeStamp, Strings(filter), ToRangeFlags(latest, withLabels, empty), TimeStamps(filterByTs), filterByValue, Strings(selectLabels), count, align, aggregation, timeBucket, bt, groupbyTuple)));
    }

    /// <inheritdoc/>
    // retained for binary compatibility with 1.4.0-1.6.0 (filterByValue was (long, long)); de-prioritised
    // and hidden so the (double, double) overload always wins overload resolution for new callers.
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public async Task<IReadOnlyList<(string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)>> MRangeAsync(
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
        return await MRangeAsync(fromTimeStamp, toTimeStamp, filter, latest, filterByTs, filterByValue, withLabels, selectLabels, count, align, aggregation, timeBucket, bt, empty, groupbyTuple);
    }

    /// <inheritdoc/>
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public async Task<IReadOnlyList<(string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)>> MRangeAsync(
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
        return await MRangeAsync(fromTimeStamp, toTimeStamp, filter, latest, filterByTs, filterByValue, withLabels, selectLabels, count, align, (TsAggregations)aggregation, timeBucket, bt, empty, groupbyTuple);
    }

    /// <inheritdoc/>
    [OverloadResolutionPriority(2)]
    public Task<IReadOnlyList<(string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)>> MRevRangeAsync(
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
        return _db.AsTask(AsListAsync(Group.MRevRangeAsync(fromTimeStamp, toTimeStamp, Strings(filter), flags, TimeStamps(filterByTs), filterByValue, Strings(selectLabels), count, align, aggregation, timeBucket, bt, groupbyTuple)));
    }

    /// <inheritdoc/>
    [OverloadResolutionPriority(1)]
    public Task<IReadOnlyList<(string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)>> MRevRangeAsync(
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
        return _db.AsTask(AsListAsync(Group.MRevRangeAsync(fromTimeStamp, toTimeStamp, Strings(filter), ToRangeFlags(latest, withLabels, empty), TimeStamps(filterByTs), filterByValue, Strings(selectLabels), count, align, aggregation, timeBucket, bt, groupbyTuple)));
    }

    /// <inheritdoc/>
    // retained for binary compatibility with 1.4.0-1.6.0 (filterByValue was (long, long)); de-prioritised
    // and hidden so the (double, double) overload always wins overload resolution for new callers.
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public async Task<IReadOnlyList<(string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)>> MRevRangeAsync(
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
        return await MRevRangeAsync(fromTimeStamp, toTimeStamp, filter, latest, filterByTs, filterByValue, withLabels, selectLabels, count, align, aggregation, timeBucket, bt, empty, groupbyTuple);
    }

    /// <inheritdoc/>
    [Obsolete]
    [Browsable(false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [OverloadResolutionPriority(-1)]
    public async Task<IReadOnlyList<(string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)>> MRevRangeAsync(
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
        return await MRevRangeAsync(fromTimeStamp, toTimeStamp, filter, latest, filterByTs, filterByValue, withLabels, selectLabels, count, align, (TsAggregations)aggregation, timeBucket, bt, empty, groupbyTuple);
    }

    #endregion

    #region General

    /// <inheritdoc/>
    public Task<TimeSeriesInformation> InfoAsync(string key, bool debug = false)
    {
        return _db.AsTask(Group.InfoAsync(key, debug));
    }

    /// <inheritdoc/>
    public Task<IReadOnlyList<string>> QueryIndexAsync(IReadOnlyCollection<string> filter)
    {
        return _db.AsTask(AsListAsync(Group.QueryIndexAsync(Strings(filter))));
    }

    /// <inheritdoc/>
    public Task<IReadOnlyList<string>> QueryLabelNamesAsync(IReadOnlyCollection<string>? filter = null)
    {
        return _db.AsTask(AsListAsync(Group.QueryLabelNamesAsync(Strings(filter))));
    }

    /// <inheritdoc/>
    public Task<IReadOnlyList<string>> QueryLabelValuesAsync(string label, IReadOnlyCollection<string>? filter = null)
    {
        return _db.AsTask(AsListAsync(Group.QueryLabelValuesAsync(label, Strings(filter))));
    }

    /// <inheritdoc/>
    public Task<IReadOnlyList<TimeSeriesPivotRow>> NRangeAsync(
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
        return _db.AsTask(AsListAsync(Group.NRangeAsync(Keys(keys), fromTimeStamp, toTimeStamp, flags, TimeStamps(filterByTs), filterByValue, count, align, Aggregations(aggregations), timeBucket, bt)));
    }

    /// <inheritdoc/>
    public Task<IReadOnlyList<TimeSeriesPivotRow>> NRevRangeAsync(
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
        return _db.AsTask(AsListAsync(Group.NRevRangeAsync(Keys(keys), fromTimeStamp, toTimeStamp, flags, TimeStamps(filterByTs), filterByValue, count, align, Aggregations(aggregations), timeBucket, bt)));
    }

    /// <inheritdoc/>
    public Task<IReadOnlyList<TimeSeriesTuple>> ReadAsync(string key, TimeStamp timestamp, long? maxCount = null)
    {
        return _db.AsTask(AsListAsync(Group.ReadAsync(key, timestamp, maxCount)));
    }

    /// <inheritdoc/>
    public IAsyncEnumerable<TimeSeriesTuple> ReadAsyncEnumerable(string key, TimeStamp fromTimeStamp,
        long? batchSize = null, CancellationToken cancellationToken = default)
    {
        _db.ThrowIfDeferred(nameof(ReadAsyncEnumerable));
        return ReadAsyncEnumerableCore(key, fromTimeStamp, batchSize, cancellationToken);
    }

    private async IAsyncEnumerable<TimeSeriesTuple> ReadAsyncEnumerableCore(string key, TimeStamp fromTimeStamp,
        long? batchSize, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        TimeStamp cursor = fromTimeStamp;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var batch = await ReadAsync(key, cursor, batchSize);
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
