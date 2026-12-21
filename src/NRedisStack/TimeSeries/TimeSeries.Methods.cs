using NRedisStack.DataTypes;
using NRedisStack.Extensions;
using NRedisStack.Literals.Enums;
using NRedisStack.RedisStackCommands;
using RESPite.Messages;
using StackExchange.Redis;
using StackExchange.Redis.Protocol;

namespace NRedisStack;

/// <summary>
/// The time series commands, as extension methods on <see cref="RespTimeSeries"/>.
/// </summary>
/// <remarks>
/// <para>
/// Each command renders its request in one internal <c>XxxFrame</c> method: the group sends that frame, and the
/// obsolete <see cref="TimeSeriesCommandsBuilder"/> reads the same frame back, so the two cannot disagree.
/// </para>
/// <para>
/// <c>LABELS</c> is always written last. The server reads every argument after it as a label name or value,
/// so an option written after it would be applied <i>and</i> stored as a label.
/// </para>
/// </remarks>
public static partial class TimeSeriesGroup
{
    [Resp("TS.ADD")]
    private static partial RespCommand AddCommand { get; }

    [Resp("TS.ALTER")]
    private static partial RespCommand AlterCommand { get; }

    [Resp("TS.CREATE")]
    private static partial RespCommand CreateCommand { get; }

    [Resp("TS.CREATERULE")]
    private static partial RespCommand CreateRuleCommand { get; }

    [Resp("TS.DECRBY")]
    private static partial RespCommand DecrByCommand { get; }

    [Resp("TS.DEL")]
    private static partial RespCommand DelCommand { get; }

    [Resp("TS.DELETERULE")]
    private static partial RespCommand DeleteRuleCommand { get; }

    [Resp("TS.GET")]
    private static partial RespCommand GetCommand { get; }

    [Resp("TS.INCRBY")]
    private static partial RespCommand IncrByCommand { get; }

    [Resp("TS.INFO")]
    private static partial RespCommand InfoCommand { get; }

    [Resp("TS.MADD")]
    private static partial RespCommand MAddCommand { get; }

    [Resp("TS.MGET")]
    private static partial RespCommand MGetCommand { get; }

    [Resp("TS.MRANGE")]
    private static partial RespCommand MRangeCommand { get; }

    [Resp("TS.MREVRANGE")]
    private static partial RespCommand MRevRangeCommand { get; }

    [Resp("TS.NRANGE")]
    private static partial RespCommand NRangeCommand { get; }

    [Resp("TS.NREVRANGE")]
    private static partial RespCommand NRevRangeCommand { get; }

    [Resp("TS.QUERYINDEX")]
    private static partial RespCommand QueryIndexCommand { get; }

    [Resp("TS.QUERYLABELS")]
    private static partial RespCommand QueryLabelsCommand { get; }

    [Resp("TS.RANGE")]
    private static partial RespCommand RangeCommand { get; }

    [Resp("TS.READ")]
    private static partial RespCommand ReadCommand { get; }

    [Resp("TS.REVRANGE")]
    private static partial RespCommand RevRangeCommand { get; }

    [Resp("AGGREGATION")]
    private static partial RespFragment AggregationToken { get; }

    [Resp("ALIGN")]
    private static partial RespFragment AlignToken { get; }

    [Resp("BUCKETTIMESTAMP")]
    private static partial RespFragment BucketTimestampToken { get; }

    [Resp("CHUNK_SIZE")]
    private static partial RespFragment ChunkSizeToken { get; }

    [Resp("COMPRESSED")]
    private static partial RespFragment CompressedToken { get; }

    [Resp("COUNT")]
    private static partial RespFragment CountToken { get; }

    [Resp("DEBUG")]
    private static partial RespFragment DebugToken { get; }

    [Resp("DUPLICATE_POLICY")]
    private static partial RespFragment DuplicatePolicyToken { get; }

    [Resp("EMPTY")]
    private static partial RespFragment EmptyToken { get; }

    [Resp("EXCLUDEEMPTY")]
    private static partial RespFragment ExcludeEmptyToken { get; }

    [Resp("FILTER")]
    private static partial RespFragment FilterToken { get; }

    [Resp("FILTER_BY_TS")]
    private static partial RespFragment FilterByTsToken { get; }

    [Resp("FILTER_BY_VALUE")]
    private static partial RespFragment FilterByValueToken { get; }

    [Resp("GROUPBY")]
    private static partial RespFragment GroupByToken { get; }

    [Resp("IGNORE")]
    private static partial RespFragment IgnoreToken { get; }

    [Resp("LABELS")]
    private static partial RespFragment LabelsToken { get; }

    [Resp("LATEST")]
    private static partial RespFragment LatestToken { get; }

    [Resp("MAX_COUNT")]
    private static partial RespFragment MaxCountToken { get; }

    [Resp("BLOCK")]
    private static partial RespFragment BlockToken { get; }

    [Resp("ON_DUPLICATE")]
    private static partial RespFragment OnDuplicateToken { get; }

    [Resp("REDUCE")]
    private static partial RespFragment ReduceToken { get; }

    [Resp("RETENTION")]
    private static partial RespFragment RetentionToken { get; }

    [Resp("SELECTED_LABELS")]
    private static partial RespFragment SelectedLabelsToken { get; }

    [Resp("TIMESTAMP")]
    private static partial RespFragment TimestampToken { get; }

    [Resp("UNCOMPRESSED")]
    private static partial RespFragment UncompressedToken { get; }

    [Resp("VALUES")]
    private static partial RespFragment ValuesToken { get; }

    [Resp("WITHLABELS")]
    private static partial RespFragment WithLabelsToken { get; }

    #region Writes

    /// <summary>
    /// Creates a time series.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="key">The name of the series.</param>
    /// <param name="retentionTime">How long, in milliseconds, to keep samples, compared to the newest; the server's default (forever) when <see langword="null"/>.</param>
    /// <param name="labels">Labels to index the series by, for <c>MGET</c>, <c>MRANGE</c> and <c>QUERYINDEX</c> filters.</param>
    /// <param name="uncompressed">Whether to store samples uncompressed; the server's default (compressed) when <see langword="null"/>.</param>
    /// <param name="chunkSizeBytes">The memory size of each data chunk; the server's default when <see langword="null"/>.</param>
    /// <param name="duplicatePolicy">What to do when a sample is added at a timestamp that already has one; the server's default when <see langword="null"/>.</param>
    /// <param name="ignoreMaxTimeDiff">With <paramref name="ignoreMaxValDiff"/>: ignore a new sample this close in time to the newest one.</param>
    /// <param name="ignoreMaxValDiff">With <paramref name="ignoreMaxTimeDiff"/>: ignore a new sample this close in value to the newest one.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/ts.create"/></remarks>
    public static ValueTask CreateAsync(this RespTimeSeries timeSeries, RedisKey key, long? retentionTime = null,
        ReadOnlySpan<TimeSeriesLabel> labels = default, bool? uncompressed = null, long? chunkSizeBytes = null,
        TsDuplicatePolicy? duplicatePolicy = null, long? ignoreMaxTimeDiff = null, double? ignoreMaxValDiff = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = CreateFrame(timeSeries.Context, key, new(retentionTime, uncompressed, chunkSizeBytes, duplicatePolicy, ignoreMaxTimeDiff, ignoreMaxValDiff), labels, writeEmptyLabels: false);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken);
    }

    internal static RespRequestFrame CreateFrame(RespContext context, RedisKey key, in WriteOptions options,
        ReadOnlySpan<TimeSeriesLabel> labels, bool writeEmptyLabels)
    {
        var cmd = context.Compose($"{CreateCommand}{key}");
        try
        {
            AppendOptions(ref cmd, options, DuplicatePolicyToken, labels, writeEmptyLabels);
        }
        catch
        {
            cmd.Dispose();
            throw;
        }
        return cmd.Complete();
    }

    /// <summary>
    /// Changes the retention, chunk size, duplicate policy, ignore thresholds or labels of an existing time series.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="key">The name of the series.</param>
    /// <param name="retentionTime">The new retention, in milliseconds; unchanged when <see langword="null"/>.</param>
    /// <param name="chunkSizeBytes">The new chunk size; unchanged when <see langword="null"/>.</param>
    /// <param name="duplicatePolicy">The new duplicate policy; unchanged when <see langword="null"/>.</param>
    /// <param name="labels">
    /// The labels to <b>replace</b> the existing set with: <see langword="null"/> leaves the labels alone, and an
    /// empty array removes them all.
    /// </param>
    /// <param name="ignoreMaxTimeDiff">With <paramref name="ignoreMaxValDiff"/>: the new time threshold for ignoring a sample.</param>
    /// <param name="ignoreMaxValDiff">With <paramref name="ignoreMaxTimeDiff"/>: the new value threshold for ignoring a sample.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/ts.alter"/></remarks>
    public static ValueTask AlterAsync(this RespTimeSeries timeSeries, RedisKey key, long? retentionTime = null,
        long? chunkSizeBytes = null, TsDuplicatePolicy? duplicatePolicy = null, TimeSeriesLabel[]? labels = null,
        long? ignoreMaxTimeDiff = null, double? ignoreMaxValDiff = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = AlterFrame(timeSeries.Context, key, new(retentionTime, null, chunkSizeBytes, duplicatePolicy, ignoreMaxTimeDiff, ignoreMaxValDiff), labels, writeEmptyLabels: labels is not null);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteLastWins), cancellationToken);
    }

    internal static RespRequestFrame AlterFrame(RespContext context, RedisKey key, in WriteOptions options,
        ReadOnlySpan<TimeSeriesLabel> labels, bool writeEmptyLabels)
    {
        var cmd = context.Compose($"{AlterCommand}{key}");
        try
        {
            AppendOptions(ref cmd, options, DuplicatePolicyToken, labels, writeEmptyLabels);
        }
        catch
        {
            cmd.Dispose();
            throw;
        }
        return cmd.Complete();
    }

    /// <summary>
    /// Appends a sample to a time series, creating the series if it does not exist.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="key">The name of the series.</param>
    /// <param name="timestamp">The sample's timestamp, in milliseconds since the Unix epoch; <c>"*"</c> for the server's clock.</param>
    /// <param name="value">The sample's value.</param>
    /// <param name="retentionTime">If the series is created: its retention, in milliseconds.</param>
    /// <param name="labels">If the series is created: its labels.</param>
    /// <param name="uncompressed">If the series is created: whether to store samples uncompressed.</param>
    /// <param name="chunkSizeBytes">If the series is created: the memory size of each data chunk.</param>
    /// <param name="onDuplicate">What to do if the timestamp already has a sample; the series' own policy when <see langword="null"/>.</param>
    /// <param name="ignoreMaxTimeDiff">If the series is created: with <paramref name="ignoreMaxValDiff"/>, the time threshold for ignoring a sample.</param>
    /// <param name="ignoreMaxValDiff">If the series is created: with <paramref name="ignoreMaxTimeDiff"/>, the value threshold for ignoring a sample.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The timestamp of the sample.</returns>
    /// <remarks>
    /// Retried as an idempotent write only where re-applying it cannot change the result: an explicit timestamp
    /// with an <paramref name="onDuplicate"/> of <c>LAST</c>, <c>FIRST</c>, <c>MIN</c> or <c>MAX</c>.
    /// <seealso href="https://redis.io/commands/ts.add"/>
    /// </remarks>
    public static ValueTask<TimeStamp> AddAsync(this RespTimeSeries timeSeries, RedisKey key, TimeStamp timestamp, double value,
        long? retentionTime = null, ReadOnlySpan<TimeSeriesLabel> labels = default, bool? uncompressed = null,
        long? chunkSizeBytes = null, TsDuplicatePolicy? onDuplicate = null, long? ignoreMaxTimeDiff = null,
        double? ignoreMaxValDiff = null, CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = AddFrame(timeSeries.Context, key, timestamp, value, new(retentionTime, uncompressed, chunkSizeBytes, onDuplicate, ignoreMaxTimeDiff, ignoreMaxValDiff), labels);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(TsAddParams.ResolveCategory(timestamp, onDuplicate)), TimeStampHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame AddFrame(RespContext context, RedisKey key, TimeStamp timestamp, double value,
        in WriteOptions options, ReadOnlySpan<TimeSeriesLabel> labels)
    {
        var cmd = context.Compose($"{AddCommand}{key}");
        try
        {
            AppendTimeStamp(ref cmd, timestamp);
            cmd.AppendFormatted(value);
            AppendOptions(ref cmd, options, OnDuplicateToken, labels, writeEmptyLabels: false);
        }
        catch
        {
            cmd.Dispose();
            throw;
        }
        return cmd.Complete();
    }

    /// <summary>
    /// Appends samples to one or more existing time series.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="samples">The samples, each with the series it belongs to.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The timestamp of each sample, in the order given.</returns>
    /// <exception cref="RedisServerException">A sample was rejected; the others may have been added.</exception>
    /// <remarks><seealso href="https://redis.io/commands/ts.madd"/></remarks>
    public static ValueTask<TimeStamp[]> MAddAsync(this RespTimeSeries timeSeries,
        ReadOnlySpan<(RedisKey Key, TimeStamp Timestamp, double Value)> samples,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (samples.IsEmpty) return new([]);

        // there is no per-sample ON_DUPLICATE, so the policy that applies is whatever each series was created
        // with - which may be SUM; see TsAddParams.ResolveCategory
        var frame = MAddFrame(timeSeries.Context, samples);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), TimeStampsHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame MAddFrame(RespContext context, ReadOnlySpan<(RedisKey Key, TimeStamp Timestamp, double Value)> samples)
    {
        var cmd = context.Compose($"{MAddCommand}");
        try
        {
            foreach (var (key, timestamp, value) in samples)
            {
                cmd.AppendFormatted(key);
                AppendTimeStamp(ref cmd, timestamp);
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

    /// <summary>
    /// Increases the value of the newest sample of a time series, or appends a new sample with the increased value.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="key">The name of the series.</param>
    /// <param name="value">The amount to add.</param>
    /// <param name="timestamp">The timestamp of the sample to change or add; the server's clock when <see langword="null"/>.</param>
    /// <param name="retentionTime">If the series is created: its retention, in milliseconds.</param>
    /// <param name="labels">If the series is created: its labels.</param>
    /// <param name="uncompressed">If the series is created: whether to store samples uncompressed.</param>
    /// <param name="chunkSizeBytes">If the series is created: the memory size of each data chunk.</param>
    /// <param name="duplicatePolicy">If the series is created: its duplicate policy.</param>
    /// <param name="ignoreMaxTimeDiff">If the series is created: with <paramref name="ignoreMaxValDiff"/>, the time threshold for ignoring a sample.</param>
    /// <param name="ignoreMaxValDiff">If the series is created: with <paramref name="ignoreMaxTimeDiff"/>, the value threshold for ignoring a sample.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The timestamp of the sample.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ts.incrby"/></remarks>
    public static ValueTask<TimeStamp> IncrByAsync(this RespTimeSeries timeSeries, RedisKey key, double value,
        TimeStamp? timestamp = null, long? retentionTime = null, ReadOnlySpan<TimeSeriesLabel> labels = default,
        bool? uncompressed = null, long? chunkSizeBytes = null, TsDuplicatePolicy? duplicatePolicy = null,
        long? ignoreMaxTimeDiff = null, double? ignoreMaxValDiff = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = IncrByFrame(timeSeries.Context, IncrByCommand, key, value, timestamp, new(retentionTime, uncompressed, chunkSizeBytes, duplicatePolicy, ignoreMaxTimeDiff, ignoreMaxValDiff), labels);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), TimeStampHandler.Instance, cancellationToken);
    }

    /// <summary>
    /// Decreases the value of the newest sample of a time series, or appends a new sample with the decreased value.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="key">The name of the series.</param>
    /// <param name="value">The amount to subtract.</param>
    /// <param name="timestamp">The timestamp of the sample to change or add; the server's clock when <see langword="null"/>.</param>
    /// <param name="retentionTime">If the series is created: its retention, in milliseconds.</param>
    /// <param name="labels">If the series is created: its labels.</param>
    /// <param name="uncompressed">If the series is created: whether to store samples uncompressed.</param>
    /// <param name="chunkSizeBytes">If the series is created: the memory size of each data chunk.</param>
    /// <param name="duplicatePolicy">If the series is created: its duplicate policy.</param>
    /// <param name="ignoreMaxTimeDiff">If the series is created: with <paramref name="ignoreMaxValDiff"/>, the time threshold for ignoring a sample.</param>
    /// <param name="ignoreMaxValDiff">If the series is created: with <paramref name="ignoreMaxTimeDiff"/>, the value threshold for ignoring a sample.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The timestamp of the sample.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ts.decrby"/></remarks>
    public static ValueTask<TimeStamp> DecrByAsync(this RespTimeSeries timeSeries, RedisKey key, double value,
        TimeStamp? timestamp = null, long? retentionTime = null, ReadOnlySpan<TimeSeriesLabel> labels = default,
        bool? uncompressed = null, long? chunkSizeBytes = null, TsDuplicatePolicy? duplicatePolicy = null,
        long? ignoreMaxTimeDiff = null, double? ignoreMaxValDiff = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = IncrByFrame(timeSeries.Context, DecrByCommand, key, value, timestamp, new(retentionTime, uncompressed, chunkSizeBytes, duplicatePolicy, ignoreMaxTimeDiff, ignoreMaxValDiff), labels);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), TimeStampHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame IncrByFrame(RespContext context, bool decrement, RedisKey key, double value,
        TimeStamp? timestamp, in WriteOptions options, ReadOnlySpan<TimeSeriesLabel> labels)
        => IncrByFrame(context, decrement ? DecrByCommand : IncrByCommand, key, value, timestamp, options, labels);

    private static RespRequestFrame IncrByFrame(RespContext context, RespCommand command, RedisKey key, double value,
        TimeStamp? timestamp, in WriteOptions options, ReadOnlySpan<TimeSeriesLabel> labels)
    {
        var cmd = context.Compose($"{command}{key}{value}");
        try
        {
            if (timestamp is { } ts)
            {
                cmd.AppendFormatted(TimestampToken);
                AppendTimeStamp(ref cmd, ts);
            }
            AppendOptions(ref cmd, options, DuplicatePolicyToken, labels, writeEmptyLabels: false);
        }
        catch
        {
            cmd.Dispose();
            throw;
        }
        return cmd.Complete();
    }

    /// <summary>
    /// Deletes the samples of a time series between two timestamps, inclusive.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="key">The name of the series.</param>
    /// <param name="fromTimeStamp">The first timestamp to delete; <c>"-"</c> for the oldest sample.</param>
    /// <param name="toTimeStamp">The last timestamp to delete; <c>"+"</c> for the newest sample.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The number of samples deleted.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ts.del"/></remarks>
    public static ValueTask<long> DelAsync(this RespTimeSeries timeSeries, RedisKey key, TimeStamp fromTimeStamp, TimeStamp toTimeStamp,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = DelFrame(timeSeries.Context, key, fromTimeStamp, toTimeStamp);
        return timeSeries.Context.SendAsync<long>(ref frame, flags.WithRetryCategory(CommandCategories.WriteLastWins), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame DelFrame(RespContext context, RedisKey key, TimeStamp fromTimeStamp, TimeStamp toTimeStamp)
    {
        var cmd = context.Compose($"{DelCommand}{key}");
        try
        {
            AppendTimeStamp(ref cmd, fromTimeStamp);
            AppendTimeStamp(ref cmd, toTimeStamp);
        }
        catch
        {
            cmd.Dispose();
            throw;
        }
        return cmd.Complete();
    }

    /// <summary>
    /// Creates a compaction rule: samples added to <paramref name="sourceKey"/> are aggregated into the rule's
    /// destination series.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="sourceKey">The series to aggregate from.</param>
    /// <param name="rule">The destination series, the aggregation and the bucket duration.</param>
    /// <param name="alignTimestamp">Where buckets start, in milliseconds since the epoch; the server's default (0) when <see langword="null"/>.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/ts.createrule"/></remarks>
    public static ValueTask CreateRuleAsync(this RespTimeSeries timeSeries, RedisKey sourceKey, TimeSeriesRule rule,
        long? alignTimestamp = null, CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = CreateRuleFrame(timeSeries.Context, sourceKey, rule, alignTimestamp);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken);
    }

    internal static RespRequestFrame CreateRuleFrame(RespContext context, RedisKey sourceKey, TimeSeriesRule rule, long? alignTimestamp)
        => context.Render($"{CreateRuleCommand}{sourceKey}{(RedisKey)rule.DestKey}{AggregationToken}{Token(rule.Aggregation)}{rule.TimeBucket}{alignTimestamp}");

    /// <summary>
    /// Deletes a compaction rule.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="sourceKey">The series the rule aggregates from.</param>
    /// <param name="destKey">The series the rule aggregates into.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/ts.deleterule"/></remarks>
    public static ValueTask DeleteRuleAsync(this RespTimeSeries timeSeries, RedisKey sourceKey, RedisKey destKey,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = DeleteRuleFrame(timeSeries.Context, sourceKey, destKey);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken);
    }

    internal static RespRequestFrame DeleteRuleFrame(RespContext context, RedisKey sourceKey, RedisKey destKey)
        => context.Render($"{DeleteRuleCommand}{sourceKey}{destKey}");

    #endregion

    #region Reads

    /// <summary>
    /// Returns the newest sample of a time series.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="key">The name of the series.</param>
    /// <param name="latest">For a compaction: report the latest, possibly partial, bucket too.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The sample; <see langword="null"/> if the series has none.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ts.get"/></remarks>
    public static ValueTask<TimeSeriesTuple?> GetAsync(this RespTimeSeries timeSeries, RedisKey key, bool latest = false,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = GetFrame(timeSeries.Context, key, latest);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), TupleHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame GetFrame(RespContext context, RedisKey key, bool latest)
        => context.Render($"{GetCommand}{key}{LatestToken.When(latest)}");

    /// <summary>
    /// Returns the newest sample of every time series whose labels match a filter.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="filter">Label filters, such as <c>"sensor=1"</c> or <c>"room!=(a,b)"</c>; at least one is required.</param>
    /// <param name="latest">For a compaction: report the latest, possibly partial, bucket too.</param>
    /// <param name="withLabels">Report every label of each series; otherwise, only <paramref name="selectedLabels"/>.</param>
    /// <param name="selectedLabels">Report only these labels; not with <paramref name="withLabels"/>.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each matching series: its name, the labels requested, and its newest sample (<see langword="null"/> if it has none).</returns>
    /// <remarks>
    /// Keyless: on a cluster this queries only the node it is sent to.
    /// <seealso href="https://redis.io/commands/ts.mget"/>
    /// </remarks>
    public static ValueTask<(string key, IReadOnlyList<TimeSeriesLabel> labels, TimeSeriesTuple value)[]> MGetAsync(this RespTimeSeries timeSeries,
        ReadOnlySpan<string> filter, bool latest = false, bool withLabels = false, ReadOnlySpan<string> selectedLabels = default,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = MGetFrame(timeSeries.Context, filter, latest, withLabels, selectedLabels);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), MGetHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame MGetFrame(RespContext context, ReadOnlySpan<string> filter, bool latest, bool withLabels, ReadOnlySpan<string> selectedLabels)
    {
        DemandFilter(filter, "MGET");
        DemandLabelChoice(withLabels, selectedLabels);
        var cmd = context.Compose($"{MGetCommand}{LatestToken.When(latest)}");
        try
        {
            AppendLabelChoice(ref cmd, withLabels, selectedLabels);
            AppendFilter(ref cmd, filter);
        }
        catch
        {
            cmd.Dispose();
            throw;
        }
        return cmd.Complete();
    }

    /// <summary>
    /// Returns the samples of a time series between two timestamps, oldest first.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="key">The name of the series.</param>
    /// <param name="fromTimeStamp">The first timestamp; <c>"-"</c> for the oldest sample.</param>
    /// <param name="toTimeStamp">The last timestamp; <c>"+"</c> for the newest sample.</param>
    /// <param name="latest">For a compaction: report the latest, possibly partial, bucket too.</param>
    /// <param name="filterByTs">Report only samples at these timestamps.</param>
    /// <param name="filterByValue">Report only samples whose values are in this range, inclusive.</param>
    /// <param name="count">The most samples (or buckets) to report.</param>
    /// <param name="align">With <paramref name="aggregation"/>: where buckets start.</param>
    /// <param name="aggregation">Report one value per bucket, by these aggregators, rather than every sample.</param>
    /// <param name="timeBucket">With <paramref name="aggregation"/>: the bucket duration, in milliseconds; required.</param>
    /// <param name="bt">With <paramref name="aggregation"/>: which timestamp to report for each bucket.</param>
    /// <param name="empty">With <paramref name="aggregation"/>: report empty buckets too.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The samples; with more than one aggregator, each carries one value per aggregator.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ts.range"/></remarks>
    public static ValueTask<TimeSeriesTuple[]> RangeAsync(this RespTimeSeries timeSeries, RedisKey key,
        TimeStamp fromTimeStamp, TimeStamp toTimeStamp, bool latest = false, ReadOnlySpan<TimeStamp> filterByTs = default,
        (double Min, double Max)? filterByValue = null, long? count = null, TimeStamp? align = null,
        TsAggregations aggregation = default, long? timeBucket = null, TsBucketTimestamps? bt = null, bool empty = false,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = RangeFrame(timeSeries.Context, reverse: false, key, fromTimeStamp, toTimeStamp, latest, filterByTs, filterByValue, count, align, aggregation, timeBucket, bt, empty);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), TuplesHandler.Instance, cancellationToken);
    }

    /// <summary>
    /// Returns the samples of a time series between two timestamps, newest first.
    /// </summary>
    /// <inheritdoc cref="RangeAsync" path="/param"/>
    /// <inheritdoc cref="RangeAsync" path="/returns"/>
    /// <remarks><seealso href="https://redis.io/commands/ts.revrange"/></remarks>
    public static ValueTask<TimeSeriesTuple[]> RevRangeAsync(this RespTimeSeries timeSeries, RedisKey key,
        TimeStamp fromTimeStamp, TimeStamp toTimeStamp, bool latest = false, ReadOnlySpan<TimeStamp> filterByTs = default,
        (double Min, double Max)? filterByValue = null, long? count = null, TimeStamp? align = null,
        TsAggregations aggregation = default, long? timeBucket = null, TsBucketTimestamps? bt = null, bool empty = false,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = RangeFrame(timeSeries.Context, reverse: true, key, fromTimeStamp, toTimeStamp, latest, filterByTs, filterByValue, count, align, aggregation, timeBucket, bt, empty);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), TuplesHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame RangeFrame(RespContext context, bool reverse, RedisKey key,
        TimeStamp fromTimeStamp, TimeStamp toTimeStamp, bool latest, ReadOnlySpan<TimeStamp> filterByTs,
        (double Min, double Max)? filterByValue, long? count, TimeStamp? align, TsAggregations aggregation,
        long? timeBucket, TsBucketTimestamps? bt, bool empty)
    {
        DemandAggregation(aggregation, align, timeBucket, bt, empty, "RANGE");
        var cmd = context.Compose($"{(reverse ? RevRangeCommand : RangeCommand)}{key}");
        try
        {
            AppendTimeStamp(ref cmd, fromTimeStamp);
            AppendTimeStamp(ref cmd, toTimeStamp);
            if (latest) cmd.AppendFormatted(LatestToken);
            AppendSampleFilters(ref cmd, filterByTs, filterByValue);
            AppendCount(ref cmd, count);
            AppendAggregation(ref cmd, align, aggregation, timeBucket, bt, empty);
        }
        catch
        {
            cmd.Dispose();
            throw;
        }
        return cmd.Complete();
    }

    /// <summary>
    /// Returns the samples between two timestamps, oldest first, of every time series whose labels match a filter.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="fromTimeStamp">The first timestamp; <c>"-"</c> for the oldest sample.</param>
    /// <param name="toTimeStamp">The last timestamp; <c>"+"</c> for the newest sample.</param>
    /// <param name="filter">Label filters, such as <c>"sensor=1"</c>; at least one is required.</param>
    /// <param name="rangeFlags">The switches: <c>LATEST</c>, <c>WITHLABELS</c>, <c>EMPTY</c> and <c>EXCLUDEEMPTY</c>.</param>
    /// <param name="filterByTs">Report only samples at these timestamps.</param>
    /// <param name="filterByValue">Report only samples whose values are in this range, inclusive.</param>
    /// <param name="selectLabels">Report only these labels; not with <see cref="TimeSeriesRangeFlags.WithLabels"/>.</param>
    /// <param name="count">The most samples (or buckets) to report per series.</param>
    /// <param name="align">With <paramref name="aggregation"/>: where buckets start.</param>
    /// <param name="aggregation">Report one value per bucket, by these aggregators, rather than every sample.</param>
    /// <param name="timeBucket">With <paramref name="aggregation"/>: the bucket duration, in milliseconds; required.</param>
    /// <param name="bt">With <paramref name="aggregation"/>: which timestamp to report for each bucket.</param>
    /// <param name="groupBy">Combine the series sharing a value of this label, by this reducer.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>
    /// For each matching series (or group): its name, the labels requested, and its samples. On RESP3, a group's
    /// reducer and sources are reported as the labels <c>__reducer__</c> and <c>__source__</c>, as RESP2 does.
    /// </returns>
    /// <remarks>
    /// Keyless: on a cluster this queries only the node it is sent to.
    /// <seealso href="https://redis.io/commands/ts.mrange"/>
    /// </remarks>
    public static ValueTask<(string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)[]> MRangeAsync(
        this RespTimeSeries timeSeries, TimeStamp fromTimeStamp, TimeStamp toTimeStamp, ReadOnlySpan<string> filter,
        TimeSeriesRangeFlags rangeFlags = TimeSeriesRangeFlags.None, ReadOnlySpan<TimeStamp> filterByTs = default,
        (double Min, double Max)? filterByValue = null, ReadOnlySpan<string> selectLabels = default, long? count = null,
        TimeStamp? align = null, TsAggregations aggregation = default, long? timeBucket = null, TsBucketTimestamps? bt = null,
        (string Label, TsReduce Reducer)? groupBy = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = MRangeFrame(timeSeries.Context, reverse: false, fromTimeStamp, toTimeStamp, filter, rangeFlags, filterByTs, filterByValue, selectLabels, count, align, aggregation, timeBucket, bt, groupBy);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), MRangeHandler.Instance, cancellationToken);
    }

    /// <summary>
    /// Returns the samples between two timestamps, newest first, of every time series whose labels match a filter.
    /// </summary>
    /// <inheritdoc cref="MRangeAsync" path="/param"/>
    /// <inheritdoc cref="MRangeAsync" path="/returns"/>
    /// <remarks>
    /// Keyless: on a cluster this queries only the node it is sent to.
    /// <seealso href="https://redis.io/commands/ts.mrevrange"/>
    /// </remarks>
    public static ValueTask<(string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)[]> MRevRangeAsync(
        this RespTimeSeries timeSeries, TimeStamp fromTimeStamp, TimeStamp toTimeStamp, ReadOnlySpan<string> filter,
        TimeSeriesRangeFlags rangeFlags = TimeSeriesRangeFlags.None, ReadOnlySpan<TimeStamp> filterByTs = default,
        (double Min, double Max)? filterByValue = null, ReadOnlySpan<string> selectLabels = default, long? count = null,
        TimeStamp? align = null, TsAggregations aggregation = default, long? timeBucket = null, TsBucketTimestamps? bt = null,
        (string Label, TsReduce Reducer)? groupBy = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = MRangeFrame(timeSeries.Context, reverse: true, fromTimeStamp, toTimeStamp, filter, rangeFlags, filterByTs, filterByValue, selectLabels, count, align, aggregation, timeBucket, bt, groupBy);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), MRangeHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame MRangeFrame(RespContext context, bool reverse, TimeStamp fromTimeStamp, TimeStamp toTimeStamp,
        ReadOnlySpan<string> filter, TimeSeriesRangeFlags rangeFlags, ReadOnlySpan<TimeStamp> filterByTs,
        (double Min, double Max)? filterByValue, ReadOnlySpan<string> selectLabels, long? count, TimeStamp? align,
        TsAggregations aggregation, long? timeBucket, TsBucketTimestamps? bt, (string Label, TsReduce Reducer)? groupBy)
    {
        var empty = (rangeFlags & TimeSeriesRangeFlags.Empty) != 0;
        var withLabels = (rangeFlags & TimeSeriesRangeFlags.WithLabels) != 0;
        DemandFilter(filter, "MRANGE/MREVRANGE");
        DemandLabelChoice(withLabels, selectLabels);
        DemandAggregation(aggregation, align, timeBucket, bt, empty, "RANGE");
        var cmd = context.Compose($"{(reverse ? MRevRangeCommand : MRangeCommand)}");
        try
        {
            AppendTimeStamp(ref cmd, fromTimeStamp);
            AppendTimeStamp(ref cmd, toTimeStamp);
            if ((rangeFlags & TimeSeriesRangeFlags.Latest) != 0) cmd.AppendFormatted(LatestToken);
            AppendSampleFilters(ref cmd, filterByTs, filterByValue);
            AppendLabelChoice(ref cmd, withLabels, selectLabels);
            AppendCount(ref cmd, count);
            AppendAggregation(ref cmd, align, aggregation, timeBucket, bt, empty);

            // before FILTER: its list is variadic, and would read EXCLUDEEMPTY as one more filter expression
            if ((rangeFlags & TimeSeriesRangeFlags.ExcludeEmpty) != 0) cmd.AppendFormatted(ExcludeEmptyToken);
            AppendFilter(ref cmd, filter);
            if (groupBy is { } group)
            {
                cmd.AppendFormatted(GroupByToken);
                cmd.AppendFormatted(group.Label);
                cmd.AppendFormatted(ReduceToken);
                cmd.AppendFormatted(Token(group.Reducer));
            }
        }
        catch
        {
            cmd.Dispose();
            throw;
        }
        return cmd.Complete();
    }

    /// <summary>
    /// Returns the samples of several time series between two timestamps, oldest first, as one row per timestamp.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="keys">The series, in the order their values appear in each row.</param>
    /// <param name="fromTimeStamp">The first timestamp; <c>"-"</c> for the oldest sample.</param>
    /// <param name="toTimeStamp">The last timestamp; <c>"+"</c> for the newest sample.</param>
    /// <param name="rangeFlags">The switches: <c>LATEST</c>, <c>WITHLABELS</c>, <c>EMPTY</c> and <c>EXCLUDEEMPTY</c>.</param>
    /// <param name="filterByTs">Report only samples at these timestamps.</param>
    /// <param name="filterByValue">Report only samples whose values are in this range, inclusive.</param>
    /// <param name="count">The most rows to report.</param>
    /// <param name="align">With <paramref name="aggregations"/>: where buckets start.</param>
    /// <param name="aggregations">One set of aggregators per series, in the order of <paramref name="keys"/>.</param>
    /// <param name="timeBucket">With <paramref name="aggregations"/>: the bucket duration, in milliseconds; required.</param>
    /// <param name="bt">With <paramref name="aggregations"/>: which timestamp to report for each bucket.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>One row per timestamp; a series with no sample there has <see cref="double.NaN"/>.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ts.nrange"/></remarks>
    public static ValueTask<TimeSeriesPivotRow[]> NRangeAsync(this RespTimeSeries timeSeries, ReadOnlySpan<RedisKey> keys,
        TimeStamp fromTimeStamp, TimeStamp toTimeStamp, TimeSeriesRangeFlags rangeFlags = TimeSeriesRangeFlags.None,
        ReadOnlySpan<TimeStamp> filterByTs = default, (double Min, double Max)? filterByValue = null, long? count = null,
        TimeStamp? align = null, ReadOnlySpan<TsAggregations> aggregations = default, long? timeBucket = null,
        TsBucketTimestamps? bt = null, CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = NRangeFrame(timeSeries.Context, reverse: false, keys, fromTimeStamp, toTimeStamp, rangeFlags, filterByTs, filterByValue, count, align, aggregations, timeBucket, bt);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), PivotRowsHandler.Instance, cancellationToken);
    }

    /// <summary>
    /// Returns the samples of several time series between two timestamps, newest first, as one row per timestamp.
    /// </summary>
    /// <inheritdoc cref="NRangeAsync" path="/param"/>
    /// <inheritdoc cref="NRangeAsync" path="/returns"/>
    /// <remarks><seealso href="https://redis.io/commands/ts.nrevrange"/></remarks>
    public static ValueTask<TimeSeriesPivotRow[]> NRevRangeAsync(this RespTimeSeries timeSeries, ReadOnlySpan<RedisKey> keys,
        TimeStamp fromTimeStamp, TimeStamp toTimeStamp, TimeSeriesRangeFlags rangeFlags = TimeSeriesRangeFlags.None,
        ReadOnlySpan<TimeStamp> filterByTs = default, (double Min, double Max)? filterByValue = null, long? count = null,
        TimeStamp? align = null, ReadOnlySpan<TsAggregations> aggregations = default, long? timeBucket = null,
        TsBucketTimestamps? bt = null, CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = NRangeFrame(timeSeries.Context, reverse: true, keys, fromTimeStamp, toTimeStamp, rangeFlags, filterByTs, filterByValue, count, align, aggregations, timeBucket, bt);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), PivotRowsHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame NRangeFrame(RespContext context, bool reverse, ReadOnlySpan<RedisKey> keys,
        TimeStamp fromTimeStamp, TimeStamp toTimeStamp, TimeSeriesRangeFlags rangeFlags, ReadOnlySpan<TimeStamp> filterByTs,
        (double Min, double Max)? filterByValue, long? count, TimeStamp? align, ReadOnlySpan<TsAggregations> aggregations,
        long? timeBucket, TsBucketTimestamps? bt)
    {
        var empty = (rangeFlags & TimeSeriesRangeFlags.Empty) != 0;
        if (aggregations.IsEmpty)
        {
            if (align is not null || timeBucket is not null || bt is not null || empty)
            {
                throw new ArgumentException("align, timeBucket, BucketTimestamps or empty cannot be defined without Aggregation");
            }
        }
        else if (timeBucket is null)
        {
            throw new ArgumentException("NRANGE Aggregation should have timeBucket value");
        }

        var cmd = context.Compose($"{(reverse ? NRevRangeCommand : NRangeCommand)}{(long)keys.Length}{keys}");
        try
        {
            AppendTimeStamp(ref cmd, fromTimeStamp);
            AppendTimeStamp(ref cmd, toTimeStamp);
            if ((rangeFlags & TimeSeriesRangeFlags.Latest) != 0) cmd.AppendFormatted(LatestToken);
            if ((rangeFlags & TimeSeriesRangeFlags.WithLabels) != 0) cmd.AppendFormatted(WithLabelsToken);
            if ((rangeFlags & TimeSeriesRangeFlags.ExcludeEmpty) != 0) cmd.AppendFormatted(ExcludeEmptyToken);
            AppendSampleFilters(ref cmd, filterByTs, filterByValue);
            AppendCount(ref cmd, count);
            if (!aggregations.IsEmpty)
            {
                AppendAlign(ref cmd, align);

                // one comma-joined group per key; the server checks that the counts agree
                cmd.AppendFormatted(AggregationToken);
                foreach (var group in aggregations) AppendAggregators(ref cmd, group);
                cmd.AppendFormatted(timeBucket);
                AppendBucketTimestamp(ref cmd, bt);

                // EMPTY must follow the AGGREGATION clause
                if (empty) cmd.AppendFormatted(EmptyToken);
            }
        }
        catch
        {
            cmd.Dispose();
            throw;
        }
        return cmd.Complete();
    }

    /// <summary>
    /// Returns the samples of a time series that are newer than a timestamp, oldest first.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="key">The name of the series.</param>
    /// <param name="timestamp">Report samples after this one.</param>
    /// <param name="maxCount">The most samples to report.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The samples.</returns>
    /// <remarks>
    /// To wait for samples (the server's <c>BLOCK</c> option), use <see cref="BlockingReadAsync"/>: sent here, a
    /// blocking command would hold up every other command sharing the connection.
    /// <seealso href="https://redis.io/commands/ts.read"/>
    /// </remarks>
    public static ValueTask<TimeSeriesTuple[]> ReadAsync(this RespTimeSeries timeSeries, RedisKey key, TimeStamp timestamp,
        long? maxCount = null, CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ReadFrame(timeSeries.Context, key, timestamp, maxCount);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), TuplesHandler.Instance, cancellationToken);
    }

    /// <summary>
    /// <c>TS.READ ... BLOCK</c>: the samples of a time series newer than a timestamp, oldest first, waiting until at least
    /// <paramref name="minCount"/> of them exist.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="key">The name of the series.</param>
    /// <param name="timestamp">Report samples at or after this one.</param>
    /// <param name="timeout">How long the server waits; <see cref="TimeSpan.Zero"/> or <see cref="Timeout.InfiniteTimeSpan"/> for ever.</param>
    /// <param name="minCount">How many qualifying samples to wait for; at least 1.</param>
    /// <param name="maxCount">The most samples to report.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the wait for a connection, and the command; a command already blocking is released with <c>CLIENT UNBLOCK</c>.</param>
    /// <returns>The samples: fewer than <paramref name="minCount"/>, or none, if the wait ran out first.</returns>
    /// <remarks>
    /// Runs on a connection leased from StackExchange.Redis for the call (<c>LeaseConnectionAsync</c>), so the wait does not
    /// hold up the shared connection, and the client imposes no timeout of its own; it does hold one of the server's
    /// <c>ConfigurationOptions.MaxLeasedConnections</c> until it returns. Requires Redis 8.10 or later.
    /// <seealso href="https://redis.io/commands/ts.read"/>
    /// </remarks>
    [System.Diagnostics.CodeAnalysis.Experimental(Experiments.TimeSeriesBlockingRead, UrlFormat = Experiments.UrlFormat)]
    public static async ValueTask<TimeSeriesTuple[]> BlockingReadAsync(this RespTimeSeries timeSeries, RedisKey key, TimeStamp timestamp,
        TimeSpan timeout, long minCount = 1, long? maxCount = null, CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        // refused before anything is rendered or leased
        if ((flags & CommandFlags.FireAndForget) != 0)
        {
            throw new ArgumentException("A blocking command cannot be fire-and-forget: it holds a connection until it replies.", nameof(flags));
        }

        if (minCount < 1) throw new ArgumentOutOfRangeException(nameof(minCount), minCount, "BLOCK waits for at least one sample.");
        if (timeout < TimeSpan.Zero && timeout != Timeout.InfiniteTimeSpan)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout), timeout, "A block time is positive, or TimeSpan.Zero / Timeout.InfiniteTimeSpan to wait for ever.");
        }

        var frame = ReadFrame(timeSeries.Context, key, timestamp, maxCount, timeout, minCount);
        try
        {
            await using var lease = await new RespDatabaseContext(timeSeries.Context)
                .LeaseConnectionAsync(key, flags, cancellationToken: cancellationToken).ConfigureAwait(false);
            return await ((RespContext)lease.Database).SendAsync(
                ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), TuplesHandler.Instance, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            frame.Dispose(); // a no-op once sent; returns the buffer if no lease was had
        }
    }

    internal static RespRequestFrame ReadFrame(RespContext context, RedisKey key, TimeStamp timestamp, long? maxCount, TimeSpan? block = null, long minCount = 1)
    {
        var cmd = context.Compose($"{ReadCommand}{key}");
        try
        {
            AppendTimeStamp(ref cmd, timestamp);
            if (block is { } wait)
            {
                cmd.AppendFormatted(BlockToken);
                cmd.AppendFormatted(wait, "msblock"); // milliseconds, rounded up; 0 for ever
                cmd.AppendFormatted(minCount);
            }

            if (maxCount is { } max)
            {
                cmd.AppendFormatted(MaxCountToken);
                cmd.AppendFormatted(max);
            }
        }
        catch
        {
            cmd.Dispose();
            throw;
        }
        return cmd.Complete();
    }

    /// <summary>
    /// Returns information about a time series.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="key">The name of the series.</param>
    /// <param name="debug">Report the series' chunks too.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/ts.info"/></remarks>
    public static ValueTask<TimeSeriesInformation> InfoAsync(this RespTimeSeries timeSeries, RedisKey key, bool debug = false,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = InfoFrame(timeSeries.Context, key, debug);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), InformationHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame InfoFrame(RespContext context, RedisKey key, bool debug)
        => context.Render($"{InfoCommand}{key}{DebugToken.When(debug)}");

    /// <summary>
    /// Returns the names of the time series whose labels match a filter.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="filter">Label filters, such as <c>"sensor=1"</c>; at least one is required.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks>
    /// Keyless: on a cluster this queries only the node it is sent to.
    /// <seealso href="https://redis.io/commands/ts.queryindex"/>
    /// </remarks>
    public static ValueTask<string[]> QueryIndexAsync(this RespTimeSeries timeSeries, ReadOnlySpan<string> filter,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = QueryIndexFrame(timeSeries.Context, filter);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), StringsHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame QueryIndexFrame(RespContext context, ReadOnlySpan<string> filter)
    {
        var cmd = context.Compose($"{QueryIndexCommand}");
        try
        {
            foreach (var expression in filter) cmd.AppendFormatted(expression);
        }
        catch
        {
            cmd.Dispose();
            throw;
        }
        return cmd.Complete();
    }

    /// <summary>
    /// Returns the label names used by the time series that match a filter.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="filter">Label filters, such as <c>"sensor=1"</c>; every indexed series when empty.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks>
    /// Keyless: on a cluster this queries only the node it is sent to.
    /// <seealso href="https://redis.io/commands/ts.querylabels"/>
    /// </remarks>
    public static ValueTask<string[]> QueryLabelNamesAsync(this RespTimeSeries timeSeries, ReadOnlySpan<string> filter = default,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = QueryLabelsFrame(timeSeries.Context, label: null, filter);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), StringsHandler.Instance, cancellationToken);
    }

    /// <summary>
    /// Returns the values of one label across the time series that match a filter.
    /// </summary>
    /// <param name="timeSeries">The command group.</param>
    /// <param name="label">The label name.</param>
    /// <param name="filter">Label filters, such as <c>"sensor=1"</c>; every indexed series when empty.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks>
    /// Keyless: on a cluster this queries only the node it is sent to.
    /// <seealso href="https://redis.io/commands/ts.querylabels"/>
    /// </remarks>
    public static ValueTask<string[]> QueryLabelValuesAsync(this RespTimeSeries timeSeries, string label, ReadOnlySpan<string> filter = default,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = QueryLabelsFrame(timeSeries.Context, label, filter);
        return timeSeries.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), StringsHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame QueryLabelsFrame(RespContext context, string? label, ReadOnlySpan<string> filter)
    {
        var cmd = label is null
            ? context.Compose($"{QueryLabelsCommand}{LabelsToken}")
            : context.Compose($"{QueryLabelsCommand}{ValuesToken}{label}");
        try
        {
            // FILTER is optional here, and a bare FILTER is an error: an empty filter means "every series"
            if (!filter.IsEmpty) AppendFilter(ref cmd, filter);
        }
        catch
        {
            cmd.Dispose();
            throw;
        }
        return cmd.Complete();
    }

    #endregion

    #region Arguments

    /// <summary>The options shared by the commands that can create a series.</summary>
    internal readonly struct WriteOptions(long? retentionTime, bool? uncompressed, long? chunkSizeBytes,
        TsDuplicatePolicy? duplicatePolicy, long? ignoreMaxTimeDiff, double? ignoreMaxValDiff)
    {
        public readonly long? RetentionTime = retentionTime;
        public readonly bool? Uncompressed = uncompressed;
        public readonly long? ChunkSizeBytes = chunkSizeBytes;
        public readonly TsDuplicatePolicy? DuplicatePolicy = duplicatePolicy;
        public readonly long? IgnoreMaxTimeDiff = ignoreMaxTimeDiff;
        public readonly double? IgnoreMaxValDiff = ignoreMaxValDiff;
    }

    private static void AppendOptions(ref RespRequestBuilder cmd, in WriteOptions options, RespFragment policyToken,
        ReadOnlySpan<TimeSeriesLabel> labels, bool writeEmptyLabels)
    {
        if (options.RetentionTime is { } retention)
        {
            cmd.AppendFormatted(RetentionToken);
            cmd.AppendFormatted(retention);
        }
        if (options.Uncompressed is { } uncompressed)
        {
            cmd.AppendFormatted(uncompressed ? UncompressedToken : CompressedToken);
        }
        if (options.ChunkSizeBytes is { } chunkSize)
        {
            cmd.AppendFormatted(ChunkSizeToken);
            cmd.AppendFormatted(chunkSize);
        }
        if (options.DuplicatePolicy is { } policy)
        {
            cmd.AppendFormatted(policyToken);
            cmd.AppendFormatted(Token(policy));
        }
        if (options.IgnoreMaxTimeDiff is not null || options.IgnoreMaxValDiff is not null)
        {
            cmd.AppendFormatted(IgnoreToken);
            cmd.AppendFormatted(options.IgnoreMaxTimeDiff ?? 0);
            cmd.AppendFormatted(options.IgnoreMaxValDiff ?? 0);
        }

        // last: the server reads everything after LABELS as label pairs. An empty LABELS removes them all
        // (meaningful only to ALTER), so it is written only when asked for.
        if (!labels.IsEmpty || writeEmptyLabels)
        {
            cmd.AppendFormatted(LabelsToken);
            foreach (var label in labels)
            {
                cmd.AppendFormatted(label.Key);
                cmd.AppendFormatted(label.Value);
            }
        }
    }

    private static void AppendTimeStamp(ref RespRequestBuilder cmd, TimeStamp timestamp)
    {
        if (timestamp.TryGetMilliseconds(out var milliseconds))
        {
            cmd.AppendFormatted(milliseconds);
        }
        else
        {
            cmd.AppendFormatted(timestamp.ToString());
        }
    }

    private static void AppendCount(ref RespRequestBuilder cmd, long? count)
    {
        if (count is { } value)
        {
            cmd.AppendFormatted(CountToken);
            cmd.AppendFormatted(value);
        }
    }

    private static void AppendAlign(ref RespRequestBuilder cmd, TimeStamp? align)
    {
        if (align is { } value)
        {
            cmd.AppendFormatted(AlignToken);
            AppendTimeStamp(ref cmd, value);
        }
    }

    private static void AppendBucketTimestamp(ref RespRequestBuilder cmd, TsBucketTimestamps? bt)
    {
        if (bt is { } value)
        {
            cmd.AppendFormatted(BucketTimestampToken);
            cmd.AppendFormatted(Token(value));
        }
    }

    private static void AppendSampleFilters(ref RespRequestBuilder cmd, ReadOnlySpan<TimeStamp> filterByTs, (double Min, double Max)? filterByValue)
    {
        if (!filterByTs.IsEmpty)
        {
            cmd.AppendFormatted(FilterByTsToken);
            foreach (var timestamp in filterByTs) AppendTimeStamp(ref cmd, timestamp);
        }
        if (filterByValue is { } range)
        {
            cmd.AppendFormatted(FilterByValueToken);
            cmd.AppendFormatted(range.Min);
            cmd.AppendFormatted(range.Max);
        }
    }

    private static void AppendAggregation(ref RespRequestBuilder cmd, TimeStamp? align, TsAggregations aggregation,
        long? timeBucket, TsBucketTimestamps? bt, bool empty)
    {
        if (aggregation.IsEmpty) return;
        AppendAlign(ref cmd, align);
        cmd.AppendFormatted(AggregationToken);
        AppendAggregators(ref cmd, aggregation);
        cmd.AppendFormatted(timeBucket);
        AppendBucketTimestamp(ref cmd, bt);
        if (empty) cmd.AppendFormatted(EmptyToken);
    }

    private static void AppendLabelChoice(ref RespRequestBuilder cmd, bool withLabels, ReadOnlySpan<string> selectedLabels)
    {
        if (withLabels)
        {
            cmd.AppendFormatted(WithLabelsToken);
        }
        else if (!selectedLabels.IsEmpty)
        {
            // never an empty SELECTED_LABELS: the server would read the following FILTER as a label name
            cmd.AppendFormatted(SelectedLabelsToken);
            foreach (var label in selectedLabels) cmd.AppendFormatted(label);
        }
    }

    // "avg" or "avg,max": several aggregators report several values per bucket, and share one argument
    private static void AppendAggregators(ref RespRequestBuilder cmd, TsAggregations aggregations)
    {
        if (aggregations.Length == 1)
        {
            cmd.AppendFormatted(Token(aggregations[0]));
            return;
        }
        var names = new string[aggregations.Length];
        for (var i = 0; i < names.Length; i++) names[i] = aggregations[i].AsArg();
        cmd.AppendFormatted(string.Join(",", names));
    }

    private static void AppendFilter(ref RespRequestBuilder cmd, ReadOnlySpan<string> filter)
    {
        cmd.AppendFormatted(FilterToken);
        foreach (var expression in filter) cmd.AppendFormatted(expression);
    }

    // checked before the request is started, so a misuse rents nothing
    private static void DemandAggregation(TsAggregations aggregation, TimeStamp? align, long? timeBucket, TsBucketTimestamps? bt, bool empty, string command)
    {
        if (aggregation.IsEmpty)
        {
            if (align is not null || timeBucket is not null || bt is not null || empty)
            {
                throw new ArgumentException("align, timeBucket, BucketTimestamps or empty cannot be defined without Aggregation");
            }
        }
        else if (timeBucket is null)
        {
            throw new ArgumentException($"{command} Aggregation should have timeBucket value");
        }
    }

    private static void DemandFilter(ReadOnlySpan<string> filter, string command)
    {
        if (filter.IsEmpty) throw new ArgumentException($"There should be at least one filter on {command}");
    }

    private static void DemandLabelChoice(bool withLabels, ReadOnlySpan<string> selectedLabels)
    {
        if (withLabels && !selectedLabels.IsEmpty)
        {
            throw new ArgumentException("withLabels and selectLabels cannot be specified together.");
        }
    }

    #endregion

    #region Replies

    // A sample is [timestamp, value, value...]: one value per aggregator. RESP2 sends the values as simple
    // strings (including "NaN"), RESP3 as doubles; ReadDouble reads both.
    private static TimeSeriesTuple? ReadTuple(RespReader reader)
    {
        var length = reader.AggregateLength();
        if (length == 0) return null;

        var iter = reader.AggregateChildren();
        iter.DemandNext();
        TimeStamp timestamp = iter.Value.ReadInt64();
        switch (length)
        {
            case 1:
                return TimeSeriesTuple.Create(timestamp, ReadOnlyMemory<double>.Empty);
            case 2:
                iter.DemandNext();
                return new(timestamp, iter.Value.ReadDouble());
        }

        var values = new double[length - 1];
        for (var i = 0; i < values.Length; i++)
        {
            iter.DemandNext();
            values[i] = iter.Value.ReadDouble();
        }
        return TimeSeriesTuple.Create(timestamp, values);
    }

    private static TimeSeriesTuple[] ReadTuples(RespReader reader)
    {
        if (reader.IsNull) return [];
        var result = new TimeSeriesTuple[reader.AggregateLength()];
        var iter = reader.AggregateChildren();
        for (var i = 0; i < result.Length; i++)
        {
            iter.DemandNext();
            result[i] = ReadTuple(iter.Value)!;
        }
        return result;
    }

    // RESP3: a map. RESP2: an array of [name, value] pairs.
    private static List<TimeSeriesLabel> ReadLabels(RespReader reader)
    {
        if (reader.IsNull) return [];
        var iter = reader.AggregateChildren();
        if (reader.Prefix is RespPrefix.Map)
        {
            var labels = new List<TimeSeriesLabel>(reader.AggregateLength() / 2);
            while (iter.MoveNext())
            {
                var name = iter.Value.ReadString()!;
                iter.DemandNext();
                labels.Add(new(name, iter.Value.ReadString()!));
            }
            return labels;
        }
        else
        {
            var labels = new List<TimeSeriesLabel>(reader.AggregateLength());
            while (iter.MoveNext())
            {
                var pair = iter.Value.AggregateChildren();
                pair.DemandNext();
                var name = pair.Value.ReadString()!;
                pair.DemandNext();
                labels.Add(new(name, pair.Value.ReadString()!));
            }
            return labels;
        }
    }

    private static string CommaDelimit(RespReader reader)
    {
        if (!reader.IsAggregate) return reader.ReadString() ?? "";
        var parts = new List<string>(reader.AggregateLength());
        var iter = reader.AggregateChildren();
        while (iter.MoveNext()) parts.Add(iter.Value.ReadString() ?? "");
        return string.Join(",", parts);
    }

    private sealed class TimeStampHandler : IRespHandler<TimeStamp>
    {
        public static readonly TimeStampHandler Instance = new();

        public TimeStamp Parse(ref RespReader reader) => reader.ReadInt64();
    }

    /// <summary>The <c>TS.MADD</c> reply: a timestamp per sample, or an error for a sample that was rejected.</summary>
    private sealed class TimeStampsHandler : IRespHandler<TimeStamp[]>
    {
        public static readonly TimeStampsHandler Instance = new();

        public TimeStamp[] Parse(ref RespReader reader)
        {
            var result = new TimeStamp[reader.AggregateLength()];
            var iter = reader.AggregateChildren();
            for (var i = 0; i < result.Length; i++)
            {
                // step in without the reader's own error check, which would throw RESPite's RespException
                // rather than the RedisServerException a caller catches for every other server error
                if (!iter.MoveNextRaw() || !iter.Value.TryMoveNext(checkError: false)) throw new EndOfStreamException();
                ref var element = ref iter.Value;
                if (element.IsError)
                {
                    // one rejected sample (a duplicate under BLOCK, say) does not fail the others, but the
                    // reply has no way to carry it as a timestamp, so the batch reports the first failure
                    throw new RedisServerException(RedisErrorKind.Unknown, CommandFlags.CommandRetryNever, element.ReadString() ?? "");
                }
                result[i] = element.ReadInt64();
            }
            return result;
        }
    }

    private sealed class TupleHandler : IRespHandler<TimeSeriesTuple?>
    {
        public static readonly TupleHandler Instance = new();

        public TimeSeriesTuple? Parse(ref RespReader reader) => reader.IsNull ? null : ReadTuple(reader);
    }

    private sealed class TuplesHandler : IRespHandler<TimeSeriesTuple[]>
    {
        public static readonly TuplesHandler Instance = new();

        public TimeSeriesTuple[] Parse(ref RespReader reader) => ReadTuples(reader);
    }

    private sealed class StringsHandler : IRespHandler<string[]>
    {
        public static readonly StringsHandler Instance = new();

        public string[] Parse(ref RespReader reader)
        {
            if (reader.IsNull) return [];
            var result = new string[reader.AggregateLength()];
            var iter = reader.AggregateChildren();
            for (var i = 0; i < result.Length; i++)
            {
                iter.DemandNext();
                result[i] = iter.Value.ReadString()!;
            }
            return result;
        }
    }

    /// <summary>
    /// <c>TS.MGET</c>: RESP2 is an array of <c>[key, labels, sample]</c>; RESP3 is a map of key to
    /// <c>[labels, sample]</c>. A series with no samples has an empty sample.
    /// </summary>
    private sealed class MGetHandler : IRespHandler<(string key, IReadOnlyList<TimeSeriesLabel> labels, TimeSeriesTuple value)[]>
    {
        public static readonly MGetHandler Instance = new();

        public (string key, IReadOnlyList<TimeSeriesLabel> labels, TimeSeriesTuple value)[] Parse(ref RespReader reader)
        {
            if (reader.IsNull) return [];
            var isMap = reader.Prefix is RespPrefix.Map;
            var result = new (string key, IReadOnlyList<TimeSeriesLabel> labels, TimeSeriesTuple value)[isMap ? reader.AggregateLength() / 2 : reader.AggregateLength()];
            var iter = reader.AggregateChildren();
            for (var i = 0; i < result.Length; i++)
            {
                iter.DemandNext();
                RespReader.AggregateEnumerator parts;
                string key;
                if (isMap)
                {
                    key = iter.Value.ReadString()!;
                    iter.DemandNext();
                    parts = iter.Value.AggregateChildren();
                }
                else
                {
                    parts = iter.Value.AggregateChildren();
                    parts.DemandNext();
                    key = parts.Value.ReadString()!;
                }
                parts.DemandNext();
                var labels = ReadLabels(parts.Value);
                parts.DemandNext();
                result[i] = (key, labels, ReadTuple(parts.Value)!);
            }
            return result;
        }
    }

    /// <summary>
    /// <c>TS.MRANGE</c>: RESP2 is an array of <c>[key, labels, samples]</c>; RESP3 is a map of key to
    /// <c>[labels, metadata..., samples]</c>, where the metadata maps hold the aggregators, or a group's reducers
    /// and sources. Those last two become the labels <c>__reducer__</c> and <c>__source__</c>, which is how RESP2
    /// reports them.
    /// </summary>
    private sealed class MRangeHandler : IRespHandler<(string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)[]>
    {
        public static readonly MRangeHandler Instance = new();

        public (string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)[] Parse(ref RespReader reader)
        {
            if (reader.IsNull) return [];
            var isMap = reader.Prefix is RespPrefix.Map;
            var result = new (string key, IReadOnlyList<TimeSeriesLabel> labels, IReadOnlyList<TimeSeriesTuple> values)[isMap ? reader.AggregateLength() / 2 : reader.AggregateLength()];
            var iter = reader.AggregateChildren();
            for (var i = 0; i < result.Length; i++)
            {
                iter.DemandNext();
                if (isMap)
                {
                    var key = iter.Value.ReadString()!;
                    iter.DemandNext();
                    var body = iter.Value;
                    var count = body.AggregateLength();
                    var parts = body.AggregateChildren();
                    parts.DemandNext();
                    var labels = ReadLabels(parts.Value);
                    for (var j = 1; j < count - 1; j++)
                    {
                        parts.DemandNext();
                        AddMetadataLabels(parts.Value, labels);
                    }
                    parts.DemandNext();
                    result[i] = (key, labels, ReadTuples(parts.Value));
                }
                else
                {
                    var parts = iter.Value.AggregateChildren();
                    parts.DemandNext();
                    var key = parts.Value.ReadString()!;
                    parts.DemandNext();
                    var labels = ReadLabels(parts.Value);
                    parts.DemandNext();
                    result[i] = (key, labels, ReadTuples(parts.Value));
                }
            }
            return result;
        }

        private static void AddMetadataLabels(RespReader metadata, List<TimeSeriesLabel> labels)
        {
            if (metadata.Prefix is not RespPrefix.Map) return;
            var iter = metadata.AggregateChildren();
            while (iter.MoveNext())
            {
                var name = RespFields.Read<RangeMetadataField>(iter.Value, TryParse);
                iter.DemandNext();
                var value = iter.Value;
                switch (name)
                {
                    case RangeMetadataField.Group:
                        labels.Add(new("group", CommaDelimit(value)));
                        break;
                    case RangeMetadataField.Reducers when value.IsAggregate:
                        labels.Add(new("__reducer__", CommaDelimit(value)));
                        break;
                    case RangeMetadataField.Sources when value.IsAggregate:
                        labels.Add(new("__source__", CommaDelimit(value)));
                        break;
                }
            }
        }
    }

    /// <summary><c>TS.NRANGE</c>: an array of <c>[timestamp, [value, ...]]</c>, with <c>NaN</c> where a series has no sample.</summary>
    private sealed class PivotRowsHandler : IRespHandler<TimeSeriesPivotRow[]>
    {
        public static readonly PivotRowsHandler Instance = new();

        public TimeSeriesPivotRow[] Parse(ref RespReader reader)
        {
            if (reader.IsNull) return [];
            var result = new TimeSeriesPivotRow[reader.AggregateLength()];
            var iter = reader.AggregateChildren();
            for (var i = 0; i < result.Length; i++)
            {
                iter.DemandNext();
                var row = iter.Value.AggregateChildren();
                row.DemandNext();
                TimeStamp timestamp = row.Value.ReadInt64();
                row.DemandNext();
                var cells = row.Value;
                var values = new double[cells.AggregateLength()];
                var cell = cells.AggregateChildren();
                for (var j = 0; j < values.Length; j++)
                {
                    cell.DemandNext();
                    values[j] = cell.Value.ReadDouble();
                }
                result[i] = new(timestamp, values);
            }
            return result;
        }
    }

    /// <summary>
    /// <c>TS.INFO</c>: name/value pairs, as an array (RESP2) or a map (RESP3). Labels, rules and chunks change shape
    /// with the protocol too; unknown names are skipped, so a newer server's additions are ignored.
    /// </summary>
    private sealed class InformationHandler : IRespHandler<TimeSeriesInformation>
    {
        public static readonly InformationHandler Instance = new();

        public TimeSeriesInformation Parse(ref RespReader reader)
        {
            long totalSamples = -1, memoryUsage = -1, retentionTime = -1, chunkSize = -1, chunkCount = -1;
            TimeStamp? firstTimestamp = null, lastTimestamp = null;
            IReadOnlyList<TimeSeriesLabel>? labels = null;
            IReadOnlyList<TimeSeriesRule>? rules = null;
            string? sourceKey = null, keySelfName = null;
            TsDuplicatePolicy? duplicatePolicy = null;
            IReadOnlyList<TimeSeriesChunck>? chunks = null;

            var iter = reader.AggregateChildren();
            while (iter.MoveNext())
            {
                var name = RespFields.Read<InfoField>(iter.Value, TryParse);
                if (!iter.MoveNext()) break;
                var value = iter.Value;
                try
                {
                    switch (name)
                    {
                        case InfoField.TotalSamples: totalSamples = value.ReadInt64(); break;
                        case InfoField.MemoryUsage: memoryUsage = value.ReadInt64(); break;
                        case InfoField.RetentionTime: retentionTime = value.ReadInt64(); break;
                        case InfoField.ChunkCount: chunkCount = value.ReadInt64(); break;
                        case InfoField.ChunkSize: chunkSize = value.ReadInt64(); break;
                        case InfoField.FirstTimestamp: firstTimestamp = value.ReadInt64(); break;
                        case InfoField.LastTimestamp: lastTimestamp = value.ReadInt64(); break;
                        case InfoField.Labels: labels = ReadLabels(value); break;
                        case InfoField.SourceKey: sourceKey = value.IsNull ? null : value.ReadString(); break;
                        case InfoField.Rules: rules = ReadRules(value); break;
                        case InfoField.DuplicatePolicy: duplicatePolicy = ReadPolicy(value); break;
                        case InfoField.KeySelfName: keySelfName = value.ReadString(); break;
                        case InfoField.Chunks: chunks = ReadChunks(value); break;
                    }
                }
                catch (Exception e)
                {
                    throw new InvalidOperationException($"{e.GetType().Name} parsing TS.INFO field {name}: {e.Message}", e);
                }
            }

            return new(totalSamples, memoryUsage, firstTimestamp, lastTimestamp, retentionTime, chunkCount, chunkSize,
                labels, sourceKey, rules, duplicatePolicy, keySelfName, chunks);
        }

        private static TsDuplicatePolicy? ReadPolicy(RespReader value)
        {
            if (value.IsNull) return null;
            if (value.TryParseScalar(TryParse, out TsDuplicatePolicy policy)) return policy;
            // an empty policy means the database default applies; anything else is new to us
            return value.ScalarIsEmpty() ? null : throw new InvalidOperationException($"Unknown duplicate policy: {value.ReadString()}");
        }

        // RESP3: a map of destination to [bucket, aggregation, alignment]. RESP2: an array of
        // [destination, bucket, aggregation, alignment].
        private static List<TimeSeriesRule> ReadRules(RespReader value)
        {
            if (value.IsNull) return [];
            var rules = new List<TimeSeriesRule>();
            var iter = value.AggregateChildren();
            if (value.Prefix is RespPrefix.Map)
            {
                while (iter.MoveNext())
                {
                    var destination = iter.Value.ReadString()!;
                    iter.DemandNext();
                    var parts = iter.Value.AggregateChildren();
                    rules.Add(ReadRule(destination, ref parts));
                }
            }
            else
            {
                while (iter.MoveNext())
                {
                    var parts = iter.Value.AggregateChildren();
                    parts.DemandNext();
                    var destination = parts.Value.ReadString()!;
                    rules.Add(ReadRule(destination, ref parts));
                }
            }
            return rules;
        }

        private static TimeSeriesRule ReadRule(string destination, ref RespReader.AggregateEnumerator parts)
        {
            parts.DemandNext();
            var bucket = parts.Value.ReadInt64();
            parts.DemandNext();
            if (!parts.Value.TryParseScalar(TryParse, out TsAggregation aggregation))
            {
                throw new InvalidOperationException($"Unknown aggregation: {parts.Value.ReadString()}");
            }
            return new(destination, bucket, aggregation);
        }

        // each chunk is name/value pairs: a map (RESP3) or a flat array (RESP2)
        private static List<TimeSeriesChunck> ReadChunks(RespReader value)
        {
            if (value.IsNull) return [];
            var chunks = new List<TimeSeriesChunck>(value.AggregateLength());
            var iter = value.AggregateChildren();
            while (iter.MoveNext())
            {
                long startTimestamp = -1, endTimestamp = -1, samples = -1, size = -1;
                string bytesPerSample = "";
                var fields = iter.Value.AggregateChildren();
                while (fields.MoveNext())
                {
                    var name = RespFields.Read<ChunkField>(fields.Value, TryParse);
                    if (!fields.MoveNext()) break;
                    var field = fields.Value;
                    switch (name)
                    {
                        case ChunkField.StartTimestamp: startTimestamp = field.ReadInt64(); break;
                        case ChunkField.EndTimestamp: endTimestamp = field.ReadInt64(); break;
                        case ChunkField.Samples: samples = field.ReadInt64(); break;
                        case ChunkField.Size: size = field.ReadInt64(); break;
                        case ChunkField.BytesPerSample: bytesPerSample = field.ReadString() ?? ""; break;
                    }
                }
                chunks.Add(new(startTimestamp, endTimestamp, samples, size, bytesPerSample));
            }
            return chunks;
        }
    }

    #endregion
}
