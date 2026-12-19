using NRedisStack.CuckooFilter.DataTypes;
using NRedisStack.RedisStackCommands;
using RESPite;
using RESPite.Messages;
using StackExchange.Redis;
using StackExchange.Redis.Protocol;

namespace NRedisStack;

/// <summary>
/// The Cuckoo filter commands, as extension methods on <see cref="RespCuckoo"/>.
/// </summary>
/// <remarks>
/// Each command renders its request in one internal <c>XxxFrame</c> method: the group sends that frame, and the
/// obsolete <see cref="CuckooCommandBuilder"/> reads the same frame back, so the two cannot disagree. Multi-value
/// replies come back as a <see cref="ReadOnlyLease{T}"/> over a pooled buffer: <b>dispose it</b>.
/// </remarks>
public static partial class CuckooGroup
{
    /// <summary>The fields of a <c>CF.INFO</c> reply; anything else (a newer server's additions) is skipped.</summary>
    internal enum CuckooInfoField
    {
        [AsciiHash("")] Unknown = 0,
        [AsciiHash("Size")] Size,
        [AsciiHash("Number of buckets")] NumberOfBuckets,
        [AsciiHash("Number of filters")] NumberOfFilters,
        [AsciiHash("Number of items inserted")] NumberOfItemsInserted,
        [AsciiHash("Number of items deleted")] NumberOfItemsDeleted,
        [AsciiHash("Bucket size")] BucketSize,
        [AsciiHash("Expansion rate")] ExpansionRate,
        [AsciiHash("Max iterations")] MaxIterations,
    }

    [AsciiHash]
    private static partial bool TryParse(ReadOnlySpan<byte> value, out CuckooInfoField field);

    [Resp("CF.ADD")]
    private static partial RespCommand Add { get; }

    [Resp("CF.ADDNX")]
    private static partial RespCommand AddNX { get; }

    [Resp("CF.COUNT")]
    private static partial RespCommand Count { get; }

    [Resp("CF.DEL")]
    private static partial RespCommand Del { get; }

    [Resp("CF.EXISTS")]
    private static partial RespCommand Exists { get; }

    [Resp("CF.INFO")]
    private static partial RespCommand Info { get; }

    [Resp("CF.INSERT")]
    private static partial RespCommand Insert { get; }

    [Resp("CF.INSERTNX")]
    private static partial RespCommand InsertNX { get; }

    [Resp("CF.LOADCHUNK")]
    private static partial RespCommand LoadChunk { get; }

    [Resp("CF.MEXISTS")]
    private static partial RespCommand MExists { get; }

    [Resp("CF.RESERVE")]
    private static partial RespCommand Reserve { get; }

    [Resp("CF.SCANDUMP")]
    private static partial RespCommand ScanDump { get; }

    [Resp("CAPACITY")]
    private static partial RespFragment CapacityToken { get; }

    [Resp("NOCREATE")]
    private static partial RespFragment NoCreateToken { get; }

    [Resp("ITEMS")]
    private static partial RespFragment ItemsToken { get; }

    [Resp("BUCKETSIZE")]
    private static partial RespFragment BucketSizeToken { get; }

    [Resp("MAXITERATIONS")]
    private static partial RespFragment MaxIterationsToken { get; }

    [Resp("EXPANSION")]
    private static partial RespFragment ExpansionToken { get; }

    /// <summary>
    /// Adds an item to a Cuckoo filter, creating the filter if it does not exist. The same item can be added
    /// more than once.
    /// </summary>
    /// <param name="cf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="item">The item to add.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns><see langword="true"/> when the item was added.</returns>
    /// <remarks><seealso href="https://redis.io/commands/cf.add"/></remarks>
    public static ValueTask<bool> AddAsync(this RespCuckoo cf, RedisKey key, RedisValue item,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = AddFrame(cf.Context, key, item);
        return cf.Context.SendAsync<bool>(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame AddFrame(RespContext context, RedisKey key, RedisValue item)
        => context.Render($"{Add}{key}{item}");

    /// <summary>
    /// Adds an item to a Cuckoo filter if it may not already be there, creating the filter if it does not exist.
    /// </summary>
    /// <param name="cf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="item">The item to add.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns><see langword="true"/> when the item was added; <see langword="false"/> when it may already exist.</returns>
    /// <remarks><seealso href="https://redis.io/commands/cf.addnx"/></remarks>
    public static ValueTask<bool> AddNXAsync(this RespCuckoo cf, RedisKey key, RedisValue item,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = AddNXFrame(cf.Context, key, item);
        return cf.Context.SendAsync<bool>(ref frame, flags.WithRetryCategory(CommandCategories.WriteChecked), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame AddNXFrame(RespContext context, RedisKey key, RedisValue item)
        => context.Render($"{AddNX}{key}{item}");

    /// <summary>
    /// Returns an estimate of how many times an item was added to a Cuckoo filter.
    /// </summary>
    /// <param name="cf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="item">The item to count.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/cf.count"/></remarks>
    public static ValueTask<long> CountAsync(this RespCuckoo cf, RedisKey key, RedisValue item,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = CountFrame(cf.Context, key, item);
        return cf.Context.SendAsync<long>(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame CountFrame(RespContext context, RedisKey key, RedisValue item)
        => context.Render($"{Count}{key}{item}");

    /// <summary>
    /// Deletes one occurrence of an item from a Cuckoo filter.
    /// </summary>
    /// <param name="cf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="item">The item to delete.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns><see langword="true"/> when an occurrence was deleted; <see langword="false"/> when none was found.</returns>
    /// <remarks><seealso href="https://redis.io/commands/cf.del"/></remarks>
    public static ValueTask<bool> DelAsync(this RespCuckoo cf, RedisKey key, RedisValue item,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = DelFrame(cf.Context, key, item);
        return cf.Context.SendAsync<bool>(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame DelFrame(RespContext context, RedisKey key, RedisValue item)
        => context.Render($"{Del}{key}{item}");

    /// <summary>
    /// Checks whether an item may exist in a Cuckoo filter.
    /// </summary>
    /// <param name="cf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="item">The item to check for.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns><see langword="true"/> if the item may exist; <see langword="false"/> if it certainly does not.</returns>
    /// <remarks><seealso href="https://redis.io/commands/cf.exists"/></remarks>
    public static ValueTask<bool> ExistsAsync(this RespCuckoo cf, RedisKey key, RedisValue item,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ExistsFrame(cf.Context, key, item);
        return cf.Context.SendAsync<bool>(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame ExistsFrame(RespContext context, RedisKey key, RedisValue item)
        => context.Render($"{Exists}{key}{item}");

    /// <summary>
    /// Returns information about a Cuckoo filter.
    /// </summary>
    /// <param name="cf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/cf.info"/></remarks>
    public static ValueTask<CuckooInformation> InfoAsync(this RespCuckoo cf, RedisKey key,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = InfoFrame(cf.Context, key);
        return cf.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), CuckooInformationHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame InfoFrame(RespContext context, RedisKey key)
        => context.Render($"{Info}{key}");

    /// <summary>
    /// Adds one or more items to a Cuckoo filter, creating the filter if it does not exist (unless
    /// <paramref name="noCreate"/>).
    /// </summary>
    /// <param name="cf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="items">The items to add.</param>
    /// <param name="capacity">The capacity of the filter, if it is created; the server's default when <see langword="null"/>.</param>
    /// <param name="noCreate">Fail rather than create the filter when it does not exist.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>
    /// For each item in the order given, whether it was added; <see langword="false"/> means the filter is full.
    /// Empty when no items were given, without a round trip.
    /// </returns>
    /// <remarks><seealso href="https://redis.io/commands/cf.insert"/></remarks>
    public static ValueTask<bool[]> InsertAsync(this RespCuckoo cf, RedisKey key, ReadOnlySpan<RedisValue> items,
        long? capacity = null, bool noCreate = false,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (items.IsEmpty) return new([]);
        var frame = InsertFrame(cf.Context, key, items, capacity, noCreate);
        return cf.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), InsertHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame InsertFrame(RespContext context, RedisKey key, ReadOnlySpan<RedisValue> items, long? capacity, bool noCreate)
        => context.Render($"{Insert}{key}{CapacityToken.When(capacity)}{capacity}{NoCreateToken.When(noCreate)}{ItemsToken}{items}");

    /// <summary>
    /// Adds each of one or more items to a Cuckoo filter if it may not already be there, creating the filter if
    /// it does not exist (unless <paramref name="noCreate"/>).
    /// </summary>
    /// <param name="cf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="items">The items to add.</param>
    /// <param name="capacity">The capacity of the filter, if it is created; the server's default when <see langword="null"/>.</param>
    /// <param name="noCreate">Fail rather than create the filter when it does not exist.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each item in the order given, what happened to it. Empty when no items were given, without a round trip.</returns>
    /// <remarks><seealso href="https://redis.io/commands/cf.insertnx"/></remarks>
    public static ValueTask<CuckooInsertResult[]> InsertNXAsync(this RespCuckoo cf, RedisKey key, ReadOnlySpan<RedisValue> items,
        long? capacity = null, bool noCreate = false,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (items.IsEmpty) return new([]);
        var frame = InsertNXFrame(cf.Context, key, items, capacity, noCreate);
        return cf.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteChecked), InsertNXHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame InsertNXFrame(RespContext context, RedisKey key, ReadOnlySpan<RedisValue> items, long? capacity, bool noCreate)
        => context.Render($"{InsertNX}{key}{CapacityToken.When(capacity)}{capacity}{NoCreateToken.When(noCreate)}{ItemsToken}{items}");

    /// <summary>
    /// Restores one chunk of a filter saved with <see cref="ScanDumpAsync"/>.
    /// </summary>
    /// <param name="cf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="iterator">The iterator returned with the chunk.</param>
    /// <param name="data">The chunk's data.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/cf.loadchunk"/></remarks>
    public static ValueTask LoadChunkAsync(this RespCuckoo cf, RedisKey key, long iterator, ReadOnlySpan<byte> data,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = LoadChunkFrame(cf.Context, key, iterator, data);
        return cf.Context.SendVoidAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken);
    }

    internal static RespRequestFrame LoadChunkFrame(RespContext context, RedisKey key, long iterator, ReadOnlySpan<byte> data)
        => context.Render($"{LoadChunk}{key}{iterator}{data}");

    /// <summary>
    /// Checks whether each of several items may exist in a Cuckoo filter.
    /// </summary>
    /// <param name="cf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="items">The items to check for.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each item in the order given, whether it may exist; dispose it. Empty when no items were given, without a round trip.</returns>
    /// <remarks><seealso href="https://redis.io/commands/cf.mexists"/></remarks>
    public static ValueTask<ReadOnlyLease<bool>> MExistsAsync(this RespCuckoo cf, RedisKey key, ReadOnlySpan<RedisValue> items,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (items.IsEmpty) return new(ReadOnlyLease<bool>.Empty);
        var frame = MExistsFrame(cf.Context, key, items);
        return cf.Context.SendAsync<ReadOnlyLease<bool>>(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame MExistsFrame(RespContext context, RedisKey key, ReadOnlySpan<RedisValue> items)
        => context.Render($"{MExists}{key}{items}");

    /// <summary>
    /// Creates an empty Cuckoo filter.
    /// </summary>
    /// <param name="cf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="capacity">The number of items the filter is intended to hold.</param>
    /// <param name="bucketSize">The number of items in each bucket; the server's default when <see langword="null"/>.</param>
    /// <param name="maxIterations">How many times to swap items before declaring the filter full; the server's default when <see langword="null"/>.</param>
    /// <param name="expansion">How much larger each new sub-filter is than the last, once capacity is reached.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/cf.reserve"/></remarks>
    public static ValueTask ReserveAsync(this RespCuckoo cf, RedisKey key, long capacity,
        long? bucketSize = null, long? maxIterations = null, long? expansion = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ReserveFrame(cf.Context, key, capacity, bucketSize, maxIterations, expansion);
        return cf.Context.SendVoidAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken);
    }

    internal static RespRequestFrame ReserveFrame(RespContext context, RedisKey key, long capacity,
        long? bucketSize, long? maxIterations, long? expansion)
        => context.Render($"{Reserve}{key}{capacity}{BucketSizeToken.When(bucketSize)}{bucketSize}{MaxIterationsToken.When(maxIterations)}{maxIterations}{ExpansionToken.When(expansion)}{expansion}");

    /// <summary>
    /// Saves a Cuckoo filter incrementally, one chunk per call: start from iterator 0, pass each returned
    /// iterator to the next call, and stop at a chunk that <see cref="ScanDumpChunk.IsComplete"/>.
    /// </summary>
    /// <param name="cf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="iterator">0 to start, or the iterator from the previous chunk.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks>
    /// <seealso href="https://redis.io/commands/cf.scandump"/>. The iterator belongs to one server, so this is
    /// never retried against another.
    /// </remarks>
    public static ValueTask<ScanDumpChunk> ScanDumpAsync(this RespCuckoo cf, RedisKey key, long iterator,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ScanDumpFrame(cf.Context, key, iterator);
        return cf.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly | CommandCategories.ServerSpecific),
            ScanDumpChunkHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame ScanDumpFrame(RespContext context, RedisKey key, long iterator)
        => context.Render($"{ScanDump}{key}{iterator}");

    /// <summary>
    /// Reads <c>CF.INSERT</c>: per item, 1 or -1 (full) on RESP2, but <c>true</c> or <c>false</c> on RESP3, so
    /// added-or-not is all that can be reported on both.
    /// </summary>
    private sealed class InsertHandler : IRespHandler<bool[]>
    {
        public static readonly InsertHandler Instance = new();

        public bool[] Parse(ref RespReader reader)
        {
            var result = new bool[reader.AggregateLength()];
            var iter = reader.AggregateChildren();
            for (int i = 0; i < result.Length && iter.MoveNext(); i++)
            {
                result[i] = iter.Value.TryReadBoolean(out var added) && added;
            }
            return result;
        }
    }

    /// <summary>Reads <c>CF.INSERTNX</c>: per item, 1 (added), 0 (exists) or -1 (full), on both protocols.</summary>
    private sealed class InsertNXHandler : IRespHandler<CuckooInsertResult[]>
    {
        public static readonly InsertNXHandler Instance = new();

        public CuckooInsertResult[] Parse(ref RespReader reader)
        {
            var result = new CuckooInsertResult[reader.AggregateLength()];
            var iter = reader.AggregateChildren();
            for (int i = 0; i < result.Length && iter.MoveNext(); i++)
            {
                var value = iter.Value;
                result[i] = value.Prefix == RespPrefix.Boolean
                    ? (value.ReadBoolean() ? CuckooInsertResult.Added : CuckooInsertResult.Exists)
                    : (CuckooInsertResult)value.ReadInt64();
            }
            return result;
        }
    }

    /// <summary>Reads the <c>CF.INFO</c> reply: label/value pairs, as an array (RESP2) or a map (RESP3).</summary>
    private sealed class CuckooInformationHandler : IRespHandler<CuckooInformation>
    {
        public static readonly CuckooInformationHandler Instance = new();

        public CuckooInformation Parse(ref RespReader reader)
        {
            long size = -1, buckets = -1, filters = -1, inserted = -1, deleted = -1, bucketSize = -1, expansion = -1, maxIterations = -1;
            var iter = reader.AggregateChildren();
            while (iter.MoveNext())
            {
                var label = iter.Value;
                if (!iter.MoveNext()) break;
                var value = iter.Value;

                switch (RespFields.Read<CuckooInfoField>(label, TryParse))
                {
                    case CuckooInfoField.Size: size = value.ReadInt64(); break;
                    case CuckooInfoField.NumberOfBuckets: buckets = value.ReadInt64(); break;
                    case CuckooInfoField.NumberOfFilters: filters = value.ReadInt64(); break;
                    case CuckooInfoField.NumberOfItemsInserted: inserted = value.ReadInt64(); break;
                    case CuckooInfoField.NumberOfItemsDeleted: deleted = value.ReadInt64(); break;
                    case CuckooInfoField.BucketSize: bucketSize = value.ReadInt64(); break;
                    case CuckooInfoField.ExpansionRate: expansion = value.ReadInt64(); break;
                    case CuckooInfoField.MaxIterations: maxIterations = value.ReadInt64(); break;
                }
            }

            return new(size, buckets, filters, inserted, deleted, bucketSize, expansion, maxIterations);
        }
    }
}
