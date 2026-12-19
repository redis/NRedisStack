using NRedisStack.Bloom.DataTypes;
using NRedisStack.RedisStackCommands;
using RESPite;
using RESPite.Messages;
using StackExchange.Redis;
using StackExchange.Redis.Protocol;

namespace NRedisStack;

/// <summary>
/// The Bloom filter commands, as extension methods on <see cref="RespBloom"/>.
/// </summary>
/// <remarks>
/// Each command renders its request in one internal <c>XxxFrame</c> method: the group sends that frame, and the
/// obsolete <see cref="BloomCommandBuilder"/> reads the same frame back, so the two cannot disagree. Multi-value
/// replies come back as a <see cref="ReadOnlyLease{T}"/> over a pooled buffer: <b>dispose it</b>.
/// </remarks>
public static partial class BloomGroup
{
    /// <summary>The fields of a <c>BF.INFO</c> reply; anything else (a newer server's additions) is skipped.</summary>
    internal enum BloomInfoField
    {
        [AsciiHash("")] Unknown = 0,
        [AsciiHash("Capacity")] Capacity,
        [AsciiHash("Size")] Size,
        [AsciiHash("Number of filters")] NumberOfFilters,
        [AsciiHash("Number of items inserted")] NumberOfItemsInserted,
        [AsciiHash("Expansion rate")] ExpansionRate,
    }

    [AsciiHash]
    private static partial bool TryParse(ReadOnlySpan<byte> value, out BloomInfoField field);

    [Resp("BF.ADD")]
    private static partial RespCommand Add { get; }

    [Resp("BF.CARD")]
    private static partial RespCommand Card { get; }

    [Resp("BF.EXISTS")]
    private static partial RespCommand Exists { get; }

    [Resp("BF.INFO")]
    private static partial RespCommand Info { get; }

    [Resp("BF.INSERT")]
    private static partial RespCommand Insert { get; }

    [Resp("BF.LOADCHUNK")]
    private static partial RespCommand LoadChunk { get; }

    [Resp("BF.MADD")]
    private static partial RespCommand MAdd { get; }

    [Resp("BF.MEXISTS")]
    private static partial RespCommand MExists { get; }

    [Resp("BF.RESERVE")]
    private static partial RespCommand Reserve { get; }

    [Resp("BF.SCANDUMP")]
    private static partial RespCommand ScanDump { get; }

    [Resp("CAPACITY")]
    private static partial RespFragment CapacityToken { get; }

    [Resp("ERROR")]
    private static partial RespFragment ErrorToken { get; }

    [Resp("EXPANSION")]
    private static partial RespFragment ExpansionToken { get; }

    [Resp("NOCREATE")]
    private static partial RespFragment NoCreateToken { get; }

    [Resp("NONSCALING")]
    private static partial RespFragment NonScalingToken { get; }

    [Resp("ITEMS")]
    private static partial RespFragment ItemsToken { get; }

    /// <summary>
    /// Adds an item to a Bloom filter, creating the filter if it does not exist.
    /// </summary>
    /// <param name="bf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="item">The item to add.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns><see langword="true"/> if the item was newly added; <see langword="false"/> if it may have existed already.</returns>
    /// <remarks><seealso href="https://redis.io/commands/bf.add"/></remarks>
    public static ValueTask<bool> AddAsync(this RespBloom bf, RedisKey key, RedisValue item,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = AddFrame(bf.Context, key, item);
        return bf.Context.SendAsync<bool>(ref frame, flags.WithRetryCategory(CommandCategories.WriteChecked), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame AddFrame(RespContext context, RedisKey key, RedisValue item)
        => context.Render($"{Add}{key}{item}");

    /// <summary>
    /// Returns the cardinality of a Bloom filter: the number of items added and detected as unique.
    /// </summary>
    /// <param name="bf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/bf.card"/></remarks>
    public static ValueTask<long> CardAsync(this RespBloom bf, RedisKey key,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = CardFrame(bf.Context, key);
        return bf.Context.SendAsync<long>(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame CardFrame(RespContext context, RedisKey key)
        => context.Render($"{Card}{key}");

    /// <summary>
    /// Checks whether an item may exist in a Bloom filter.
    /// </summary>
    /// <param name="bf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="item">The item to check for.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns><see langword="true"/> if the item may exist; <see langword="false"/> if it certainly does not.</returns>
    /// <remarks><seealso href="https://redis.io/commands/bf.exists"/></remarks>
    public static ValueTask<bool> ExistsAsync(this RespBloom bf, RedisKey key, RedisValue item,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ExistsFrame(bf.Context, key, item);
        return bf.Context.SendAsync<bool>(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame ExistsFrame(RespContext context, RedisKey key, RedisValue item)
        => context.Render($"{Exists}{key}{item}");

    /// <summary>
    /// Returns information about a Bloom filter.
    /// </summary>
    /// <param name="bf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/bf.info"/></remarks>
    public static ValueTask<BloomInformation> InfoAsync(this RespBloom bf, RedisKey key,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = InfoFrame(bf.Context, key);
        return bf.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), BloomInformationHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame InfoFrame(RespContext context, RedisKey key)
        => context.Render($"{Info}{key}");

    /// <summary>
    /// Adds one or more items to a Bloom filter, creating the filter if it does not exist (unless
    /// <paramref name="noCreate"/>).
    /// </summary>
    /// <param name="bf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="items">The items to add.</param>
    /// <param name="capacity">The capacity of the filter, if it is created; the server's default when <see langword="null"/>.</param>
    /// <param name="error">The error ratio of the filter, if it is created; the server's default when <see langword="null"/>.</param>
    /// <param name="expansion">How much larger each new sub-filter is than the last, once capacity is reached.</param>
    /// <param name="noCreate">Fail rather than create the filter when it does not exist.</param>
    /// <param name="nonScaling">Never add sub-filters: fail once the initial capacity is reached.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each item in the order given, whether it was newly added; dispose it. Empty when no items were given, without a round trip.</returns>
    /// <remarks><seealso href="https://redis.io/commands/bf.insert"/></remarks>
    public static ValueTask<ReadOnlyLease<bool>> InsertAsync(this RespBloom bf, RedisKey key, ReadOnlySpan<RedisValue> items,
        long? capacity = null, double? error = null, long? expansion = null, bool noCreate = false, bool nonScaling = false,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (items.IsEmpty) return new(ReadOnlyLease<bool>.Empty);
        var frame = InsertFrame(bf.Context, key, items, capacity, error, expansion, noCreate, nonScaling);
        return bf.Context.SendAsync<ReadOnlyLease<bool>>(ref frame, flags.WithRetryCategory(CommandCategories.WriteChecked), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame InsertFrame(RespContext context, RedisKey key, ReadOnlySpan<RedisValue> items,
        long? capacity, double? error, long? expansion, bool noCreate, bool nonScaling)
        => context.Render($"{Insert}{key}{CapacityToken.When(capacity)}{capacity}{ErrorToken.When(error)}{error}{ExpansionToken.When(expansion)}{expansion}{NoCreateToken.When(noCreate)}{NonScalingToken.When(nonScaling)}{ItemsToken}{items}");

    /// <summary>
    /// Restores one chunk of a filter saved with <see cref="ScanDumpAsync"/>.
    /// </summary>
    /// <param name="bf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="iterator">The iterator returned with the chunk.</param>
    /// <param name="data">The chunk's data.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/bf.loadchunk"/></remarks>
    public static ValueTask LoadChunkAsync(this RespBloom bf, RedisKey key, long iterator, ReadOnlySpan<byte> data,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = LoadChunkFrame(bf.Context, key, iterator, data);
        return bf.Context.SendVoidAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken);
    }

    internal static RespRequestFrame LoadChunkFrame(RespContext context, RedisKey key, long iterator, ReadOnlySpan<byte> data)
        => context.Render($"{LoadChunk}{key}{iterator}{data}");

    /// <summary>
    /// Adds one or more items to a Bloom filter, creating the filter if it does not exist.
    /// </summary>
    /// <param name="bf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="items">The items to add.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each item in the order given, whether it was newly added; dispose it. Empty when no items were given, without a round trip.</returns>
    /// <remarks><seealso href="https://redis.io/commands/bf.madd"/></remarks>
    public static ValueTask<ReadOnlyLease<bool>> MAddAsync(this RespBloom bf, RedisKey key, ReadOnlySpan<RedisValue> items,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (items.IsEmpty) return new(ReadOnlyLease<bool>.Empty);
        var frame = MAddFrame(bf.Context, key, items);
        return bf.Context.SendAsync<ReadOnlyLease<bool>>(ref frame, flags.WithRetryCategory(CommandCategories.WriteChecked), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame MAddFrame(RespContext context, RedisKey key, ReadOnlySpan<RedisValue> items)
        => context.Render($"{MAdd}{key}{items}");

    /// <summary>
    /// Checks whether each of several items may exist in a Bloom filter.
    /// </summary>
    /// <param name="bf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="items">The items to check for.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each item in the order given, whether it may exist; dispose it. Empty when no items were given, without a round trip.</returns>
    /// <remarks><seealso href="https://redis.io/commands/bf.mexists"/></remarks>
    public static ValueTask<ReadOnlyLease<bool>> MExistsAsync(this RespBloom bf, RedisKey key, ReadOnlySpan<RedisValue> items,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (items.IsEmpty) return new(ReadOnlyLease<bool>.Empty);
        var frame = MExistsFrame(bf.Context, key, items);
        return bf.Context.SendAsync<ReadOnlyLease<bool>>(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame MExistsFrame(RespContext context, RedisKey key, ReadOnlySpan<RedisValue> items)
        => context.Render($"{MExists}{key}{items}");

    /// <summary>
    /// Creates an empty Bloom filter.
    /// </summary>
    /// <param name="bf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="errorRate">The desired probability of a false positive, between 0 and 1.</param>
    /// <param name="capacity">The number of items the filter is intended to hold.</param>
    /// <param name="expansion">How much larger each new sub-filter is than the last, once capacity is reached.</param>
    /// <param name="nonScaling">Never add sub-filters: fail once the initial capacity is reached.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/bf.reserve"/></remarks>
    public static ValueTask ReserveAsync(this RespBloom bf, RedisKey key, double errorRate, long capacity,
        long? expansion = null, bool nonScaling = false,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ReserveFrame(bf.Context, key, errorRate, capacity, expansion, nonScaling);
        return bf.Context.SendVoidAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken);
    }

    internal static RespRequestFrame ReserveFrame(RespContext context, RedisKey key, double errorRate, long capacity,
        long? expansion, bool nonScaling)
        => context.Render($"{Reserve}{key}{errorRate}{capacity}{ExpansionToken.When(expansion)}{expansion}{NonScalingToken.When(nonScaling)}");

    /// <summary>
    /// Saves a Bloom filter incrementally, one chunk per call: start from iterator 0, pass each returned
    /// iterator to the next call, and stop at a chunk that <see cref="ScanDumpChunk.IsComplete"/>.
    /// </summary>
    /// <param name="bf">The command group.</param>
    /// <param name="key">The name of the filter.</param>
    /// <param name="iterator">0 to start, or the iterator from the previous chunk.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks>
    /// <seealso href="https://redis.io/commands/bf.scandump"/>. The iterator belongs to one server, so this is
    /// never retried against another.
    /// </remarks>
    public static ValueTask<ScanDumpChunk> ScanDumpAsync(this RespBloom bf, RedisKey key, long iterator,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ScanDumpFrame(bf.Context, key, iterator);
        return bf.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly | CommandCategories.ServerSpecific),
            ScanDumpChunkHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame ScanDumpFrame(RespContext context, RedisKey key, long iterator)
        => context.Render($"{ScanDump}{key}{iterator}");

    /// <summary>Reads the <c>BF.INFO</c> reply: label/value pairs, as an array (RESP2) or a map (RESP3).</summary>
    private sealed class BloomInformationHandler : IRespHandler<BloomInformation>
    {
        public static readonly BloomInformationHandler Instance = new();

        public BloomInformation Parse(ref RespReader reader)
        {
            long capacity = -1, size = -1, filters = -1, inserted = -1, expansion = -1;
            var iter = reader.AggregateChildren();
            while (iter.MoveNext())
            {
                var label = iter.Value;
                if (!iter.MoveNext()) break;
                var value = iter.Value;

                switch (RespFields.Read<BloomInfoField>(label, TryParse))
                {
                    case BloomInfoField.Capacity: capacity = value.ReadInt64(); break;
                    case BloomInfoField.Size: size = value.ReadInt64(); break;
                    case BloomInfoField.NumberOfFilters: filters = value.ReadInt64(); break;
                    case BloomInfoField.NumberOfItemsInserted: inserted = value.ReadInt64(); break;
                    case BloomInfoField.ExpansionRate: expansion = value.IsNull ? -1 : value.ReadInt64(); break;
                }
            }

            return new(capacity, size, filters, inserted, expansion);
        }
    }
}
