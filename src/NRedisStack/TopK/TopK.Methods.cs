using NRedisStack.RedisStackCommands;
using NRedisStack.TopK.DataTypes;
using RESPite;
using RESPite.Messages;
using StackExchange.Redis;
using StackExchange.Redis.Protocol;

namespace NRedisStack;

/// <summary>
/// The Top-K commands, as extension methods on <see cref="RespTopK"/>.
/// </summary>
/// <remarks>
/// Each command renders its request in one internal <c>XxxFrame</c> method: the group sends that frame, and the
/// obsolete <see cref="TopKCommandBuilder"/> reads the same frame back, so the two cannot disagree. Multi-value
/// replies come back as a <see cref="ReadOnlyLease{T}"/> over a pooled buffer: <b>dispose it</b>.
/// </remarks>
public static partial class TopKGroup
{
    /// <summary>The fields of a <c>TOPK.INFO</c> reply; anything else (a newer server's additions) is skipped.</summary>
    internal enum TopKInfoField
    {
        [AsciiHash("")] Unknown = 0,
        [AsciiHash("k")] K,
        [AsciiHash("width")] Width,
        [AsciiHash("depth")] Depth,
        [AsciiHash("decay")] Decay,
    }

    [AsciiHash]
    private static partial bool TryParse(scoped ReadOnlySpan<byte> value, out TopKInfoField field);

    [Resp("TOPK.ADD")]
    private static partial RespCommand Add { get; }

    [Resp("TOPK.COUNT")]
    private static partial RespCommand Count { get; }

    [Resp("TOPK.INCRBY")]
    private static partial RespCommand IncrBy { get; }

    [Resp("TOPK.INFO")]
    private static partial RespCommand Info { get; }

    [Resp("TOPK.LIST")]
    private static partial RespCommand List { get; }

    [Resp("TOPK.QUERY")]
    private static partial RespCommand Query { get; }

    [Resp("TOPK.RESERVE")]
    private static partial RespCommand Reserve { get; }

    [Resp("WITHCOUNT")]
    private static partial RespFragment WithCountToken { get; }

    /// <summary>
    /// Adds one or more items to a Top-K sketch.
    /// </summary>
    /// <param name="topK">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="items">The items to add.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>
    /// For each item in the order given, the item it pushed out of the top list, or <see cref="RedisValue.Null"/>
    /// when it pushed out nothing; dispose it. Empty when no items were given, without a round trip.
    /// </returns>
    /// <remarks><seealso href="https://redis.io/commands/topk.add"/></remarks>
    public static ValueTask<ReadOnlyLease<RedisValue>> AddAsync(this RespTopK topK, RedisKey key, ReadOnlySpan<RedisValue> items,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (items.IsEmpty) return new(ReadOnlyLease<RedisValue>.Empty);
        var frame = AddFrame(topK.Context, key, items);
        return topK.Context.SendAsync<ReadOnlyLease<RedisValue>>(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame AddFrame(RespContext context, RedisKey key, ReadOnlySpan<RedisValue> items)
        => context.Render($"{Add}{key}{items}");

    /// <summary>
    /// Returns an estimate of the count of each of several items. Deprecated by the server: use
    /// <see cref="ListWithCountAsync"/> for the counts of the items in the top list.
    /// </summary>
    /// <param name="topK">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="items">The items to count.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each item in the order given, its estimated count; dispose it. Empty when no items were given, without a round trip.</returns>
    /// <remarks><seealso href="https://redis.io/commands/topk.count"/></remarks>
    public static ValueTask<ReadOnlyLease<long>> CountAsync(this RespTopK topK, RedisKey key, ReadOnlySpan<RedisValue> items,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (items.IsEmpty) return new(ReadOnlyLease<long>.Empty);
        var frame = CountFrame(topK.Context, key, items);
        return topK.Context.SendAsync<ReadOnlyLease<long>>(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame CountFrame(RespContext context, RedisKey key, ReadOnlySpan<RedisValue> items)
        => context.Render($"{Count}{key}{items}");

    /// <summary>
    /// Increases the counts of one or more items, each by its own increment.
    /// </summary>
    /// <param name="topK">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="increments">The items and the amounts by which to increase them.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>
    /// For each item in the order given, the item it pushed out of the top list, or <see cref="RedisValue.Null"/>
    /// when it pushed out nothing; dispose it. Empty when no items were given, without a round trip.
    /// </returns>
    /// <remarks><seealso href="https://redis.io/commands/topk.incrby"/></remarks>
    public static ValueTask<ReadOnlyLease<RedisValue>> IncrByAsync(this RespTopK topK, RedisKey key,
        ReadOnlySpan<(RedisValue Item, long Increment)> increments,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (increments.IsEmpty) return new(ReadOnlyLease<RedisValue>.Empty);
        var frame = IncrByFrame(topK.Context, key, increments);
        return topK.Context.SendAsync<ReadOnlyLease<RedisValue>>(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame IncrByFrame(RespContext context, RedisKey key, ReadOnlySpan<(RedisValue Item, long Increment)> increments)
    {
        var cmd = context.Compose($"{IncrBy}{key}");
        try
        {
            foreach (var (item, increment) in increments)
            {
                cmd.AppendFormatted(item);
                cmd.AppendFormatted(increment);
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
    /// Returns information about a Top-K sketch.
    /// </summary>
    /// <param name="topK">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/topk.info"/></remarks>
    public static ValueTask<TopKInformation> InfoAsync(this RespTopK topK, RedisKey key,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = InfoFrame(topK.Context, key);
        return topK.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), TopKInformationHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame InfoFrame(RespContext context, RedisKey key)
        => context.Render($"{Info}{key}");

    /// <summary>
    /// Returns the items in a Top-K sketch's top list.
    /// </summary>
    /// <param name="topK">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The items, highest count first; dispose it.</returns>
    /// <remarks><seealso href="https://redis.io/commands/topk.list"/></remarks>
    public static ValueTask<ReadOnlyLease<RedisValue>> ListAsync(this RespTopK topK, RedisKey key,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ListFrame(topK.Context, key, withCount: false);
        return topK.Context.SendAsync<ReadOnlyLease<RedisValue>>(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), cancellationToken: cancellationToken);
    }

    /// <summary>
    /// Returns the items in a Top-K sketch's top list, with their estimated counts.
    /// </summary>
    /// <param name="topK">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The items and their counts, highest count first.</returns>
    /// <remarks><seealso href="https://redis.io/commands/topk.list"/></remarks>
    public static ValueTask<TopKEntry[]> ListWithCountAsync(this RespTopK topK, RedisKey key,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ListFrame(topK.Context, key, withCount: true);
        return topK.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), TopKEntriesHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame ListFrame(RespContext context, RedisKey key, bool withCount)
        => context.Render($"{List}{key}{WithCountToken.When(withCount)}");

    /// <summary>
    /// Checks whether an item is in a Top-K sketch's top list.
    /// </summary>
    /// <param name="topK">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="item">The item to check for.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/topk.query"/></remarks>
    public static ValueTask<bool> QueryAsync(this RespTopK topK, RedisKey key, RedisValue item,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = QueryFrame(topK.Context, key, [item]);
        return topK.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), SingletonBooleanHandler.Instance, cancellationToken);
    }

    /// <summary>
    /// Checks whether each of several items is in a Top-K sketch's top list.
    /// </summary>
    /// <param name="topK">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="items">The items to check for.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each item in the order given, whether it is in the top list; dispose it. Empty when no items were given, without a round trip.</returns>
    /// <remarks><seealso href="https://redis.io/commands/topk.query"/></remarks>
    public static ValueTask<ReadOnlyLease<bool>> QueryAsync(this RespTopK topK, RedisKey key, ReadOnlySpan<RedisValue> items,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (items.IsEmpty) return new(ReadOnlyLease<bool>.Empty);
        var frame = QueryFrame(topK.Context, key, items);
        return topK.Context.SendAsync<ReadOnlyLease<bool>>(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame QueryFrame(RespContext context, RedisKey key, ReadOnlySpan<RedisValue> items)
        => context.Render($"{Query}{key}{items}");

    /// <summary>
    /// Creates an empty Top-K sketch.
    /// </summary>
    /// <param name="topK">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="k">The number of top items to keep.</param>
    /// <param name="width">The number of counters in each array.</param>
    /// <param name="depth">The number of counter arrays.</param>
    /// <param name="decay">The probability of reducing a counter in an occupied bucket.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/topk.reserve"/></remarks>
    public static ValueTask ReserveAsync(this RespTopK topK, RedisKey key, long k, long width = 7, long depth = 8, double decay = 0.9,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ReserveFrame(topK.Context, key, k, width, depth, decay);
        return topK.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken);
    }

    internal static RespRequestFrame ReserveFrame(RespContext context, RedisKey key, long k, long width, long depth, double decay)
        => context.Render($"{Reserve}{key}{k}{width}{depth}{decay}");

    /// <summary>Reads a one-element array as its boolean: <c>TOPK.QUERY</c> with a single item.</summary>
    private sealed class SingletonBooleanHandler : IRespHandler<bool>
    {
        public static readonly SingletonBooleanHandler Instance = new();

        public bool Parse(ref RespReader reader)
        {
            reader.MoveNext();
            return reader.ReadBoolean();
        }
    }

    /// <summary>Reads <c>TOPK.LIST ... WITHCOUNT</c>: item, count, item, count.</summary>
    private sealed class TopKEntriesHandler : IRespHandler<TopKEntry[]>
    {
        public static readonly TopKEntriesHandler Instance = new();

        public TopKEntry[] Parse(ref RespReader reader)
        {
            var result = new TopKEntry[reader.AggregateLength() / 2];
            var iter = reader.AggregateChildren();
            for (int i = 0; i < result.Length && iter.MoveNext(); i++)
            {
                var item = iter.Value.ReadRedisValue();
                if (!iter.MoveNext()) break;
                result[i] = new(item, iter.Value.ReadInt64());
            }
            return result;
        }
    }

    /// <summary>Reads the <c>TOPK.INFO</c> reply: label/value pairs, as an array (RESP2) or a map (RESP3).</summary>
    private sealed class TopKInformationHandler : IRespHandler<TopKInformation>
    {
        public static readonly TopKInformationHandler Instance = new();

        public TopKInformation Parse(ref RespReader reader)
        {
            long k = -1, width = -1, depth = -1;
            double decay = -1;
            var iter = reader.AggregateChildren();
            while (iter.MoveNext())
            {
                var label = iter.Value;
                if (!iter.MoveNext()) break;
                var value = iter.Value;

                switch (RespFields.Read<TopKInfoField>(label, TryParse))
                {
                    case TopKInfoField.K: k = value.ReadInt64(); break;
                    case TopKInfoField.Width: width = value.ReadInt64(); break;
                    case TopKInfoField.Depth: depth = value.ReadInt64(); break;
                    case TopKInfoField.Decay: decay = value.ReadDouble(); break;
                }
            }

            return new(k, width, depth, decay);
        }
    }
}
