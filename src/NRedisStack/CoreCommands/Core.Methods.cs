using NRedisStack.Core;
using NRedisStack.Core.DataTypes;
using NRedisStack.RedisStackCommands;
using RESPite.Messages;
using StackExchange.Redis;
using StackExchange.Redis.Protocol;

namespace NRedisStack;

/// <summary>
/// The blocking core commands, as extension methods on <see cref="RespCore"/>.
/// </summary>
/// <remarks>
/// Each command renders its request in one internal <c>XxxFrame</c> method: the group sends that frame, and the
/// obsolete <see cref="CoreCommandBuilder"/> reads the same frame back. Where the reply has the shape of one that
/// StackExchange.Redis already reads (<c>BLMPOP</c> is <c>LMPOP</c>'s, <c>BZMPOP</c> is <c>ZMPOP</c>'s, the
/// stream reads are <c>XREAD</c>'s), its result type is used. A server-side timeout reads as that type's empty
/// or null value.
/// </remarks>
internal static partial class CoreGroup
{
    [Resp("CLIENT")] private static partial RespCommand Client { get; }
    [Resp("BZMPOP")] private static partial RespCommand BZMPop { get; }
    [Resp("BZPOPMIN")] private static partial RespCommand BZPopMin { get; }
    [Resp("BZPOPMAX")] private static partial RespCommand BZPopMax { get; }
    [Resp("BLMPOP")] private static partial RespCommand BLMPop { get; }
    [Resp("BLPOP")] private static partial RespCommand BLPop { get; }
    [Resp("BRPOP")] private static partial RespCommand BRPop { get; }
    [Resp("BLMOVE")] private static partial RespCommand BLMove { get; }
    [Resp("BRPOPLPUSH")] private static partial RespCommand BRPopLPush { get; }
    [Resp("XREAD")] private static partial RespCommand XRead { get; }
    [Resp("XREADGROUP")] private static partial RespCommand XReadGroup { get; }

    [Resp("SETINFO")] private static partial RespFragment SetInfoToken { get; }
    [Resp("LIB-NAME")] private static partial RespFragment LibNameToken { get; }
    [Resp("LIB-VER")] private static partial RespFragment LibVerToken { get; }
    [Resp("MIN")] private static partial RespFragment MinToken { get; }
    [Resp("MAX")] private static partial RespFragment MaxToken { get; }
    [Resp("LEFT")] private static partial RespFragment LeftToken { get; }
    [Resp("RIGHT")] private static partial RespFragment RightToken { get; }
    [Resp("COUNT")] private static partial RespFragment CountToken { get; }
    [Resp("BLOCK")] private static partial RespFragment BlockToken { get; }
    [Resp("STREAMS")] private static partial RespFragment StreamsToken { get; }
    [Resp("GROUP")] private static partial RespFragment GroupToken { get; }
    [Resp("NOACK")] private static partial RespFragment NoAckToken { get; }

    private static RespFragment Side(ListSide side) => side == ListSide.Left ? LeftToken : RightToken;

    private static RespFragment End(MinMaxModifier end) => end == MinMaxModifier.Min ? MinToken : MaxToken;

    private static void DemandKeys(ReadOnlySpan<RedisKey> keys)
    {
        if (keys.IsEmpty) throw new ArgumentException("At least one key must be provided.", nameof(keys));
    }

    private static void DemandPositions(ReadOnlySpan<RedisKey> keys, ReadOnlySpan<RedisValue> positions)
    {
        DemandKeys(keys);
        if (keys.Length != positions.Length) throw new ArgumentException("The number of keys and positions must be the same.", nameof(positions));
    }

    /// <summary>
    /// <c>BZMPOP</c>: removes and returns up to <paramref name="count"/> members from the first non-empty sorted set
    /// in <paramref name="keys"/>, waiting up to <paramref name="timeout"/> for one.
    /// </summary>
    /// <param name="core">The command group.</param>
    /// <param name="timeout">How long the server waits, in seconds; <c>0</c> waits indefinitely.</param>
    /// <param name="keys">The sorted sets, in the order to try them.</param>
    /// <param name="end">Which end to pop from.</param>
    /// <param name="count">How many to pop at most; the server's default (1) when omitted.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The key popped from and its members, or <see cref="SortedSetPopResult.Null"/> if the wait timed out.</returns>
    /// <remarks><seealso href="https://redis.io/commands/bzmpop"/></remarks>
    public static ValueTask<SortedSetPopResult> BZMPopAsync(this RespCore core, double timeout, ReadOnlySpan<RedisKey> keys, MinMaxModifier end,
        long? count = null, CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = BZMPopFrame(core.Context, timeout, keys, end, count);
        return core.Context.SendAsync<SortedSetPopResult>(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame BZMPopFrame(RespContext context, double timeout, ReadOnlySpan<RedisKey> keys, MinMaxModifier end, long? count)
    {
        DemandKeys(keys);
        return context.Render($"{BZMPop}{timeout}{keys.Length}{keys}{End(end)}{CountToken.When(count.HasValue)}{count}");
    }

    /// <summary><c>BZPOPMIN</c>: removes and returns the lowest-scored member of the first non-empty sorted set in <paramref name="keys"/>.</summary>
    /// <inheritdoc cref="BZPopAsync" path="/param|/returns"/>
    /// <remarks><seealso href="https://redis.io/commands/bzpopmin"/></remarks>
    public static ValueTask<KeyValuePair<RedisKey, SortedSetEntry>?> BZPopMinAsync(this RespCore core, ReadOnlySpan<RedisKey> keys, double timeout,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
        => BZPopAsync(core, MinMaxModifier.Min, keys, timeout, flags, cancellationToken);

    /// <summary><c>BZPOPMAX</c>: removes and returns the highest-scored member of the first non-empty sorted set in <paramref name="keys"/>.</summary>
    /// <inheritdoc cref="BZPopAsync" path="/param|/returns"/>
    /// <remarks><seealso href="https://redis.io/commands/bzpopmax"/></remarks>
    public static ValueTask<KeyValuePair<RedisKey, SortedSetEntry>?> BZPopMaxAsync(this RespCore core, ReadOnlySpan<RedisKey> keys, double timeout,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
        => BZPopAsync(core, MinMaxModifier.Max, keys, timeout, flags, cancellationToken);

    /// <param name="core">The command group.</param>
    /// <param name="end">Which end to pop from.</param>
    /// <param name="keys">The sorted sets, in the order to try them.</param>
    /// <param name="timeout">How long the server waits, in seconds; <c>0</c> waits indefinitely.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The key popped from and the member, or <see langword="null"/> if the wait timed out.</returns>
    private static ValueTask<KeyValuePair<RedisKey, SortedSetEntry>?> BZPopAsync(RespCore core, MinMaxModifier end, ReadOnlySpan<RedisKey> keys, double timeout,
        CommandFlags flags, CancellationToken cancellationToken)
    {
        var frame = BZPopFrame(core.Context, end, keys, timeout);
        return core.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), KeyedEntryHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame BZPopFrame(RespContext context, MinMaxModifier end, ReadOnlySpan<RedisKey> keys, double timeout)
    {
        DemandKeys(keys);
        return context.Render($"{(end == MinMaxModifier.Min ? BZPopMin : BZPopMax)}{keys}{timeout}");
    }

    /// <summary>
    /// <c>BLMPOP</c>: removes and returns up to <paramref name="count"/> elements from the first non-empty list in
    /// <paramref name="keys"/>, waiting up to <paramref name="timeout"/> for one.
    /// </summary>
    /// <param name="core">The command group.</param>
    /// <param name="timeout">How long the server waits, in seconds; <c>0</c> waits indefinitely.</param>
    /// <param name="keys">The lists, in the order to try them.</param>
    /// <param name="side">Which end to pop from.</param>
    /// <param name="count">How many to pop at most; the server's default (1) when omitted.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The key popped from and its elements, or <see cref="ListPopResult.Null"/> if the wait timed out.</returns>
    /// <remarks><seealso href="https://redis.io/commands/blmpop"/></remarks>
    public static ValueTask<ListPopResult> BLMPopAsync(this RespCore core, double timeout, ReadOnlySpan<RedisKey> keys, ListSide side,
        long? count = null, CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = BLMPopFrame(core.Context, timeout, keys, side, count);
        return core.Context.SendAsync<ListPopResult>(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame BLMPopFrame(RespContext context, double timeout, ReadOnlySpan<RedisKey> keys, ListSide side, long? count)
    {
        DemandKeys(keys);
        return context.Render($"{BLMPop}{timeout}{keys.Length}{keys}{Side(side)}{CountToken.When(count.HasValue)}{count}");
    }

    /// <summary><c>BLPOP</c>: removes and returns the first element of the first non-empty list in <paramref name="keys"/>.</summary>
    /// <inheritdoc cref="BPopAsync" path="/param|/returns"/>
    /// <remarks><seealso href="https://redis.io/commands/blpop"/></remarks>
    public static ValueTask<KeyValuePair<RedisKey, RedisValue>?> BLPopAsync(this RespCore core, ReadOnlySpan<RedisKey> keys, double timeout,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
        => BPopAsync(core, ListSide.Left, keys, timeout, flags, cancellationToken);

    /// <summary><c>BRPOP</c>: removes and returns the last element of the first non-empty list in <paramref name="keys"/>.</summary>
    /// <inheritdoc cref="BPopAsync" path="/param|/returns"/>
    /// <remarks><seealso href="https://redis.io/commands/brpop"/></remarks>
    public static ValueTask<KeyValuePair<RedisKey, RedisValue>?> BRPopAsync(this RespCore core, ReadOnlySpan<RedisKey> keys, double timeout,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
        => BPopAsync(core, ListSide.Right, keys, timeout, flags, cancellationToken);

    /// <param name="core">The command group.</param>
    /// <param name="side">Which end to pop from.</param>
    /// <param name="keys">The lists, in the order to try them.</param>
    /// <param name="timeout">How long the server waits, in seconds; <c>0</c> waits indefinitely.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The key popped from and the element, or <see langword="null"/> if the wait timed out.</returns>
    private static ValueTask<KeyValuePair<RedisKey, RedisValue>?> BPopAsync(RespCore core, ListSide side, ReadOnlySpan<RedisKey> keys, double timeout,
        CommandFlags flags, CancellationToken cancellationToken)
    {
        var frame = BPopFrame(core.Context, side, keys, timeout);
        return core.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), KeyedValueHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame BPopFrame(RespContext context, ListSide side, ReadOnlySpan<RedisKey> keys, double timeout)
    {
        DemandKeys(keys);
        return context.Render($"{(side == ListSide.Left ? BLPop : BRPop)}{keys}{timeout}");
    }

    /// <summary>
    /// <c>BLMOVE</c>: moves an element from one end of <paramref name="source"/> to one end of
    /// <paramref name="destination"/>, waiting up to <paramref name="timeout"/> for one.
    /// </summary>
    /// <param name="core">The command group.</param>
    /// <param name="source">The list to take from.</param>
    /// <param name="destination">The list to add to.</param>
    /// <param name="sourceSide">Which end of <paramref name="source"/> to take from.</param>
    /// <param name="destinationSide">Which end of <paramref name="destination"/> to add to.</param>
    /// <param name="timeout">How long the server waits, in seconds; <c>0</c> waits indefinitely.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The element moved, or <see cref="RedisValue.Null"/> if the wait timed out.</returns>
    /// <remarks><seealso href="https://redis.io/commands/blmove"/></remarks>
    public static ValueTask<RedisValue> BLMoveAsync(this RespCore core, RedisKey source, RedisKey destination, ListSide sourceSide, ListSide destinationSide,
        double timeout, CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = BLMoveFrame(core.Context, source, destination, sourceSide, destinationSide, timeout);
        return core.Context.SendAsync<RedisValue>(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame BLMoveFrame(RespContext context, RedisKey source, RedisKey destination, ListSide sourceSide, ListSide destinationSide, double timeout)
        => context.Render($"{BLMove}{source}{destination}{Side(sourceSide)}{Side(destinationSide)}{timeout}");

    /// <summary><c>BRPOPLPUSH</c>: moves the last element of <paramref name="source"/> to the front of <paramref name="destination"/>.</summary>
    /// <param name="core">The command group.</param>
    /// <param name="source">The list to take from.</param>
    /// <param name="destination">The list to add to.</param>
    /// <param name="timeout">How long the server waits, in seconds; <c>0</c> waits indefinitely.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The element moved, or <see cref="RedisValue.Null"/> if the wait timed out.</returns>
    /// <remarks><seealso href="https://redis.io/commands/brpoplpush"/></remarks>
    public static ValueTask<RedisValue> BRPopLPushAsync(this RespCore core, RedisKey source, RedisKey destination, double timeout,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = BRPopLPushFrame(core.Context, source, destination, timeout);
        return core.Context.SendAsync<RedisValue>(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame BRPopLPushFrame(RespContext context, RedisKey source, RedisKey destination, double timeout)
        => context.Render($"{BRPopLPush}{source}{destination}{timeout}");

    /// <summary>
    /// <c>XREAD</c>: the entries after each position in each stream, waiting up to
    /// <paramref name="timeoutMilliseconds"/> for any when there are none.
    /// </summary>
    /// <param name="core">The command group.</param>
    /// <param name="keys">The streams.</param>
    /// <param name="positions">The id to read after, for each stream; see <see cref="StreamSpecialIds"/>.</param>
    /// <param name="count">How many entries per stream at most.</param>
    /// <param name="timeoutMilliseconds">How long the server waits when there is nothing yet; <c>0</c> waits indefinitely, and <see langword="null"/> does not wait.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The streams that had entries; empty if the wait timed out. Dispose it.</returns>
    /// <remarks>
    /// The blocking form of <c>db.Streams.ReadAsync</c>, which does not block.
    /// <seealso href="https://redis.io/commands/xread"/>
    /// </remarks>
    public static ValueTask<StackExchange.Redis.Streams.RespMultiReadReply> XReadAsync(this RespCore core, ReadOnlySpan<RedisKey> keys, ReadOnlySpan<RedisValue> positions,
        int? count = null, int? timeoutMilliseconds = null, CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = XReadFrame(core.Context, keys, positions, count, timeoutMilliseconds);
        return core.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), MultiReadReplyHandler, cancellationToken);
    }

    internal static RespRequestFrame XReadFrame(RespContext context, ReadOnlySpan<RedisKey> keys, ReadOnlySpan<RedisValue> positions, int? count, int? timeoutMilliseconds)
    {
        DemandPositions(keys, positions);
        return context.Render($"{XRead}{CountToken.When(count.HasValue)}{(long?)count}{BlockToken.When(timeoutMilliseconds.HasValue)}{(long?)timeoutMilliseconds}{StreamsToken}{keys}{positions}");
    }

    /// <summary>
    /// <c>XREADGROUP</c>: entries for a consumer of a group, waiting up to <paramref name="timeoutMilliseconds"/>
    /// for any when there are none.
    /// </summary>
    /// <param name="core">The command group.</param>
    /// <param name="groupName">The consumer group.</param>
    /// <param name="consumerName">The consumer reading.</param>
    /// <param name="keys">The streams.</param>
    /// <param name="positions">The id to read after, for each stream; see <see cref="StreamSpecialIds"/>.</param>
    /// <param name="count">How many entries per stream at most.</param>
    /// <param name="timeoutMilliseconds">How long the server waits when there is nothing yet; <c>0</c> waits indefinitely, and <see langword="null"/> does not wait.</param>
    /// <param name="noAck">Whether the server should skip adding these to the pending list.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The streams that had entries; empty if the wait timed out. Dispose it.</returns>
    /// <remarks>
    /// The blocking form of <c>db.Streams.ReadGroupAsync</c>, which does not block.
    /// <seealso href="https://redis.io/commands/xreadgroup"/>
    /// </remarks>
    public static ValueTask<StackExchange.Redis.Streams.RespMultiReadReply> XReadGroupAsync(this RespCore core, RedisValue groupName, RedisValue consumerName,
        ReadOnlySpan<RedisKey> keys, ReadOnlySpan<RedisValue> positions, int? count = null, int? timeoutMilliseconds = null, bool noAck = false,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = XReadGroupFrame(core.Context, groupName, consumerName, keys, positions, count, timeoutMilliseconds, noAck);
        return core.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), MultiReadReplyHandler, cancellationToken);
    }

    internal static RespRequestFrame XReadGroupFrame(RespContext context, RedisValue groupName, RedisValue consumerName, ReadOnlySpan<RedisKey> keys,
        ReadOnlySpan<RedisValue> positions, int? count, int? timeoutMilliseconds, bool noAck)
    {
        DemandPositions(keys, positions);
        return context.Render($"{XReadGroup}{GroupToken}{groupName}{consumerName}{CountToken.When(count.HasValue)}{(long?)count}{BlockToken.When(timeoutMilliseconds.HasValue)}{(long?)timeoutMilliseconds}{NoAckToken.When(noAck)}{StreamsToken}{keys}{positions}");
    }

    internal static RespRequestFrame ClientSetInfoFrame(RespContext context, SetInfoAttr attr, string value)
    {
        var token = attr switch
        {
            SetInfoAttr.LibraryName => LibNameToken,
            SetInfoAttr.LibraryVersion => LibVerToken,
            _ => throw new ArgumentOutOfRangeException(nameof(attr)),
        };
        return context.Render($"{Client}{SetInfoToken}{token}{value}");
    }

    private static readonly RespReplyHandler<StackExchange.Redis.Streams.RespMultiReadReply> MultiReadReplyHandler
        = new(static payload => new StackExchange.Redis.Streams.RespMultiReadReply(payload));

    /// <summary>Reads <c>BLPOP</c>/<c>BRPOP</c>: nil, or the key and the element.</summary>
    private sealed class KeyedValueHandler : IRespHandler<KeyValuePair<RedisKey, RedisValue>?>
    {
        public static readonly KeyedValueHandler Instance = new();

        public KeyValuePair<RedisKey, RedisValue>? Parse(ref RespReader reader)
        {
            if (reader.IsNull) return null;
            var iter = reader.AggregateChildren();
            if (!iter.MoveNext()) return null;
            RedisKey key = (byte[]?)iter.Value.ReadRedisValue();
            if (!iter.MoveNext()) return null;
            return new(key, iter.Value.ReadRedisValue());
        }
    }

    /// <summary>Reads <c>BZPOPMIN</c>/<c>BZPOPMAX</c>: nil, or the key, the member and its score.</summary>
    private sealed class KeyedEntryHandler : IRespHandler<KeyValuePair<RedisKey, SortedSetEntry>?>
    {
        public static readonly KeyedEntryHandler Instance = new();

        public KeyValuePair<RedisKey, SortedSetEntry>? Parse(ref RespReader reader)
        {
            if (reader.IsNull) return null;
            var iter = reader.AggregateChildren();
            if (!iter.MoveNext()) return null;
            RedisKey key = (byte[]?)iter.Value.ReadRedisValue();
            if (!iter.MoveNext()) return null;
            var member = iter.Value.ReadRedisValue();
            if (!iter.MoveNext()) return null;
            return new(key, new(member, iter.Value.ReadDouble()));
        }
    }
}
