using NRedisStack.Core;
using NRedisStack.Core.DataTypes;
using NRedisStack.RedisStackCommands;
using RESPite.Messages;
using StackExchange.Redis;
using StackExchange.Redis.Protocol;

namespace NRedisStack;

/// <summary>
/// The requests of the obsolete <see cref="CoreCommandBuilder"/>'s blocking commands, one internal <c>XxxFrame</c>
/// method each, which the builder reads back.
/// </summary>
/// <remarks>
/// The commands themselves are StackExchange.Redis's now (<c>db.Lists.BlockingLeftPopAsync</c> and the rest), which
/// run on a leased connection; <see cref="CoreCommands"/> and <see cref="CoreCommandsAsync"/> forward to them.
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

    internal static RespRequestFrame BZMPopFrame(RespContext context, double timeout, ReadOnlySpan<RedisKey> keys, MinMaxModifier end, long? count)
    {
        DemandKeys(keys);
        return context.Render($"{BZMPop}{timeout}{keys.Length}{keys}{End(end)}{CountToken.When(count.HasValue)}{count}");
    }

    internal static RespRequestFrame BZPopFrame(RespContext context, MinMaxModifier end, ReadOnlySpan<RedisKey> keys, double timeout)
    {
        DemandKeys(keys);
        return context.Render($"{(end == MinMaxModifier.Min ? BZPopMin : BZPopMax)}{keys}{timeout}");
    }

    internal static RespRequestFrame BLMPopFrame(RespContext context, double timeout, ReadOnlySpan<RedisKey> keys, ListSide side, long? count)
    {
        DemandKeys(keys);
        return context.Render($"{BLMPop}{timeout}{keys.Length}{keys}{Side(side)}{CountToken.When(count.HasValue)}{count}");
    }

    internal static RespRequestFrame BPopFrame(RespContext context, ListSide side, ReadOnlySpan<RedisKey> keys, double timeout)
    {
        DemandKeys(keys);
        return context.Render($"{(side == ListSide.Left ? BLPop : BRPop)}{keys}{timeout}");
    }

    internal static RespRequestFrame BLMoveFrame(RespContext context, RedisKey source, RedisKey destination, ListSide sourceSide, ListSide destinationSide, double timeout)
        => context.Render($"{BLMove}{source}{destination}{Side(sourceSide)}{Side(destinationSide)}{timeout}");

    internal static RespRequestFrame BRPopLPushFrame(RespContext context, RedisKey source, RedisKey destination, double timeout)
        => context.Render($"{BRPopLPush}{source}{destination}{timeout}");

    internal static RespRequestFrame XReadFrame(RespContext context, ReadOnlySpan<RedisKey> keys, ReadOnlySpan<RedisValue> positions, int? count, int? timeoutMilliseconds)
    {
        DemandPositions(keys, positions);
        return context.Render($"{XRead}{CountToken.When(count.HasValue)}{(long?)count}{BlockToken.When(timeoutMilliseconds.HasValue)}{(long?)timeoutMilliseconds}{StreamsToken}{keys}{positions}");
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

}
