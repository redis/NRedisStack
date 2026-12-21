using NRedisStack.Core;
using NRedisStack.Core.DataTypes;
using NRedisStack.RedisStackCommands;
using StackExchange.Redis;
using StackExchange.Redis.Protocol;
using static NRedisStack.CoreGroup;

namespace NRedisStack;

[Obsolete("The command builders will be removed in a future version; use the CoreCommands/CoreCommandsAsync extension methods.")]
public static class CoreCommandBuilder
{
    public static SerializedCommand ClientSetInfo(SetInfoAttr attr, string value)
    {
        // as SE.Redis categorizes CLIENT: connection-scoped, and scoped to *this* connection's server
        var frame = ClientSetInfoFrame(LegacyCommand.Context, attr, value);
        return LegacyCommand.From(CommandCategories.Connection | CommandCategories.ServerSpecific, ref frame);
    }

    public static SerializedCommand BZMPop(double timeout, RedisKey[] keys, MinMaxModifier minMaxModifier, long? count)
    {
        var frame = BZMPopFrame(LegacyCommand.Context, timeout, keys, minMaxModifier, count);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand BZPopMin(RedisKey[] keys, double timeout)
    {
        var frame = BZPopFrame(LegacyCommand.Context, MinMaxModifier.Min, keys, timeout);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand BZPopMax(RedisKey[] keys, double timeout)
    {
        var frame = BZPopFrame(LegacyCommand.Context, MinMaxModifier.Max, keys, timeout);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand BLMPop(double timeout, RedisKey[] keys, ListSide listSide, long? count)
    {
        var frame = BLMPopFrame(LegacyCommand.Context, timeout, keys, listSide, count);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand BLPop(RedisKey[] keys, double timeout)
    {
        var frame = BPopFrame(LegacyCommand.Context, ListSide.Left, keys, timeout);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand BRPop(RedisKey[] keys, double timeout)
    {
        var frame = BPopFrame(LegacyCommand.Context, ListSide.Right, keys, timeout);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand BLMove(RedisKey source, RedisKey destination, ListSide sourceSide, ListSide destinationSide, double timeout)
    {
        var frame = BLMoveFrame(LegacyCommand.Context, source, destination, sourceSide, destinationSide, timeout);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand BRPopLPush(RedisKey source, RedisKey destination, double timeout)
    {
        var frame = BRPopLPushFrame(LegacyCommand.Context, source, destination, timeout);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand XRead(RedisKey[] keys, RedisValue[] positions, int? count, int? timeoutMilliseconds)
    {
        var frame = XReadFrame(LegacyCommand.Context, keys, positions, count, timeoutMilliseconds);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand XReadGroup(RedisValue groupName, RedisValue consumerName, RedisKey[] keys, RedisValue[] positions, int? count, int? timeoutMilliseconds, bool? noAcknowledge)
    {
        var frame = XReadGroupFrame(LegacyCommand.Context, groupName, consumerName, keys, positions, count, timeoutMilliseconds, noAcknowledge ?? false);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }
}
