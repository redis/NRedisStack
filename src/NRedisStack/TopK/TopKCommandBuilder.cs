using NRedisStack.RedisStackCommands;
using StackExchange.Redis;
using static NRedisStack.TopKGroup;

namespace NRedisStack;

/// <summary>
/// The Top-K commands as <see cref="SerializedCommand"/> values.
/// </summary>
/// <remarks>
/// Superseded by the <c>db.TopK</c> command group. Each builder renders the group's own request and reads it
/// back (see <see cref="LegacyCommand"/>), so what it describes is exactly what the group sends.
/// </remarks>
[Obsolete("The command builders are superseded by the command groups (db.TopK); they will be removed in a future version.")]
public static class TopKCommandBuilder
{
    public static SerializedCommand Add(RedisKey key, params RedisValue[] items)
    {
        if (items.Length < 1)
            throw new ArgumentOutOfRangeException(nameof(items));

        var frame = AddFrame(LegacyCommand.Context, key, items);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand Count(RedisKey key, params RedisValue[] items)
    {
        if (items.Length < 1)
            throw new ArgumentOutOfRangeException(nameof(items));

        var frame = CountFrame(LegacyCommand.Context, key, items);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand IncrBy(RedisKey key, params Tuple<RedisValue, long>[] itemIncrements)
    {
        if (itemIncrements.Length < 1)
            throw new ArgumentOutOfRangeException(nameof(itemIncrements));

        var frame = IncrByFrame(LegacyCommand.Context, key, CmsCommandsAsync.ToPairs(itemIncrements));
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand Info(RedisKey key)
    {
        var frame = InfoFrame(LegacyCommand.Context, key);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand List(RedisKey key, bool withcount = false)
    {
        var frame = ListFrame(LegacyCommand.Context, key, withcount);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand Query(RedisKey key, params RedisValue[] items)
    {
        if (items.Length < 1)
            throw new ArgumentOutOfRangeException(nameof(items));

        var frame = QueryFrame(LegacyCommand.Context, key, items);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand Reserve(RedisKey key, long topk, long width = 7, long depth = 8, double decay = 0.9)
    {
        var frame = ReserveFrame(LegacyCommand.Context, key, topk, width, depth, decay);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }
}
