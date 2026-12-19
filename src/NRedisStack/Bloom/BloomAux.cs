using NRedisStack.RedisStackCommands;
using StackExchange.Redis;

namespace NRedisStack;

[Obsolete("The command builders are superseded by the command groups (db.Bloom); they will be removed in a future version.")]
public static class BloomAux
{
    /// <summary>The arguments of <c>BF.INSERT</c>, after the command name.</summary>
    public static List<object> BuildInsertArgs(RedisKey key, IEnumerable<RedisValue> items, int? capacity,
        double? error, int? expansion, bool nocreate, bool nonscaling)
    {
        var frame = BloomGroup.InsertFrame(LegacyCommand.Context, key, items.ToArray(), capacity, error, expansion, nocreate, nonscaling);
        return [.. LegacyCommand.From(CommandCategories.WriteChecked, ref frame).Args];
    }
}
