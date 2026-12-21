using NRedisStack.RedisStackCommands;
using StackExchange.Redis;
using static NRedisStack.BloomGroup;

namespace NRedisStack;

/// <summary>
/// The Bloom filter commands as <see cref="SerializedCommand"/> values.
/// </summary>
/// <remarks>
/// Superseded by the <c>db.Bloom</c> command group. Each builder renders the group's own request and reads it
/// back (see <see cref="LegacyCommand"/>), so what it describes is exactly what the group sends.
/// </remarks>
[Obsolete("The command builders are superseded by the command groups (db.Bloom); they will be removed in a future version.")]
public static class BloomCommandBuilder
{
    public static SerializedCommand Add(RedisKey key, RedisValue item)
    {
        var frame = AddFrame(LegacyCommand.Context, key, item);
        return LegacyCommand.From(CommandCategories.WriteChecked, ref frame);
    }

    public static SerializedCommand Card(RedisKey key)
    {
        var frame = CardFrame(LegacyCommand.Context, key);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand Exists(RedisKey key, RedisValue item)
    {
        var frame = ExistsFrame(LegacyCommand.Context, key, item);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand Info(RedisKey key)
    {
        var frame = InfoFrame(LegacyCommand.Context, key);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand Insert(RedisKey key, RedisValue[] items, int? capacity = null,
        double? error = null, int? expansion = null,
        bool nocreate = false, bool nonscaling = false)
    {
        if (items.Length < 1)
            throw new ArgumentOutOfRangeException(nameof(items));

        var frame = InsertFrame(LegacyCommand.Context, key, items, capacity, error, expansion, nocreate, nonscaling);
        return LegacyCommand.From(CommandCategories.WriteChecked, ref frame);
    }

    public static SerializedCommand LoadChunk(RedisKey key, long iterator, Byte[] data)
    {
        var frame = LoadChunkFrame(LegacyCommand.Context, key, iterator, data);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand MAdd(RedisKey key, params RedisValue[] items)
    {
        if (items.Length < 1)
            throw new ArgumentOutOfRangeException(nameof(items));

        var frame = MAddFrame(LegacyCommand.Context, key, items);
        return LegacyCommand.From(CommandCategories.WriteChecked, ref frame);
    }

    public static SerializedCommand MExists(RedisKey key, RedisValue[] items)
    {
        if (items.Length < 1)
            throw new ArgumentOutOfRangeException(nameof(items));

        var frame = MExistsFrame(LegacyCommand.Context, key, items);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand Reserve(RedisKey key, double errorRate, long capacity,
        int? expansion = null, bool nonscaling = false)
    {
        var frame = ReserveFrame(LegacyCommand.Context, key, errorRate, capacity, expansion, nonscaling);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand ScanDump(RedisKey key, long iterator)
    {
        var frame = ScanDumpFrame(LegacyCommand.Context, key, iterator);
        return LegacyCommand.From(CommandCategories.ReadOnly | CommandCategories.ServerSpecific, ref frame);
    }
}
