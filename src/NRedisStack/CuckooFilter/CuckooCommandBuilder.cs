using NRedisStack.RedisStackCommands;
using StackExchange.Redis;
using static NRedisStack.CuckooGroup;

namespace NRedisStack;

/// <summary>
/// The Cuckoo filter commands as <see cref="SerializedCommand"/> values.
/// </summary>
/// <remarks>
/// Superseded by the <c>db.Cuckoo</c> command group. Each builder renders the group's own request and reads it
/// back (see <see cref="LegacyCommand"/>), so what it describes is exactly what the group sends.
/// </remarks>
[Obsolete("The command builders are superseded by the command groups (db.Cuckoo); they will be removed in a future version.")]
public static class CuckooCommandBuilder
{
    public static SerializedCommand Add(RedisKey key, RedisValue item)
    {
        var frame = AddFrame(LegacyCommand.Context, key, item);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand AddNX(RedisKey key, RedisValue item)
    {
        var frame = AddNXFrame(LegacyCommand.Context, key, item);
        return LegacyCommand.From(CommandCategories.WriteChecked, ref frame);
    }

    public static SerializedCommand Count(RedisKey key, RedisValue item)
    {
        var frame = CountFrame(LegacyCommand.Context, key, item);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand Del(RedisKey key, RedisValue item)
    {
        var frame = DelFrame(LegacyCommand.Context, key, item);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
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

    public static SerializedCommand Insert(RedisKey key, RedisValue[] items, int? capacity = null, bool nocreate = false)
    {
        if (items.Length < 1)
            throw new ArgumentOutOfRangeException(nameof(items));

        var frame = InsertFrame(LegacyCommand.Context, key, items, capacity, nocreate);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand InsertNX(RedisKey key, RedisValue[] items, int? capacity = null, bool nocreate = false)
    {
        if (items.Length < 1)
            throw new ArgumentOutOfRangeException(nameof(items));

        var frame = InsertNXFrame(LegacyCommand.Context, key, items, capacity, nocreate);
        return LegacyCommand.From(CommandCategories.WriteChecked, ref frame);
    }

    public static SerializedCommand LoadChunk(RedisKey key, long iterator, Byte[] data)
    {
        var frame = LoadChunkFrame(LegacyCommand.Context, key, iterator, data);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand MExists(RedisKey key, params RedisValue[] items)
    {
        if (items.Length < 1)
            throw new ArgumentOutOfRangeException(nameof(items));

        var frame = MExistsFrame(LegacyCommand.Context, key, items);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand Reserve(RedisKey key, long capacity,
        long? bucketSize = null, int? maxIterations = null, int? expansion = null)
    {
        var frame = ReserveFrame(LegacyCommand.Context, key, capacity, bucketSize, maxIterations, expansion);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand ScanDump(RedisKey key, long iterator)
    {
        var frame = ScanDumpFrame(LegacyCommand.Context, key, iterator);
        return LegacyCommand.From(CommandCategories.ReadOnly | CommandCategories.ServerSpecific, ref frame);
    }
}
