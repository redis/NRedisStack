using NRedisStack.RedisStackCommands;
using StackExchange.Redis;
using static NRedisStack.CountMinSketchCommands;

namespace NRedisStack;

/// <summary>
/// The Count-Min Sketch commands as <see cref="SerializedCommand"/> values.
/// </summary>
/// <remarks>
/// Superseded by the <c>db.CountMinSketch</c> command group. Each builder renders the group's own request and
/// reads it back (see <see cref="LegacyCommand"/>), so what it describes is exactly what the group sends.
/// </remarks>
[Obsolete("The command builders are superseded by the command groups (db.CountMinSketch); they will be removed in a future version.")]
public static class CmsCommandBuilder
{
    public static SerializedCommand IncrBy(RedisKey key, RedisValue item, long increment)
    {
        var frame = IncrByFrame(LegacyCommand.Context, key, item, increment);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand IncrBy(RedisKey key, Tuple<RedisValue, long>[] itemIncrements)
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

    public static SerializedCommand InitByDim(RedisKey key, long width, long depth)
    {
        var frame = InitByDimFrame(LegacyCommand.Context, key, width, depth, 0);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand InitByDim(RedisKey key, long width, long depth, int cellSize)
    {
        var frame = InitByDimFrame(LegacyCommand.Context, key, width, depth, CmsCommandsAsync.LegacyCellSize(cellSize));
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand InitByProb(RedisKey key, double error, double probability)
    {
        var frame = InitByProbFrame(LegacyCommand.Context, key, error, probability, 0);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand InitByProb(RedisKey key, double error, double probability, int cellSize)
    {
        var frame = InitByProbFrame(LegacyCommand.Context, key, error, probability, CmsCommandsAsync.LegacyCellSize(cellSize));
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand Merge(RedisValue destination, long numKeys, RedisValue[] source,
        long[]? weight = null)
    {
        if (source.Length < 1)
            throw new ArgumentOutOfRangeException(nameof(source));

        var frame = MergeFrame(LegacyCommand.Context, CmsCommandsAsync.ToKey(destination),
            CmsCommandsAsync.ToKeys(source, numKeys), weight ?? default(ReadOnlySpan<long>));
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand Query(RedisKey key, params RedisValue[] items)
    {
        if (items.Length < 1)
            throw new ArgumentOutOfRangeException(nameof(items));

        var frame = QueryFrame(LegacyCommand.Context, key, items);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }
}
