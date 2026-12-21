using System.ComponentModel;
using NRedisStack.Json.DataTypes;
using NRedisStack.RedisStackCommands;
using StackExchange.Redis;
using static NRedisStack.JsonCommandsAsync;
using static NRedisStack.JsonGroup;

namespace NRedisStack;

/// <summary>
/// The JSON commands as <see cref="SerializedCommand"/> values.
/// </summary>
/// <remarks>
/// Superseded by the <c>db.Json</c> command group. Each builder renders the group's own request and reads it
/// back (see <see cref="LegacyCommand"/>), so what it describes is exactly what the group sends.
/// </remarks>
[Obsolete("The command builders are superseded by the command groups (db.Json); they will be removed in a future version.")]
public static class JsonCommandBuilder
{
    public static SerializedCommand Resp(RedisKey key, string? path = null)
    {
        var frame = RespFrame(LegacyCommand.Context, key, string.IsNullOrEmpty(path) ? null : path);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

#if DEBUG // avoid internal use
    [Obsolete("Specify FPHA explicitly", true)]
#endif
    [Browsable(false), EditorBrowsable(EditorBrowsableState.Never)]
    public static SerializedCommand Set(RedisKey key, RedisValue path, RedisValue json, When when)
        => Set(key, path, json, when, JsonNumericArrayStorage.NotSpecified);

    public static SerializedCommand Set(RedisKey key, RedisValue path, RedisValue json, When when = When.Always, JsonNumericArrayStorage fpha = JsonNumericArrayStorage.NotSpecified)
    {
        var frame = SetFrame(LegacyCommand.Context, key, (string)path!, json, when, fpha);
        return LegacyCommand.From(SetCategory(when), ref frame);
    }

    public static SerializedCommand MSet(KeyPathValue[] KeyPathValueList)
    {
        var frame = MSetFrame(LegacyCommand.Context, NotEmpty(KeyPathValueList, nameof(KeyPathValueList)));
        return LegacyCommand.From(CommandCategories.WriteLastWins, ref frame);
    }

    public static SerializedCommand Merge(RedisKey key, RedisValue path, RedisValue json)
    {
        var frame = MergeFrame(LegacyCommand.Context, key, (string)path!, json);
        return LegacyCommand.From(CommandCategories.WriteLastWins, ref frame);
    }

    public static SerializedCommand StrAppend(RedisKey key, string value, string? path = null)
    {
        var frame = StrAppendFrame(LegacyCommand.Context, key, value, path);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand StrLen(RedisKey key, string? path = null)
    {
        var frame = StrLenFrame(LegacyCommand.Context, key, path);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand Toggle(RedisKey key, string? path = null)
    {
        var frame = ToggleFrame(LegacyCommand.Context, key, path);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand Type(RedisKey key, string? path = null)
    {
        var frame = TypeFrame(LegacyCommand.Context, key, path);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand DebugMemory(string key, string? path = null)
    {
        var frame = DebugMemoryFrame(LegacyCommand.Context, key, path);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand ArrAppend(RedisKey key, string? path = null, params object[] values)
    {
        var frame = ArrAppendFrame(LegacyCommand.Context, key, path, Serialize(values));
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand ArrIndex(RedisKey key, string path, object value, long? start = null,
        long? stop = null)
    {
        var frame = ArrIndexFrame(LegacyCommand.Context, key, path, Serialize(value), start, stop);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand ArrInsert(RedisKey key, string path, long index, params object[] values)
    {
        var frame = ArrInsertFrame(LegacyCommand.Context, key, path, index, Serialize(values));
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand ArrLen(RedisKey key, string? path = null)
    {
        var frame = ArrLenFrame(LegacyCommand.Context, key, path);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand ArrPop(RedisKey key, string? path = null, long? index = null)
    {
        var frame = ArrPopFrame(LegacyCommand.Context, key, path, index);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand ArrTrim(RedisKey key, string path, long start, long stop)
    {
        var frame = ArrTrimFrame(LegacyCommand.Context, key, path, start, stop);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand Clear(RedisKey key, string? path = null)
    {
        var frame = ClearFrame(LegacyCommand.Context, key, path);
        return LegacyCommand.From(CommandCategories.WriteLastWins, ref frame);
    }

    public static SerializedCommand Del(RedisKey key, string? path = null)
    {
        var frame = DelFrame(LegacyCommand.Context, key, path);
        return LegacyCommand.From(CommandCategories.WriteLastWins, ref frame);
    }

    public static SerializedCommand Get(RedisKey key, RedisValue? indent = null, RedisValue? newLine = null,
        RedisValue? space = null, RedisValue? path = null)
    {
        var frame = path is null
            ? GetFrame(LegacyCommand.Context, key, default, Text(indent), Text(newLine), Text(space))
            : GetFrame(LegacyCommand.Context, key, [(string)path.Value!], Text(indent), Text(newLine), Text(space));
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand Get(RedisKey key, string[] paths, RedisValue? indent = null,
        RedisValue? newLine = null, RedisValue? space = null)
    {
        var frame = GetFrame(LegacyCommand.Context, key, paths, Text(indent), Text(newLine), Text(space));
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand Get<T>(RedisKey key, string path = "$")
    {
        var frame = GetFrame(LegacyCommand.Context, key, [path], null, null, null);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand MGet(RedisKey[] keys, string path)
    {
        var frame = MGetFrame(LegacyCommand.Context, keys, path);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand NumIncrby(RedisKey key, string path, double value)
    {
        var frame = NumIncrByFrame(LegacyCommand.Context, key, path, value);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand ObjKeys(RedisKey key, string? path = null)
    {
        var frame = ObjKeysFrame(LegacyCommand.Context, key, path);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand ObjLen(RedisKey key, string? path = null)
    {
        var frame = ObjLenFrame(LegacyCommand.Context, key, path);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }
}
