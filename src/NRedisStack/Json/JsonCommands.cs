using System.ComponentModel;
using NRedisStack.Json.DataTypes;
using NRedisStack.RedisStackCommands;
using StackExchange.Redis;
using System.Text.Json;
using static NRedisStack.RedisStackCommands.LegacyResults;

namespace NRedisStack;

/// <summary>
/// The original synchronous JSON surface, served from the <see cref="RespJson"/> group.
/// </summary>
/// <remarks>
/// These methods send through a <b>blocking</b> context (<c>db.Context.Blocking()</c>), so every
/// <see cref="ValueTask"/> comes back already completed and reading it is not a wait.
/// </remarks>
public class JsonCommands : JsonCommandsAsync, IJsonCommands
{
    private readonly IDatabase _db;
    private readonly RespJson _blocking;

    public JsonCommands(IDatabase db) : base(db)
    {
        _db = db;
        _blocking = db.Context.Blocking().Json;
    }

    private RespJson Group
    {
        get
        {
            _db.SetLibraryInfoOnce();
            return _blocking;
        }
    }

    /// <inheritdoc/>
    public RedisResult[] Resp(RedisKey key, string? path = null)
    {
        // no group method: the reply is the document as nested RESP, which only a RedisResult can carry
        var frame = JsonGroup.RespFrame(LegacyCommand.Context, key, string.IsNullOrEmpty(path) ? null : path);
        var result = _db.Execute(LegacyCommand.From(CommandCategories.ReadOnly, ref frame));
        return result.IsNull ? [] : (RedisResult[])result!;
    }

    /// <inheritdoc/>
    [Browsable(false), EditorBrowsable(EditorBrowsableState.Never)]
    public bool Set(RedisKey key, RedisValue path, object obj, When when, JsonSerializerOptions? serializerOptions)
        => Set(key, path, JsonSerializer.Serialize(obj, serializerOptions), when, JsonNumericArrayStorage.NotSpecified);

    /// <inheritdoc/>
    [Browsable(false), EditorBrowsable(EditorBrowsableState.Never)]
    public bool Set(RedisKey key, RedisValue path, RedisValue json, When when)
        => Set(key, path, json, when, JsonNumericArrayStorage.NotSpecified);

    /// <inheritdoc/>
    public bool Set(RedisKey key, RedisValue path, object obj, When when = When.Always,
        JsonSerializerOptions? serializerOptions = default, JsonNumericArrayStorage fpha = JsonNumericArrayStorage.NotSpecified)
    {
        string json = JsonSerializer.Serialize(obj, options: serializerOptions);
        return Set(key, path, json, when, fpha);
    }

    /// <inheritdoc/>
    public bool Set(RedisKey key, RedisValue path, RedisValue json, When when = When.Always, JsonNumericArrayStorage fpha = JsonNumericArrayStorage.NotSpecified)
        => Result(Group.SetAsync(key, (string)path!, json, when, fpha));

    /// <inheritdoc/>
    public bool MSet(KeyPathValue[] KeyPathValueList)
        => True(Group.MSetAsync(NotEmpty(KeyPathValueList, nameof(KeyPathValueList))));

    /// <inheritdoc/>
    public bool Merge(RedisKey key, RedisValue path, RedisValue json)
        => True(Group.MergeAsync(key, (string)path!, json));

    /// <inheritdoc/>
    public bool Merge(RedisKey key, RedisValue path, object obj, JsonSerializerOptions? serializerOptions = default)
        => Merge(key, path, JsonSerializer.Serialize(obj, options: serializerOptions));

    /// <inheritdoc/>
    public bool SetFromFile(RedisKey key, RedisValue path, string filePath, When when = When.Always)
    {
        if (!File.Exists(filePath))
        {
            throw new FileNotFoundException($"File {filePath} not found.");
        }

        string fileContent = File.ReadAllText(filePath);
        return Set(key, path, fileContent, when);
    }

    /// <inheritdoc/>
    public int SetFromDirectory(RedisValue path, string filesPath, When when = When.Always)
    {
        int inserted = 0;
        string key;
        var files = Directory.EnumerateFiles(filesPath, "*.json");
        foreach (var filePath in files)
        {
            key = Path.ChangeExtension(filePath, null);
            if (SetFromFile(key, path, filePath, when))
            {
                inserted++;
            }
        }

        foreach (var dirPath in Directory.EnumerateDirectories(filesPath))
        {
            inserted += SetFromDirectory(path, dirPath, when);
        }
        return inserted;
    }

    /// <inheritdoc/>
    public long?[] StrAppend(RedisKey key, string value, string? path = null) => Result(Group.StrAppendAsync(key, value, path));

    /// <inheritdoc/>
    public long?[] StrLen(RedisKey key, string? path = null) => Result(Group.StrLenAsync(key, path));

    /// <inheritdoc/>
    public bool?[] Toggle(RedisKey key, string? path = null) => Result(Group.ToggleAsync(key, path));

    /// <inheritdoc/>
    public JsonType[] Type(RedisKey key, string? path = null) => Result(Group.TypeAsync(key, path));

    /// <inheritdoc/>
    public long DebugMemory(string key, string? path = null) => Map(Group.DebugMemoryAsync(key, path), First);

    /// <inheritdoc/>
    public long?[] ArrAppend(RedisKey key, string? path = null, params object[] values)
        => Result(ArrAppend(Group, key, path, values));

    /// <inheritdoc/>
    public long?[] ArrIndex(RedisKey key, string path, object value, long? start = null, long? stop = null)
        => Result(Group.ArrIndexAsync(key, path, Serialize(value), start, stop));

    /// <inheritdoc/>
    public long?[] ArrInsert(RedisKey key, string path, long index, params object[] values)
        => Result(Group.ArrInsertAsync(key, path, index, Serialize(NotEmpty(values, nameof(values)))));

    /// <inheritdoc/>
    public long?[] ArrLen(RedisKey key, string? path = null) => Result(Group.ArrLenAsync(key, path));

    /// <inheritdoc/>
    public RedisResult[] ArrPop(RedisKey key, string? path = null, long? index = null)
        => Map(Group.ArrPopAsync(key, path, index), ToResults);

    /// <inheritdoc/>
    public long?[] ArrTrim(RedisKey key, string path, long start, long stop) => Result(Group.ArrTrimAsync(key, path, start, stop));

    /// <inheritdoc/>
    public long Clear(RedisKey key, string? path = null) => Result(Group.ClearAsync(key, path));

    /// <inheritdoc/>
    public long Del(RedisKey key, string? path = null) => Result(Group.DelAsync(key, path));

    /// <inheritdoc/>
    public long Forget(RedisKey key, string? path = null) => Del(key, path);

    /// <inheritdoc/>
    public RedisResult Get(RedisKey key, RedisValue? indent = null, RedisValue? newLine = null,
        RedisValue? space = null, RedisValue? path = null)
        => Map(Group.GetAsync(key, path is null ? null : (string)path.Value!, Text(indent), Text(newLine), Text(space)), ToResult);

    /// <inheritdoc/>
    public RedisResult Get(RedisKey key, string[] paths, RedisValue? indent = null, RedisValue? newLine = null,
        RedisValue? space = null)
        => Map(Group.GetAsync(key, paths, Text(indent), Text(newLine), Text(space)), ToResult);

    /// <inheritdoc/>
    public T? Get<T>(RedisKey key, string path = "$", JsonSerializerOptions? serializerOptions = null)
        => FirstMatch<T>(Result(Group.GetAsync(key, path)), serializerOptions);

    /// <inheritdoc/>
    public IEnumerable<T?> GetEnumerable<T>(RedisKey key, string path = "$")
        => AllMatches<T>(Result(Group.GetAsync(key, path)));

    /// <inheritdoc/>
    public RedisResult[] MGet(RedisKey[] keys, string path) => Map(Group.MGetAsync(keys, path), ToResults);

    /// <inheritdoc/>
    public double?[] NumIncrby(RedisKey key, string path, double value) => Result(Group.NumIncrByAsync(key, path, value));

    /// <inheritdoc/>
    public IEnumerable<HashSet<string>> ObjKeys(RedisKey key, string? path = null) => Map(Group.ObjKeysAsync(key, path), ToHashSets);

    /// <inheritdoc/>
    public long?[] ObjLen(RedisKey key, string? path = null) => Result(Group.ObjLenAsync(key, path));
}
