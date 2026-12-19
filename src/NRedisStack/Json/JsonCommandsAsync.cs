using System.ComponentModel;
using NRedisStack.Json.DataTypes;
using NRedisStack.RedisStackCommands;
using StackExchange.Redis;
using System.Text.Json;
using System.Text.Json.Nodes;
using static NRedisStack.RedisStackCommands.LegacyResults;

namespace NRedisStack;

/// <summary>
/// The original JSON surface, served from the <see cref="RespJson"/> group.
/// </summary>
/// <remarks>
/// Every method here is a thin proxy: <c>db.Json.XxxAsync(...)</c> plus whatever adaptation the old signature
/// needs (serializing objects, and the <see cref="RedisResult"/> shapes the old methods returned). New code should
/// use the group, whose <see cref="ValueTask"/> methods take a flags argument and a cancellation token.
/// </remarks>
public class JsonCommandsAsync : IJsonCommandsAsync
{
    private readonly IDatabaseAsync _db;
    private readonly RespJson _group;

    public JsonCommandsAsync(IDatabaseAsync db)
    {
        _db = db;
        _group = db.Json;
    }

    private RespJson Group
    {
        get
        {
            _db.SetLibraryInfoOnce();
            return _group;
        }
    }

    /// <inheritdoc/>
    public Task<long?[]> ArrAppendAsync(RedisKey key, string? path = null, params object[] values)
        => _db.AsTask(ArrAppend(Group, key, path, values));

    /// <inheritdoc/>
    public Task<long?[]> ArrIndexAsync(RedisKey key, string path, object value, long? start = null,
        long? stop = null)
        => _db.AsTask(Group.ArrIndexAsync(key, path, Serialize(value), start, stop));

    /// <inheritdoc/>
    public Task<long?[]> ArrInsertAsync(RedisKey key, string path, long index, params object[] values)
        => _db.AsTask(Group.ArrInsertAsync(key, path, index, Serialize(NotEmpty(values, nameof(values)))));

    /// <inheritdoc/>
    public Task<long?[]> ArrLenAsync(RedisKey key, string? path = null)
        => _db.AsTask(Group.ArrLenAsync(key, path));

    /// <inheritdoc/>
    public Task<RedisResult[]> ArrPopAsync(RedisKey key, string? path = null, long? index = null)
        => _db.AsTask(MapAsync(Group.ArrPopAsync(key, path, index), ToResults));

    /// <inheritdoc/>
    public Task<long?[]> ArrTrimAsync(RedisKey key, string path, long start, long stop)
        => _db.AsTask(Group.ArrTrimAsync(key, path, start, stop));

    /// <inheritdoc/>
    public Task<long> ClearAsync(RedisKey key, string? path = null)
        => _db.AsTask(Group.ClearAsync(key, path));

    /// <inheritdoc/>
    public Task<long> DelAsync(RedisKey key, string? path = null)
        => _db.AsTask(Group.DelAsync(key, path));

    /// <inheritdoc/>
    public Task<long> ForgetAsync(RedisKey key, string? path = null) => DelAsync(key, path);

    /// <inheritdoc/>
    public Task<RedisResult> GetAsync(RedisKey key, RedisValue? indent = null, RedisValue? newLine = null,
        RedisValue? space = null,
        RedisValue? path = null)
        => _db.AsTask(MapAsync(Group.GetAsync(key, path is null ? null : (string)path.Value!, Text(indent), Text(newLine), Text(space)), ToResult));

    /// <inheritdoc/>
    public Task<RedisResult> GetAsync(RedisKey key, string[] paths, RedisValue? indent = null,
        RedisValue? newLine = null,
        RedisValue? space = null)
        => _db.AsTask(MapAsync(Group.GetAsync(key, paths, Text(indent), Text(newLine), Text(space)), ToResult));

    /// <inheritdoc/>
    public Task<T?> GetAsync<T>(RedisKey key, string path = "$", JsonSerializerOptions? serializerOptions = null)
        => _db.AsTask(MapAsync(Group.GetAsync(key, path), json => FirstMatch<T>(json, serializerOptions)));

    /// <inheritdoc/>
    public Task<IEnumerable<T?>> GetEnumerableAsync<T>(RedisKey key, string path = "$")
        => _db.AsTask(MapAsync(Group.GetAsync(key, path), AllMatches<T>));

    /// <inheritdoc/>
    public Task<RedisResult[]> MGetAsync(RedisKey[] keys, string path)
        => _db.AsTask(MapAsync(Group.MGetAsync(keys, path), ToResults));

    /// <inheritdoc/>
    public Task<double?[]> NumIncrbyAsync(RedisKey key, string path, double value)
        => _db.AsTask(Group.NumIncrByAsync(key, path, value));

    /// <inheritdoc/>
    public Task<IEnumerable<HashSet<string>>> ObjKeysAsync(RedisKey key, string? path = null)
        => _db.AsTask(MapAsync(Group.ObjKeysAsync(key, path), ToHashSets));

    /// <inheritdoc/>
    public Task<long?[]> ObjLenAsync(RedisKey key, string? path = null)
        => _db.AsTask(Group.ObjLenAsync(key, path));

    /// <inheritdoc/>
    public async Task<RedisResult[]> RespAsync(RedisKey key, string? path = null)
    {
        // no group method: the reply is the document as nested RESP, which only a RedisResult can carry
        var frame = JsonGroup.RespFrame(LegacyCommand.Context, key, string.IsNullOrEmpty(path) ? null : path);
        var result = await _db.ExecuteAsync(LegacyCommand.From(CommandCategories.ReadOnly, ref frame));
        return result.IsNull ? [] : (RedisResult[])result!;
    }

    /// <inheritdoc/>
    [Browsable(false), EditorBrowsable(EditorBrowsableState.Never)]
    public Task<bool> SetAsync(RedisKey key, RedisValue path, object obj, When when, JsonSerializerOptions? serializerOptions)
        => SetAsync(key, path, obj, when, serializerOptions, JsonNumericArrayStorage.NotSpecified);

    /// <inheritdoc/>
    [Browsable(false), EditorBrowsable(EditorBrowsableState.Never)]
    public Task<bool> SetAsync(RedisKey key, RedisValue path, RedisValue json, When when)
        => SetAsync(key, path, json, when, JsonNumericArrayStorage.NotSpecified);

    /// <inheritdoc/>
    public Task<bool> SetAsync(RedisKey key, RedisValue path, object obj, When when = When.Always,
        JsonSerializerOptions? serializerOptions = default, JsonNumericArrayStorage fpha = JsonNumericArrayStorage.NotSpecified)
    {
        string json = JsonSerializer.Serialize(obj, options: serializerOptions);
        return SetAsync(key, path, json, when, fpha);
    }

    /// <inheritdoc/>
    public Task<bool> SetAsync(RedisKey key, RedisValue path, RedisValue json, When when = When.Always, JsonNumericArrayStorage fpha = JsonNumericArrayStorage.NotSpecified)
        => _db.AsTask(Group.SetAsync(key, (string)path!, json, when, fpha));

    /// <inheritdoc/>
    public Task<bool> MSetAsync(KeyPathValue[] KeyPathValueList)
        => _db.AsTask(TrueAsync(Group.MSetAsync(NotEmpty(KeyPathValueList, nameof(KeyPathValueList)))));

    /// <inheritdoc/>
    public Task<bool> MergeAsync(RedisKey key, RedisValue path, RedisValue json)
        => _db.AsTask(TrueAsync(Group.MergeAsync(key, (string)path!, json)));

    /// <inheritdoc/>
    public Task<bool> MergeAsync(RedisKey key, RedisValue path, object obj,
        JsonSerializerOptions? serializerOptions = default)
        => MergeAsync(key, path, JsonSerializer.Serialize(obj, options: serializerOptions));

    /// <inheritdoc/>
    public async Task<bool> SetFromFileAsync(RedisKey key, RedisValue path, string filePath, When when = When.Always)
    {
        if (!File.Exists(filePath))
        {
            throw new FileNotFoundException($"File {filePath} not found.");
        }

        string fileContent = File.ReadAllText(filePath);
        return await SetAsync(key, path, fileContent, when);
    }

    /// <inheritdoc/>
    public Task<int> SetFromDirectoryAsync(RedisValue path, string filesPath, When when = When.Always)
    {
        _db.ThrowIfDeferred(nameof(SetFromDirectoryAsync));
        return SetFromDirectoryCoreAsync(path, filesPath, when);
    }

    private async Task<int> SetFromDirectoryCoreAsync(RedisValue path, string filesPath, When when)
    {
        int inserted = 0;
        string key;
        var files = Directory.EnumerateFiles(filesPath, "*.json");
        foreach (var filePath in files)
        {
            key = Path.ChangeExtension(filePath, null);
            if (await SetFromFileAsync(key, path, filePath, when))
            {
                inserted++;
            }
        }

        foreach (var dirPath in Directory.EnumerateDirectories(filesPath))
        {
            inserted += await SetFromDirectoryCoreAsync(path, dirPath, when);
        }

        return inserted;
    }

    /// <inheritdoc/>
    public Task<long?[]> StrAppendAsync(RedisKey key, string value, string? path = null)
        => _db.AsTask(Group.StrAppendAsync(key, value, path));

    /// <inheritdoc/>
    public Task<long?[]> StrLenAsync(RedisKey key, string? path = null)
        => _db.AsTask(Group.StrLenAsync(key, path));

    /// <inheritdoc/>
    public Task<bool?[]> ToggleAsync(RedisKey key, string? path = null)
        => _db.AsTask(Group.ToggleAsync(key, path));

    /// <inheritdoc/>
    public Task<JsonType[]> TypeAsync(RedisKey key, string? path = null)
        => _db.AsTask(Group.TypeAsync(key, path));

    /// <inheritdoc/>
    public Task<long> DebugMemoryAsync(string key, string? path = null)
        => _db.AsTask(MapAsync(Group.DebugMemoryAsync(key, path), First));

    // the group's ArrAppendAsync needs a path; the old surface could leave it off (the root, as a legacy path)
    internal static ValueTask<long?[]> ArrAppend(RespJson group, RedisKey key, string? path, object[] values, CommandFlags flags = CommandFlags.None)
    {
        var json = Serialize(NotEmpty(values, nameof(values)));
        if (path is not null) return group.ArrAppendAsync(key, path, json, flags);

        var frame = JsonGroup.ArrAppendFrame(group.Context, key, null, json);
        return group.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), JsonGroup.NullableInt64s, default);
    }

    // the old surface took objects, and sent each as JSON
    internal static RedisValue Serialize(object value) => JsonSerializer.Serialize(value);

    internal static RedisValue[] Serialize(object[] values)
    {
        var result = new RedisValue[values.Length];
        for (int i = 0; i < result.Length; i++)
        {
            result[i] = JsonSerializer.Serialize(values[i]);
        }
        return result;
    }

    internal static string? Text(RedisValue? value) => value is null ? null : (string?)value.Value;

    // the old surface rejected an empty list
    internal static T[] NotEmpty<T>(T[] values, string paramName)
        => values.Length < 1 ? throw new ArgumentOutOfRangeException(paramName) : values;

    // the old surface handed back the raw reply: bulk strings, nil where nothing matched
    internal static RedisResult ToResult(RedisValue value) => RedisResult.Create(value, ResultType.BulkString);

    internal static RedisResult[] ToResults(RedisValue[] values) => Array.ConvertAll(values, ToResult);

    // a non-object match read as an empty set
    internal static IEnumerable<HashSet<string>> ToHashSets(string[]?[] names)
        => Array.ConvertAll(names, set => set is null ? [] : new HashSet<string>(set));

    internal static long First(long?[] values)
        => values.Length > 0 && values[0] is long value ? value : throw new ArgumentNullException("result");

    // JSON.GET with a JSONPath answers an array of matches: the old surface deserialized the first
    internal static T? FirstMatch<T>(RedisValue json, JsonSerializerOptions? serializerOptions)
    {
        if (!json.IsNull)
        {
            var arr = JsonSerializer.Deserialize<JsonArray>((string)json!);
            if (arr?.Count > 0)
            {
                return JsonSerializer.Deserialize<T>(JsonSerializer.Serialize(arr[0]), serializerOptions);
            }
        }

        return default;
    }

    internal static IEnumerable<T?> AllMatches<T>(RedisValue json)
        => JsonSerializer.Deserialize<IEnumerable<T>>((string)json!)!;
}
