using System.Globalization;
using NRedisStack.Json.DataTypes;
using NRedisStack.RedisStackCommands;
using RESPite.Messages;
using StackExchange.Redis;
using StackExchange.Redis.Protocol;

namespace NRedisStack;

/// <summary>
/// The JSON commands, as extension methods on <see cref="RespJson"/>.
/// </summary>
/// <remarks>
/// <para>
/// Each command renders its request in one internal <c>XxxFrame</c> method: the group sends that frame, and the
/// obsolete <see cref="JsonCommandBuilder"/> reads the same frame back, so the two cannot disagree.
/// </para>
/// <para>
/// Documents and values go in and come out as JSON text; serializing them is left to the caller. Paths are
/// JSONPath (<c>$.a.b</c>), which can match several places, so most replies have one entry per match, with
/// <see langword="null"/> where a match is the wrong type for the command. A legacy path (<c>.a.b</c>) matches
/// at most one place, and its reply reads as a single entry.
/// </para>
/// </remarks>
public static partial class JsonGroup
{
    [Resp("JSON.ARRAPPEND")]
    private static partial RespCommand ArrAppendCommand { get; }

    [Resp("JSON.ARRINDEX")]
    private static partial RespCommand ArrIndexCommand { get; }

    [Resp("JSON.ARRINSERT")]
    private static partial RespCommand ArrInsertCommand { get; }

    [Resp("JSON.ARRLEN")]
    private static partial RespCommand ArrLenCommand { get; }

    [Resp("JSON.ARRPOP")]
    private static partial RespCommand ArrPopCommand { get; }

    [Resp("JSON.ARRTRIM")]
    private static partial RespCommand ArrTrimCommand { get; }

    [Resp("JSON.CLEAR")]
    private static partial RespCommand ClearCommand { get; }

    [Resp("JSON.DEBUG")]
    private static partial RespCommand DebugCommand { get; }

    [Resp("JSON.DEL")]
    private static partial RespCommand DelCommand { get; }

    [Resp("JSON.GET")]
    private static partial RespCommand GetCommand { get; }

    [Resp("JSON.MERGE")]
    private static partial RespCommand MergeCommand { get; }

    [Resp("JSON.MGET")]
    private static partial RespCommand MGetCommand { get; }

    [Resp("JSON.MSET")]
    private static partial RespCommand MSetCommand { get; }

    [Resp("JSON.NUMINCRBY")]
    private static partial RespCommand NumIncrByCommand { get; }

    [Resp("JSON.OBJKEYS")]
    private static partial RespCommand ObjKeysCommand { get; }

    [Resp("JSON.OBJLEN")]
    private static partial RespCommand ObjLenCommand { get; }

    [Resp("JSON.RESP")]
    private static partial RespCommand RespCommand { get; }

    [Resp("JSON.SET")]
    private static partial RespCommand SetCommand { get; }

    [Resp("JSON.STRAPPEND")]
    private static partial RespCommand StrAppendCommand { get; }

    [Resp("JSON.STRLEN")]
    private static partial RespCommand StrLenCommand { get; }

    [Resp("JSON.TOGGLE")]
    private static partial RespCommand ToggleCommand { get; }

    [Resp("JSON.TYPE")]
    private static partial RespCommand TypeCommand { get; }

    [Resp("MEMORY")]
    private static partial RespFragment MemoryToken { get; }

    [Resp("INDENT")]
    private static partial RespFragment IndentToken { get; }

    [Resp("NEWLINE")]
    private static partial RespFragment NewlineToken { get; }

    [Resp("SPACE")]
    private static partial RespFragment SpaceToken { get; }

    [Resp("NX")]
    private static partial RespFragment NxToken { get; }

    [Resp("XX")]
    private static partial RespFragment XxToken { get; }

    [Resp("FPHA")]
    private static partial RespFragment FphaToken { get; }

    [Resp("BF16")]
    private static partial RespFragment Bf16Token { get; }

    [Resp("FP16")]
    private static partial RespFragment Fp16Token { get; }

    [Resp("FP32")]
    private static partial RespFragment Fp32Token { get; }

    [Resp("FP64")]
    private static partial RespFragment Fp64Token { get; }

    /// <summary>
    /// Appends values to the arrays at a path.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="path">The JSONPath of the arrays.</param>
    /// <param name="values">The values to add, each as JSON text.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each match of <paramref name="path"/>, the new length of the array; <see langword="null"/> where the match is not an array.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.arrappend"/></remarks>
    public static ValueTask<long?[]> ArrAppendAsync(this RespJson json, RedisKey key, string path, ReadOnlySpan<RedisValue> values,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ArrAppendFrame(json.Context, key, path, values);
        return json.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), NullableInt64sHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame ArrAppendFrame(RespContext context, RedisKey key, string? path, ReadOnlySpan<RedisValue> values)
    {
        if (values.IsEmpty) throw new ArgumentException("At least one value is required.", nameof(values));
        return path is null
            ? context.Render($"{ArrAppendCommand}{key}{values}")
            : context.Render($"{ArrAppendCommand}{key}{path}{values}");
    }

    /// <summary>
    /// Finds the first index of a value in the arrays at a path.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="path">The JSONPath of the arrays.</param>
    /// <param name="value">The value to find, as JSON text.</param>
    /// <param name="start">The index to start searching from; the start of the array when <see langword="null"/>.</param>
    /// <param name="stop">The index to stop searching at, exclusive; the end of the array when <see langword="null"/>. Needs <paramref name="start"/>.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each match of <paramref name="path"/>, the index of the value, or -1 when it is not found; <see langword="null"/> where the match is not an array.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.arrindex"/></remarks>
    public static ValueTask<long?[]> ArrIndexAsync(this RespJson json, RedisKey key, string path, RedisValue value, long? start = null, long? stop = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ArrIndexFrame(json.Context, key, path, value, start, stop);
        return json.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), NullableInt64sHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame ArrIndexFrame(RespContext context, RedisKey key, string path, RedisValue value, long? start, long? stop)
    {
        if (start is null && stop is not null) throw new ArgumentException("stop cannot be defined without start", nameof(stop));
        return context.Render($"{ArrIndexCommand}{key}{path}{value}{start}{stop}");
    }

    /// <summary>
    /// Inserts values into the arrays at a path, before an index.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="path">The JSONPath of the arrays.</param>
    /// <param name="index">The index to insert before; negative counts from the end.</param>
    /// <param name="values">The values to insert, each as JSON text.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each match of <paramref name="path"/>, the new length of the array; <see langword="null"/> where the match is not an array.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.arrinsert"/></remarks>
    public static ValueTask<long?[]> ArrInsertAsync(this RespJson json, RedisKey key, string path, long index, ReadOnlySpan<RedisValue> values,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ArrInsertFrame(json.Context, key, path, index, values);
        return json.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), NullableInt64sHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame ArrInsertFrame(RespContext context, RedisKey key, string path, long index, ReadOnlySpan<RedisValue> values)
    {
        if (values.IsEmpty) throw new ArgumentException("At least one value is required.", nameof(values));
        return context.Render($"{ArrInsertCommand}{key}{path}{index}{values}");
    }

    /// <summary>
    /// Returns the lengths of the arrays at a path.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="path">The JSONPath to act on; the root when <see langword="null"/>.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each match of <paramref name="path"/>, the length of the array; <see langword="null"/> where the match is not an array.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.arrlen"/></remarks>
    public static ValueTask<long?[]> ArrLenAsync(this RespJson json, RedisKey key, string? path = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ArrLenFrame(json.Context, key, path);
        return json.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), NullableInt64sHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame ArrLenFrame(RespContext context, RedisKey key, string? path)
        => path is null ? context.Render($"{ArrLenCommand}{key}") : context.Render($"{ArrLenCommand}{key}{path}");

    /// <summary>
    /// Removes and returns an element from the arrays at a path.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="path">The JSONPath to act on; the root when <see langword="null"/>.</param>
    /// <param name="index">The index to remove; negative counts from the end, and the last element when <see langword="null"/>. Needs <paramref name="path"/>.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each match of <paramref name="path"/>, the element removed, as JSON text; <see cref="RedisValue.Null"/> where the match is not an array, or is empty.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.arrpop"/></remarks>
    public static ValueTask<RedisValue[]> ArrPopAsync(this RespJson json, RedisKey key, string? path = null, long? index = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ArrPopFrame(json.Context, key, path, index);
        return json.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), ValuesHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame ArrPopFrame(RespContext context, RedisKey key, string? path, long? index)
    {
        if (path is null)
        {
            return index is null
                ? context.Render($"{ArrPopCommand}{key}")
                : throw new ArgumentException("index cannot be defined without path", nameof(index));
        }

        return context.Render($"{ArrPopCommand}{key}{path}{index}");
    }

    /// <summary>
    /// Trims the arrays at a path, keeping only the elements in a range.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="path">The JSONPath of the arrays.</param>
    /// <param name="start">The index of the first element to keep.</param>
    /// <param name="stop">The index of the last element to keep, inclusive.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each match of <paramref name="path"/>, the new length of the array; <see langword="null"/> where the match is not an array.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.arrtrim"/></remarks>
    public static ValueTask<long?[]> ArrTrimAsync(this RespJson json, RedisKey key, string path, long start, long stop,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ArrTrimFrame(json.Context, key, path, start, stop);
        return json.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), NullableInt64sHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame ArrTrimFrame(RespContext context, RedisKey key, string path, long start, long stop)
        => context.Render($"{ArrTrimCommand}{key}{path}{start}{stop}");

    /// <summary>
    /// Empties the arrays and objects at a path, and sets the numbers there to 0.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="path">The JSONPath to act on; the root when <see langword="null"/>.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>How many values were cleared.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.clear"/></remarks>
    public static ValueTask<long> ClearAsync(this RespJson json, RedisKey key, string? path = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ClearFrame(json.Context, key, path);
        return json.Context.SendAsync<long>(ref frame, flags.WithRetryCategory(CommandCategories.WriteLastWins), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame ClearFrame(RespContext context, RedisKey key, string? path)
        => path is null ? context.Render($"{ClearCommand}{key}") : context.Render($"{ClearCommand}{key}{path}");

    /// <summary>
    /// Deletes the values at a path; deleting the root deletes the key.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="path">The JSONPath to act on; the root when <see langword="null"/>.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>How many values were deleted.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.del"/></remarks>
    public static ValueTask<long> DelAsync(this RespJson json, RedisKey key, string? path = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = DelFrame(json.Context, key, path);
        return json.Context.SendAsync<long>(ref frame, flags.WithRetryCategory(CommandCategories.WriteLastWins), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame DelFrame(RespContext context, RedisKey key, string? path)
        => path is null ? context.Render($"{DelCommand}{key}") : context.Render($"{DelCommand}{key}{path}");

    /// <summary>
    /// Returns the memory used by the values at a path, in bytes.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="path">The JSONPath to act on; the root when <see langword="null"/>.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each match of <paramref name="path"/>, the bytes it uses.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.debug-memory"/></remarks>
    public static ValueTask<long?[]> DebugMemoryAsync(this RespJson json, RedisKey key, string? path = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = DebugMemoryFrame(json.Context, key, path);
        return json.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), NullableInt64sHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame DebugMemoryFrame(RespContext context, RedisKey key, string? path)
        => path is null
            ? context.Render($"{DebugCommand}{MemoryToken}{key}")
            : context.Render($"{DebugCommand}{MemoryToken}{key}{path}");

    /// <summary>
    /// Returns the values at a path, as JSON text.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="path">The JSONPath to act on; the root when <see langword="null"/>.</param>
    /// <param name="indent">Text to indent nested levels with; none when <see langword="null"/>.</param>
    /// <param name="newLine">Text to end each line with; none when <see langword="null"/>.</param>
    /// <param name="space">Text to put between a key and its value; none when <see langword="null"/>.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The JSON text: for a JSONPath, an array of every match; for a legacy path, the single value. <see cref="RedisValue.Null"/> when the key does not exist.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.get"/></remarks>
    public static ValueTask<RedisValue> GetAsync(this RespJson json, RedisKey key, string? path = null,
        string? indent = null, string? newLine = null, string? space = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = path is null
            ? GetFrame(json.Context, key, default, indent, newLine, space)
            : GetFrame(json.Context, key, [path], indent, newLine, space);
        return json.Context.SendAsync<RedisValue>(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), cancellationToken: cancellationToken);
    }

    /// <summary>
    /// Returns the values at several paths, as one JSON object.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="paths">The JSONPaths to read.</param>
    /// <param name="indent">Text to indent nested levels with; none when <see langword="null"/>.</param>
    /// <param name="newLine">Text to end each line with; none when <see langword="null"/>.</param>
    /// <param name="space">Text to put between a key and its value; none when <see langword="null"/>.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>A JSON object with a member per path, each an array of its matches. <see cref="RedisValue.Null"/> when the key does not exist.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.get"/></remarks>
    public static ValueTask<RedisValue> GetAsync(this RespJson json, RedisKey key, ReadOnlySpan<string> paths,
        string? indent = null, string? newLine = null, string? space = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = GetFrame(json.Context, key, paths, indent, newLine, space);
        return json.Context.SendAsync<RedisValue>(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame GetFrame(RespContext context, RedisKey key, ReadOnlySpan<string> paths,
        string? indent, string? newLine, string? space)
    {
        var cmd = context.Compose($"{GetCommand}{key}");
        try
        {
            if (indent is not null)
            {
                cmd.AppendFormatted(IndentToken);
                cmd.AppendFormatted(indent);
            }

            if (newLine is not null)
            {
                cmd.AppendFormatted(NewlineToken);
                cmd.AppendFormatted(newLine);
            }

            if (space is not null)
            {
                cmd.AppendFormatted(SpaceToken);
                cmd.AppendFormatted(space);
            }

            foreach (var path in paths)
            {
                cmd.AppendFormatted(path);
            }
        }
        catch
        {
            cmd.Dispose();
            throw;
        }

        return cmd.Complete();
    }

    /// <summary>
    /// Merges a JSON value into the value at a path, following RFC 7396: <see langword="null"/> members are deleted.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="path">The JSONPath to act on.</param>
    /// <param name="value">The value to merge, as JSON text.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/json.merge"/></remarks>
    public static ValueTask MergeAsync(this RespJson json, RedisKey key, string path, RedisValue value,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = MergeFrame(json.Context, key, path, value);
        return json.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteLastWins), cancellationToken);
    }

    internal static RespRequestFrame MergeFrame(RespContext context, RedisKey key, string path, RedisValue value)
        => context.Render($"{MergeCommand}{key}{path}{value}");

    /// <summary>
    /// Returns the values at a path, from several documents.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="keys">The keys holding the documents. They must share a hash slot: the server reads every one of them locally.</param>
    /// <param name="path">The JSONPath to act on.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each key in the order given, its matches as JSON text, or <see cref="RedisValue.Null"/> when the key does not exist. Empty when no keys were given, without a round trip.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.mget"/></remarks>
    public static ValueTask<RedisValue[]> MGetAsync(this RespJson json, ReadOnlySpan<RedisKey> keys, string path,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (keys.IsEmpty) return new([]);
        var frame = MGetFrame(json.Context, keys, path);
        return json.Context.SendAsync<RedisValue[]>(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame MGetFrame(RespContext context, ReadOnlySpan<RedisKey> keys, string path)
        => context.Render($"{MGetCommand}{keys}{path}");

    /// <summary>
    /// Sets values in several documents, atomically.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="values">The keys, paths and values to set. The keys must share a hash slot.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/json.mset"/></remarks>
    public static ValueTask MSetAsync(this RespJson json, ReadOnlySpan<KeyPathValue> values,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = MSetFrame(json.Context, values);
        return json.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteLastWins), cancellationToken);
    }

    internal static RespRequestFrame MSetFrame(RespContext context, ReadOnlySpan<KeyPathValue> values)
    {
        if (values.IsEmpty) throw new ArgumentException("At least one value is required.", nameof(values));
        var cmd = context.Compose($"{MSetCommand}");
        try
        {
            foreach (var value in values)
            {
                cmd.AppendFormatted((RedisKey)value.KeyName);
                cmd.AppendFormatted(value.PathText);
                cmd.AppendFormatted(value.JsonText);
            }
        }
        catch
        {
            cmd.Dispose();
            throw;
        }

        return cmd.Complete();
    }

    /// <summary>
    /// Adds to the numbers at a path.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="path">The JSONPath to act on.</param>
    /// <param name="value">The amount to add.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each match of <paramref name="path"/>, the new number; <see langword="null"/> where the match is not a number.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.numincrby"/></remarks>
    public static ValueTask<double?[]> NumIncrByAsync(this RespJson json, RedisKey key, string path, double value,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = NumIncrByFrame(json.Context, key, path, value);
        return json.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), NullableDoublesHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame NumIncrByFrame(RespContext context, RedisKey key, string path, double value)
        => context.Render($"{NumIncrByCommand}{key}{path}{value}");

    /// <summary>
    /// Returns the member names of the objects at a path.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="path">The JSONPath to act on; the root when <see langword="null"/>.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each match of <paramref name="path"/>, the names of its members; <see langword="null"/> where the match is not an object.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.objkeys"/></remarks>
    public static ValueTask<string[]?[]> ObjKeysAsync(this RespJson json, RedisKey key, string? path = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ObjKeysFrame(json.Context, key, path);
        return json.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), NamesHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame ObjKeysFrame(RespContext context, RedisKey key, string? path)
        => path is null ? context.Render($"{ObjKeysCommand}{key}") : context.Render($"{ObjKeysCommand}{key}{path}");

    /// <summary>
    /// Returns how many members the objects at a path have.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="path">The JSONPath to act on; the root when <see langword="null"/>.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each match of <paramref name="path"/>, how many members it has; <see langword="null"/> where the match is not an object.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.objlen"/></remarks>
    public static ValueTask<long?[]> ObjLenAsync(this RespJson json, RedisKey key, string? path = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ObjLenFrame(json.Context, key, path);
        return json.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), NullableInt64sHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame ObjLenFrame(RespContext context, RedisKey key, string? path)
        => path is null ? context.Render($"{ObjLenCommand}{key}") : context.Render($"{ObjLenCommand}{key}{path}");

    /// <summary>
    /// Returns the value at a path in RESP form: objects as arrays led by <c>{</c>, arrays led by <c>[</c>.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="path">The JSONPath to act on; the root when <see langword="null"/>.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The value as a <see cref="RedisResult"/> tree; its shape is the document's, so it is not known in advance.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.resp"/></remarks>
    public static ValueTask<RedisResult> RespAsync(this RespJson json, RedisKey key, string? path = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = RespFrame(json.Context, key, path);
        return json.Context.SendAsync<RedisResult>(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame RespFrame(RespContext context, RedisKey key, string? path)
        => path is null ? context.Render($"{RespCommand}{key}") : context.Render($"{RespCommand}{key}{path}");

    /// <summary>
    /// Sets the value at a path.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="path">The JSONPath to set; a new key must be set at the root (<c>$</c>).</param>
    /// <param name="value">The value, as JSON text.</param>
    /// <param name="when">Whether to set it only when the path already exists (<see cref="When.Exists"/>), or only when it does not (<see cref="When.NotExists"/>).</param>
    /// <param name="numericArrayStorage">How the server stores arrays of numbers in this value; its default when <see cref="JsonNumericArrayStorage.NotSpecified"/>.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns><see langword="true"/> when the value was set; <see langword="false"/> when <paramref name="when"/> prevented it.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.set"/></remarks>
    public static ValueTask<bool> SetAsync(this RespJson json, RedisKey key, string path, RedisValue value,
        When when = When.Always, JsonNumericArrayStorage numericArrayStorage = JsonNumericArrayStorage.NotSpecified,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = SetFrame(json.Context, key, path, value, when, numericArrayStorage);
        return json.Context.SendAsync(ref frame, flags.WithRetryCategory(SetCategory(when)), SetHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame SetFrame(RespContext context, RedisKey key, string path, RedisValue value,
        When when, JsonNumericArrayStorage numericArrayStorage)
    {
        var storage = numericArrayStorage switch
        {
            JsonNumericArrayStorage.NotSpecified => default,
            JsonNumericArrayStorage.BF16 => Bf16Token,
            JsonNumericArrayStorage.FP16 => Fp16Token,
            JsonNumericArrayStorage.FP32 => Fp32Token,
            JsonNumericArrayStorage.FP64 => Fp64Token,
            _ => throw new ArgumentOutOfRangeException(nameof(numericArrayStorage)),
        };
        bool hasStorage = numericArrayStorage != JsonNumericArrayStorage.NotSpecified;
        return context.Render($"{SetCommand}{key}{path}{value}{NxToken.When(when == When.NotExists)}{XxToken.When(when == When.Exists)}{FphaToken.When(hasStorage)}{storage.When(hasStorage)}");
    }

    // NX/XX make it conditional, so a replay is rejected rather than overwriting
    internal static CommandFlags SetCategory(When when)
        => when is When.Exists or When.NotExists ? CommandCategories.WriteChecked : CommandCategories.WriteLastWins;

    /// <summary>
    /// Appends text to the strings at a path.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="value">The text to append: a plain string, which is sent as a JSON string.</param>
    /// <param name="path">The JSONPath to act on; the root when <see langword="null"/>.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each match of <paramref name="path"/>, the new length of the string; <see langword="null"/> where the match is not a string.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.strappend"/></remarks>
    public static ValueTask<long?[]> StrAppendAsync(this RespJson json, RedisKey key, string value, string? path = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = StrAppendFrame(json.Context, key, value, path);
        return json.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), NullableInt64sHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame StrAppendFrame(RespContext context, RedisKey key, string value, string? path)
    {
        var encoded = System.Text.Json.JsonSerializer.Serialize(value);
        return path is null
            ? context.Render($"{StrAppendCommand}{key}{encoded}")
            : context.Render($"{StrAppendCommand}{key}{path}{encoded}");
    }

    /// <summary>
    /// Returns the lengths of the strings at a path.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="path">The JSONPath to act on; the root when <see langword="null"/>.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each match of <paramref name="path"/>, the length of the string; <see langword="null"/> where the match is not a string.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.strlen"/></remarks>
    public static ValueTask<long?[]> StrLenAsync(this RespJson json, RedisKey key, string? path = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = StrLenFrame(json.Context, key, path);
        return json.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), NullableInt64sHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame StrLenFrame(RespContext context, RedisKey key, string? path)
        => path is null ? context.Render($"{StrLenCommand}{key}") : context.Render($"{StrLenCommand}{key}{path}");

    /// <summary>
    /// Flips the booleans at a path.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="path">The JSONPath to act on; the root (<c>$</c>) when <see langword="null"/>.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each match of <paramref name="path"/>, its new value; <see langword="null"/> where the match is not a boolean.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.toggle"/></remarks>
    public static ValueTask<bool?[]> ToggleAsync(this RespJson json, RedisKey key, string? path = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ToggleFrame(json.Context, key, path);
        return json.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), NullableBooleansHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame ToggleFrame(RespContext context, RedisKey key, string? path)
        => context.Render($"{ToggleCommand}{key}{path ?? "$"}");

    /// <summary>
    /// Returns the types of the values at a path.
    /// </summary>
    /// <param name="json">The command group.</param>
    /// <param name="key">The key holding the document.</param>
    /// <param name="path">The JSONPath to act on; the root when <see langword="null"/>.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>For each match of <paramref name="path"/>, its type. Empty when the key does not exist, or nothing matches.</returns>
    /// <remarks><seealso href="https://redis.io/commands/json.type"/></remarks>
    public static ValueTask<JsonType[]> TypeAsync(this RespJson json, RedisKey key, string? path = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = TypeFrame(json.Context, key, path);
        return json.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), TypesHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame TypeFrame(RespContext context, RedisKey key, string? path)
        => path is null ? context.Render($"{TypeCommand}{key}") : context.Render($"{TypeCommand}{key}{path}");

    internal static IRespHandler<long?[]> NullableInt64s => NullableInt64sHandler.Instance;

    /// <summary>Reads one integer per match: an array (nulls kept), or a single integer for a legacy path.</summary>
    private sealed class NullableInt64sHandler : IRespHandler<long?[]>
    {
        public static readonly NullableInt64sHandler Instance = new();

        public long?[] Parse(ref RespReader reader)
        {
            if (reader.IsNull) return [];
            if (reader.IsScalar) return [reader.ReadInt64()];

            var result = new long?[reader.AggregateLength()];
            var iter = reader.AggregateChildren();
            for (int i = 0; i < result.Length && iter.MoveNext(); i++)
            {
                result[i] = iter.Value.IsNull ? null : iter.Value.ReadInt64();
            }
            return result;
        }
    }

    /// <summary>
    /// Reads one number per match. RESP3 sends an array of numbers; RESP2 sends them as JSON text, an array for a
    /// JSONPath and a single number for a legacy path.
    /// </summary>
    private sealed class NullableDoublesHandler : IRespHandler<double?[]>
    {
        public static readonly NullableDoublesHandler Instance = new();

        public double?[] Parse(ref RespReader reader)
        {
            if (reader.IsNull) return [];
            if (reader.IsScalar)
            {
                if (reader.Prefix is RespPrefix.Integer or RespPrefix.Double) return [reader.ReadDouble()];

                var text = reader.ReadString()!;
                return text.StartsWith("[", StringComparison.Ordinal)
                    ? System.Text.Json.JsonSerializer.Deserialize<double?[]>(text)!
                    : [double.Parse(text, NumberStyles.Float, CultureInfo.InvariantCulture)];
            }

            var result = new double?[reader.AggregateLength()];
            var iter = reader.AggregateChildren();
            for (int i = 0; i < result.Length && iter.MoveNext(); i++)
            {
                result[i] = iter.Value.IsNull ? null : iter.Value.ReadDouble();
            }
            return result;
        }
    }

    /// <summary>
    /// Reads one boolean per match: an array of 0/1 (nulls kept), or the text <c>true</c>/<c>false</c> for a legacy path.
    /// </summary>
    private sealed class NullableBooleansHandler : IRespHandler<bool?[]>
    {
        public static readonly NullableBooleansHandler Instance = new();

        public bool?[] Parse(ref RespReader reader)
        {
            if (reader.IsNull) return [];
            if (reader.IsScalar) return [Read(ref reader)];

            var result = new bool?[reader.AggregateLength()];
            var iter = reader.AggregateChildren();
            for (int i = 0; i < result.Length && iter.MoveNext(); i++)
            {
                var value = iter.Value;
                result[i] = value.IsNull ? null : Read(ref value);
            }
            return result;
        }

        private static bool Read(ref RespReader value)
            => value.Is("true"u8) || (!value.Is("false"u8) && value.TryReadBoolean(out var b) && b);
    }

    /// <summary>Reads one value per match: an array (nulls kept), or a single value for a legacy path.</summary>
    private sealed class ValuesHandler : IRespHandler<RedisValue[]>
    {
        public static readonly ValuesHandler Instance = new();

        public RedisValue[] Parse(ref RespReader reader)
        {
            if (reader.IsNull) return [];
            if (reader.IsScalar) return [reader.ReadRedisValue()];

            var result = new RedisValue[reader.AggregateLength()];
            var iter = reader.AggregateChildren();
            for (int i = 0; i < result.Length && iter.MoveNext(); i++)
            {
                result[i] = iter.Value.ReadRedisValue();
            }
            return result;
        }
    }

    /// <summary>
    /// Reads <c>JSON.OBJKEYS</c>: for a JSONPath, an array per match (null where it is not an object); for a legacy
    /// path, the single object's array of names.
    /// </summary>
    private sealed class NamesHandler : IRespHandler<string[]?[]>
    {
        public static readonly NamesHandler Instance = new();

        public string[]?[] Parse(ref RespReader reader)
        {
            if (reader.IsNull) return [];

            // a legacy path: one object, so a flat array of names (an empty object reads the same way)
            bool flat = true;
            var probe = reader.AggregateChildren();
            while (probe.MoveNext())
            {
                if (!probe.Value.IsScalar || probe.Value.IsNull)
                {
                    flat = false;
                    break;
                }
            }

            if (flat) return [ReadNames(ref reader)];

            var result = new string[]?[reader.AggregateLength()];
            var iter = reader.AggregateChildren();
            for (int i = 0; i < result.Length && iter.MoveNext(); i++)
            {
                var value = iter.Value;
                result[i] = value.IsNull ? null : ReadNames(ref value);
            }
            return result;
        }

        private static string[] ReadNames(ref RespReader reader)
        {
            var names = new string[reader.AggregateLength()];
            var iter = reader.AggregateChildren();
            for (int i = 0; i < names.Length && iter.MoveNext(); i++)
            {
                names[i] = iter.Value.ReadString()!;
            }
            return names;
        }
    }

    /// <summary>
    /// Reads <c>JSON.TYPE</c>: an array of type names for a JSONPath, or a single name for a legacy path. RESP3 wraps
    /// either in one more array, including the null reply for a missing key.
    /// </summary>
    private sealed class TypesHandler : IRespHandler<JsonType[]>
    {
        public static readonly TypesHandler Instance = new();

        public JsonType[] Parse(ref RespReader reader)
        {
            if (reader.IsNull) return [];
            if (reader.IsScalar) return [ReadType(ref reader)];

            if (reader.AggregateLength() == 1)
            {
                var only = reader.AggregateChildren();
                only.MoveNext();
                var inner = only.Value;
                if (inner.IsNull) return [];
                if (inner.IsAggregate) return Parse(ref inner);
            }

            var result = new JsonType[reader.AggregateLength()];
            var iter = reader.AggregateChildren();
            for (int i = 0; i < result.Length && iter.MoveNext(); i++)
            {
                var value = iter.Value;
                result[i] = ReadType(ref value);
            }
            return result;
        }

        private static JsonType ReadType(ref RespReader value)
            => Enum.TryParse<JsonType>(value.ReadString(), ignoreCase: true, out var type) ? type : JsonType.UNKNOWN;
    }

    /// <summary>Reads the <c>JSON.SET</c> reply: OK, or null when NX/XX prevented the write.</summary>
    private sealed class SetHandler : IRespHandler<bool>
    {
        public static readonly SetHandler Instance = new();

        public bool Parse(ref RespReader reader) => !reader.IsNull;
    }
}
