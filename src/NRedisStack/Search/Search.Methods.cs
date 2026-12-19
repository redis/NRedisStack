using System.Runtime.CompilerServices;
using NRedisStack.RedisStackCommands;
using NRedisStack.Search;
using NRedisStack.Search.Aggregation;
using NRedisStack.Search.DataTypes;
using NRedisStack.Search.Literals;
using RESPite.Messages;
using StackExchange.Redis;
using StackExchange.Redis.Protocol;

namespace NRedisStack;

/// <summary>
/// The search and query commands, as extension methods on <see cref="RespSearch"/>: <c>db.Search.SearchAsync(...)</c>.
/// </summary>
/// <remarks>
/// <para>
/// Index names are not keys: the server does not route on them, so they are <see cref="string"/> here, and a
/// key prefix does not apply to them. The suggestion dictionaries of <c>FT.SUG*</c> are keys.
/// </para>
/// <para>
/// A query that does not choose a dialect is sent with the group's default, <see cref="RespSearch.DefaultDialect"/>
/// unless changed with <see cref="RespSearch.WithDefaultDialect"/>. The query objects are never changed by sending
/// them, so one can be sent any number of times.
/// </para>
/// </remarks>
public static partial class SearchGroup
{
    [Resp("FT._LIST")]
    private static partial RespCommand ListCommand { get; }

    [Resp("FT.AGGREGATE")]
    private static partial RespCommand AggregateCommand { get; }

    [Resp("FT.ALIASADD")]
    private static partial RespCommand AliasAddCommand { get; }

    [Resp("FT.ALIASDEL")]
    private static partial RespCommand AliasDelCommand { get; }

    [Resp("FT.ALIASUPDATE")]
    private static partial RespCommand AliasUpdateCommand { get; }

    [Resp("FT.ALIASLIST")]
    private static partial RespCommand AliasListCommand { get; }

    [Resp("FT.ALTER")]
    private static partial RespCommand AlterCommand { get; }

    [Resp("FT.CONFIG")]
    private static partial RespCommand ConfigCommand { get; }

    [Resp("FT.CREATE")]
    private static partial RespCommand CreateCommand { get; }

    [Resp("FT.CURSOR")]
    private static partial RespCommand CursorCommand { get; }

    [Resp("FT.DICTADD")]
    private static partial RespCommand DictAddCommand { get; }

    [Resp("FT.DICTDEL")]
    private static partial RespCommand DictDelCommand { get; }

    [Resp("FT.DICTDUMP")]
    private static partial RespCommand DictDumpCommand { get; }

    [Resp("FT.DROPINDEX")]
    private static partial RespCommand DropIndexCommand { get; }

    [Resp("FT.EXPLAIN")]
    private static partial RespCommand ExplainCommand { get; }

    [Resp("FT.EXPLAINCLI")]
    private static partial RespCommand ExplainCliCommand { get; }

    [Resp("FT.HYBRID")]
    private static partial RespCommand HybridCommand { get; }

    [Resp("FT.INFO")]
    private static partial RespCommand InfoCommand { get; }

    [Resp("FT.PROFILE")]
    private static partial RespCommand ProfileCommand { get; }

    [Resp("FT.SEARCH")]
    private static partial RespCommand SearchCommand { get; }

    [Resp("FT.SPELLCHECK")]
    private static partial RespCommand SpellCheckCommand { get; }

    [Resp("FT.SUGADD")]
    private static partial RespCommand SugAddCommand { get; }

    [Resp("FT.SUGDEL")]
    private static partial RespCommand SugDelCommand { get; }

    [Resp("FT.SUGGET")]
    private static partial RespCommand SugGetCommand { get; }

    [Resp("FT.SUGLEN")]
    private static partial RespCommand SugLenCommand { get; }

    [Resp("FT.SYNDUMP")]
    private static partial RespCommand SynDumpCommand { get; }

    [Resp("FT.SYNUPDATE")]
    private static partial RespCommand SynUpdateCommand { get; }

    [Resp("FT.TAGVALS")]
    private static partial RespCommand TagValsCommand { get; }

    [Resp("DD")]
    private static partial RespFragment DeleteDocumentsToken { get; }

    [Resp("DIALECT")]
    private static partial RespFragment DialectToken { get; }

    [Resp("SKIPINITIALSCAN")]
    private static partial RespFragment SkipInitialScanToken { get; }

    [Resp("INCR")]
    private static partial RespFragment IncrToken { get; }

    [Resp("PAYLOAD")]
    private static partial RespFragment PayloadToken { get; }

    [Resp("FUZZY")]
    private static partial RespFragment FuzzyToken { get; }

    [Resp("WITHSCORES")]
    private static partial RespFragment WithScoresToken { get; }

    [Resp("WITHPAYLOADS")]
    private static partial RespFragment WithPayloadsToken { get; }

    [Resp("MAX")]
    private static partial RespFragment MaxToken { get; }

    [Resp("COUNT")]
    private static partial RespFragment CountToken { get; }

    [Resp("READ")]
    private static partial RespFragment ReadToken { get; }

    [Resp("DEL")]
    private static partial RespFragment DelToken { get; }

    [Resp("GET")]
    private static partial RespFragment GetToken { get; }

    [Resp("SET")]
    private static partial RespFragment SetToken { get; }

    // ---- FT._LIST

    /// <summary>
    /// Returns the names of all the indexes.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The index names.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft._list"/></remarks>
    public static ValueTask<string[]> ListAsync(this RespSearch search,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ListFrame(search.Context);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), StringsHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame ListFrame(RespContext context) => context.Render($"{ListCommand}");

    // ---- FT.AGGREGATE, FT.CURSOR

    /// <summary>
    /// Runs an aggregation query.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="index">The index to query.</param>
    /// <param name="query">The aggregation; not changed by sending it.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>
    /// The rows. With <see cref="AggregationRequest.Cursor"/>, the first page: read the rest with
    /// <see cref="CursorReadAsync"/>, and release a cursor that is not read to the end with <see cref="CursorDelAsync"/>;
    /// or use <see cref="AggregateEnumerableAsync"/>, which does both.
    /// </returns>
    /// <remarks>
    /// <para>
    /// A cursor lives on the node that created it, so on a cluster the aggregation is sent to one node, chosen
    /// here, and the cursor calls follow it there.
    /// </para>
    /// <para><seealso href="https://redis.io/commands/ft.aggregate"/></para>
    /// </remarks>
    public static ValueTask<AggregationResult> AggregateAsync(this RespSearch search, string index, AggregationRequest query,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (query is null) throw new ArgumentNullException(nameof(query));
        if (query.IsWithCursor())
        {
            var context = CursorContext(search.Context, flags);
            var cursorFrame = AggregateFrame(context, index, query, search.Dialect);
            return context.SendAsync(ref cursorFrame, flags.WithRetryCategory(AggregateCategory(query)),
                new CursorPageHandler(index, query.UsesServerTotal, context), cancellationToken);
        }

        var frame = AggregateFrame(search.Context, index, query, search.Dialect);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(AggregateCategory(query)),
            new ResultHandler<AggregationRequest, AggregationResult>(query, static (result, query) => result.ToAggregationResult(query)),
            cancellationToken);
    }

    /// <summary>
    /// Runs an aggregation query, reading it a page at a time through a cursor, and releasing the cursor when the
    /// enumeration ends early.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="index">The index to query.</param>
    /// <param name="query">The aggregation. If it does not ask for a cursor, it is changed to ask for one.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the enumeration.</param>
    /// <returns>Every row of the aggregation.</returns>
    public static async IAsyncEnumerable<Row> AggregateEnumerableAsync(this RespSearch search, string index, AggregationRequest query,
        CommandFlags flags = CommandFlags.None, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (query is null) throw new ArgumentNullException(nameof(query));
        if (!query.IsWithCursor()) query.Cursor();

        var result = await search.AggregateAsync(index, query, flags, cancellationToken).ConfigureAwait(false);
        try
        {
            while (true)
            {
                var count = result.RowCount; // not TotalResults, which can be the server's total
                for (int i = 0; i < count; i++)
                {
                    yield return result.GetRow(i);
                }
                if (result.CursorId == 0) break;
                result = await search.CursorReadAsync(result, query.Count, flags, cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            if (result.CursorId != 0)
            {
                // not the caller's token: an enumeration cancelled part-way is exactly the one whose cursor needs releasing
                await search.CursorDelAsync(result, flags).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Reads the next page of a cursored aggregation.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="result">The previous page, from <see cref="AggregateAsync"/> or this method.</param>
    /// <param name="count">The number of rows to read; the cursor's own count when <see langword="null"/>.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The next page; its <see cref="AggregationResult.CursorId"/> is 0 once the aggregation is exhausted.</returns>
    /// <remarks>
    /// Never retried: reading advances the cursor, so a replay would skip a page rather than repeat it.
    /// <seealso href="https://redis.io/commands/ft.cursor-read"/>
    /// </remarks>
    public static ValueTask<AggregationResult> CursorReadAsync(this RespSearch search, AggregationResult result, int? count = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var cursor = DemandCursor(result, nameof(CursorReadAsync));
        var frame = CursorReadFrame(cursor.Context, cursor.IndexName, cursor.CursorId, count);
        return cursor.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.Never),
            new CursorPageHandler(cursor.IndexName, cursor.UsesServerTotal, cursor.Context), cancellationToken);
    }

    /// <summary>
    /// Releases the cursor of a cursored aggregation that is not being read to the end.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="result">The latest page, from <see cref="AggregateAsync"/> or <see cref="CursorReadAsync"/>.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <remarks>
    /// Never retried: the server reports a second delete as an error, so a replay after a lost reply would report a
    /// failure for a delete that worked. A cursor that is not released expires after its idle time.
    /// <seealso href="https://redis.io/commands/ft.cursor-del"/>
    /// </remarks>
    public static ValueTask CursorDelAsync(this RespSearch search, AggregationResult result,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var cursor = DemandCursor(result, nameof(CursorDelAsync));
        var frame = CursorDelFrame(cursor.Context, cursor.IndexName, cursor.CursorId);
        return cursor.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.Never), cancellationToken);
    }

    /// <summary>
    /// A plain aggregate is a pure read, but <c>WITHCURSOR</c> allocates cursor state on the serving node, so every
    /// replay leaks another cursor and returns an id the follow-up calls will not be using. Never rather than a high
    /// rung, because the policy's ceiling is the caller's to raise.
    /// </summary>
    private static CommandFlags AggregateCategory(AggregationRequest query)
        => query.IsWithCursor() ? CommandCategories.Never : CommandCategories.ReadOnly;

    private static AggregationResult.WithCursorAggregationResult DemandCursor(AggregationResult result, string caller)
        => result as AggregationResult.WithCursorAggregationResult ?? throw new ArgumentException(
            $"{caller} must be called with a value returned from a previous call to {nameof(AggregateAsync)} with a cursor.",
            nameof(result));

    /// <summary>
    /// The context to create a cursor through, and to send its follow-up calls through: pinned to one server, so that
    /// on a cluster the follow-ups find the cursor on the node that created it.
    /// </summary>
    /// <remarks>
    /// The aggregation names no key, so any server will do; the flags can still steer it to a replica. The pinned
    /// context keeps this one's configuration, including <see cref="RespContext.Blocking"/>.
    /// </remarks>
    internal static RespContext CursorContext(RespContext context, CommandFlags flags)
        => context.WithServerFor(RedisKey.Null, flags);

    internal static RespRequestFrame AggregateFrame(RespContext context, string index, AggregationRequest query, int? defaultDialect)
    {
        var args = new List<object> { index };
        query.AddArgsTo(args, defaultDialect);
        return Frame(context, AggregateCommand, args);
    }

    internal static RespRequestFrame CursorReadFrame(RespContext context, string index, long cursorId, int? count)
        => count is { } n
            ? context.Render($"{CursorCommand}{ReadToken}{index}{cursorId}{CountToken}{n}")
            : context.Render($"{CursorCommand}{ReadToken}{index}{cursorId}");

    internal static RespRequestFrame CursorDelFrame(RespContext context, string index, long cursorId)
        => context.Render($"{CursorCommand}{DelToken}{index}{cursorId}");

    /// <summary>Reads a cursored aggregate reply - the page, then the cursor id - into a result that remembers where the cursor lives.</summary>
    private sealed class CursorPageHandler(string index, bool usesServerTotal, RespContext context) : IRespHandler<AggregationResult>
    {
        public AggregationResult Parse(ref RespReader reader)
        {
            var reply = (RedisResult[])reader.ReadRedisResult()!;
            return new AggregationResult.WithCursorAggregationResult(index, reply[0], (long)reply[1], context, usesServerTotal);
        }
    }

    // ---- FT.ALIAS*

    /// <summary>
    /// Adds an alias for an index.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="alias">The alias.</param>
    /// <param name="index">The index it names.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <remarks><seealso href="https://redis.io/commands/ft.aliasadd"/></remarks>
    public static ValueTask AliasAddAsync(this RespSearch search, string alias, string index,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = AliasAddFrame(search.Context, alias, index);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken);
    }

    internal static RespRequestFrame AliasAddFrame(RespContext context, string alias, string index)
        => context.Render($"{AliasAddCommand}{alias}{index}");

    /// <summary>
    /// Removes an alias.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="alias">The alias.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <remarks><seealso href="https://redis.io/commands/ft.aliasdel"/></remarks>
    public static ValueTask AliasDelAsync(this RespSearch search, string alias,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = AliasDelFrame(search.Context, alias);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken);
    }

    internal static RespRequestFrame AliasDelFrame(RespContext context, string alias)
        => context.Render($"{AliasDelCommand}{alias}");

    /// <summary>
    /// Points an alias at an index, adding it if it does not exist.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="alias">The alias.</param>
    /// <param name="index">The index it names.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <remarks><seealso href="https://redis.io/commands/ft.aliasupdate"/></remarks>
    public static ValueTask AliasUpdateAsync(this RespSearch search, string alias, string index,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = AliasUpdateFrame(search.Context, alias, index);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteLastWins), cancellationToken);
    }

    internal static RespRequestFrame AliasUpdateFrame(RespContext context, string alias, string index)
        => context.Render($"{AliasUpdateCommand}{alias}{index}");

    // FT.ALIASLIST is not a command the server documents; only the original surface sends it
    internal static RespRequestFrame AliasListFrame(RespContext context, string index)
        => context.Render($"{AliasListCommand}{index}");

    // ---- FT.ALTER, FT.CREATE, FT.DROPINDEX

    /// <summary>
    /// Adds fields to an index.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="index">The index.</param>
    /// <param name="schema">The fields to add.</param>
    /// <param name="skipInitialScan">Whether to skip indexing the documents that already exist.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <remarks><seealso href="https://redis.io/commands/ft.alter"/></remarks>
    public static ValueTask AlterAsync(this RespSearch search, string index, Schema schema, bool skipInitialScan = false,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = AlterFrame(search.Context, index, schema, skipInitialScan);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken);
    }

    internal static RespRequestFrame AlterFrame(RespContext context, string index, Schema schema, bool skipInitialScan)
    {
        if (schema is null) throw new ArgumentNullException(nameof(schema));
        var args = new List<object> { index };
        if (skipInitialScan) args.Add(SearchArgs.SKIPINITIALSCAN);
        args.Add("SCHEMA");
        args.Add("ADD");
        foreach (var field in schema.Fields)
        {
            field.AddSchemaArgs(args);
        }
        return Frame(context, AlterCommand, args);
    }

    /// <summary>
    /// Creates an index.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="index">The index name.</param>
    /// <param name="schema">The fields to index.</param>
    /// <param name="parameters">The index options: what to index, stopwords, and so on; the defaults when <see langword="null"/>.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <remarks><seealso href="https://redis.io/commands/ft.create"/></remarks>
    public static ValueTask CreateAsync(this RespSearch search, string index, Schema schema, FTCreateParams? parameters = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = CreateFrame(search.Context, index, parameters, schema);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken);
    }

    internal static RespRequestFrame CreateFrame(RespContext context, string index, FTCreateParams? parameters, Schema schema)
    {
        if (schema is null) throw new ArgumentNullException(nameof(schema));
        var args = new List<object> { index };
        parameters?.AddParams(args);
        args.Add("SCHEMA");
        foreach (var field in schema.Fields)
        {
            field.AddSchemaArgs(args);
        }
        return Frame(context, CreateCommand, args);
    }

    /// <summary>
    /// Deletes an index.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="index">The index.</param>
    /// <param name="deleteDocuments">Whether to delete the indexed documents too (<c>DD</c>).</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <remarks><seealso href="https://redis.io/commands/ft.dropindex"/></remarks>
    public static ValueTask DropIndexAsync(this RespSearch search, string index, bool deleteDocuments = false,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = DropIndexFrame(search.Context, index, deleteDocuments);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken);
    }

    internal static RespRequestFrame DropIndexFrame(RespContext context, string index, bool deleteDocuments)
        => context.Render($"{DropIndexCommand}{index}{DeleteDocumentsToken.When(deleteDocuments)}");

    // ---- FT.CONFIG: deprecated by the server in favour of CONFIG, so only the original surface sends it

    // node-local, as plain CONFIG is; GET is not meaningfully safer, since another node can be configured differently
    internal const CommandFlags ConfigCategory = CommandCategories.ServerAdmin | CommandCategories.ServerSpecific;

    internal static RespRequestFrame ConfigGetFrame(RespContext context, string option)
        => context.Render($"{ConfigCommand}{GetToken}{option}");

    internal static RespRequestFrame ConfigSetFrame(RespContext context, string option, string value)
        => context.Render($"{ConfigCommand}{SetToken}{option}{value}");

    // ---- FT.DICT*

    /// <summary>
    /// Adds terms to a dictionary.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="dictionary">The dictionary.</param>
    /// <param name="terms">The terms to add; at least one.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The number of terms added.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.dictadd"/></remarks>
    public static ValueTask<long> DictAddAsync(this RespSearch search, string dictionary, ReadOnlySpan<string> terms,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = DictFrame(search.Context, DictAddCommand, dictionary, terms);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteLastWins), RespHandlers.Int64, cancellationToken);
    }

    /// <summary>
    /// Removes terms from a dictionary.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="dictionary">The dictionary.</param>
    /// <param name="terms">The terms to remove; at least one.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The number of terms removed.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.dictdel"/></remarks>
    public static ValueTask<long> DictDelAsync(this RespSearch search, string dictionary, ReadOnlySpan<string> terms,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = DictFrame(search.Context, DictDelCommand, dictionary, terms);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteLastWins), RespHandlers.Int64, cancellationToken);
    }

    internal static RespRequestFrame DictAddFrame(RespContext context, string dictionary, ReadOnlySpan<string> terms)
        => DictFrame(context, DictAddCommand, dictionary, terms);

    internal static RespRequestFrame DictDelFrame(RespContext context, string dictionary, ReadOnlySpan<string> terms)
        => DictFrame(context, DictDelCommand, dictionary, terms);

    private static RespRequestFrame DictFrame(RespContext context, RespCommand command, string dictionary, ReadOnlySpan<string> terms)
    {
        if (terms.IsEmpty) throw new ArgumentOutOfRangeException(nameof(terms), "At least one term must be provided");
        var cmd = context.Compose($"{command}{dictionary}");
        try
        {
            foreach (var term in terms)
            {
                cmd.AppendFormatted(term);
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
    /// Returns the terms in a dictionary.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="dictionary">The dictionary.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The terms.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.dictdump"/></remarks>
    public static ValueTask<string[]> DictDumpAsync(this RespSearch search, string dictionary,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = DictDumpFrame(search.Context, dictionary);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), StringsHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame DictDumpFrame(RespContext context, string dictionary)
        => context.Render($"{DictDumpCommand}{dictionary}");

    // ---- FT.EXPLAIN, FT.EXPLAINCLI

    /// <summary>
    /// Returns the execution plan of a query.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="index">The index.</param>
    /// <param name="query">The query text.</param>
    /// <param name="dialect">The dialect; the group's default when <see langword="null"/>.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The plan, as text.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.explain"/></remarks>
    public static ValueTask<string> ExplainAsync(this RespSearch search, string index, string query, int? dialect = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ExplainFrame(search.Context, ExplainCommand, index, query, dialect ?? search.Dialect);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), RequiredStringHandler.Instance, cancellationToken);
    }

    /// <summary>
    /// Returns the execution plan of a query, a line at a time.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="index">The index.</param>
    /// <param name="query">The query text.</param>
    /// <param name="dialect">The dialect; the group's default when <see langword="null"/>.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The lines of the plan.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.explaincli"/></remarks>
    public static ValueTask<string[]> ExplainCliAsync(this RespSearch search, string index, string query, int? dialect = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ExplainFrame(search.Context, ExplainCliCommand, index, query, dialect ?? search.Dialect);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), StringsHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame ExplainFrame(RespContext context, string index, string query, int? dialect)
        => ExplainFrame(context, ExplainCommand, index, query, dialect);

    internal static RespRequestFrame ExplainCliFrame(RespContext context, string index, string query, int? dialect)
        => ExplainFrame(context, ExplainCliCommand, index, query, dialect);

    private static RespRequestFrame ExplainFrame(RespContext context, RespCommand command, string index, string query, int? dialect)
        => dialect is { } d
            ? context.Render($"{command}{index}{query}{DialectToken}{d}")
            : context.Render($"{command}{index}{query}");

    // ---- FT.INFO

    /// <summary>
    /// Returns information about an index.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="index">The index.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The index's definition and statistics.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.info"/></remarks>
    public static ValueTask<InfoResult> InfoAsync(this RespSearch search, string index,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = InfoFrame(search.Context, index);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly),
            ResultHandler<InfoResult>.Create(static result => new InfoResult(result)), cancellationToken);
    }

    internal static RespRequestFrame InfoFrame(RespContext context, RedisValue index)
        => context.Render($"{InfoCommand}{index}");

    // ---- FT.SEARCH, FT.HYBRID, FT.PROFILE

    /// <summary>
    /// Searches an index.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="index">The index.</param>
    /// <param name="query">The query; not changed by sending it.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The matching documents, and the total number of matches.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.search"/></remarks>
    public static ValueTask<SearchResult> SearchAsync(this RespSearch search, string index, Query query,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = SearchFrame(search.Context, index, query, search.Dialect);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly),
            new ResultHandler<Query, SearchResult>(query, static (result, query) => result.ToSearchResult(query)), cancellationToken);
    }

    internal static RespRequestFrame SearchFrame(RespContext context, string index, Query query, int? defaultDialect)
    {
        if (query is null) throw new ArgumentNullException(nameof(query));
        var args = new List<object> { index };
        query.SerializeRedisArgs(args, defaultDialect);
        return Frame(context, SearchCommand, args);
    }

    /// <summary>
    /// Runs a hybrid query, combining a text search with a vector similarity search.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="index">The index.</param>
    /// <param name="query">The query; it cannot be changed after it is first sent.</param>
    /// <param name="parameters">Values for the query's parameters.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The results.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.hybrid"/></remarks>
    public static ValueTask<HybridSearchResult> HybridSearchAsync(this RespSearch search, string index, HybridSearchQuery query,
        IReadOnlyDictionary<string, object>? parameters = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = HybridFrame(search.Context, index, query, parameters);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(HybridCategory(query)),
            new ResultHandler<string?, HybridSearchResult>(query.CombineScoreAlias, static (result, alias) => HybridSearchResult.Parse(result, alias)),
            cancellationToken);
    }

    internal static RespRequestFrame HybridFrame(RespContext context, string index, HybridSearchQuery query, IReadOnlyDictionary<string, object>? parameters)
    {
        if (query is null) throw new ArgumentNullException(nameof(query));
        query.Validate();
        return Frame(context, HybridCommand, query.GetArgs(index, parameters));
    }

    // a cursored hybrid search allocates a cursor, as a cursored aggregate does
    private static CommandFlags HybridCategory(HybridSearchQuery query)
        => query.IsWithCursor ? CommandCategories.Never : CommandCategories.ReadOnly;

    /// <summary>
    /// Runs a search and reports how the server executed it.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="index">The index.</param>
    /// <param name="query">The query; not changed by sending it.</param>
    /// <param name="limited">Whether to leave out the details of reader iterators that only repeat their children.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The search's results, and the profile.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.profile"/></remarks>
    public static ValueTask<(SearchResult Result, ProfilingInformation Profile)> ProfileSearchAsync(this RespSearch search,
        string index, Query query, bool limited = false,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ProfileSearchFrame(search.Context, index, query, limited, search.Dialect);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly),
            new ResultHandler<Query, (SearchResult, ProfilingInformation)>(query, static (result, query) =>
            {
                var pair = result.ParseProfileSearchResult(query);
                return (pair.Item1, pair.Item2);
            }), cancellationToken);
    }

    internal static RespRequestFrame ProfileSearchFrame(RespContext context, string index, Query query, bool limited, int? defaultDialect)
    {
        if (query is null) throw new ArgumentNullException(nameof(query));
        var args = ProfilePrefix(index, SearchArgs.SEARCH, limited);
        query.SerializeRedisArgs(args, defaultDialect);
        return Frame(context, ProfileCommand, args);
    }

    /// <summary>
    /// Runs an aggregation and reports how the server executed it.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="index">The index.</param>
    /// <param name="query">The aggregation; not changed by sending it.</param>
    /// <param name="limited">Whether to leave out the details of reader iterators that only repeat their children.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The aggregation's results, and the profile.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.profile"/></remarks>
    public static ValueTask<(AggregationResult Result, ProfilingInformation Profile)> ProfileAggregateAsync(this RespSearch search,
        string index, AggregationRequest query, bool limited = false,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ProfileAggregateFrame(search.Context, index, query, limited, search.Dialect);
        // profiling a cursored aggregate still allocates the cursor, so it carries the same category
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(AggregateCategory(query)),
            new ResultHandler<AggregationRequest, (AggregationResult, ProfilingInformation)>(query, static (result, query) =>
            {
                var pair = result.ParseProfileAggregateResult(query);
                return (pair.Item1, pair.Item2);
            }), cancellationToken);
    }

    internal static RespRequestFrame ProfileAggregateFrame(RespContext context, string index, AggregationRequest query, bool limited, int? defaultDialect)
    {
        if (query is null) throw new ArgumentNullException(nameof(query));
        var args = ProfilePrefix(index, SearchArgs.AGGREGATE, limited);
        query.AddArgsTo(args, defaultDialect);
        return Frame(context, ProfileCommand, args);
    }

    /// <summary>
    /// Runs a hybrid query and reports how the server executed it.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="index">The index.</param>
    /// <param name="query">The query; it cannot be changed after it is first sent.</param>
    /// <param name="parameters">Values for the query's parameters.</param>
    /// <param name="limited">Whether to leave out the details of reader iterators that only repeat their children.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The query's results, and the profile.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.profile"/></remarks>
    public static ValueTask<(HybridSearchResult Result, ProfilingInformation Profile)> ProfileHybridAsync(this RespSearch search,
        string index, HybridSearchQuery query, IReadOnlyDictionary<string, object>? parameters = null, bool limited = false,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = ProfileHybridFrame(search.Context, index, query, parameters, limited);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(HybridCategory(query)),
            new ResultHandler<string?, (HybridSearchResult, ProfilingInformation)>(query.CombineScoreAlias, static (result, alias) =>
            {
                var pair = result.ParseProfileHybridResult(alias);
                return (pair.Item1, pair.Item2);
            }), cancellationToken);
    }

    internal static RespRequestFrame ProfileHybridFrame(RespContext context, string index, HybridSearchQuery query,
        IReadOnlyDictionary<string, object>? parameters, bool limited)
    {
        if (query is null) throw new ArgumentNullException(nameof(query));
        query.Validate();
        return Frame(context, ProfileCommand, query.GetProfileArgs(index, parameters, limited));
    }

    private static List<object> ProfilePrefix(string index, string kind, bool limited)
        => limited
            ? [index, kind, SearchArgs.LIMITED, SearchArgs.QUERY]
            : [index, kind, SearchArgs.QUERY];

    // ---- FT.SPELLCHECK

    /// <summary>
    /// Suggests corrections for misspelled terms in a query.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="index">The index.</param>
    /// <param name="query">The query text.</param>
    /// <param name="parameters">Dictionaries to include or exclude, and the distance; not changed by sending them.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>For each misspelled term, its suggestions and their scores.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.spellcheck"/></remarks>
    public static ValueTask<Dictionary<string, Dictionary<string, double>>> SpellCheckAsync(this RespSearch search,
        string index, string query, FTSpellCheckParams? parameters = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = SpellCheckFrame(search.Context, index, query, parameters, search.Dialect);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly),
            ResultHandler<Dictionary<string, Dictionary<string, double>>>.Create(static result => result.ToFtSpellCheckResult()), cancellationToken);
    }

    internal static RespRequestFrame SpellCheckFrame(RespContext context, string index, string query, FTSpellCheckParams? parameters, int? defaultDialect)
    {
        var args = new List<object> { index, query };
        if (parameters is not null)
        {
            parameters.AddArgsTo(args, defaultDialect);
        }
        else if (defaultDialect is { } dialect)
        {
            args.Add(SearchArgs.DIALECT);
            args.Add(dialect);
        }
        return Frame(context, SpellCheckCommand, args);
    }

    // ---- FT.SUG*

    /// <summary>
    /// Adds a suggestion to an autocomplete dictionary.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="key">The dictionary.</param>
    /// <param name="suggestion">The suggestion.</param>
    /// <param name="score">Its weight.</param>
    /// <param name="increment">Whether to add <paramref name="score"/> to an existing suggestion's score, rather than replace it.</param>
    /// <param name="payload">Data to store with the suggestion.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The size of the dictionary afterwards.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.sugadd"/></remarks>
    public static ValueTask<long> SugAddAsync(this RespSearch search, RedisKey key, string suggestion, double score,
        bool increment = false, string? payload = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = SugAddFrame(search.Context, key, suggestion, score, increment, payload);
        // INCR adds to the existing score, so a replay inflates it; otherwise the score is just set
        return search.Context.SendAsync(ref frame,
            flags.WithRetryCategory(increment ? CommandCategories.WriteAccumulating : CommandCategories.WriteLastWins),
            RespHandlers.Int64, cancellationToken);
    }

    internal static RespRequestFrame SugAddFrame(RespContext context, RedisKey key, string suggestion, double score, bool increment, string? payload)
        => payload is null
            ? context.Render($"{SugAddCommand}{key}{suggestion}{score}{IncrToken.When(increment)}")
            : context.Render($"{SugAddCommand}{key}{suggestion}{score}{IncrToken.When(increment)}{PayloadToken}{payload}");

    /// <summary>
    /// Removes a suggestion from an autocomplete dictionary.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="key">The dictionary.</param>
    /// <param name="suggestion">The suggestion.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>Whether it was there.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.sugdel"/></remarks>
    public static ValueTask<bool> SugDelAsync(this RespSearch search, RedisKey key, string suggestion,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = SugDelFrame(search.Context, key, suggestion);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteLastWins), RespHandlers.Boolean, cancellationToken);
    }

    internal static RespRequestFrame SugDelFrame(RespContext context, RedisKey key, string suggestion)
        => context.Render($"{SugDelCommand}{key}{suggestion}");

    /// <summary>
    /// Returns the suggestions for a prefix.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="key">The dictionary.</param>
    /// <param name="prefix">The prefix to complete.</param>
    /// <param name="fuzzy">Whether to include suggestions within a Levenshtein distance of 1 of the prefix.</param>
    /// <param name="max">The most suggestions to return; the server's default (5) when <see langword="null"/>.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The suggestions, best first.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.sugget"/></remarks>
    public static ValueTask<string[]> SugGetAsync(this RespSearch search, RedisKey key, string prefix, bool fuzzy = false, int? max = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = SugGetFrame(search.Context, key, prefix, fuzzy, withScores: false, withPayloads: false, max);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), StringsHandler.Instance, cancellationToken);
    }

    /// <summary>
    /// Returns the suggestions for a prefix, with their scores.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="key">The dictionary.</param>
    /// <param name="prefix">The prefix to complete.</param>
    /// <param name="fuzzy">Whether to include suggestions within a Levenshtein distance of 1 of the prefix.</param>
    /// <param name="max">The most suggestions to return; the server's default (5) when <see langword="null"/>.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The suggestions and their scores, best first.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.sugget"/></remarks>
    public static ValueTask<(string Suggestion, double Score)[]> SugGetWithScoresAsync(this RespSearch search, RedisKey key, string prefix,
        bool fuzzy = false, int? max = null,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = SugGetFrame(search.Context, key, prefix, fuzzy, withScores: true, withPayloads: false, max);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), ScoredStringsHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame SugGetFrame(RespContext context, RedisKey key, string prefix, bool fuzzy, bool withScores, bool withPayloads, int? max)
        => max is { } n
            ? context.Render($"{SugGetCommand}{key}{prefix}{FuzzyToken.When(fuzzy)}{WithScoresToken.When(withScores)}{WithPayloadsToken.When(withPayloads)}{MaxToken}{n}")
            : context.Render($"{SugGetCommand}{key}{prefix}{FuzzyToken.When(fuzzy)}{WithScoresToken.When(withScores)}{WithPayloadsToken.When(withPayloads)}");

    /// <summary>
    /// Returns the size of an autocomplete dictionary.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="key">The dictionary.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The number of suggestions.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.suglen"/></remarks>
    public static ValueTask<long> SugLenAsync(this RespSearch search, RedisKey key,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = SugLenFrame(search.Context, key);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), RespHandlers.Int64, cancellationToken);
    }

    internal static RespRequestFrame SugLenFrame(RespContext context, RedisKey key)
        => context.Render($"{SugLenCommand}{key}");

    // ---- FT.SYN*, FT.TAGVALS

    /// <summary>
    /// Returns the synonym groups of an index.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="index">The index.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>For each term, the ids of the synonym groups it belongs to.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.syndump"/></remarks>
    public static ValueTask<Dictionary<string, string[]>> SynDumpAsync(this RespSearch search, string index,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = SynDumpFrame(search.Context, index);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly),
            ResultHandler<Dictionary<string, string[]>>.Create(static result =>
            {
                var reply = (RedisResult[])result!;
                var groups = new Dictionary<string, string[]>(reply.Length / 2);
                for (int i = 0; i + 1 < reply.Length; i += 2)
                {
                    groups.Add(reply[i].ToString(), Strings(reply[i + 1]));
                }
                return groups;
            }), cancellationToken);
    }

    internal static RespRequestFrame SynDumpFrame(RespContext context, string index)
        => context.Render($"{SynDumpCommand}{index}");

    /// <summary>
    /// Adds terms to a synonym group, creating it if it does not exist.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="index">The index.</param>
    /// <param name="groupId">The synonym group.</param>
    /// <param name="terms">The terms to add; at least one.</param>
    /// <param name="skipInitialScan">Whether to skip reindexing the documents that already exist.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <remarks><seealso href="https://redis.io/commands/ft.synupdate"/></remarks>
    public static ValueTask SynUpdateAsync(this RespSearch search, string index, string groupId, ReadOnlySpan<string> terms,
        bool skipInitialScan = false,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = SynUpdateFrame(search.Context, index, groupId, skipInitialScan, terms);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteLastWins), cancellationToken);
    }

    internal static RespRequestFrame SynUpdateFrame(RespContext context, string index, string groupId, bool skipInitialScan, ReadOnlySpan<string> terms)
    {
        if (terms.IsEmpty) throw new ArgumentOutOfRangeException(nameof(terms), "terms must have at least one element");
        var cmd = context.Compose($"{SynUpdateCommand}{index}{groupId}{SkipInitialScanToken.When(skipInitialScan)}");
        try
        {
            foreach (var term in terms)
            {
                cmd.AppendFormatted(term);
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
    /// Returns the distinct values of a tag field.
    /// </summary>
    /// <param name="search">The command group.</param>
    /// <param name="index">The index.</param>
    /// <param name="field">The tag field.</param>
    /// <param name="flags">The flags to use for this operation.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The values, lower-cased unless the field is case-sensitive.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.tagvals"/></remarks>
    public static ValueTask<string[]> TagValsAsync(this RespSearch search, string index, string field,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = TagValsFrame(search.Context, index, field);
        return search.Context.SendAsync(ref frame, flags.WithRetryCategory(CommandCategories.ReadOnly), StringsHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame TagValsFrame(RespContext context, string index, string field)
        => context.Render($"{TagValsCommand}{index}{field}");

    // ---- plumbing

    /// <summary>Sends <paramref name="frame"/>, reading the reply as a <see cref="RedisResult"/>: for the original surface, which returns that shape.</summary>
    internal static ValueTask<RedisResult> SendResultAsync(this RespContext context, ref RespRequestFrame frame, CommandFlags category)
        => context.SendAsync<RedisResult>(ref frame, CommandFlags.None.WithRetryCategory(category));

    /// <summary>
    /// A command whose arguments the request types built as a list. Each is written as
    /// <c>IDatabase.Execute</c> writes a boxed argument: a <see cref="RedisKey"/> as a key, anything else as a value
    /// it can parse, and an <see cref="InvalidCastException"/> otherwise.
    /// </summary>
    private static RespRequestFrame Frame(RespContext context, RespCommand command, ICollection<object> args)
    {
        var cmd = context.Compose($"{command}");
        try
        {
            foreach (var arg in args)
            {
                if (arg is RedisKey key)
                {
                    cmd.AppendFormatted(key);
                }
                else
                {
                    RedisValue value;
                    try
                    {
                        value = RedisValue.Unbox(arg);
                    }
                    catch (ArgumentException)
                    {
                        throw new InvalidCastException($"Unable to parse value: '{arg}'");
                    }
                    cmd.AppendFormatted(value);
                }
            }
        }
        catch
        {
            cmd.Dispose();
            throw;
        }
        return cmd.Complete();
    }

    private static string[] Strings(RedisResult result)
    {
        var items = (RedisResult[])result!;
        var strings = new string[items.Length];
        for (int i = 0; i < items.Length; i++)
        {
            strings[i] = items[i].ToString();
        }
        return strings;
    }

    /// <summary>Reads the reply as a <see cref="RedisResult"/>, and maps it to the result type with the request's state.</summary>
    /// <remarks>For the replies whose shape depends on the request, which the reply types already parse from a <see cref="RedisResult"/>.</remarks>
    private sealed class ResultHandler<TState, T>(TState state, Func<RedisResult, TState, T> map) : IRespHandler<T>
    {
        public T Parse(ref RespReader reader) => map(reader.ReadRedisResult(), state);
    }

    /// <inheritdoc cref="ResultHandler{TState, T}"/>
    private sealed class ResultHandler<T>(Func<RedisResult, T> map) : IRespHandler<T>
    {
        // the maps are static lambdas, so the compiler caches each delegate, and each call site its handler
        private static readonly Dictionary<Func<RedisResult, T>, ResultHandler<T>> Cache = [];

        internal static ResultHandler<T> Create(Func<RedisResult, T> map)
        {
            lock (Cache)
            {
                if (!Cache.TryGetValue(map, out var handler))
                {
                    Cache.Add(map, handler = new(map));
                }
                return handler;
            }
        }

        public T Parse(ref RespReader reader) => map(reader.ReadRedisResult());
    }

    /// <summary>An array of strings; an element that is not a string reads as its text.</summary>
    private sealed class StringsHandler : IRespHandler<string[]>
    {
        public static readonly StringsHandler Instance = new();

        public string[] Parse(ref RespReader reader) => Strings(reader.ReadRedisResult());
    }

    /// <summary>A string that must be there.</summary>
    private sealed class RequiredStringHandler : IRespHandler<string>
    {
        public static readonly RequiredStringHandler Instance = new();

        public string Parse(ref RespReader reader) => reader.ReadString() ?? "";
    }

    /// <summary>Alternating strings and scores.</summary>
    private sealed class ScoredStringsHandler : IRespHandler<(string, double)[]>
    {
        public static readonly ScoredStringsHandler Instance = new();

        public (string, double)[] Parse(ref RespReader reader)
        {
            var items = (RedisResult[])reader.ReadRedisResult()!;
            var result = new (string, double)[items.Length / 2];
            for (int i = 0; i < result.Length; i++)
            {
                result[i] = (items[2 * i].ToString(), (double)items[(2 * i) + 1]);
            }
            return result;
        }
    }
}
