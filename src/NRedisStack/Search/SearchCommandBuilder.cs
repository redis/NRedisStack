using NRedisStack.RedisStackCommands;
using NRedisStack.Search;
using StackExchange.Redis;
using StackExchange.Redis.Protocol;
using static NRedisStack.SearchGroup;

namespace NRedisStack;

/// <summary>
/// The search commands as <see cref="SerializedCommand"/> values.
/// </summary>
/// <remarks>
/// Superseded by the <c>db.Search</c> command group. Each builder renders the group's own request and reads it
/// back (see <see cref="LegacyCommand"/>), so what it describes is exactly what the group sends. Like the original
/// builders, these send only the dialect a request chooses itself; and unlike them, they never add it to the request.
/// </remarks>
[Obsolete("The command builders are superseded by the command groups (db.Search); they will be removed in a future version.")]
public static class SearchCommandBuilder
{
    private static SerializedCommand From(CommandFlags category, RespRequestFrame frame) => LegacyCommand.From(category, ref frame);

    public static SerializedCommand _List() => From(CommandCategories.ReadOnly, ListFrame(LegacyCommand.Context));

    public static SerializedCommand Aggregate(string index, AggregationRequest query)
        => From(AggregateCategory(query), AggregateFrame(LegacyCommand.Context, index, query, null));

    /// <summary>
    /// A plain aggregate is a pure read, but WITHCURSOR allocates cursor state on the serving node, so
    /// every replay leaks another cursor; see <see cref="SearchGroup.AggregateAsync"/>.
    /// </summary>
    private static CommandFlags AggregateCategory(AggregationRequest query)
        => query.IsWithCursor() ? CommandCategories.Never : CommandCategories.ReadOnly;

    public static SerializedCommand AliasAdd(string alias, string index)
        => From(CommandCategories.WriteAccumulating, AliasAddFrame(LegacyCommand.Context, alias, index));

    public static SerializedCommand AliasDel(string alias)
        => From(CommandCategories.WriteAccumulating, AliasDelFrame(LegacyCommand.Context, alias));

    public static SerializedCommand AliasUpdate(string alias, string index)
        => From(CommandCategories.WriteLastWins, AliasUpdateFrame(LegacyCommand.Context, alias, index));

    public static SerializedCommand AliasList(string index)
        => From(CommandCategories.ReadOnly, AliasListFrame(LegacyCommand.Context, index));

    public static SerializedCommand Alter(string index, Schema schema, bool skipInitialScan = false)
        => From(CommandCategories.WriteAccumulating, AlterFrame(LegacyCommand.Context, index, schema, skipInitialScan));

    [Obsolete("Starting from Redis 8.0, use db.ConfigGet instead")]
    public static SerializedCommand ConfigGet(string option)
        => From(ConfigCategory, ConfigGetFrame(LegacyCommand.Context, option));

    [Obsolete("Starting from Redis 8.0, use db.ConfigSet instead")]
    public static SerializedCommand ConfigSet(string option, string value)
        => From(ConfigCategory, ConfigSetFrame(LegacyCommand.Context, option, value));

    public static SerializedCommand Create(string indexName, FTCreateParams parameters, Schema schema)
        => From(CommandCategories.WriteAccumulating, CreateFrame(LegacyCommand.Context, indexName, parameters, schema));

    // never retried: a replayed delete after a lost reply reports "Cursor does not exist" for cleanup that worked
    public static SerializedCommand CursorDel(string indexName, long cursorId)
        => From(CommandCategories.Never, CursorDelFrame(LegacyCommand.Context, indexName, cursorId));

    // never retried: reading advances the cursor, so a replay skips a page
    public static SerializedCommand CursorRead(string indexName, long cursorId, int? count = null)
        => From(CommandCategories.Never, CursorReadFrame(LegacyCommand.Context, indexName, cursorId, count));

    public static SerializedCommand DictAdd(string dict, params string[] terms)
        => From(CommandCategories.WriteLastWins, DictAddFrame(LegacyCommand.Context, dict, terms));

    public static SerializedCommand DictDel(string dict, params string[] terms)
        => From(CommandCategories.WriteLastWins, DictDelFrame(LegacyCommand.Context, dict, terms));

    public static SerializedCommand DictDump(string dict)
        => From(CommandCategories.ReadOnly, DictDumpFrame(LegacyCommand.Context, dict));

    public static SerializedCommand DropIndex(string indexName, bool dd = false)
        => From(CommandCategories.WriteAccumulating, DropIndexFrame(LegacyCommand.Context, indexName, dd));

    public static SerializedCommand Explain(string indexName, string query, int? dialect)
        => From(CommandCategories.ReadOnly, ExplainFrame(LegacyCommand.Context, indexName, query, dialect));

    public static SerializedCommand ExplainCli(string indexName, string query, int? dialect)
        => From(CommandCategories.ReadOnly, ExplainCliFrame(LegacyCommand.Context, indexName, query, dialect));

    public static SerializedCommand Info(RedisValue index)
        => From(CommandCategories.ReadOnly, InfoFrame(LegacyCommand.Context, index));

    public static SerializedCommand Search(string indexName, Query q)
        => From(CommandCategories.ReadOnly, SearchFrame(LegacyCommand.Context, indexName, q, null));

    public static SerializedCommand ProfileSearch(string IndexName, Query q, bool limited = false)
        => From(CommandCategories.ReadOnly, ProfileSearchFrame(LegacyCommand.Context, IndexName, q, limited, null));

    // profiling a cursored aggregate still allocates the cursor, so it carries the same category
    public static SerializedCommand ProfileAggregate(string IndexName, AggregationRequest query, bool limited = false)
        => From(AggregateCategory(query), ProfileAggregateFrame(LegacyCommand.Context, IndexName, query, limited, null));

    /// <summary>
    /// Builds an <c>FT.PROFILE &lt;index&gt; HYBRID [LIMITED] QUERY ...</c> command.
    /// </summary>
    /// <seealso href="https://redis.io/docs/latest/commands/ft.profile/"/>
    public static SerializedCommand ProfileHybrid(string indexName, HybridSearchQuery query, IReadOnlyDictionary<string, object>? parameters = null, bool limited = false)
    {
        if (query is null) throw new ArgumentNullException(nameof(query));
        // profiling a cursored hybrid search still allocates the cursor, so it carries the same category
        return From(query.IsWithCursor ? CommandCategories.Never : CommandCategories.ReadOnly,
            ProfileHybridFrame(LegacyCommand.Context, indexName, query, parameters, limited));
    }

    public static SerializedCommand SpellCheck(string indexName, string query, FTSpellCheckParams? spellCheckParams = null)
        => From(CommandCategories.ReadOnly, SpellCheckFrame(LegacyCommand.Context, indexName, query, spellCheckParams, null));

    // INCR adds to the existing score, so a replay inflates it; otherwise the score is just set
    public static SerializedCommand SugAdd(string key, string str, double score, bool increment = false, string? payload = null)
        => From(increment ? CommandCategories.WriteAccumulating : CommandCategories.WriteLastWins,
            SugAddFrame(LegacyCommand.Context, key, str, score, increment, payload));

    public static SerializedCommand SugDel(string key, string str)
        => From(CommandCategories.WriteLastWins, SugDelFrame(LegacyCommand.Context, key, str));

    public static SerializedCommand SugGet(string key, string prefix, bool fuzzy = false, bool withScores = false, bool withPayloads = false, int? max = null)
        => From(CommandCategories.ReadOnly, SugGetFrame(LegacyCommand.Context, key, prefix, fuzzy, withScores, withPayloads, max));

    public static SerializedCommand SugLen(string key)
        => From(CommandCategories.ReadOnly, SugLenFrame(LegacyCommand.Context, key));

    public static SerializedCommand SynDump(string indexName)
        => From(CommandCategories.ReadOnly, SynDumpFrame(LegacyCommand.Context, indexName));

    public static SerializedCommand SynUpdate(string indexName, string synonymGroupId, bool skipInitialScan = false, params string[] terms)
        => From(CommandCategories.WriteLastWins, SynUpdateFrame(LegacyCommand.Context, indexName, synonymGroupId, skipInitialScan, terms));

    public static SerializedCommand TagVals(string indexName, string fieldName)
        => From(CommandCategories.ReadOnly, TagValsFrame(LegacyCommand.Context, indexName, fieldName));
}
