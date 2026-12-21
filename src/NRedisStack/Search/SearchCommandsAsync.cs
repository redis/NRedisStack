using System.ComponentModel;
using NRedisStack.RedisStackCommands;
using NRedisStack.Search;
using NRedisStack.Search.Aggregation;
using NRedisStack.Search.DataTypes;
using StackExchange.Redis;
using StackExchange.Redis.Protocol;
using static NRedisStack.RedisStackCommands.LegacyResults;

namespace NRedisStack;

/// <summary>
/// The original search surface, served from the <see cref="RespSearch"/> group.
/// </summary>
/// <remarks>
/// Every method here is a thin proxy: <c>db.Search.XxxAsync(...)</c>, or the group's request read back with the
/// original parser where the old signature promised a <see cref="RedisResult"/> shape. New code should use the
/// group, whose <see cref="ValueTask"/> methods take a flags argument and a cancellation token, and which never
/// changes the query objects it is given.
/// </remarks>
public class SearchCommandsAsync : ISearchCommandsAsync
{
    private readonly IDatabaseAsync _db;
    private readonly RespSearch _group;
    protected int? defaultDialect;

    public SearchCommandsAsync(IDatabaseAsync db, int? defaultDialect = 2)
    {
        _db = db;
        _group = db.Search;
        SetDefaultDialect(defaultDialect);
    }

    private RespSearch Group
    {
        get
        {
            _db.SetLibraryInfoOnce();
            return _group.WithDefaultDialect(defaultDialect);
        }
    }

    // the frames the original-shape methods send are rendered on the group's context, so they get its command map
    private RespContext LegacyContext => Group.Context;

    // the original surface wrote its default into the caller's query, and that stays observable
    internal void SetDefaultDialectIfUnset(IDialectAwareParam? param)
    {
        if (param != null && param.Dialect == null && defaultDialect != null)
        {
            param.Dialect = defaultDialect;
        }
    }

    public void SetDefaultDialect(int? defaultDialect)
    {
        if (defaultDialect == 0)
        {
            throw new ArgumentOutOfRangeException("DIALECT=0 cannot be set.");
        }
        this.defaultDialect = defaultDialect;
    }

    private Task<RedisResult> SendResultAsync(RespRequestFrame frame, CommandFlags category)
        => _db.AsTask(LegacyContext.SendResultAsync(ref frame, category));

    internal static CommandFlags ProfileAggregateCategory(AggregationRequest query)
        => query.IsWithCursor() ? CommandCategories.Never : CommandCategories.ReadOnly;

    internal static Dictionary<string, List<string>> ToLists(Dictionary<string, string[]> groups)
        => groups.ToDictionary(pair => pair.Key, pair => pair.Value.ToList());

    /// <inheritdoc/>
    public async Task<RedisResult[]> _ListAsync()
        => (await SendResultAsync(SearchGroup.ListFrame(LegacyContext), CommandCategories.ReadOnly)).ToArray();

    /// <inheritdoc/>
    public Task<AggregationResult> AggregateAsync(string index, AggregationRequest query)
    {
        SetDefaultDialectIfUnset(query);
        return _db.AsTask(Group.AggregateAsync(index, query));
    }

    /// <inheritdoc/>
    public IAsyncEnumerable<Row> AggregateAsyncEnumerable(string index, AggregationRequest query)
    {
        _db.ThrowIfDeferred(nameof(AggregateAsyncEnumerable));
        SetDefaultDialectIfUnset(query);
        return Group.AggregateEnumerableAsync(index, query);
    }

    /// <inheritdoc/>
    public Task<bool> AliasAddAsync(string alias, string index)
        => _db.AsTask(TrueAsync(Group.AliasAddAsync(alias, index)));

    /// <inheritdoc/>
    public Task<bool> AliasDelAsync(string alias)
        => _db.AsTask(TrueAsync(Group.AliasDelAsync(alias)));

    /// <inheritdoc/>
    public Task<bool> AliasUpdateAsync(string alias, string index)
        => _db.AsTask(TrueAsync(Group.AliasUpdateAsync(alias, index)));

    /// <inheritdoc/>
    public async Task<RedisResult[]> AliasListAsync(string index)
        => (await SendResultAsync(SearchGroup.AliasListFrame(LegacyContext, index), CommandCategories.ReadOnly)).ToArray();

    /// <inheritdoc/>
    public Task<bool> AlterAsync(string index, Schema schema, bool skipInitialScan = false)
        => _db.AsTask(TrueAsync(Group.AlterAsync(index, schema, skipInitialScan)));

    /// <inheritdoc/>
    [Obsolete("Starting from Redis 8.0, use db.ConfigGetAsync instead")]
    public async Task<Dictionary<string, string>> ConfigGetAsync(string option)
        => (await SendResultAsync(SearchGroup.ConfigGetFrame(LegacyContext, option), SearchGroup.ConfigCategory)).ToConfigDictionary();

    /// <inheritdoc/>
    [Obsolete("Starting from Redis 8.0, use db.ConfigSetAsync instead")]
    public async Task<bool> ConfigSetAsync(string option, string value)
        => (await SendResultAsync(SearchGroup.ConfigSetFrame(LegacyContext, option, value), SearchGroup.ConfigCategory)).OKtoBoolean();

    /// <inheritdoc/>
    public Task<bool> CreateAsync(string indexName, FTCreateParams parameters, Schema schema)
        => _db.AsTask(TrueAsync(Group.CreateAsync(indexName, schema, parameters)));

    /// <inheritdoc/>
    public Task<bool> CreateAsync(string indexName, Schema schema)
        => _db.AsTask(TrueAsync(Group.CreateAsync(indexName, schema)));

    /// <inheritdoc/>
    [Obsolete("When possible, use CursorDelAsync(AggregationResult, int?) instead. This legacy API will not work correctly on CLUSTER environments, but will continue to work for single-node deployments.")]
    [Browsable(false), EditorBrowsable(EditorBrowsableState.Never)]
    public async Task<bool> CursorDelAsync(string indexName, long cursorId)
        => (await SendResultAsync(SearchGroup.CursorDelFrame(LegacyContext, indexName, cursorId), CommandCategories.Never)).OKtoBoolean();

    public Task<bool> CursorDelAsync(AggregationResult result)
        => _db.AsTask(TrueAsync(Group.CursorDelAsync(result)));

    /// <inheritdoc/>
    [Obsolete("When possible, use AggregateAsyncEnumerable or CursorReadAsync(AggregationResult, int?) instead. This legacy API will not work correctly on CLUSTER environments, but will continue to work for single-node deployments.")]
    [Browsable(false), EditorBrowsable(EditorBrowsableState.Never)]
    public async Task<AggregationResult> CursorReadAsync(string indexName, long cursorId, int? count = null)
    {
        var resp = (await SendResultAsync(SearchGroup.CursorReadFrame(LegacyContext, indexName, cursorId, count), CommandCategories.Never)).ToArray();
        return new(resp[0], (long)resp[1]);
    }

    public Task<AggregationResult> CursorReadAsync(AggregationResult result, int? count = null)
        => _db.AsTask(Group.CursorReadAsync(result, count));

    /// <inheritdoc/>
    public Task<long> DictAddAsync(string dict, params string[] terms)
        => _db.AsTask(Group.DictAddAsync(dict, terms));

    /// <inheritdoc/>
    public Task<long> DictDelAsync(string dict, params string[] terms)
        => _db.AsTask(Group.DictDelAsync(dict, terms));

    /// <inheritdoc/>
    public async Task<RedisResult[]> DictDumpAsync(string dict)
        => (await SendResultAsync(SearchGroup.DictDumpFrame(LegacyContext, dict), CommandCategories.ReadOnly)).ToArray();

    /// <inheritdoc/>
    public Task<bool> DropIndexAsync(string indexName, bool dd = false)
        => _db.AsTask(TrueAsync(Group.DropIndexAsync(indexName, dd)));

    /// <inheritdoc/>
    public Task<string> ExplainAsync(string indexName, string query, int? dialect = null)
        => _db.AsTask(Group.ExplainAsync(indexName, query, dialect));

    /// <inheritdoc/>
    public async Task<RedisResult[]> ExplainCliAsync(string indexName, string query, int? dialect = null)
        => (await SendResultAsync(SearchGroup.ExplainCliFrame(LegacyContext, indexName, query, dialect ?? defaultDialect), CommandCategories.ReadOnly)).ToArray();

    /// <inheritdoc/>
    public async Task<InfoResult> InfoAsync(RedisValue index)
        => new(await SendResultAsync(SearchGroup.InfoFrame(LegacyContext, index), CommandCategories.ReadOnly));

    /// <inheritdoc/>
    [Obsolete("Consider using ProfileOnSearchAsync with Redis CE 8.0 and later")]
    public async Task<Tuple<SearchResult, Dictionary<string, RedisResult>>> ProfileSearchAsync(string indexName, Query q, bool limited = false)
    {
        SetDefaultDialectIfUnset(q);
        return (await SendResultAsync(SearchGroup.ProfileSearchFrame(LegacyContext, indexName, q, limited, null), CommandCategories.ReadOnly))
            .ToProfileSearchResult(q);
    }

    // the ProfileOn* methods never applied the default dialect, so they still send only the query's own

    /// <inheritdoc/>
    public async Task<Tuple<SearchResult, ProfilingInformation>> ProfileOnSearchAsync(string indexName, Query q, bool limited = false)
        => (await SendResultAsync(SearchGroup.ProfileSearchFrame(LegacyContext, indexName, q, limited, null), CommandCategories.ReadOnly))
            .ParseProfileSearchResult(q);

    /// <inheritdoc/>
    [Obsolete("Consider using ProfileOnSearchAsync with Redis CE 8.0 and later")]
    public async Task<Tuple<AggregationResult, Dictionary<string, RedisResult>>> ProfileAggregateAsync(string indexName, AggregationRequest query, bool limited = false)
    {
        SetDefaultDialectIfUnset(query);
        return (await SendResultAsync(SearchGroup.ProfileAggregateFrame(LegacyContext, indexName, query, limited, null), ProfileAggregateCategory(query)))
            .ToProfileAggregateResult(query);
    }

    /// <inheritdoc/>
    public async Task<Tuple<AggregationResult, ProfilingInformation>> ProfileOnAggregateAsync(string indexName, AggregationRequest query, bool limited = false)
        => (await SendResultAsync(SearchGroup.ProfileAggregateFrame(LegacyContext, indexName, query, limited, null), ProfileAggregateCategory(query)))
            .ParseProfileAggregateResult(query);

    /// <inheritdoc/>
    public async Task<Tuple<HybridSearchResult, ProfilingInformation>> ProfileOnHybridAsync(string indexName, HybridSearchQuery query, IReadOnlyDictionary<string, object>? parameters = null, bool limited = false)
    {
        var (result, profile) = await _db.AsTask(Group.ProfileHybridAsync(indexName, query, parameters, limited)).ConfigureAwait(false);
        return Tuple.Create(result, profile);
    }

    /// <inheritdoc/>
    public Task<SearchResult> SearchAsync(string indexName, Query q)
    {
        SetDefaultDialectIfUnset(q);
        return _db.AsTask(Group.SearchAsync(indexName, q));
    }

    /// <inheritdoc/>
    public Task<Dictionary<string, Dictionary<string, double>>> SpellCheckAsync(string indexName, string query, FTSpellCheckParams? spellCheckParams = null)
    {
        SetDefaultDialectIfUnset(spellCheckParams);
        // with no parameters, the original sent no dialect at all
        var group = spellCheckParams is null ? Group.WithDefaultDialect(null) : Group;
        return _db.AsTask(group.SpellCheckAsync(indexName, query, spellCheckParams));
    }

    /// <inheritdoc/>
    public Task<long> SugAddAsync(string key, string str, double score, bool increment = false, string? payload = null)
        => _db.AsTask(Group.SugAddAsync(key, str, score, increment, payload));

    /// <inheritdoc/>
    public Task<bool> SugDelAsync(string key, string str)
        => _db.AsTask(Group.SugDelAsync(key, str));

    /// <inheritdoc/>
    public async Task<List<string>> SugGetAsync(string key, string prefix, bool fuzzy = false, bool withPayloads = false, int? max = null)
        => (await SendResultAsync(SearchGroup.SugGetFrame(LegacyContext, key, prefix, fuzzy, withScores: false, withPayloads, max), CommandCategories.ReadOnly)).ToStringList();

    /// <inheritdoc/>
    public async Task<List<Tuple<string, double>>> SugGetWithScoresAsync(string key, string prefix, bool fuzzy = false, bool withPayloads = false, int? max = null)
        => (await SendResultAsync(SearchGroup.SugGetFrame(LegacyContext, key, prefix, fuzzy, withScores: true, withPayloads, max), CommandCategories.ReadOnly)).ToStringDoubleTupleList();

    /// <inheritdoc/>
    public Task<long> SugLenAsync(string key)
        => _db.AsTask(Group.SugLenAsync(key));

    /// <inheritdoc/>
    public async Task<Dictionary<string, List<string>>> SynDumpAsync(string indexName)
        => ToLists(await _db.AsTask(Group.SynDumpAsync(indexName)).ConfigureAwait(false));

    /// <inheritdoc/>
    public Task<bool> SynUpdateAsync(string indexName, string synonymGroupId, bool skipInitialScan = false, params string[] terms)
        => _db.AsTask(TrueAsync(Group.SynUpdateAsync(indexName, synonymGroupId, terms, skipInitialScan)));

    /// <inheritdoc/>
    public async Task<RedisResult[]> TagValsAsync(string indexName, string fieldName)
        => (await SendResultAsync(SearchGroup.TagValsFrame(LegacyContext, indexName, fieldName), CommandCategories.ReadOnly)).ToArray();

    /// <inheritdoc/>
    public Task<HybridSearchResult> HybridSearchAsync(string indexName, HybridSearchQuery query, IReadOnlyDictionary<string, object>? parameters = null)
        => _db.AsTask(Group.HybridSearchAsync(indexName, query, parameters));
}
