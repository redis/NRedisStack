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
/// The original synchronous search surface, served from the <see cref="RespSearch"/> group.
/// </summary>
/// <remarks>
/// These methods send through a <b>blocking</b> context (<c>db.Context.Blocking()</c>), so every
/// <see cref="ValueTask"/> comes back already completed and reading it is not a wait.
/// </remarks>
public class SearchCommands : SearchCommandsAsync, ISearchCommands
{
    private readonly IDatabase _db;
    private readonly RespSearch _blocking;

    public SearchCommands(IDatabase db, int? defaultDialect = 2) : base(db, defaultDialect)
    {
        _db = db;
        _blocking = db.Context.Blocking().Search;
    }

    private RespSearch Group
    {
        get
        {
            _db.SetLibraryInfoOnce();
            return _blocking.WithDefaultDialect(defaultDialect);
        }
    }

    private RespContext LegacyContext => Group.Context;

    private RedisResult SendResult(RespRequestFrame frame, CommandFlags category)
        => Result(LegacyContext.SendResultAsync(ref frame, category));

    /// <inheritdoc/>
    public RedisResult[] _List()
        => SendResult(SearchGroup.ListFrame(LegacyContext), CommandCategories.ReadOnly).ToArray();

    /// <inheritdoc/>
    public AggregationResult Aggregate(string index, AggregationRequest query)
    {
        SetDefaultDialectIfUnset(query);
        return Result(Group.AggregateAsync(index, query));
    }

    public IEnumerable<Row> AggregateEnumerable(string index, AggregationRequest query)
    {
        if (!query.IsWithCursor()) query.Cursor();

        var result = Aggregate(index, query);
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
                result = CursorRead(result, query.Count);
            }
        }
        finally
        {
            if (result.CursorId != 0)
            {
                CursorDel(result);
            }
        }
    }

    /// <inheritdoc/>
    public bool AliasAdd(string alias, string index) => True(Group.AliasAddAsync(alias, index));

    /// <inheritdoc/>
    public bool AliasDel(string alias) => True(Group.AliasDelAsync(alias));

    /// <inheritdoc/>
    public bool AliasUpdate(string alias, string index) => True(Group.AliasUpdateAsync(alias, index));

    /// <inheritdoc/>
    public RedisResult[] AliasList(string index)
        => SendResult(SearchGroup.AliasListFrame(LegacyContext, index), CommandCategories.ReadOnly).ToArray();

    /// <inheritdoc/>
    public bool Alter(string index, Schema schema, bool skipInitialScan = false)
        => True(Group.AlterAsync(index, schema, skipInitialScan));

    /// <inheritdoc/>
    [Obsolete("Starting from Redis 8.0, use db.ConfigGet instead")]
    public Dictionary<string, string> ConfigGet(string option)
        => SendResult(SearchGroup.ConfigGetFrame(LegacyContext, option), SearchGroup.ConfigCategory).ToConfigDictionary();

    /// <inheritdoc/>
    [Obsolete("Starting from Redis 8.0, use db.ConfigSet instead")]
    public bool ConfigSet(string option, string value)
        => SendResult(SearchGroup.ConfigSetFrame(LegacyContext, option, value), SearchGroup.ConfigCategory).OKtoBoolean();

    /// <inheritdoc/>
    public bool Create(string indexName, FTCreateParams parameters, Schema schema)
        => True(Group.CreateAsync(indexName, schema, parameters));

    /// <inheritdoc/>
    public bool Create(string indexName, Schema schema)
        => True(Group.CreateAsync(indexName, schema));

    /// <inheritdoc/>
    [Obsolete("When possible, use CursorDel(AggregationResult) instead. This legacy API will not work correctly on CLUSTER environments, but will continue to work for single-node deployments.")]
    [Browsable(false), EditorBrowsable(EditorBrowsableState.Never)]
    public bool CursorDel(string indexName, long cursorId)
        => SendResult(SearchGroup.CursorDelFrame(LegacyContext, indexName, cursorId), CommandCategories.Never).OKtoBoolean();

    public bool CursorDel(AggregationResult result) => True(Group.CursorDelAsync(result));

    /// <inheritdoc/>
    [Obsolete("When possible, use CusorReadEnumerable or CursorRead(AggregationResult, int?) instead. This legacy API will not work correctly on CLUSTER environments, but will continue to work for single-node deployments.")]
    [Browsable(false), EditorBrowsable(EditorBrowsableState.Never)]
    public AggregationResult CursorRead(string indexName, long cursorId, int? count = null)
    {
        var resp = SendResult(SearchGroup.CursorReadFrame(LegacyContext, indexName, cursorId, count), CommandCategories.Never).ToArray();
        return new(resp[0], (long)resp[1]);
    }

    public AggregationResult CursorRead(AggregationResult result, int? count = null)
        => Result(Group.CursorReadAsync(result, count));

    /// <inheritdoc/>
    public long DictAdd(string dict, params string[] terms) => Result(Group.DictAddAsync(dict, terms));

    /// <inheritdoc/>
    public long DictDel(string dict, params string[] terms) => Result(Group.DictDelAsync(dict, terms));

    /// <inheritdoc/>
    public RedisResult[] DictDump(string dict)
        => SendResult(SearchGroup.DictDumpFrame(LegacyContext, dict), CommandCategories.ReadOnly).ToArray();

    /// <inheritdoc/>
    public bool DropIndex(string indexName, bool dd = false) => True(Group.DropIndexAsync(indexName, dd));

    /// <inheritdoc/>
    public string Explain(string indexName, string query, int? dialect = null)
        => Result(Group.ExplainAsync(indexName, query, dialect));

    /// <inheritdoc/>
    public RedisResult[] ExplainCli(string indexName, string query, int? dialect = null)
        => SendResult(SearchGroup.ExplainCliFrame(LegacyContext, indexName, query, dialect ?? defaultDialect), CommandCategories.ReadOnly).ToArray();

    /// <inheritdoc/>
    public InfoResult Info(RedisValue index)
        => new(SendResult(SearchGroup.InfoFrame(LegacyContext, index), CommandCategories.ReadOnly));

    /// <inheritdoc/>
    [Obsolete("Consider using ProfileOnSearch with Redis CE 8.0 and later")]
    public Tuple<SearchResult, Dictionary<string, RedisResult>> ProfileSearch(string indexName, Query q, bool limited = false)
    {
        SetDefaultDialectIfUnset(q);
        return SendResult(SearchGroup.ProfileSearchFrame(LegacyContext, indexName, q, limited, null), CommandCategories.ReadOnly)
            .ToProfileSearchResult(q);
    }

    // the ProfileOn* methods never applied the default dialect, so they still send only the query's own

    /// <inheritdoc/>
    public Tuple<SearchResult, ProfilingInformation> ProfileOnSearch(string indexName, Query q, bool limited = false)
        => SendResult(SearchGroup.ProfileSearchFrame(LegacyContext, indexName, q, limited, null), CommandCategories.ReadOnly)
            .ParseProfileSearchResult(q);

    /// <inheritdoc/>
    [Obsolete("Consider using ProfileOnAggregate with Redis CE 8.0 and later")]
    public Tuple<AggregationResult, Dictionary<string, RedisResult>> ProfileAggregate(string indexName, AggregationRequest query, bool limited = false)
    {
        SetDefaultDialectIfUnset(query);
        return SendResult(SearchGroup.ProfileAggregateFrame(LegacyContext, indexName, query, limited, null), ProfileAggregateCategory(query))
            .ToProfileAggregateResult(query);
    }

    /// <inheritdoc/>
    public Tuple<AggregationResult, ProfilingInformation> ProfileOnAggregate(string indexName, AggregationRequest query, bool limited = false)
        => SendResult(SearchGroup.ProfileAggregateFrame(LegacyContext, indexName, query, limited, null), ProfileAggregateCategory(query))
            .ParseProfileAggregateResult(query);

    /// <inheritdoc/>
    public Tuple<HybridSearchResult, ProfilingInformation> ProfileOnHybrid(string indexName, HybridSearchQuery query, IReadOnlyDictionary<string, object>? parameters = null, bool limited = false)
    {
        var (result, profile) = Result(Group.ProfileHybridAsync(indexName, query, parameters, limited));
        return Tuple.Create(result, profile);
    }

    /// <inheritdoc/>
    public SearchResult Search(string indexName, Query q)
    {
        SetDefaultDialectIfUnset(q);
        return Result(Group.SearchAsync(indexName, q));
    }

    /// <inheritdoc/>
    public Dictionary<string, Dictionary<string, double>> SpellCheck(string indexName, string query, FTSpellCheckParams? spellCheckParams = null)
    {
        SetDefaultDialectIfUnset(spellCheckParams);
        // with no parameters, the original sent no dialect at all
        var group = spellCheckParams is null ? Group.WithDefaultDialect(null) : Group;
        return Result(group.SpellCheckAsync(indexName, query, spellCheckParams));
    }

    /// <inheritdoc/>
    public long SugAdd(string key, string str, double score, bool increment = false, string? payload = null)
        => Result(Group.SugAddAsync(key, str, score, increment, payload));

    /// <inheritdoc/>
    public bool SugDel(string key, string str) => Result(Group.SugDelAsync(key, str));

    /// <inheritdoc/>
    public List<string> SugGet(string key, string prefix, bool fuzzy = false, bool withPayloads = false, int? max = null)
        => SendResult(SearchGroup.SugGetFrame(LegacyContext, key, prefix, fuzzy, withScores: false, withPayloads, max), CommandCategories.ReadOnly).ToStringList();

    /// <inheritdoc/>
    public List<Tuple<string, double>> SugGetWithScores(string key, string prefix, bool fuzzy = false, bool withPayloads = false, int? max = null)
        => SendResult(SearchGroup.SugGetFrame(LegacyContext, key, prefix, fuzzy, withScores: true, withPayloads, max), CommandCategories.ReadOnly).ToStringDoubleTupleList();

    /// <inheritdoc/>
    public long SugLen(string key) => Result(Group.SugLenAsync(key));

    /// <inheritdoc/>
    public Dictionary<string, List<string>> SynDump(string indexName) => ToLists(Result(Group.SynDumpAsync(indexName)));

    /// <inheritdoc/>
    public bool SynUpdate(string indexName, string synonymGroupId, bool skipInitialScan = false, params string[] terms)
        => True(Group.SynUpdateAsync(indexName, synonymGroupId, terms, skipInitialScan));

    /// <inheritdoc/>
    public RedisResult[] TagVals(string indexName, string fieldName)
        => SendResult(SearchGroup.TagValsFrame(LegacyContext, indexName, fieldName), CommandCategories.ReadOnly).ToArray();

    /// <inheritdoc/>
    public HybridSearchResult HybridSearch(string indexName, HybridSearchQuery query, IReadOnlyDictionary<string, object>? parameters = null)
        => Result(Group.HybridSearchAsync(indexName, query, parameters));
}
