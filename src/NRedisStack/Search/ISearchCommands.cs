using System.ComponentModel;
using System.Diagnostics.CodeAnalysis;
using NRedisStack.Search;
using NRedisStack.Search.Aggregation;
using NRedisStack.Search.DataTypes;
using StackExchange.Redis;

namespace NRedisStack;

public interface ISearchCommands
{

    /// <summary>
    /// Returns a list of all existing indexes.
    /// </summary>
    /// <returns>Array with index names.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft._list"/></remarks>
    RedisResult[] _List();

    /// <summary>
    /// Run a search query on an index, and perform aggregate transformations on the results.
    /// </summary>
    /// <param name="index">The index name.</param>
    /// <param name="query">The query.</param>
    /// <returns>An <see langword="AggregationResult"/> object</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.aggregate"/></remarks>
    AggregationResult Aggregate(string index, AggregationRequest query);

    /// <summary>
    /// Run a search query on an index, and perform aggregate transformations on the results.
    /// </summary>
    /// <param name="index">The index name.</param>
    /// <param name="query">The query.</param>
    /// <returns>A sequence of <see langword="Row"/> values.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.aggregate"/></remarks>
    IEnumerable<Row> AggregateEnumerable(string index, AggregationRequest query);

    /// <summary>
    /// Add an alias to an index.
    /// </summary>
    /// <param name="alias">Alias to be added to an index.</param>
    /// <param name="index">The index name.</param>
    /// <returns><see langword="true"/> if executed correctly, error otherwise</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.aliasadd"/></remarks>
    bool AliasAdd(string alias, string index);

    /// <summary>
    /// Remove an alias to an index.
    /// </summary>
    /// <param name="alias">Alias to be removed.</param>
    /// <returns><see langword="true"/> if executed correctly, error otherwise</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.aliasdel"/></remarks>
    bool AliasDel(string alias);

    /// <summary>
    /// Add an alias to an index. If the alias is already associated with another index,
    /// FT.ALIASUPDATE removes the alias association with the previous index.
    /// </summary>
    /// <param name="alias">Alias to be removed.</param>
    /// <param name="index">The index name.</param>
    /// <returns><see langword="true"/> if executed correctly, error otherwise</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.aliasdel"/></remarks>
    bool AliasUpdate(string alias, string index);

    /// <summary>
    /// List all aliases associated with the given index.
    /// </summary>
    /// <param name="index">The index name. The index must be created using FT.CREATE; an alias name is not accepted.</param>
    /// <returns>Array with the alias names associated with the index (unordered; empty when the index has no aliases).</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.aliaslist"/></remarks>
    RedisResult[] AliasList(string index);

    /// <summary>
    /// Add a new attribute to the index
    /// </summary>
    /// <param name="index">The index name.</param>
    /// <param name="skipInitialScan">If set, does not scan and index.</param>
    /// <param name="schema">the schema.</param>
    /// <returns><see langword="true"/> if executed correctly, error otherwise</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.alter"/></remarks>
    bool Alter(string index, Schema schema, bool skipInitialScan = false);

    /// <summary>
    /// Retrieve configuration options.
    /// </summary>
    /// <param name="option">is name of the configuration option, or '*' for all.</param>
    /// <returns>An array reply of the configuration name and value.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.config-get"/></remarks>
    [Obsolete("Starting from Redis 8.0, use db.ConfigGet instead")]
    Dictionary<string, string> ConfigGet(string option);

    /// <summary>
    /// Describe configuration options.
    /// </summary>
    /// <param name="option">is name of the configuration option, or '*' for all.</param>
    /// <param name="value">is value of the configuration option.</param>
    /// <returns><see langword="true"/> if executed correctly, error otherwise.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.config-set"/></remarks>
    [Obsolete("Starting from Redis 8.0, use db.ConfigSet instead")]
    bool ConfigSet(string option, string value);

    /// <summary>
    /// Create an index with the given specification.
    /// </summary>
    /// <param name="indexName">The index name.</param>
    /// <param name="parameters">Command's parameters.</param>
    /// <param name="schema">The index schema.</param>
    /// <returns><see langword="true"/> if executed correctly, error otherwise</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.create"/></remarks>
    bool Create(string indexName, FTCreateParams parameters, Schema schema);

    /// <summary>
    /// Delete a cursor from the index.
    /// </summary>
    /// <param name="indexName">The index name.</param>
    /// <param name="cursorId">The cursor's ID.</param>
    /// <returns><see langword="true"/> if it has been deleted, <see langword="false"/> if it did not exist.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.cursor-del/"/></remarks>
    [Obsolete("When possible, use CursorDel(AggregationResult) instead. This legacy API will not work correctly on CLUSTER environments, but will continue to work for single-node deployments.")]
    [Browsable(false), EditorBrowsable(EditorBrowsableState.Never)]
    bool CursorDel(string indexName, long cursorId);

    /// <summary>
    /// Delete a cursor from the index.
    /// </summary>
    /// <param name="result">The result of a previous call to Aggregate or CursorRead.</param>
    /// <returns><see langword="true"/> if it has been deleted, <see langword="false"/> if it did not exist.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.cursor-del/"/></remarks>
    bool CursorDel(AggregationResult result);

    /// <summary>
    /// Read next results from an existing cursor.
    /// </summary>
    /// <param name="indexName">The index name.</param>
    /// <param name="cursorId">The cursor's ID.</param>
    /// <param name="count">Limit the amount of returned results.</param>
    /// <returns>A AggregationResult object with the results</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.cursor-read/"/></remarks>
    [Obsolete("When possible, use AggregateEnumerable or CursorRead(AggregationResult, int?) instead. This legacy API will not work correctly on CLUSTER environments, but will continue to work for single-node deployments.")]
    [Browsable(false), EditorBrowsable(EditorBrowsableState.Never)]
    AggregationResult CursorRead(string indexName, long cursorId, int? count = null);

    /// <summary>
    /// Read next results from an existing cursor.
    /// </summary>
    /// <param name="result">The result of a previous call to Aggregate or CursorRead.</param>
    /// <param name="count">Limit the amount of returned results.</param>
    /// <returns>A AggregationResult object with the results</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.cursor-read/"/></remarks>
    public AggregationResult CursorRead(AggregationResult result, int? count = null);

    /// <summary>
    /// Add terms to a dictionary.
    /// </summary>
    /// <param name="dict">The dictionary name</param>
    /// <param name="terms">Terms to add to the dictionary..</param>
    /// <returns>The number of new terms that were added.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.dictadd/"/></remarks>
    long DictAdd(string dict, params string[] terms);

    /// <summary>
    /// Delete terms from a dictionary.
    /// </summary>
    /// <param name="dict">The dictionary name</param>
    /// <param name="terms">Terms to delete to the dictionary..</param>
    /// <returns>The number of new terms that were deleted.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.dictdel/"/></remarks>
    long DictDel(string dict, params string[] terms);

    /// <summary>
    /// Dump all terms in the given dictionary.
    /// </summary>
    /// <param name="dict">The dictionary name</param>
    /// <returns>An array, where each element is term.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.dictdump/"/></remarks>
    RedisResult[] DictDump(string dict);

    /// <summary>
    /// Delete an index.
    /// </summary>
    /// <param name="indexName">The index name</param>
    /// <param name="dd">If set, deletes the actual document hashes.</param>
    /// <returns><see langword="true"/> if executed correctly, error otherwise</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.dropindex/"/></remarks>
    bool DropIndex(string indexName, bool dd = false);

    /// <summary>
    /// Return the execution plan for a complex query
    /// </summary>
    /// <param name="indexName">The index name</param>
    /// <param name="query">The query to explain</param>
    /// <param name="dialect">Dialect version under which to execute the query</param>
    /// <returns>String that representing the execution plan</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.explain/"/></remarks>
    string Explain(string indexName, string query, int? dialect = null);

    /// <summary>
    /// Return the execution plan for a complex query
    /// </summary>
    /// <param name="indexName">The index name</param>
    /// <param name="query">The query to explain</param>
    /// <param name="dialect">Dialect version under which to execute the query</param>
    /// <returns>An array reply with a string representing the execution plan</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.explaincli/"/></remarks>
    RedisResult[] ExplainCli(string indexName, string query, int? dialect = null);

    /// <summary>
    /// Return information and statistics on the index.
    /// </summary>
    /// <param name="index">The name of the index.</param>
    /// <returns>Dictionary of key and value with information about the index</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.info"/></remarks>
    InfoResult Info(RedisValue index);

    /// <summary>
    /// Apply FT.SEARCH command to collect performance details.
    /// </summary>
    /// <param name="indexName">The index name, created using FT.CREATE.</param>
    /// <param name="q">The query string.</param>
    /// <param name="limited">Removes details of reader iterator.</param>
    /// <returns></returns>
    [Obsolete("Consider using ProfileOnSearch with Redis CE 8.0 and later")]
    Tuple<SearchResult, Dictionary<string, RedisResult>> ProfileSearch(string indexName, Query q, bool limited = false);

    /// <summary>
    /// Apply FT.SEARCH command to collect performance details.
    /// </summary>
    /// <param name="indexName">The index name, created using FT.CREATE.</param>
    /// <param name="q">The query string.</param>
    /// <param name="limited">Removes details of reader iterator.</param>
    /// <returns></returns>
    Tuple<SearchResult, ProfilingInformation> ProfileOnSearch(string indexName, Query q, bool limited = false);

    /// <summary>
    /// Apply FT.AGGREGATE command to collect performance details.
    /// </summary>
    /// <param name="indexName">The index name, created using FT.CREATE.</param>
    /// <param name="query">The query string.</param>
    /// <param name="limited">Removes details of reader iterator.</param>
    /// <returns></returns>
    [Obsolete("Consider using ProfileOnAggregate with Redis CE 8.0 and later")]
    Tuple<AggregationResult, Dictionary<string, RedisResult>> ProfileAggregate(string indexName, AggregationRequest query, bool limited = false);

    /// <summary>
    /// Apply FT.AGGREGATE command to collect performance details.
    /// </summary>
    /// <param name="indexName">The index name, created using FT.CREATE.</param>
    /// <param name="query">The query string.</param>
    /// <param name="limited">Removes details of reader iterator.</param>
    /// <returns></returns>
    Tuple<AggregationResult, ProfilingInformation> ProfileOnAggregate(string indexName, AggregationRequest query, bool limited = false);

    /// <summary>
    /// Apply <c>FT.PROFILE</c> to a hybrid search query (<c>FT.HYBRID</c>) to collect performance details.
    /// </summary>
    /// <param name="indexName">The index name, created using <c>FT.CREATE</c>.</param>
    /// <param name="query">The hybrid search query to profile.</param>
    /// <param name="parameters">Optional query parameters.</param>
    /// <param name="limited">Removes details of reader iterators.</param>
    /// <returns>The hybrid search result and profiling information.</returns>
    /// <remarks><seealso href="https://redis.io/docs/latest/commands/ft.profile/"/></remarks>
    Tuple<HybridSearchResult, ProfilingInformation> ProfileOnHybrid(string indexName, HybridSearchQuery query, IReadOnlyDictionary<string, object>? parameters = null, bool limited = false);

    /// <summary>
    /// Search the index
    /// </summary>
    /// <param name="indexName">The index name</param>
    /// <param name="q">a <see cref="Query"/> object with the query string and optional parameters</param>
    /// <returns>a <see cref="SearchResult"/> object with the results</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.search"/></remarks>
    SearchResult Search(string indexName, Query q);

    /// <summary>
    /// Dump the contents of a synonym group.
    /// </summary>
    /// <param name="indexName">The index name</param>
    /// <returns>Pairs of term and an array of synonym groups.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.syndump"/></remarks>
    Dictionary<string, List<string>> SynDump(string indexName);

    /// <summary>
    /// Perform spelling correction on a query, returning suggestions for misspelled terms.
    /// </summary>
    /// <param name="indexName">is index with the indexed terms.</param>
    /// <param name="query">is search query.</param>
    /// <param name="spellCheckParams">Optional Spellcheck Parameters</param>
    /// <returns>An array reply, in which each element represents a misspelled term from the query.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.spellcheck"/></remarks>
    Dictionary<string, Dictionary<string, double>> SpellCheck(string indexName, string query, FTSpellCheckParams? spellCheckParams = null);

    /// <summary>
    /// Add a suggestion string to an auto-complete suggestion dictionary
    /// </summary>
    /// <param name="key">is suggestion dictionary key.</param>
    /// <param name="str">is suggestion string to index.</param>
    /// <param name="score">is floating point number of the suggestion string's weight.</param>
    /// <param name="increment">increments the existing entry of the suggestion by the given score,
    ///  instead of replacing the score.</param>
    /// <param name="payload">saves an extra payload with the suggestion, that can be fetched by adding the WITHPAYLOADS argument to FT.SUGGET.</param>
    /// <returns>The current size of the suggestion dictionary.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.sugadd"/></remarks>
    long SugAdd(string key, string str, double score, bool increment = false, string? payload = null);

    /// <summary>
    /// Delete a string from a suggestion index.
    /// </summary>
    /// <param name="key">is suggestion dictionary key.</param>
    /// <param name="str">is suggestion string to index.</param>
    /// <returns><see langword="true"/> if the string was found and deleted, <see langword="false"/> otherwise.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.sugdel"/></remarks>
    bool SugDel(string key, string str);

    /// <summary>
    /// Get completion suggestions for a prefix.
    /// </summary>
    /// <param name="key">is suggestion dictionary key.</param>
    /// <param name="prefix">is prefix to complete on.</param>
    /// <param name="fuzzy">performs a fuzzy prefix search,
    /// including prefixes at Levenshtein distance of 1 from the prefix sent.</param>
    /// <param name="withPayloads">returns optional payloads saved along with the suggestions.</param>
    /// <param name="max">limits the results to a maximum of num (default: 5).</param>
    /// <returns>List of the top suggestions matching the prefix.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.sugget"/></remarks>
    List<string> SugGet(string key, string prefix, bool fuzzy = false, bool withPayloads = false, int? max = null);

    /// <summary>
    /// Get completion suggestions for a prefix with the score of each suggestion.
    /// </summary>
    /// <param name="key">is suggestion dictionary key.</param>
    /// <param name="prefix">is prefix to complete on.</param>
    /// <param name="fuzzy">performs a fuzzy prefix search,
    /// including prefixes at Levenshtein distance of 1 from the prefix sent.</param>
    /// <param name="withPayloads">returns optional payloads saved along with the suggestions.</param>
    /// <param name="max">limits the results to a maximum of num (default: 5).</param>
    /// <returns>List of the top suggestions matching the prefix.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.sugget"/></remarks>
    List<Tuple<string, double>> SugGetWithScores(string key, string prefix, bool fuzzy = false, bool withPayloads = false, int? max = null);

    /// <summary>
    /// Get the size of an auto-complete suggestion dictionary.
    /// </summary>
    /// <param name="key">is suggestion dictionary key.</param>
    /// <returns>The current size of the suggestion dictionary.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.suglen"/></remarks>
    long SugLen(string key);

    /// <summary>
    /// Update a synonym group.
    /// </summary>
    /// <param name="indexName">The index name</param>
    /// <param name="synonymGroupId">Is synonym group to return</param>
    /// <param name="skipInitialScan">does not scan and index, and only documents
    /// that are indexed after the update are affected</param>
    /// <param name="terms">The terms</param>
    /// <returns>Pairs of term and an array of synonym groups.</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.synupdate"/></remarks>
    bool SynUpdate(string indexName, string synonymGroupId, bool skipInitialScan = false, params string[] terms);

    /// <summary>
    /// Return a distinct set of values indexed in a Tag field.
    /// </summary>
    /// <param name="indexName">The index name</param>
    /// <param name="fieldName">TAG field name</param>
    /// <returns>List of TAG field values</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.tagvals"/></remarks>
    RedisResult[] TagVals(string indexName, string fieldName);

    /// <summary>
    /// Perform a hybrid search query.
    /// </summary>
    /// <param name="indexName">The index name.</param>
    /// <param name="query">The query to execute.</param>
    /// <param name="parameters">The optional parameters used in this query.</param>
    /// <returns>List of TAG field values</returns>
    /// <remarks><seealso href="https://redis.io/commands/ft.hybrid"/></remarks>
    HybridSearchResult HybridSearch(string indexName, HybridSearchQuery query, IReadOnlyDictionary<string, object>? parameters = null);
}