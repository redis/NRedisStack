using NRedisStack.Search.Aggregation;
using NRedisStack.Search.Literals;

namespace NRedisStack.Search;

public class AggregationRequest : IDialectAwareParam
{
    private readonly List<object> args = []; // Check if Readonly
    private bool isWithCursor = false;
    private bool? withCount = null;
    private Scorer? scorer = null;

    public int? dialect { get; private set; } = null;

    public AggregationRequest(string query, int? defaultDialect = null)
    {
        dialect = defaultDialect;
        args.Add(query);
    }

    public AggregationRequest() : this("*") { }

    public AggregationRequest Verbatim()
    {
        args.Add(SearchArgs.VERBATIM);
        return this;
    }

    /// <summary>
    /// Whether the aggregation counts every result: <c>true</c> sends <c>WITHCOUNT</c>, which makes
    /// <see cref="AggregationResult.TotalResults"/> the exact total for the whole aggregation;
    /// <c>false</c> sends <c>WITHOUTCOUNT</c>, which lets an aggregation sorted by a numeric field stop
    /// once it has enough results; <c>null</c> (the default) sends neither.
    /// </summary>
    /// <seealso href="https://redis.io/docs/latest/commands/ft.aggregate/"/>
    /// <remarks>
    /// <para>
    /// Sending neither is not the same as either option before <c>DIALECT 4</c>: the server neither
    /// counts nor stops early. From <c>DIALECT 4</c> it behaves like <c>WITHOUTCOUNT</c>. Unless
    /// <c>WITHCOUNT</c> is sent, <see cref="AggregationResult.TotalResults"/> is the number of rows returned.
    /// </para>
    /// <para>
    /// <c>WITHCOUNT</c> gives an exact total from Redis 8.6, and can be combined with a cursor from
    /// Redis 8.10. Earlier servers accept it without counting, except some 8.2 and 8.4 patch releases,
    /// which reject it unless unstable features are enabled.
    /// </para>
    /// <para>
    /// The server only accepts the option before the first pipeline step, so it is sent right after the
    /// query wherever in the chain this is called; a later call replaces an earlier one.
    /// </para>
    /// </remarks>
    public AggregationRequest WithCount(bool? value = true)
    {
        withCount = value;
        return this;
    }

    /// <summary>
    /// Exposes the full-text score values to the aggregation pipeline via the <c>ADDSCORES</c> option.
    /// The score of each result is then available as the <c>@__score</c> field, e.g. for use in
    /// <c>SORTBY</c> or <c>APPLY</c>.
    /// </summary>
    public AggregationRequest AddScores()
    {
        args.Add(SearchArgs.ADDSCORES);
        return this;
    }

    /// <summary>
    /// Sets the scoring function used to score results via the <c>SCORER</c> option
    /// (for example <see cref="Search.Scorer.BM25Std"/>, <see cref="Search.Scorer.TfIdf"/>, or
    /// <see cref="Search.Scorer.DisMax"/>); <c>null</c> (the default) omits the option and uses the
    /// server default scorer.
    /// </summary>
    /// <seealso href="https://redis.io/docs/latest/commands/ft.aggregate/"/>
    /// <remarks>
    /// <para>
    /// Pair with <see cref="AddScores"/> to expose the computed scores as <c>@__score</c> in the
    /// aggregation pipeline (for example in <c>SORTBY</c>, <c>APPLY</c>, or <c>FILTER</c>).
    /// </para>
    /// <para>
    /// The server only accepts the option before the first pipeline step, so it is sent right after the
    /// query wherever in the chain this is called; a later call replaces an earlier one.
    /// </para>
    /// </remarks>
    public AggregationRequest Scorer(Scorer? scorer)
    {
        this.scorer = scorer;
        return this;
    }

    public AggregationRequest Load(params FieldName[] fields)
    {
        if (fields.Length > 0)
        {
            args.Add(SearchArgs.LOAD);
            int loadCountIndex = args.Count;
            int loadCount = fields.Sum(fn => fn.AddCommandArguments(args));

            args.Insert(loadCountIndex, loadCount);
        }
        return this;
    }

    public AggregationRequest LoadAll()
    {
        args.Add(SearchArgs.LOAD);
        args.Add("*");
        return this;
    }

    public AggregationRequest Timeout(long timeout)
    {
        args.Add(SearchArgs.TIMEOUT);
        args.Add(timeout);
        return this;
    }

    public AggregationRequest GroupBy(string field, params Reducer[] reducers)
    {
        return GroupBy([field], reducers);
    }

    public AggregationRequest GroupBy(IList<string> fields, IList<Reducer> reducers)
    {
        Group g = new(fields);
        foreach (Reducer r in reducers)
        {
            g.Reduce(r);
        }
        GroupBy(g);
        return this;
    }

    public AggregationRequest GroupBy(Group group)
    {
        args.Add(SearchArgs.GROUPBY);
        group.SerializeRedisArgs(args);
        return this;
    }

    public AggregationRequest SortBy(string property) => SortBy(SortedField.Asc(property));

    public AggregationRequest SortBy(params SortedField[] fields) => SortBy(-1, fields);

    public AggregationRequest SortBy(int max, params SortedField[] fields)
    {
        args.Add(SearchArgs.SORTBY);
        args.Add(fields.Length * 2);

        foreach (SortedField field in fields)
        {
            args.Add(field.FieldName);
            args.Add(field.Order.ToString());
        }

        if (max > 0)
        {
            args.Add(SearchArgs.MAX);
            args.Add(max);
        }

        return this;
    }

    public AggregationRequest Apply(string projection, string alias)
    {
        args.Add(SearchArgs.APPLY);
        args.Add(projection);
        args.Add(SearchArgs.AS);
        args.Add(alias);
        return this;
    }

    public AggregationRequest Limit(int count) => Limit(0, count);

    public AggregationRequest Limit(int offset, int count)
    {
        new Limit(offset, count).SerializeRedisArgs(args);
        return this;
    }

    public AggregationRequest Filter(string filter)
    {
        args.Add(SearchArgs.FILTER);
        args.Add(filter);
        return this;
    }

    public AggregationRequest Cursor(int? count = null, long? maxIdle = null)
    {
        isWithCursor = true;
        args.Add(SearchArgs.WITHCURSOR);

        if (count != null)
        {
            Count = count;
            args.Add(SearchArgs.COUNT);
            args.Add(count);
        }

        if (maxIdle != null && maxIdle < long.MaxValue && maxIdle >= 0)
        {
            args.Add(SearchArgs.MAXIDLE);
            args.Add(maxIdle);
        }
        return this;
    }
    internal int? Count { get; set; }

    public AggregationRequest Params(Dictionary<string, object> nameValue)
    {
        if (nameValue.Count > 0)
        {
            args.Add(SearchArgs.PARAMS);
            args.Add(nameValue.Count * 2);
            foreach (var entry in nameValue)
            {
                args.Add(entry.Key);
                args.Add(entry.Value);
            }
        }
        return this;
    }

    public AggregationRequest Dialect(int dialect)
    {
        this.dialect = dialect;
        return this;
    }

    private void Dialect()
    {
        if (dialect != null)
        {
            args.Add(SearchArgs.DIALECT);
            args.Add(dialect);
        }
    }

    /// <summary>
    /// Adds the request's arguments to <paramref name="target"/>, with the count and scorer options right after
    /// the query, since the server rejects them after a pipeline step. The request's own arguments are left as
    /// they are, so building the command again reflects the current options.
    /// </summary>
    /// <remarks>
    /// The dialect is added last, as <see cref="SerializeRedisArgs"/> would, but without adding it to the request: that
    /// method appends to the request's own arguments on every call, so a request sent twice sent the dialect twice.
    /// </remarks>
    internal void AddArgsTo(List<object> target, int? defaultDialect)
    {
        target.Add(args[0]);
        if (withCount.HasValue)
        {
            target.Add(withCount.Value ? SearchArgs.WITHCOUNT : SearchArgs.WITHOUTCOUNT);
        }
        if (scorer != null)
        {
            target.Add(SearchArgs.SCORER);
            scorer.AddOwnArgs(target);
        }
        target.AddRange(args.Skip(1));
        if ((dialect ?? defaultDialect) is { } effectiveDialect)
        {
            target.Add(SearchArgs.DIALECT);
            target.Add(effectiveDialect);
        }
    }

    internal bool UsesServerTotal => withCount == true;

    public List<object> GetArgs()
    {
        return args;
    }

    public void SerializeRedisArgs()
    {
        Dialect();
    }

    public bool IsWithCursor()
    {
        return isWithCursor;
    }

    int? IDialectAwareParam.Dialect
    {
        get { return dialect; }
        set { dialect = value; }
    }
}
