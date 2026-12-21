using NRedisStack.Search.Literals;
namespace NRedisStack.Search;

public class FTSpellCheckParams : IDialectAwareParam
{
    readonly List<object> args = [];
    private readonly List<KeyValuePair<string, string>> terms = [];
    private int? distance = null;
    private int? dialect = null;

    public FTSpellCheckParams() { }

    /// <summary>
    ///  Specifies an inclusion (INCLUDE) of a custom dictionary.
    /// </summary>
    public FTSpellCheckParams IncludeTerm(string dict)
    {
        return AddTerm(dict, SearchArgs.INCLUDE);
    }

    /// <summary>
    ///  Specifies an inclusion (EXCLUDE) of a custom dictionary.
    /// </summary>
    public FTSpellCheckParams ExcludeTerm(string dict)
    {
        return AddTerm(dict, SearchArgs.EXCLUDE);
    }

    /// <summary>
    ///  Specifies an inclusion (INCLUDE) or exclusion (EXCLUDE) of a custom dictionary.
    /// </summary>
    private FTSpellCheckParams AddTerm(string dict, string type)
    {
        terms.Add(new(dict, type));
        return this;
    }

    /// <summary>
    ///  Maximum Levenshtein distance for spelling suggestions (default: 1, max: 4).
    /// </summary>
    public FTSpellCheckParams Distance(int distance)
    {
        this.distance = distance;
        return this;
    }

    /// <summary>
    ///  Selects the dialect version under which to execute the query.
    /// </summary>
    public FTSpellCheckParams Dialect(int dialect)
    {
        this.dialect = dialect;
        return this;
    }

    public List<object> GetArgs()
    {
        return args;
    }

    /// <summary>
    /// Adds these options to <paramref name="target"/>, as <see cref="SerializeRedisArgs"/> does, but without
    /// accumulating them in this object, so the same options can be sent more than once.
    /// </summary>
    internal void AddArgsTo(List<object> target, int? defaultDialect)
    {
        if ((dialect ?? defaultDialect) is { } effectiveDialect)
        {
            target.Add(SearchArgs.DIALECT);
            target.Add(effectiveDialect);
        }
        foreach (var term in terms)
        {
            target.Add(SearchArgs.TERMS);
            target.Add(term.Value);
            target.Add(term.Key);
        }
        if (distance != null)
        {
            target.Add(SearchArgs.DISTANCE);
            target.Add(distance);
        }
    }

    public void SerializeRedisArgs()
    {
        if (dialect != null)
        {
            args.Add(SearchArgs.DIALECT);
            args.Add(dialect);
        }
        foreach (var term in terms)
        {
            args.Add(SearchArgs.TERMS);
            args.Add(term.Value);
            args.Add(term.Key);
        }
        if (distance != null)
        {
            args.Add(SearchArgs.DISTANCE);
            args.Add(distance);
        }
    }

    int? IDialectAwareParam.Dialect
    {
        get { return dialect; }
        set { dialect = value; }
    }
}