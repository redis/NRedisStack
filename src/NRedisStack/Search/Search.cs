using StackExchange.Redis;

namespace NRedisStack;

/// <summary>
/// The search and query command group: <c>db.Search.SearchAsync(...)</c>.
/// </summary>
/// <remarks>
/// A context, a default dialect, and nothing else; the commands are extension methods on this type (see
/// <see cref="SearchGroup"/>).
/// </remarks>
public readonly struct RespSearch
{
    /// <summary>The dialect sent with a query that does not choose one, unless changed with <see cref="WithDefaultDialect"/>.</summary>
    public const int DefaultDialect = 2;

    /// <summary>Group the search commands of a context.</summary>
    /// <param name="context">The context to send through.</param>
    public RespSearch(RespContext context) : this(context, DefaultDialect) { }

    private RespSearch(RespContext context, int? dialect)
    {
        Context = context;
        Dialect = dialect;
    }

    /// <summary>The context these commands are sent through.</summary>
    internal readonly RespContext Context;

    /// <summary>The dialect sent with a query that does not choose one; <see langword="null"/> sends none, leaving the server's default.</summary>
    internal readonly int? Dialect;

    /// <summary>
    /// The same commands, sending <paramref name="dialect"/> with any query that does not choose its own.
    /// </summary>
    /// <param name="dialect">The dialect; <see langword="null"/> sends none, so the server's configured default applies.</param>
    /// <remarks>
    /// The default is <see cref="DefaultDialect"/>, as it has always been for <see cref="SearchCommands"/>. The
    /// query objects are not changed: a query that names a dialect sends that one, and one that does not is
    /// left without one.
    /// </remarks>
    public RespSearch WithDefaultDialect(int? dialect)
    {
        if (dialect is <= 0) throw new ArgumentOutOfRangeException(nameof(dialect), "The dialect must be positive.");
        return new(Context, dialect);
    }
}

public static partial class RedisStackExtensions
{
    extension<TTarget>(TTarget target) where TTarget : IRespKeyspaceTarget
    {
        /// <summary>The search and query commands.</summary>
        public RespSearch Search => new((RespContext)target.Context);
    }
}
