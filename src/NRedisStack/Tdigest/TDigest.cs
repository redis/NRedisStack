using StackExchange.Redis;

namespace NRedisStack;

/// <summary>
/// The t-digest command group: <c>db.TDigest.AddAsync(...)</c>.
/// </summary>
/// <remarks>
/// A context plus a name, and nothing else; the commands are extension methods on this type (see
/// <see cref="TDigestGroup"/>).
/// </remarks>
public readonly struct RespTDigest
{
    /// <summary>Group the t-digest commands of a context.</summary>
    /// <param name="context">The context to send through.</param>
    public RespTDigest(RespContext context) => Context = context;

    /// <summary>The context these commands are sent through.</summary>
    internal readonly RespContext Context;
}

public static partial class RedisStackExtensions
{
    extension<TTarget>(TTarget target) where TTarget : IRespKeyspaceTarget
    {
        /// <summary>The t-digest commands.</summary>
        public RespTDigest TDigest => new((RespContext)target.Context);
    }
}
