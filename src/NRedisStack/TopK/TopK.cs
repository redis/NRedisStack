using StackExchange.Redis;

namespace NRedisStack;

/// <summary>
/// The Top-K command group: <c>db.TopK.AddAsync(...)</c>.
/// </summary>
/// <remarks>
/// A context plus a name, and nothing else; the commands are extension methods on this type (see
/// <see cref="TopKGroup"/>).
/// </remarks>
public readonly struct RespTopK
{
    /// <summary>Group the Top-K commands of a context.</summary>
    /// <param name="context">The context to send through.</param>
    public RespTopK(RespContext context) => Context = context;

    /// <summary>The context these commands are sent through.</summary>
    internal readonly RespContext Context;
}

public static partial class RedisStackExtensions
{
    extension<TTarget>(TTarget target) where TTarget : IRespKeyspaceTarget
    {
        /// <summary>The Top-K commands.</summary>
        public RespTopK TopK => new((RespContext)target.Context);
    }
}
