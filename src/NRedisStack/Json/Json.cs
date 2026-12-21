using StackExchange.Redis;

namespace NRedisStack;

/// <summary>
/// The JSON command group: <c>db.Json.GetAsync(...)</c>.
/// </summary>
/// <remarks>
/// A context plus a name, and nothing else; the commands are extension methods on this type (see
/// <see cref="JsonGroup"/>).
/// </remarks>
public readonly struct RespJson
{
    /// <summary>Group the JSON commands of a context.</summary>
    /// <param name="context">The context to send through.</param>
    public RespJson(RespContext context) => Context = context;

    /// <summary>The context these commands are sent through.</summary>
    internal readonly RespContext Context;
}

public static partial class RedisStackExtensions
{
    extension<TTarget>(TTarget target) where TTarget : IRespKeyspaceTarget
    {
        /// <summary>The JSON commands.</summary>
        public RespJson Json => new((RespContext)target.Context);
    }
}
