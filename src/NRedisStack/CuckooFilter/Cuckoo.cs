using StackExchange.Redis;

namespace NRedisStack;

/// <summary>
/// The Cuckoo filter command group: <c>db.Cuckoo.AddAsync(...)</c>.
/// </summary>
/// <remarks>
/// A context plus a name, and nothing else; the commands are extension methods on this type (see
/// <see cref="CuckooGroup"/>).
/// </remarks>
public readonly struct RespCuckoo
{
    /// <summary>Group the Cuckoo filter commands of a context.</summary>
    /// <param name="context">The context to send through.</param>
    public RespCuckoo(RespContext context) => Context = context;

    /// <summary>The context these commands are sent through.</summary>
    internal readonly RespContext Context;
}

public static partial class RedisStackExtensions
{
    extension<TTarget>(TTarget target) where TTarget : IRespKeyspaceTarget
    {
        /// <summary>The Cuckoo filter commands.</summary>
        public RespCuckoo Cuckoo => new((RespContext)target.Context);
    }
}
