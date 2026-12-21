using StackExchange.Redis;

namespace NRedisStack;

/// <summary>
/// The Bloom filter command group: <c>db.Bloom.AddAsync(...)</c>.
/// </summary>
/// <remarks>
/// A context plus a name, and nothing else; the commands are extension methods on this type (see
/// <see cref="BloomGroup"/>).
/// </remarks>
public readonly struct RespBloom
{
    /// <summary>Group the Bloom filter commands of a context.</summary>
    /// <param name="context">The context to send through.</param>
    public RespBloom(RespContext context) => Context = context;

    /// <summary>The context these commands are sent through.</summary>
    internal readonly RespContext Context;
}

public static partial class RedisStackExtensions
{
    extension<TTarget>(TTarget target) where TTarget : IRespKeyspaceTarget
    {
        /// <summary>The Bloom filter commands.</summary>
        public RespBloom Bloom => new((RespContext)target.Context);
    }
}
