using StackExchange.Redis;

namespace NRedisStack;

/// <summary>
/// The blocking core commands that StackExchange.Redis does not offer itself: <c>db.Core.BLPopAsync(...)</c>.
/// </summary>
/// <remarks>
/// <para>
/// A context plus a name, and nothing else; the commands are extension methods on this type (see
/// <see cref="CoreGroup"/>).
/// </para>
/// <para>
/// <b>These block the connection they are sent on</b>, for as long as the server waits: every other command
/// sent through the same multiplexer to that server queues behind them. The client's own timeout still applies,
/// so a server-side wait longer than it ends in a <see cref="RedisTimeoutException"/>.
/// </para>
/// </remarks>
public readonly struct RespCore
{
    /// <summary>Group the blocking core commands of a context.</summary>
    /// <param name="context">The context to send through.</param>
    public RespCore(RespContext context) => Context = context;

    /// <summary>The context these commands are sent through.</summary>
    internal readonly RespContext Context;
}

public static partial class RedisStackExtensions
{
    extension<TTarget>(TTarget target) where TTarget : IRespKeyspaceTarget
    {
        /// <summary>The blocking core commands.</summary>
        public RespCore Core => new((RespContext)target.Context);
    }
}
