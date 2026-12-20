using StackExchange.Redis;

namespace NRedisStack;

/// <summary>
/// The blocking core commands that StackExchange.Redis does not offer itself, as used by the existing
/// <see cref="CoreCommands"/> and <see cref="CoreCommandsAsync"/> methods.
/// </summary>
/// <remarks>
/// <para>
/// <b>Internal on purpose.</b> A command that blocks the connection does not fit StackExchange.Redis's multiplexed
/// model, so these are not offered on the command-group surface; the existing methods keep working, and this is
/// only their implementation.
/// </para>
/// <para>
/// <b>These block the connection they are sent on</b>, for as long as the server waits: every other command
/// sent through the same multiplexer to that server queues behind them. The client's own timeout still applies,
/// so a server-side wait longer than it ends in a <see cref="RedisTimeoutException"/>.
/// </para>
/// </remarks>
internal readonly struct RespCore
{
    /// <summary>Group the blocking core commands of a context.</summary>
    /// <param name="context">The context to send through.</param>
    public RespCore(RespContext context) => Context = context;

    /// <summary>The context these commands are sent through.</summary>
    internal readonly RespContext Context;
}

internal static class CoreGroupExtensions
{
    extension<TTarget>(TTarget target) where TTarget : IRespKeyspaceTarget
    {
        /// <summary>The blocking core commands; internal, see <see cref="RespCore"/>.</summary>
        internal RespCore Core => new((RespContext)target.Context);
    }
}
