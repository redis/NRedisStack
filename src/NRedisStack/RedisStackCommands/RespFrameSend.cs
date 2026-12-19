using StackExchange.Redis;
using StackExchange.Redis.Protocol;

namespace NRedisStack.RedisStackCommands;

internal static class RespFrameSend
{
    /// <summary>
    /// Sends a rendered frame whose reply carries nothing worth reading, such as <c>OK</c>.
    /// </summary>
    /// <remarks>
    /// StackExchange.Redis has a result-less <c>SendAsync</c> for an interpolated request, but not for a
    /// rendered frame, and the group commands render a frame so that the obsolete builders and the tests can
    /// read the same request back. This reads the reply with <see cref="RespHandlers.Success"/>, as the
    /// interpolated overload does, so a server error still surfaces. A synchronously completed send
    /// allocates nothing.
    /// </remarks>
    internal static ValueTask SendVoidAsync(this RespContext context, ref RespRequestFrame frame,
        CommandFlags flags, CancellationToken cancellationToken)
    {
        var pending = context.SendAsync(ref frame, flags, RespHandlers.Success, cancellationToken);
        if (pending.IsCompletedSuccessfully)
        {
            _ = pending.Result;
            return default;
        }
        return new ValueTask(pending.AsTask());
    }
}
