using StackExchange.Redis;

namespace NRedisStack.RedisStackCommands;

/// <summary>
/// Adapts command-group results to the shapes the original module classes promised.
/// </summary>
/// <remarks>
/// The groups follow StackExchange.Redis: a command with nothing to report completes or throws, and a
/// multi-value reply is a pooled <see cref="ReadOnlyLease{T}"/>. The original surface reported <c>OK</c> as
/// <see langword="true"/> and returned arrays the caller owns. The synchronous forms are only for a
/// <see cref="ValueTask"/> from a blocking context, which has already completed.
/// </remarks>
internal static class LegacyResults
{
    internal static async ValueTask<bool> TrueAsync(ValueTask pending)
    {
        await pending.ConfigureAwait(false);
        return true;
    }

    internal static bool True(ValueTask completed)
    {
        completed.GetAwaiter().GetResult();
        return true;
    }

    internal static async ValueTask<T[]> ToArrayAsync<T>(ValueTask<ReadOnlyLease<T>> pending)
    {
        using var lease = await pending.ConfigureAwait(false);
        return lease.ToArray();
    }

    internal static T[] ToArray<T>(ValueTask<ReadOnlyLease<T>> completed)
    {
        using var lease = completed.GetAwaiter().GetResult();
        return lease.ToArray();
    }

    internal static T Result<T>(ValueTask<T> completed) => completed.GetAwaiter().GetResult();

    internal static async ValueTask<TResult> MapAsync<T, TResult>(ValueTask<T> pending, Func<T, TResult> map)
        => map(await pending.ConfigureAwait(false));

    internal static TResult Map<T, TResult>(ValueTask<T> completed, Func<T, TResult> map)
        => map(completed.GetAwaiter().GetResult());

    /// <summary>An array result, as the read-only list the original surface promised.</summary>
    internal static async ValueTask<IReadOnlyList<T>> AsListAsync<T>(ValueTask<T[]> pending)
        => await pending.ConfigureAwait(false);

    internal static IReadOnlyList<T> AsList<T>(ValueTask<T[]> completed) => completed.GetAwaiter().GetResult();
}
