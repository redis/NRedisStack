using StackExchange.Redis;

namespace NRedisStack.Tests.Search;

/// <summary>
/// Builder arguments as the text that goes on the wire.
/// </summary>
/// <remarks>
/// The obsolete builders now render the group's request and read it back, so their arguments are what is sent -
/// text, a key, or a blob - rather than the values the old builders boxed (an <see cref="int"/>, a <see cref="double"/>).
/// Comparing as wire text holds both sides to the same thing: a number as StackExchange.Redis writes it (doubles
/// as G17, as they always have been on the wire), and a blob as its bytes.
/// </remarks>
internal static class BuilderArgs
{
    internal static string[] Wire(IEnumerable<object> args)
        => args.Select(arg => arg is RedisKey key ? (string)key! : RedisValue.Unbox(arg).ToString()).ToArray();
}
