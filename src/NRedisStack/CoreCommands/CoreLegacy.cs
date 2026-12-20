using NRedisStack.Core.DataTypes;
using StackExchange.Redis;

namespace NRedisStack;

/// <summary>The group's results in the shapes the original <see cref="CoreCommands"/> methods return.</summary>
internal static class CoreLegacy
{
    internal static Tuple<RedisKey, List<RedisValueWithScore>>? ToLegacy(SortedSetPopResult result)
        => result.IsNull ? null : new(result.Key, result.Entries.Select(e => new RedisValueWithScore(e.Element, e.Score)).ToList());

    internal static Tuple<RedisKey, RedisValueWithScore>? ToLegacy(KeyValuePair<RedisKey, SortedSetEntry>? result)
        => result is { } pair ? new(pair.Key, new(pair.Value.Element, pair.Value.Score)) : null;

    internal static Tuple<RedisKey, List<RedisValue>>? ToLegacy(ListPopResult result)
        => result.IsNull ? null : new(result.Key, result.Values.ToList());

    internal static Tuple<RedisKey, RedisValue>? ToLegacy(KeyValuePair<RedisKey, RedisValue>? result)
        => result is { } pair ? new(pair.Key, pair.Value) : null;

    // as before: the reply's value, never a null RedisValue?
    internal static RedisValue? ToNullable(RedisValue value) => value;

    internal static RedisStreamEntries[]? ToLegacy(StackExchange.Redis.Streams.RespMultiReadReply reply)
    {
        using (reply)
        {
            if (reply.Count == 0) return null; // the wait timed out
            return reply.ToArray().Select(s => new RedisStreamEntries(s.Key, s.Entries)).ToArray();
        }
    }
}
