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

    // the one-element pops (BLPOP/BRPOP, BZPOPMIN/BZPOPMAX), as StackExchange.Redis reports them
    internal static Tuple<RedisKey, RedisValue>? ToLegacySingle(ListPopResult result)
        => result.IsNull ? null : new(result.Key, result.Values[0]);

    internal static Tuple<RedisKey, RedisValueWithScore>? ToLegacySingle(SortedSetPopResult result)
        => result.IsNull ? null : new(result.Key, new(result.Entries[0].Element, result.Entries[0].Score));

    /// <summary>The legacy timeout, in seconds as a double; 0 for ever, as the server reads it.</summary>
    internal static TimeSpan Seconds(double timeout) => TimeSpan.FromSeconds(timeout);

    /// <summary>The legacy stream timeout, in milliseconds; 0 for ever, as the server reads it.</summary>
    internal static TimeSpan Milliseconds(int timeout) => TimeSpan.FromMilliseconds(timeout);

    internal static Order AsOrder(MinMaxModifier modifier) => modifier == MinMaxModifier.Max ? Order.Descending : Order.Ascending;

    /// <summary>The keys, refused as the original methods refused them when there are none.</summary>
    internal static RedisKey[] Keys(RedisKey[] keys)
        => keys.Length == 0 ? throw new ArgumentException("At least one key must be provided.", nameof(keys)) : keys;

    /// <summary>The legacy parallel arrays, as the positions StackExchange.Redis takes.</summary>
    internal static StreamPosition[] Positions(RedisKey[] keys, RedisValue[] positions)
    {
        Keys(keys);
        if (keys.Length != positions.Length) throw new ArgumentException("The number of keys and positions must be the same.", nameof(positions));
        var result = new StreamPosition[keys.Length];
        for (var i = 0; i < keys.Length; i++) result[i] = new StreamPosition(keys[i], positions[i]);
        return result;
    }

    // as before: the reply's value, never a null RedisValue?
    internal static RedisValue? ToNullable(RedisValue value) => value;

    /// <summary>
    /// The positions for an <c>XREAD</c> that does not wait. A stream read from <c>$</c> ("only what arrives from now
    /// on") can have nothing to report without a wait, and StackExchange.Redis refuses it; the original methods sent it,
    /// and the server reported nothing for it, so it is left out. Null when that leaves nothing to ask.
    /// </summary>
    internal static StreamPosition[]? ReadNow(RedisKey[] keys, RedisValue[] positions)
    {
        var all = Positions(keys, positions);
        var now = Array.FindAll(all, p => p.Position != StreamPosition.NewMessages);
        return now.Length == 0 ? null : now;
    }

    internal static readonly ValueTask<RedisStreamEntries[]?> NoStreams = new((RedisStreamEntries[]?)null);

    internal static RedisStreamEntries[]? ToLegacy(StackExchange.Redis.Streams.RespMultiReadReply reply)
    {
        using (reply)
        {
            if (reply.Count == 0) return null; // the wait timed out
            return reply.ToArray().Select(s => new RedisStreamEntries(s.Key, s.Entries)).ToArray();
        }
    }
}
