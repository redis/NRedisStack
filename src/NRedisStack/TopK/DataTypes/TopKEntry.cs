using StackExchange.Redis;

namespace NRedisStack.TopK.DataTypes;

/// <summary>An item in a Top-K sketch, with its estimated count.</summary>
public readonly struct TopKEntry
{
    /// <summary>Create an entry.</summary>
    /// <param name="item">The item.</param>
    /// <param name="count">The item's estimated count.</param>
    public TopKEntry(RedisValue item, long count)
    {
        Item = item;
        Count = count;
    }

    /// <summary>The item.</summary>
    public RedisValue Item { get; }

    /// <summary>The item's estimated count.</summary>
    public long Count { get; }

    /// <inheritdoc/>
    public override string ToString() => $"{Item}: {Count}";
}
