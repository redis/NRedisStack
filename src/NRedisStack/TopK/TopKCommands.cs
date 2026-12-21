using NRedisStack.TopK.DataTypes;
using StackExchange.Redis;
using static NRedisStack.BloomCommandsAsync;
using static NRedisStack.RedisStackCommands.LegacyResults;
using static NRedisStack.TopKCommandsAsync;

namespace NRedisStack;

/// <summary>
/// The original synchronous Top-K surface, served from the <see cref="RespTopK"/> group.
/// </summary>
/// <remarks>
/// These methods send through a <b>blocking</b> context (<c>db.Context.Blocking()</c>), so every
/// <see cref="ValueTask"/> comes back already completed and reading it is not a wait.
/// </remarks>
public class TopKCommands : TopKCommandsAsync, ITopKCommands
{
    private readonly IDatabase _db;
    private readonly RespTopK _blocking;

    public TopKCommands(IDatabase db) : base(db)
    {
        _db = db;
        _blocking = db.Context.Blocking().TopK;
    }

    private RespTopK Group
    {
        get
        {
            _db.SetLibraryInfoOnce();
            return _blocking;
        }
    }

    /// <inheritdoc/>
    public RedisResult[]? Add(RedisKey key, params RedisValue[] items)
        => ToResults(Result(Group.AddAsync(key, NotEmpty(items))));

    /// <inheritdoc/>
    public long[] Count(RedisKey key, params RedisValue[] items)
        => ToArray(Group.CountAsync(key, NotEmpty(items)));

    /// <inheritdoc/>
    public RedisResult[] IncrBy(RedisKey key, params Tuple<RedisValue, long>[] itemIncrements)
        => ToResults(Result(Group.IncrByAsync(key, NotEmptyPairs(itemIncrements))));

    /// <inheritdoc/>
    public TopKInformation Info(RedisKey key) => Result(Group.InfoAsync(key));

    /// <inheritdoc/>
    public RedisResult[] List(RedisKey key, bool withcount = false)
        => withcount ? ToResults(Result(Group.ListWithCountAsync(key))) : ToResults(Result(Group.ListAsync(key)));

    /// <inheritdoc/>
    public bool Query(RedisKey key, RedisValue item) => Result(Group.QueryAsync(key, item));

    /// <inheritdoc/>
    public bool[] Query(RedisKey key, params RedisValue[] items)
        => ToArray(Group.QueryAsync(key, NotEmpty(items)));

    /// <inheritdoc/>
    public bool Reserve(RedisKey key, long topk, long width = 7, long depth = 8, double decay = 0.9)
        => True(Group.ReserveAsync(key, topk, width, depth, decay));
}
