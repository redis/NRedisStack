using NRedisStack.TopK.DataTypes;
using StackExchange.Redis;
using static NRedisStack.BloomCommandsAsync;
using static NRedisStack.RedisStackCommands.LegacyResults;

namespace NRedisStack;

/// <summary>
/// The original Top-K surface, served from the <see cref="RespTopK"/> group.
/// </summary>
/// <remarks>
/// Every method here is a thin proxy: <c>db.TopK.XxxAsync(...)</c> plus whatever adaptation the old signature
/// needs. New code should use the group, whose <see cref="ValueTask"/> methods take a flags argument and a
/// cancellation token, and return typed values rather than <see cref="RedisResult"/>s.
/// </remarks>
public class TopKCommandsAsync : ITopKCommandsAsync
{
    private readonly IDatabaseAsync _db;
    private readonly RespTopK _group;

    public TopKCommandsAsync(IDatabaseAsync db)
    {
        _db = db;
        _group = db.TopK;
    }

    private RespTopK Group
    {
        get
        {
            _db.SetLibraryInfoOnce();
            return _group;
        }
    }

    /// <inheritdoc/>
    public Task<RedisResult[]?> AddAsync(RedisKey key, params RedisValue[] items)
        => _db.AsTask(ToResultsAsync(Group.AddAsync(key, NotEmpty(items))))!;

    /// <inheritdoc/>
    public Task<long[]> CountAsync(RedisKey key, params RedisValue[] items)
        => _db.AsTask(ToArrayAsync(Group.CountAsync(key, NotEmpty(items))));

    /// <inheritdoc/>
    public Task<RedisResult[]> IncrByAsync(RedisKey key, params Tuple<RedisValue, long>[] itemIncrements)
        => _db.AsTask(ToResultsAsync(Group.IncrByAsync(key, NotEmptyPairs(itemIncrements))));

    /// <inheritdoc/>
    public Task<TopKInformation> InfoAsync(RedisKey key)
        => _db.AsTask(Group.InfoAsync(key));

    /// <inheritdoc/>
    public Task<RedisResult[]> ListAsync(RedisKey key, bool withcount = false)
        => withcount
            ? _db.AsTask(ToResultsAsync(Group.ListWithCountAsync(key)))
            : _db.AsTask(ToResultsAsync(Group.ListAsync(key)));

    /// <inheritdoc/>
    public Task<bool> QueryAsync(RedisKey key, RedisValue item)
        => _db.AsTask(Group.QueryAsync(key, item));

    /// <inheritdoc/>
    public Task<bool[]> QueryAsync(RedisKey key, params RedisValue[] items)
        => _db.AsTask(ToArrayAsync(Group.QueryAsync(key, NotEmpty(items))));

    /// <inheritdoc/>
    public Task<bool> ReserveAsync(RedisKey key, long topk, long width = 7, long depth = 8, double decay = 0.9)
        => _db.AsTask(TrueAsync(Group.ReserveAsync(key, topk, width, depth, decay)));

    internal static (RedisValue Item, long Increment)[] NotEmptyPairs(Tuple<RedisValue, long>[] itemIncrements)
        => itemIncrements.Length < 1
            ? throw new ArgumentOutOfRangeException(nameof(itemIncrements))
            : CmsCommandsAsync.ToPairs(itemIncrements);

    // the old surface handed back the raw reply: bulk strings (nil where nothing was pushed out), and for
    // WITHCOUNT a flat item, count, item, count sequence
    internal static RedisResult[] ToResults(ReadOnlyLease<RedisValue> values)
    {
        using (values)
        {
            var span = values.Span;
            var results = new RedisResult[span.Length];
            for (int i = 0; i < results.Length; i++)
            {
                results[i] = RedisResult.Create(span[i], ResultType.BulkString);
            }
            return results;
        }
    }

    internal static RedisResult[] ToResults(TopKEntry[] entries)
    {
        var results = new RedisResult[entries.Length * 2];
        for (int i = 0; i < entries.Length; i++)
        {
            results[2 * i] = RedisResult.Create(entries[i].Item, ResultType.BulkString);
            results[(2 * i) + 1] = RedisResult.Create(entries[i].Count, ResultType.Integer);
        }
        return results;
    }

    internal static async ValueTask<RedisResult[]> ToResultsAsync(ValueTask<ReadOnlyLease<RedisValue>> pending)
        => ToResults(await pending.ConfigureAwait(false));

    internal static async ValueTask<RedisResult[]> ToResultsAsync(ValueTask<TopKEntry[]> pending)
        => ToResults(await pending.ConfigureAwait(false));
}
