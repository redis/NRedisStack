using NRedisStack.CuckooFilter.DataTypes;
using StackExchange.Redis;
using static NRedisStack.BloomCommandsAsync;
using static NRedisStack.RedisStackCommands.LegacyResults;

namespace NRedisStack;

/// <summary>
/// The original Cuckoo filter surface, served from the <see cref="RespCuckoo"/> group.
/// </summary>
/// <remarks>
/// Every method here is a thin proxy: <c>db.Cuckoo.XxxAsync(...)</c> plus whatever adaptation the old signature
/// needs. New code should use the group, whose <see cref="ValueTask"/> methods take a flags argument and a
/// cancellation token.
/// </remarks>
public class CuckooCommandsAsync : ICuckooCommandsAsync
{
    private readonly IDatabaseAsync _db;
    private readonly RespCuckoo _group;

    public CuckooCommandsAsync(IDatabaseAsync db)
    {
        _db = db;
        _group = db.Cuckoo;
    }

    private RespCuckoo Group
    {
        get
        {
            _db.SetLibraryInfoOnce();
            return _group;
        }
    }

    /// <inheritdoc/>
    public Task<bool> AddAsync(RedisKey key, RedisValue item)
        => _db.AsTask(Group.AddAsync(key, item));

    /// <inheritdoc/>
    public Task<bool> AddNXAsync(RedisKey key, RedisValue item)
        => _db.AsTask(Group.AddNXAsync(key, item));

    /// <inheritdoc/>
    public Task<long> CountAsync(RedisKey key, RedisValue item)
        => _db.AsTask(Group.CountAsync(key, item));

    /// <inheritdoc/>
    public Task<bool> DelAsync(RedisKey key, RedisValue item)
        => _db.AsTask(Group.DelAsync(key, item));

    /// <inheritdoc/>
    public Task<bool> ExistsAsync(RedisKey key, RedisValue item)
        => _db.AsTask(Group.ExistsAsync(key, item));

    /// <inheritdoc/>
    public Task<CuckooInformation> InfoAsync(RedisKey key)
        => _db.AsTask(Group.InfoAsync(key));

    /// <inheritdoc/>
    public Task<bool[]> InsertAsync(RedisKey key, RedisValue[] items, int? capacity = null, bool nocreate = false)
        => _db.AsTask(Group.InsertAsync(key, NotEmpty(items), capacity, nocreate));

    /// <inheritdoc/>
    public Task<bool[]> InsertNXAsync(RedisKey key, RedisValue[] items, int? capacity = null, bool nocreate = false)
        => _db.AsTask(AddedAsync(Group.InsertNXAsync(key, NotEmpty(items), capacity, nocreate)));

    /// <inheritdoc/>
    public Task<bool> LoadChunkAsync(RedisKey key, long iterator, Byte[] data)
        => _db.AsTask(TrueAsync(Group.LoadChunkAsync(key, iterator, data)));

    /// <inheritdoc/>
    public Task<bool[]> MExistsAsync(RedisKey key, params RedisValue[] items)
        => _db.AsTask(ToArrayAsync(Group.MExistsAsync(key, NotEmpty(items))));

    /// <inheritdoc/>
    public Task<bool> ReserveAsync(RedisKey key, long capacity,
        long? bucketSize = null, int? maxIterations = null, int? expansion = null)
        => _db.AsTask(TrueAsync(Group.ReserveAsync(key, capacity, bucketSize, maxIterations, expansion)));

    /// <inheritdoc/>
    public Task<Tuple<long, Byte[]>> ScanDumpAsync(RedisKey key, long iterator)
        => _db.AsTask(ToTupleAsync(Group.ScanDumpAsync(key, iterator)));

    // the old surface reported only whether each item was added
    internal static bool[] Added(CuckooInsertResult[] results)
    {
        var added = new bool[results.Length];
        for (int i = 0; i < added.Length; i++)
        {
            added[i] = results[i] == CuckooInsertResult.Added;
        }
        return added;
    }

    internal static async ValueTask<bool[]> AddedAsync(ValueTask<CuckooInsertResult[]> pending)
        => Added(await pending.ConfigureAwait(false));
}
