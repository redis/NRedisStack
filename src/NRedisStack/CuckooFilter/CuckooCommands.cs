using NRedisStack.CuckooFilter.DataTypes;
using StackExchange.Redis;
using static NRedisStack.BloomCommandsAsync;
using static NRedisStack.CuckooCommandsAsync;
using static NRedisStack.RedisStackCommands.LegacyResults;

namespace NRedisStack;

/// <summary>
/// The original synchronous Cuckoo filter surface, served from the <see cref="RespCuckoo"/> group.
/// </summary>
/// <remarks>
/// These methods send through a <b>blocking</b> context (<c>db.Context.Blocking()</c>), so every
/// <see cref="ValueTask"/> comes back already completed and reading it is not a wait.
/// </remarks>
public class CuckooCommands : CuckooCommandsAsync, ICuckooCommands
{
    private readonly IDatabase _db;
    private readonly RespCuckoo _blocking;

    public CuckooCommands(IDatabase db) : base(db)
    {
        _db = db;
        _blocking = db.Context.Blocking().Cuckoo;
    }

    private RespCuckoo Group
    {
        get
        {
            _db.SetLibraryInfoOnce();
            return _blocking;
        }
    }

    /// <inheritdoc/>
    public bool Add(RedisKey key, RedisValue item)
        => Result(Group.AddAsync(key, item));

    /// <inheritdoc/>
    public bool AddNX(RedisKey key, RedisValue item)
        => Result(Group.AddNXAsync(key, item));

    /// <inheritdoc/>
    public long Count(RedisKey key, RedisValue item)
        => Result(Group.CountAsync(key, item));

    /// <inheritdoc/>
    public bool Del(RedisKey key, RedisValue item)
        => Result(Group.DelAsync(key, item));

    /// <inheritdoc/>
    public bool Exists(RedisKey key, RedisValue item)
        => Result(Group.ExistsAsync(key, item));

    /// <inheritdoc/>
    public CuckooInformation Info(RedisKey key)
        => Result(Group.InfoAsync(key));

    /// <inheritdoc/>
    public bool[] Insert(RedisKey key, RedisValue[] items, int? capacity = null, bool nocreate = false)
        => Result(Group.InsertAsync(key, NotEmpty(items), capacity, nocreate));

    /// <inheritdoc/>
    public bool[] InsertNX(RedisKey key, RedisValue[] items, int? capacity = null, bool nocreate = false)
        => Added(Result(Group.InsertNXAsync(key, NotEmpty(items), capacity, nocreate)));

    /// <inheritdoc/>
    public bool LoadChunk(RedisKey key, long iterator, Byte[] data)
        => True(Group.LoadChunkAsync(key, iterator, data));

    /// <inheritdoc/>
    public bool[] MExists(RedisKey key, params RedisValue[] items)
        => ToArray(Group.MExistsAsync(key, NotEmpty(items)));

    /// <inheritdoc/>
    public bool Reserve(RedisKey key, long capacity,
        long? bucketSize = null, int? maxIterations = null, int? expansion = null)
        => True(Group.ReserveAsync(key, capacity, bucketSize, maxIterations, expansion));

    /// <inheritdoc/>
    public Tuple<long, Byte[]> ScanDump(RedisKey key, long iterator)
        => ToTuple(Result(Group.ScanDumpAsync(key, iterator)));
}
