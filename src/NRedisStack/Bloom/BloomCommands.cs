using NRedisStack.Bloom.DataTypes;
using StackExchange.Redis;
using static NRedisStack.BloomCommandsAsync;
using static NRedisStack.RedisStackCommands.LegacyResults;

namespace NRedisStack;

/// <summary>
/// The original synchronous Bloom filter surface, served from the <see cref="RespBloom"/> group.
/// </summary>
/// <remarks>
/// The group is async-only, as StackExchange.Redis's own groups are. These methods send through a
/// <b>blocking</b> context (<c>db.Context.Blocking()</c>), so every <see cref="ValueTask"/> comes back already
/// completed and reading it is not a wait.
/// </remarks>
public class BloomCommands : BloomCommandsAsync, IBloomCommands
{
    private readonly IDatabase _db;
    private readonly RespBloom _blocking;

    public BloomCommands(IDatabase db) : base(db)
    {
        _db = db;
        _blocking = db.Context.Blocking().Bloom;
    }

    private RespBloom Group
    {
        get
        {
            _db.SetLibraryInfoOnce();
            return _blocking;
        }
    }

    /// <inheritdoc/>
    public bool Add(RedisKey key, RedisValue item) => Result(Group.AddAsync(key, item));

    /// <inheritdoc/>
    public long Card(RedisKey key) => Result(Group.CardAsync(key));

    /// <inheritdoc/>
    public bool Exists(RedisKey key, RedisValue item) => Result(Group.ExistsAsync(key, item));

    /// <inheritdoc/>
    public BloomInformation Info(RedisKey key) => Result(Group.InfoAsync(key));

    /// <inheritdoc/>
    public bool[] Insert(RedisKey key, RedisValue[] items, int? capacity = null,
        double? error = null, int? expansion = null,
        bool nocreate = false, bool nonscaling = false)
        => ToArray(Group.InsertAsync(key, NotEmpty(items), capacity, error, expansion, nocreate, nonscaling));

    /// <inheritdoc/>
    public bool LoadChunk(RedisKey key, long iterator, Byte[] data)
        => True(Group.LoadChunkAsync(key, iterator, data));

    /// <inheritdoc/>
    public bool[] MAdd(RedisKey key, params RedisValue[] items)
        => ToArray(Group.MAddAsync(key, NotEmpty(items)));

    /// <inheritdoc/>
    public bool[] MExists(RedisKey key, RedisValue[] items)
        => ToArray(Group.MExistsAsync(key, NotEmpty(items)));

    /// <inheritdoc/>
    public bool Reserve(RedisKey key, double errorRate, long capacity,
        int? expansion = null, bool nonscaling = false)
        => True(Group.ReserveAsync(key, errorRate, capacity, expansion, nonscaling));

    /// <inheritdoc/>
    public Tuple<long, Byte[]> ScanDump(RedisKey key, long iterator)
        => ToTuple(Result(Group.ScanDumpAsync(key, iterator)));
}
