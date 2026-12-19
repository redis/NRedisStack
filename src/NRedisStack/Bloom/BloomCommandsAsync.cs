using NRedisStack.Bloom.DataTypes;
using StackExchange.Redis;
using static NRedisStack.RedisStackCommands.LegacyResults;

namespace NRedisStack;

/// <summary>
/// The original Bloom filter surface, served from the <see cref="RespBloom"/> group.
/// </summary>
/// <remarks>
/// Every method here is a thin proxy: <c>db.Bloom.XxxAsync(...)</c> plus whatever adaptation the old signature
/// needs. New code should use the group, whose <see cref="ValueTask"/> methods take a flags argument and a
/// cancellation token. <c>db.AsTask(...)</c> returns the task <see cref="IDatabaseAsync"/>'s own methods would.
/// </remarks>
public class BloomCommandsAsync : IBloomCommandsAsync
{
    private readonly IDatabaseAsync _db;
    private readonly RespBloom _group;

    public BloomCommandsAsync(IDatabaseAsync db)
    {
        _db = db;
        _group = db.Bloom;
    }

    private RespBloom Group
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
    public Task<long> CardAsync(RedisKey key)
        => _db.AsTask(Group.CardAsync(key));

    /// <inheritdoc/>
    public Task<bool> ExistsAsync(RedisKey key, RedisValue item)
        => _db.AsTask(Group.ExistsAsync(key, item));

    /// <inheritdoc/>
    public Task<BloomInformation> InfoAsync(RedisKey key)
        => _db.AsTask(Group.InfoAsync(key));

    /// <inheritdoc/>
    public Task<bool[]> InsertAsync(RedisKey key, RedisValue[] items, int? capacity = null,
        double? error = null, int? expansion = null,
        bool nocreate = false, bool nonscaling = false)
        => _db.AsTask(ToArrayAsync(Group.InsertAsync(key, NotEmpty(items), capacity, error, expansion, nocreate, nonscaling)));

    /// <inheritdoc/>
    public Task<bool> LoadChunkAsync(RedisKey key, long iterator, Byte[] data)
        => _db.AsTask(TrueAsync(Group.LoadChunkAsync(key, iterator, data)));

    /// <inheritdoc/>
    public Task<bool[]> MAddAsync(RedisKey key, params RedisValue[] items)
        => _db.AsTask(ToArrayAsync(Group.MAddAsync(key, NotEmpty(items))));

    /// <inheritdoc/>
    public Task<bool[]> MExistsAsync(RedisKey key, RedisValue[] items)
        => _db.AsTask(ToArrayAsync(Group.MExistsAsync(key, NotEmpty(items))));

    /// <inheritdoc/>
    public Task<bool> ReserveAsync(RedisKey key, double errorRate, long capacity,
        int? expansion = null, bool nonscaling = false)
        => _db.AsTask(TrueAsync(Group.ReserveAsync(key, errorRate, capacity, expansion, nonscaling)));

    /// <inheritdoc/>
    public Task<Tuple<long, Byte[]>> ScanDumpAsync(RedisKey key, long iterator)
        => _db.AsTask(ToTupleAsync(Group.ScanDumpAsync(key, iterator)));

    // the old surface rejected an empty item list rather than skipping the round trip
    internal static RedisValue[] NotEmpty(RedisValue[] items, string paramName = "items")
        => items.Length < 1 ? throw new ArgumentOutOfRangeException(paramName) : items;

    internal static Tuple<long, byte[]> ToTuple(ScanDumpChunk chunk) => new(chunk.Iterator, chunk.Data!);

    internal static async ValueTask<Tuple<long, byte[]>> ToTupleAsync(ValueTask<ScanDumpChunk> pending)
        => ToTuple(await pending.ConfigureAwait(false));
}
