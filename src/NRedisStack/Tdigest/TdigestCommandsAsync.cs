using NRedisStack.Tdigest.DataTypes;
using StackExchange.Redis;
using static NRedisStack.RedisStackCommands.LegacyResults;

namespace NRedisStack;

/// <summary>
/// The original t-digest surface, served from the <see cref="RespTDigest"/> group.
/// </summary>
/// <remarks>
/// Every method here is a thin proxy: <c>db.TDigest.XxxAsync(...)</c> plus whatever adaptation the old signature
/// needs. New code should use the group, whose <see cref="ValueTask"/> methods take a flags argument and a
/// cancellation token.
/// </remarks>
public class TdigestCommandsAsync : ITdigestCommandsAsync
{
    private readonly IDatabaseAsync _db;
    private readonly RespTDigest _group;

    public TdigestCommandsAsync(IDatabaseAsync db)
    {
        _db = db;
        _group = db.TDigest;
    }

    private RespTDigest Group
    {
        get
        {
            _db.SetLibraryInfoOnce();
            return _group;
        }
    }

    /// <inheritdoc/>
    public Task<bool> AddAsync(RedisKey key, params double[] values)
        => _db.AsTask(TrueAsync(Group.AddAsync(key, values)));

    /// <inheritdoc/>
    public Task<double[]> CDFAsync(RedisKey key, params double[] values)
        => _db.AsTask(Group.CdfAsync(key, values));

    /// <inheritdoc/>
    public Task<bool> CreateAsync(RedisKey key, long compression = 100)
        => _db.AsTask(TrueAsync(Group.CreateAsync(key, compression)));

    /// <inheritdoc/>
    public Task<TdigestInformation> InfoAsync(RedisKey key)
        => _db.AsTask(Group.InfoAsync(key));

    /// <inheritdoc/>
    public Task<double> MaxAsync(RedisKey key)
        => _db.AsTask(Group.MaxAsync(key));

    /// <inheritdoc/>
    public Task<double> MinAsync(RedisKey key)
        => _db.AsTask(Group.MinAsync(key));

    /// <inheritdoc/>
    public Task<bool> MergeAsync(RedisKey destinationKey, long compression = default(long), bool overide = false, params RedisKey[] sourceKeys)
        => _db.AsTask(TrueAsync(Group.MergeAsync(destinationKey, NotEmpty(sourceKeys), LegacyCompression(compression), overide)));

    /// <inheritdoc/>
    public Task<double[]> QuantileAsync(RedisKey key, params double[] quantile)
        => _db.AsTask(Group.QuantileAsync(key, NotEmpty(quantile, nameof(quantile))));

    /// <inheritdoc/>
    public Task<long[]> RankAsync(RedisKey key, params long[] values)
        => _db.AsTask(ToArrayAsync(Group.RankAsync(key, ToDoubles(NotEmpty(values, nameof(values))))));

    /// <inheritdoc/>
    public Task<long[]> RevRankAsync(RedisKey key, params long[] values)
        => _db.AsTask(ToArrayAsync(Group.RevRankAsync(key, ToDoubles(NotEmpty(values, nameof(values))))));

    /// <inheritdoc/>
    public Task<double[]> ByRankAsync(RedisKey key, params long[] ranks)
        => _db.AsTask(Group.ByRankAsync(key, NotEmpty(ranks, nameof(ranks))));

    /// <inheritdoc/>
    public Task<double[]> ByRevRankAsync(RedisKey key, params long[] ranks)
        => _db.AsTask(Group.ByRevRankAsync(key, NotEmpty(ranks, nameof(ranks))));

    /// <inheritdoc/>
    public Task<bool> ResetAsync(RedisKey key)
        => _db.AsTask(TrueAsync(Group.ResetAsync(key)));

    /// <inheritdoc/>
    public Task<double> TrimmedMeanAsync(RedisKey key, double lowCutQuantile, double highCutQuantile)
        => _db.AsTask(Group.TrimmedMeanAsync(key, lowCutQuantile, highCutQuantile));

    // the old surface took 0 to mean "no COMPRESSION argument"
    internal static long? LegacyCompression(long compression) => compression == default ? null : compression;

    // TDIGEST.RANK and REVRANK take floating-point values; the old surface typed them as long
    internal static double[] ToDoubles(long[] values)
    {
        var result = new double[values.Length];
        for (int i = 0; i < result.Length; i++)
        {
            result[i] = values[i];
        }
        return result;
    }

    // the old surface rejected an empty list rather than skipping the round trip
    internal static T[] NotEmpty<T>(T[] values, string paramName = "sourceKeys")
        => values.Length < 1 ? throw new ArgumentOutOfRangeException(paramName) : values;
}
