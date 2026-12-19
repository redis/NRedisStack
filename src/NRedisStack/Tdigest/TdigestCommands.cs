using NRedisStack.Tdigest.DataTypes;
using StackExchange.Redis;
using static NRedisStack.RedisStackCommands.LegacyResults;
using static NRedisStack.TdigestCommandsAsync;

namespace NRedisStack;

/// <summary>
/// The original synchronous t-digest surface, served from the <see cref="RespTDigest"/> group.
/// </summary>
/// <remarks>
/// These methods send through a <b>blocking</b> context (<c>db.Context.Blocking()</c>), so every
/// <see cref="ValueTask"/> comes back already completed and reading it is not a wait.
/// </remarks>
public class TdigestCommands : TdigestCommandsAsync, ITdigestCommands
{
    private readonly IDatabase _db;
    private readonly RespTDigest _blocking;

    public TdigestCommands(IDatabase db) : base(db)
    {
        _db = db;
        _blocking = db.Context.Blocking().TDigest;
    }

    private RespTDigest Group
    {
        get
        {
            _db.SetLibraryInfoOnce();
            return _blocking;
        }
    }

    /// <inheritdoc/>
    public bool Add(RedisKey key, params double[] values) => True(Group.AddAsync(key, values));

    /// <inheritdoc/>
    public double[] CDF(RedisKey key, params double[] values) => Result(Group.CdfAsync(key, values));

    /// <inheritdoc/>
    public bool Create(RedisKey key, long compression = 100) => True(Group.CreateAsync(key, compression));

    /// <inheritdoc/>
    public TdigestInformation Info(RedisKey key) => Result(Group.InfoAsync(key));

    /// <inheritdoc/>
    public double Max(RedisKey key) => Result(Group.MaxAsync(key));

    /// <inheritdoc/>
    public double Min(RedisKey key) => Result(Group.MinAsync(key));

    /// <inheritdoc/>
    public bool Merge(RedisKey destinationKey, long compression = default(long), bool overide = false, params RedisKey[] sourceKeys)
        => True(Group.MergeAsync(destinationKey, NotEmpty(sourceKeys), LegacyCompression(compression), overide));

    /// <inheritdoc/>
    public double[] Quantile(RedisKey key, params double[] quantile)
        => Result(Group.QuantileAsync(key, NotEmpty(quantile, nameof(quantile))));

    /// <inheritdoc/>
    public long[] Rank(RedisKey key, params long[] values)
        => ToArray(Group.RankAsync(key, ToDoubles(NotEmpty(values, nameof(values)))));

    /// <inheritdoc/>
    public long[] RevRank(RedisKey key, params long[] values)
        => ToArray(Group.RevRankAsync(key, ToDoubles(NotEmpty(values, nameof(values)))));

    /// <inheritdoc/>
    public double[] ByRank(RedisKey key, params long[] ranks)
        => Result(Group.ByRankAsync(key, NotEmpty(ranks, nameof(ranks))));

    /// <inheritdoc/>
    public double[] ByRevRank(RedisKey key, params long[] ranks)
        => Result(Group.ByRevRankAsync(key, NotEmpty(ranks, nameof(ranks))));

    /// <inheritdoc/>
    public bool Reset(RedisKey key) => True(Group.ResetAsync(key));

    /// <inheritdoc/>
    public double TrimmedMean(RedisKey key, double lowCutQuantile, double highCutQuantile)
        => Result(Group.TrimmedMeanAsync(key, lowCutQuantile, highCutQuantile));
}
