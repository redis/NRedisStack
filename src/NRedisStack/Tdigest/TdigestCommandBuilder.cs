using NRedisStack.RedisStackCommands;
using StackExchange.Redis;
using static NRedisStack.TDigestGroup;

namespace NRedisStack;

/// <summary>
/// The t-digest commands as <see cref="SerializedCommand"/> values.
/// </summary>
/// <remarks>
/// Superseded by the <c>db.TDigest</c> command group. Each builder renders the group's own request and reads it
/// back (see <see cref="LegacyCommand"/>), so what it describes is exactly what the group sends.
/// </remarks>
[Obsolete("The command builders are superseded by the command groups (db.TDigest); they will be removed in a future version.")]
public static class TdigestCommandBuilder
{
    public static SerializedCommand Add(RedisKey key, params double[] values)
    {
        var frame = AddFrame(LegacyCommand.Context, key, values);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand CDF(RedisKey key, params double[] values)
    {
        var frame = CdfFrame(LegacyCommand.Context, key, values);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand Create(RedisKey key, long compression = 100)
    {
        var frame = CreateFrame(LegacyCommand.Context, key, compression);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand Info(RedisKey key)
    {
        var frame = InfoFrame(LegacyCommand.Context, key);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand Max(RedisKey key)
    {
        var frame = MaxFrame(LegacyCommand.Context, key);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand Min(RedisKey key)
    {
        var frame = MinFrame(LegacyCommand.Context, key);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand Merge(RedisKey destinationKey, long compression = default(long), bool overide = false, params RedisKey[] sourceKeys)
    {
        if (sourceKeys.Length < 1) throw new ArgumentOutOfRangeException(nameof(sourceKeys));

        var frame = MergeFrame(LegacyCommand.Context, destinationKey, sourceKeys, TdigestCommandsAsync.LegacyCompression(compression), overide);
        return LegacyCommand.From(CommandCategories.WriteAccumulating, ref frame);
    }

    public static SerializedCommand Quantile(RedisKey key, params double[] quantile)
    {
        if (quantile.Length < 1) throw new ArgumentOutOfRangeException(nameof(quantile));

        var frame = QuantileFrame(LegacyCommand.Context, key, quantile);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand Rank(RedisKey key, params long[] values)
    {
        if (values.Length < 1) throw new ArgumentOutOfRangeException(nameof(values));

        var frame = RankFrame(LegacyCommand.Context, key, TdigestCommandsAsync.ToDoubles(values));
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand RevRank(RedisKey key, params long[] values)
    {
        if (values.Length < 1) throw new ArgumentOutOfRangeException(nameof(values));

        var frame = RevRankFrame(LegacyCommand.Context, key, TdigestCommandsAsync.ToDoubles(values));
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand ByRank(RedisKey key, params long[] ranks)
    {
        if (ranks.Length < 1) throw new ArgumentOutOfRangeException(nameof(ranks));

        var frame = ByRankFrame(LegacyCommand.Context, key, ranks);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand ByRevRank(RedisKey key, params long[] ranks)
    {
        if (ranks.Length < 1) throw new ArgumentOutOfRangeException(nameof(ranks));

        var frame = ByRevRankFrame(LegacyCommand.Context, key, ranks);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }

    public static SerializedCommand Reset(RedisKey key)
    {
        var frame = ResetFrame(LegacyCommand.Context, key);
        return LegacyCommand.From(CommandCategories.WriteLastWins, ref frame);
    }

    public static SerializedCommand TrimmedMean(RedisKey key, double lowCutQuantile, double highCutQuantile)
    {
        var frame = TrimmedMeanFrame(LegacyCommand.Context, key, lowCutQuantile, highCutQuantile);
        return LegacyCommand.From(CommandCategories.ReadOnly, ref frame);
    }
}
