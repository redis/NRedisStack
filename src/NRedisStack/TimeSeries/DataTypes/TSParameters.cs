using NRedisStack.DataTypes;
using NRedisStack.Literals.Enums;
using NRedisStack.RedisStackCommands;
using StackExchange.Redis;

namespace NRedisStack;

/// <summary>
/// The options of a time series write, as built by one of the <c>Ts...ParamsBuilder</c> types.
/// </summary>
/// <remarks>
/// Held as values rather than as a rendered argument list, so the command group renders them, in its own
/// order: <c>LABELS</c> last, since the server reads everything after it as labels.
/// </remarks>
public class TsBaseParams
{
    internal TsBaseParams(in TimeSeriesGroup.WriteOptions options, IReadOnlyCollection<TimeSeriesLabel>? labels)
    {
        Options = options;
        Labels = labels is null ? null : [.. labels];
    }

    internal TimeSeriesGroup.WriteOptions Options { get; }

    /// <summary>The labels; <see langword="null"/> when none were given, which for ALTER differs from empty.</summary>
    internal TimeSeriesLabel[]? Labels { get; }
}

public class TsCreateParams : TsBaseParams
{
    internal TsCreateParams(in TimeSeriesGroup.WriteOptions options, IReadOnlyCollection<TimeSeriesLabel>? labels)
        : base(options, labels) { }
}

public class TsAlterParams : TsBaseParams
{
    internal TsAlterParams(in TimeSeriesGroup.WriteOptions options, IReadOnlyCollection<TimeSeriesLabel>? labels)
        : base(options, labels) { }
}

public class TsAddParams : TsBaseParams
{
    internal TsAddParams(TimeStamp timestamp, double value, in TimeSeriesGroup.WriteOptions options, IReadOnlyCollection<TimeSeriesLabel>? labels)
        : base(options, labels)
    {
        Timestamp = timestamp;
        Value = value;
        Category = ResolveCategory(timestamp, options.DuplicatePolicy);
    }

    internal TimeStamp Timestamp { get; }

    internal double Value { get; }

    /// <summary>
    /// The side-effect category of the TS.ADD this describes; see <see cref="ResolveCategory"/>.
    /// </summary>
    internal CommandFlags Category { get; }

    /// <summary>
    /// How a replayed TS.ADD behaves, which depends on the timestamp and on the *effective* duplicate
    /// policy for the sample.
    /// </summary>
    /// <remarks>
    /// Only an explicit <c>ON_DUPLICATE</c> lets us reason about this, because it overrides whatever the
    /// series was created with. Absent one, the series' stored <c>DUPLICATE_POLICY</c> (or the
    /// database-wide default) decides, and that is server-side state we cannot see from here - it could
    /// be <c>SUM</c> - so we have to assume the worst.
    /// </remarks>
    internal static CommandFlags ResolveCategory(TimeStamp timestamp, TsDuplicatePolicy? policy)
    {
        // "*" means the server assigns the timestamp, so each attempt appends a *new* sample
        if (timestamp.IsStar) return CommandCategories.WriteAccumulating;

        return policy switch
        {
            // re-applying the same value at the same timestamp is a no-op under all of these
            TsDuplicatePolicy.LAST or TsDuplicatePolicy.FIRST
                or TsDuplicatePolicy.MIN or TsDuplicatePolicy.MAX => CommandCategories.WriteLastWins,

            // BLOCK deliberately stays out of WriteLastWins: it does not double-apply, but it *errors* on
            // a duplicate, so replaying a write that actually succeeded (and whose reply was merely lost)
            // would surface a spurious error rather than succeeding idempotently. That is worse for the
            // caller than not retrying at all.
            //
            // SUM adds the value again, and null means the series' stored policy governs - which may be SUM.
            _ => CommandCategories.WriteAccumulating,
        };
    }
}

public class TsIncrByParams : TsBaseParams
{
    internal TsIncrByParams(double value, TimeStamp? timestamp, in TimeSeriesGroup.WriteOptions options, IReadOnlyCollection<TimeSeriesLabel>? labels)
        : base(options, labels)
    {
        Value = value;
        Timestamp = timestamp;
    }

    internal double Value { get; }

    internal TimeStamp? Timestamp { get; }
}

public class TsDecrByParams : TsIncrByParams
{
    internal TsDecrByParams(double value, TimeStamp? timestamp, in TimeSeriesGroup.WriteOptions options, IReadOnlyCollection<TimeSeriesLabel>? labels)
        : base(value, timestamp, options, labels) { }
}
