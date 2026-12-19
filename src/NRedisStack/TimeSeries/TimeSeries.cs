using StackExchange.Redis;

namespace NRedisStack;

/// <summary>
/// The time series command group: <c>db.TimeSeries.AddAsync(...)</c>.
/// </summary>
/// <remarks>
/// A context plus a name, and nothing else; the commands are extension methods on this type (see
/// <see cref="TimeSeriesGroup"/>).
/// </remarks>
public readonly struct RespTimeSeries
{
    /// <summary>Group the time series commands of a context.</summary>
    /// <param name="context">The context to send through.</param>
    public RespTimeSeries(RespContext context) => Context = context;

    /// <summary>The context these commands are sent through.</summary>
    internal readonly RespContext Context;
}

public static partial class RedisStackExtensions
{
    extension<TTarget>(TTarget target) where TTarget : IRespKeyspaceTarget
    {
        /// <summary>The time series commands.</summary>
        public RespTimeSeries TimeSeries => new((RespContext)target.Context);
    }
}
