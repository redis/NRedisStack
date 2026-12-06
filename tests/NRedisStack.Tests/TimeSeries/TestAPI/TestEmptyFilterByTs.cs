using NRedisStack.DataTypes;
using NRedisStack.Literals;
using NRedisStack.Literals.Enums;
using Xunit;

namespace NRedisStack.Tests.TimeSeries.TestAPI;

public class TestEmptyFilterByTs
{
    [Fact]
    public void AddFilterByTs_Empty_OmitsFilterByTs()
    {
        var args = new List<object>();
        args.AddFilterByTs(new List<TimeStamp>());
        Assert.Empty(args);
    }

    [Fact]
    public void AddFilterByTs_NonEmpty_EmitsFilterByTs()
    {
        var args = new List<object>();
        args.AddFilterByTs(new List<TimeStamp> { 1, 2 });
        Assert.Equal(new object[] { TimeSeriesArgs.FILTER_BY_TS, 1L, 2L }, args);
    }

    [Fact]
    public void BuildRangeArgs_EmptyFilterByTs_OmitsFilterByTs()
    {
        var args = TimeSeriesAux.BuildRangeArgs("k", "-", "+", false, new List<TimeStamp>(), null, null, null,
            default, null, null, false);
        Assert.DoesNotContain(TimeSeriesArgs.FILTER_BY_TS, args);
    }

    [Fact]
    public void BuildMultiRangeArgs_EmptyFilterByTs_OmitsFilterByTs()
    {
        var args = TimeSeriesAux.BuildMultiRangeArgs("-", "+", new List<string> { "l=v" },
            TimeSeriesRangeFlags.None, filterByTs: new List<TimeStamp>(), filterByValue: null, selectLabels: null,
            count: null, align: null, aggregation: default, timeBucket: null, bt: null, groupbyTuple: null);
        Assert.Equal(new object[] { "-", "+", TimeSeriesArgs.FILTER, "l=v" }, args);
    }
}
