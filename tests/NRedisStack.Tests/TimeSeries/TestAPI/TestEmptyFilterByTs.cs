using NRedisStack.DataTypes;
using NRedisStack.Literals;
using NRedisStack.Literals.Enums;
using Xunit;

namespace NRedisStack.Tests.TimeSeries.TestAPI;

#pragma warning disable CS0618 // the obsolete argument-list helpers remain supported

public class TestEmptyFilterByTs
{
    [Fact]
    public void AddFilterByTs_Empty_Throws()
    {
        var args = new List<object>();
        Assert.Throws<ArgumentException>(() => args.AddFilterByTs(new List<TimeStamp>()));
    }

    [Fact]
    public void AddFilterByTs_NonEmpty_EmitsFilterByTs()
    {
        var args = new List<object>();
        args.AddFilterByTs(new List<TimeStamp> { 1, 2 });
        Assert.Equal(new object[] { TimeSeriesArgs.FILTER_BY_TS, 1L, 2L }, args);
    }

    [Fact]
    public void BuildRangeArgs_EmptyFilterByTs_Throws()
    {
        Assert.Throws<ArgumentException>(() => TimeSeriesAux.BuildRangeArgs("k", "-", "+", false, new List<TimeStamp>(), null, null, null,
            default, null, null, false));
    }

    [Fact]
    public void BuildMultiRangeArgs_EmptyFilterByTs_Throws()
    {
        Assert.Throws<ArgumentException>(() => TimeSeriesAux.BuildMultiRangeArgs("-", "+", new List<string> { "l=v" },
            TimeSeriesRangeFlags.None, filterByTs: new List<TimeStamp>(), filterByValue: null, selectLabels: null,
            count: null, align: null, aggregation: default, timeBucket: null, bt: null, groupbyTuple: null));
    }
}
