using NRedisStack.Literals;
using NRedisStack.Literals.Enums;
using Xunit;

namespace NRedisStack.Tests.TimeSeries.TestAPI;

#pragma warning disable CS0618 // the obsolete argument-list helpers remain supported

public class TestEmptySelectLabels
{
    [Fact]
    public void AddWithLabels_EmptySelectLabels_OmitsSelectedLabels()
    {
        var args = new List<object>();
        args.AddWithLabels(null, new List<string>());
        Assert.Empty(args);
    }

    [Fact]
    public void AddWithLabels_NonEmptySelectLabels_EmitsSelectedLabels()
    {
        var args = new List<object>();
        args.AddWithLabels(null, new List<string> { "a", "b" });
        Assert.Equal(new object[] { TimeSeriesArgs.SELECTEDLABELS, "a", "b" }, args);
    }

    [Fact]
    public void BuildTsMgetArgs_EmptySelectLabels_KeepsFilterIntact()
    {
        var args = TimeSeriesAux.BuildTsMgetArgs(false, new List<string> { "l=v" }, null, new List<string>());
        Assert.Equal(new object[] { TimeSeriesArgs.FILTER, "l=v" }, args);
    }

    [Fact]
    public void BuildMultiRangeArgs_EmptySelectLabels_KeepsFilterIntact()
    {
        var args = TimeSeriesAux.BuildMultiRangeArgs("-", "+", new List<string> { "l=v" },
            TimeSeriesRangeFlags.None, filterByTs: null, filterByValue: null, selectLabels: new List<string>(),
            count: null, align: null, aggregation: default, timeBucket: null, bt: null, groupbyTuple: null);
        Assert.Equal(new object[] { "-", "+", TimeSeriesArgs.FILTER, "l=v" }, args);
    }

    [Fact]
    public void BuildMultiRangeArgs_WithLabelsAndEmptySelectLabels_EmitsWithLabels()
    {
        var args = TimeSeriesAux.BuildMultiRangeArgs("-", "+", new List<string> { "l=v" },
            TimeSeriesRangeFlags.WithLabels, filterByTs: null, filterByValue: null, selectLabels: new List<string>(),
            count: null, align: null, aggregation: default, timeBucket: null, bt: null, groupbyTuple: null);
        Assert.Equal(new object[] { "-", "+", TimeSeriesArgs.WITHLABELS, TimeSeriesArgs.FILTER, "l=v" }, args);
    }
}
