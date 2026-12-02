using NRedisStack.Literals;
using Xunit;

namespace NRedisStack.Tests.TimeSeries.TestDataTypes;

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
}
