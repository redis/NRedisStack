using NRedisStack.DataTypes;
using NRedisStack.Literals.Enums;
using NRedisStack.RedisStackCommands;
using StackExchange.Redis;
using Xunit;

namespace NRedisStack.Tests.TimeSeries.TestAPI;

/// <summary>
/// The <c>db.TimeSeries</c> group, and the original-surface behaviours that changed when it was served from the group.
/// </summary>
public class TimeSeriesGroupTests(EndpointsFixture endpointsFixture) : AbstractNRedisStackTest(endpointsFixture)
{
    // the server reads every argument after LABELS as a label pair, so an option written after it is stored as a
    // label (DUPLICATE_POLICY=LAST) as well as being applied
    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task LabelsAreWrittenLast(string endpointId)
    {
        var db = GetCleanDatabase(endpointId);
        TimeSeriesLabel[] labels = [new("a", "1")];

        await db.TimeSeries.CreateAsync("{ts}group", labels: labels, uncompressed: true, duplicatePolicy: TsDuplicatePolicy.LAST,
            ignoreMaxTimeDiff: 5, ignoreMaxValDiff: 1);
        var info = await db.TimeSeries.InfoAsync("{ts}group");
        Assert.Equal(labels, info.Labels);
        Assert.Equal(TsDuplicatePolicy.LAST, info.DuplicatePolicy);

        var parameters = new TsCreateParamsBuilder().AddLabels(labels).AddUncompressed(true)
            .AddDuplicatePolicy(TsDuplicatePolicy.MAX).build();
        Assert.True(await db.TS().CreateAsync("{ts}legacy", parameters));
        info = await db.TimeSeries.InfoAsync("{ts}legacy");
        Assert.Equal(labels, info.Labels);
        Assert.Equal(TsDuplicatePolicy.MAX, info.DuplicatePolicy);

        Assert.Equal(1, (long)await db.TimeSeries.AddAsync("{ts}added", 1, 1, labels: labels, onDuplicate: TsDuplicatePolicy.MIN));
        Assert.Equal(labels, (await db.TimeSeries.InfoAsync("{ts}added")).Labels);
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task AlterLeavesOrClearsLabels(string endpointId)
    {
        var db = GetCleanDatabase(endpointId);
        TimeSeriesLabel[] labels = [new("a", "1")];
        await db.TimeSeries.CreateAsync("ts", labels: labels);

        await db.TimeSeries.AlterAsync("ts", retentionTime: 10, duplicatePolicy: TsDuplicatePolicy.LAST);
        var info = await db.TimeSeries.InfoAsync("ts");
        Assert.Equal(labels, info.Labels);
        Assert.Equal(TsDuplicatePolicy.LAST, info.DuplicatePolicy);

        await db.TimeSeries.AlterAsync("ts", labels: []);
        Assert.Empty((await db.TimeSeries.InfoAsync("ts")).Labels!);
    }

    // previously the builder flattened the options into a list it then mutated, so the second send carried the key twice
    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task ParamsCanBeReused(string endpointId)
    {
        var db = GetCleanDatabase(endpointId);
        var parameters = new TsAddParamsBuilder().AddTimestamp(1).AddValue(2)
            .AddOnDuplicate(TsDuplicatePolicy.LAST).build();
        Assert.Equal(1, (long)await db.TS().AddAsync("{ts}a", parameters));
        Assert.Equal(1, (long)await db.TS().AddAsync("{ts}b", parameters));
        Assert.Equal(1, (long)db.TS().Add("{ts}b", parameters));
        Assert.Equal(2, (await db.TimeSeries.GetAsync("{ts}b"))!.Val);
    }

    // previously TsIncrByParamsBuilder.AddDuplicatePolicy was accepted and silently not sent
    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task IncrBySendsTheDuplicatePolicy(string endpointId)
    {
        var db = GetCleanDatabase(endpointId);
        var parameters = new TsIncrByParamsBuilder().AddValue(1).AddDuplicatePolicy(TsDuplicatePolicy.MIN).build();
        await db.TS().IncrByAsync("ts", parameters);
        Assert.Equal(TsDuplicatePolicy.MIN, (await db.TimeSeries.InfoAsync("ts")).DuplicatePolicy);

        await db.TimeSeries.DecrByAsync("ts2", 1, duplicatePolicy: TsDuplicatePolicy.MAX);
        Assert.Equal(TsDuplicatePolicy.MAX, (await db.TimeSeries.InfoAsync("ts2")).DuplicatePolicy);
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task MAddReportsARejectedSample(string endpointId)
    {
        var db = GetCleanDatabase(endpointId);
        Assert.Empty(await db.TimeSeries.MAddAsync([]));

        // TS.MADD does not create a series, so both exist first
        await db.TimeSeries.CreateAsync("{ts}a", duplicatePolicy: TsDuplicatePolicy.BLOCK);
        await db.TimeSeries.CreateAsync("{ts}b");
        await db.TimeSeries.AddAsync("{ts}a", 1, 1);
        var ex = await Assert.ThrowsAsync<RedisServerException>(async () =>
            await db.TimeSeries.MAddAsync([("{ts}b", 1, 1), ("{ts}a", 1, 2)]));
        Assert.Contains("DUPLICATE", ex.Message, StringComparison.OrdinalIgnoreCase);

        // the accepted sample is still written
        Assert.Equal(1, (await db.TimeSeries.GetAsync("{ts}b"))!.Val);
    }

    // every token we send as a [Resp] fragment comes back through the [AsciiHash] parsers, in both protocols
    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task EveryAggregatorAndPolicyRoundTrips(string endpointId)
    {
        var db = GetCleanDatabase(endpointId);
        await db.TimeSeries.CreateAsync("{ts}source");
        var aggregations = (TsAggregation[])Enum.GetValues(typeof(TsAggregation));
        foreach (var aggregation in aggregations)
        {
            RedisKey destination = $"{{ts}}{aggregation}";
            await db.TimeSeries.CreateAsync(destination);
            await db.TimeSeries.CreateRuleAsync("{ts}source", new TimeSeriesRule(destination!, 1000, aggregation));
        }
        var rules = (await db.TimeSeries.InfoAsync("{ts}source")).Rules!;
        Assert.Equal(aggregations, rules.Select(r => r.Aggregation).OrderBy(a => a));

        foreach (TsDuplicatePolicy policy in Enum.GetValues(typeof(TsDuplicatePolicy)))
        {
            RedisKey key = $"{{ts}}policy-{policy}";
            await db.TimeSeries.CreateAsync(key, duplicatePolicy: policy);
            Assert.Equal(policy, (await db.TimeSeries.InfoAsync(key)).DuplicatePolicy);
        }
    }

    // standalone only: the filter queries name no key, so on a cluster they see whichever shard they reach
    [Fact]
    public async Task ReadsRoundTrip()
    {
        var db = GetCleanDatabase();
        var ts = db.TimeSeries;

        await ts.CreateAsync("{ts}a", labels: [new("kind", "group-test"), new("n", "a")]);
        await ts.CreateAsync("{ts}b", labels: [new("kind", "group-test"), new("n", "b")]);
        Assert.Null(await ts.GetAsync("{ts}a"));
        await ts.MAddAsync([("{ts}a", 1, 1.5), ("{ts}a", 2, double.NaN), ("{ts}b", 2, 4)]);

        var range = await ts.RangeAsync("{ts}a", "-", "+");
        Assert.Equal([1L, 2], range.Select(t => (long)t.Time));
        Assert.True(double.IsNaN(range[1].Val));
        Assert.Equal(1.5, (await ts.RevRangeAsync("{ts}a", "-", "+", count: 2))[1].Val);

        var rows = await ts.NRangeAsync(["{ts}a", "{ts}b"], "-", "+");
        Assert.Equal(2, rows.Length);

        var mget = await ts.MGetAsync(["kind=group-test"], withLabels: true);
        Assert.Equal(2, mget.Length);
        Assert.All(mget, m => Assert.Contains(m.labels, l => l.Key == "n"));

        var mrange = await ts.MRangeAsync("-", "+", ["kind=group-test"], TimeSeriesRangeFlags.WithLabels);
        Assert.Equal(2, mrange.Length);

        var grouped = await ts.MRangeAsync("-", "+", ["kind=group-test"], groupBy: ("kind", TsReduce.Sum));
        Assert.Equal(4, Assert.Single(grouped).values.Single(v => v.Time == 2).Val);

        Assert.Equal(["{ts}a", "{ts}b"], (await ts.QueryIndexAsync(["kind=group-test"])).OrderBy(x => x));
        Assert.Contains("n", await ts.QueryLabelNamesAsync(["kind=group-test"]));
        Assert.Equal(["a", "b"], (await ts.QueryLabelValuesAsync("n", ["kind=group-test"])).OrderBy(x => x));

        var info = await ts.InfoAsync("{ts}a", debug: true);
        Assert.Equal(2, info.TotalSamples);
        Assert.NotNull(info.Chunks);
    }
}
