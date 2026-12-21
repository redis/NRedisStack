using NRedisStack.CuckooFilter.DataTypes;
using NRedisStack.RedisStackCommands;
using StackExchange.Redis;
using Xunit;

namespace NRedisStack.Tests.CuckooFilter;

/// <summary>
/// What the <c>db.Cuckoo</c> group reports for a full filter, where the protocols disagree: <c>CF.INSERT</c>
/// answers -1 on RESP2 but <c>false</c> on RESP3, while <c>CF.INSERTNX</c> answers 1/0/-1 on both.
/// </summary>
public class CuckooGroupTests(EndpointsFixture endpointsFixture) : AbstractNRedisStackTest(endpointsFixture)
{
    private const string Key = "cf-full";

    // capacity 2, one item per bucket, one swap and no expansion: full after a couple of items
    private static Task FillableFilter(RespCuckoo cf)
        => cf.ReserveAsync(Key, 2, bucketSize: 1, maxIterations: 1, expansion: 0).AsTask();

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task InsertReportsAFullFilterAsNotAdded(string endpointId)
    {
        var cf = GetCleanDatabase(endpointId).Cuckoo;
        await FillableFilter(cf);

        var added = await cf.InsertAsync(Key, ["a", "b", "c", "d", "e", "f", "g", "h"]);

        Assert.True(added[0]);
        Assert.Contains(false, added);
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task InsertNXDistinguishesExistsFromFull(string endpointId)
    {
        var cf = GetCleanDatabase(endpointId).Cuckoo;
        await FillableFilter(cf);
        await cf.InsertAsync(Key, ["a", "b", "c", "d", "e", "f", "g", "h"]);

        var results = await cf.InsertNXAsync(Key, ["a", "zz", "yy"]);

        Assert.Equal(CuckooInsertResult.Exists, results[0]);
        Assert.Contains(CuckooInsertResult.Full, results);
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task LegacyInsertNXStillReportsOnlyAdded(string endpointId)
    {
        var db = GetCleanDatabase(endpointId);
        await FillableFilter(db.Cuckoo);
        var cf = db.CF();

        Assert.Equal(new[] { true, false }, await cf.InsertNXAsync(Key, ["a", "a"]));
    }
}
