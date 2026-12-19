using NRedisStack.CuckooFilter.DataTypes;
using NRedisStack.DataTypes;
using NRedisStack.Literals.Enums;
using NRedisStack.RedisStackCommands;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using Xunit;

namespace NRedisStack.Tests;

/// <summary>
/// Which arguments are keys, checked against a real cluster rather than trusted from a signature.
/// </summary>
/// <remarks>
/// <para>
/// Every send here uses <see cref="CommandFlags.NoRedirect"/>, so a command routed to the wrong node fails with
/// <c>MOVED</c> instead of being quietly re-sent. The keys are spread across many hash slots, so that a command
/// cannot be right by accident because everything happened to land on one node.
/// </para>
/// <para>
/// An argument counts as a key when the server resolves it in the keyspace of the command's slot, whether or
/// not the module's key spec declares it. <c>CMS.MERGE</c> declares only its destination, but its sources are
/// looked up in the destination's slot (a source in another slot reads as missing, even on the same node). So
/// they are keys for prefixing, and they belong in the slot check: a cross-slot merge can never succeed.
/// </para>
/// </remarks>
public class KeyRoutingTests(EndpointsFixture endpointsFixture) : AbstractNRedisStackTest(endpointsFixture)
{
    private const int Spread = 48; // hash tags spread over all three primaries many times

    private IDatabase ClusterDatabase(string endpointId)
    {
        Assert.SkipWhen(endpointId != EndpointsFixture.Env.Cluster, "routing is only observable on a cluster");
        return GetCleanDatabase(endpointId);
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task CmsMergeRoutesByItsKeys(string endpointId)
    {
        var db = ClusterDatabase(endpointId);
        var cms = db.CountMinSketch;
        const CommandFlags flags = CommandFlags.NoRedirect;

        for (int i = 0; i < Spread; i++)
        {
            RedisKey dest = $"{{r{i}}}dest", source = $"{{r{i}}}source";
            await cms.InitByDimAsync(dest, 16, 4, flags: flags);
            await cms.InitByDimAsync(source, 16, 4, flags: flags);
            await cms.IncrByAsync(source, "x", i + 1, flags);

            await cms.MergeAsync(dest, [source], flags: flags);

            using var counts = await cms.QueryAsync(dest, ["x"], flags);
            Assert.Equal(i + 1, counts.Span[0]);
        }
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task CmsMergeSourcesArePrefixed(string endpointId)
    {
        var db = ClusterDatabase(endpointId);
        var cms = db.WithKeyPrefix("pfx:").CountMinSketch;
        const CommandFlags flags = CommandFlags.NoRedirect;

        for (int i = 0; i < Spread; i++)
        {
            RedisKey dest = $"{{p{i}}}dest", source = $"{{p{i}}}source";
            await cms.InitByDimAsync(dest, 16, 4, flags: flags);
            await cms.InitByDimAsync(source, 16, 4, flags: flags);
            await cms.IncrByAsync(source, "x", 2, flags);

            // an unprefixed source would be missing, and the merge would fail
            await cms.MergeAsync(dest, [source], flags: flags);
            Assert.True(await db.KeyExistsAsync($"pfx:{{p{i}}}source"));
        }
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task CmsMergeAcrossSlotsFailsBeforeSending(string endpointId)
    {
        var db = ClusterDatabase(endpointId);
        var ex = await Assert.ThrowsAnyAsync<Exception>(async () =>
            await db.CountMinSketch.MergeAsync("{a}dest", ["{b}source"], flags: CommandFlags.NoRedirect));
        Assert.Contains("slot", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("MOVED", ex.Message);
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task BloomRoutesByItsKey(string endpointId)
    {
        var db = ClusterDatabase(endpointId);
        var bf = db.WithKeyPrefix("pfx:").Bloom;
        const CommandFlags flags = CommandFlags.NoRedirect;

        for (int i = 0; i < Spread; i++)
        {
            RedisKey key = $"bf{i}", copy = $"bf{i}copy";
            await bf.ReserveAsync(key, 0.01, 100, flags: flags);
            Assert.True(await bf.AddAsync(key, "a", flags));
            using (var added = await bf.MAddAsync(key, ["b", "c"], flags)) Assert.Equal([true, true], added.ToArray());
            using (var inserted = await bf.InsertAsync(key, ["d"], flags: flags)) Assert.True(inserted.Span[0]);
            Assert.True(await bf.ExistsAsync(key, "a", flags));
            using (var exists = await bf.MExistsAsync(key, ["b", "z"], flags)) Assert.True(exists.Span[0]);
            Assert.Equal(4, await bf.CardAsync(key, flags));
            Assert.Equal(4, (await bf.InfoAsync(key, flags)).NumberOfItemsInserted);

            var chunk = await bf.ScanDumpAsync(key, 0, flags);
            while (!chunk.IsComplete)
            {
                await bf.LoadChunkAsync(copy, chunk.Iterator, chunk.Data, flags);
                chunk = await bf.ScanDumpAsync(key, chunk.Iterator, flags);
            }
            Assert.True(await bf.ExistsAsync(copy, "d", flags));
            Assert.True(await db.KeyExistsAsync($"pfx:bf{i}copy"));
        }
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task CuckooRoutesByItsKey(string endpointId)
    {
        var db = ClusterDatabase(endpointId);
        var cf = db.WithKeyPrefix("pfx:").Cuckoo;
        const CommandFlags flags = CommandFlags.NoRedirect;

        for (int i = 0; i < Spread; i++)
        {
            RedisKey key = $"cf{i}", copy = $"cf{i}copy";
            await cf.ReserveAsync(key, 100, flags: flags);
            Assert.True(await cf.AddAsync(key, "a", flags));
            Assert.False(await cf.AddNXAsync(key, "a", flags));
            Assert.Equal(new[] { true }, await cf.InsertAsync(key, ["b"], flags: flags));
            Assert.Equal(new[] { CuckooInsertResult.Added }, await cf.InsertNXAsync(key, ["c"], flags: flags));
            Assert.True(await cf.ExistsAsync(key, "a", flags));
            using (var exists = await cf.MExistsAsync(key, ["b", "z"], flags)) Assert.Equal([true, false], exists.ToArray());
            Assert.Equal(1, await cf.CountAsync(key, "a", flags));
            Assert.True(await cf.DelAsync(key, "a", flags));
            Assert.Equal(2, (await cf.InfoAsync(key, flags)).NumberOfItemsInserted); // three added, one deleted

            var chunk = await cf.ScanDumpAsync(key, 0, flags);
            while (!chunk.IsComplete)
            {
                await cf.LoadChunkAsync(copy, chunk.Iterator, chunk.Data, flags);
                chunk = await cf.ScanDumpAsync(key, chunk.Iterator, flags);
            }
            Assert.True(await cf.ExistsAsync(copy, "c", flags));
            Assert.True(await db.KeyExistsAsync($"pfx:cf{i}copy"));
        }
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task TopKRoutesByItsKey(string endpointId)
    {
        var db = ClusterDatabase(endpointId);
        var topK = db.WithKeyPrefix("pfx:").TopK;
        const CommandFlags flags = CommandFlags.NoRedirect;

        for (int i = 0; i < Spread; i++)
        {
            RedisKey key = $"topk{i}";
            await topK.ReserveAsync(key, 2, flags: flags);
            using (var evicted = await topK.AddAsync(key, ["a", "b", "a"], flags)) Assert.True(evicted.Span[0].IsNull);
            using (var evicted = await topK.IncrByAsync(key, [("c", 10)], flags)) Assert.Equal("b", evicted.Span[0]);
            Assert.True(await topK.QueryAsync(key, "c", flags));
            using (var found = await topK.QueryAsync(key, ["a", "zz"], flags)) Assert.Equal([true, false], found.ToArray());
            using (var counts = await topK.CountAsync(key, ["a"], flags)) Assert.Equal(2, counts.Span[0]);
            using (var list = await topK.ListAsync(key, flags)) Assert.Equal(["c", "a"], list.ToArray().Select(v => (string)v!));
            var entries = await topK.ListWithCountAsync(key, flags);
            Assert.Equal(("c", 10L), ((string)entries[0].Item!, entries[0].Count));
            Assert.Equal(2, (await topK.InfoAsync(key, flags)).K);
            Assert.True(await db.KeyExistsAsync($"pfx:topk{i}"));
        }
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task TDigestRoutesByItsKeys(string endpointId)
    {
        var db = ClusterDatabase(endpointId);
        var td = db.WithKeyPrefix("pfx:").TDigest;
        const CommandFlags flags = CommandFlags.NoRedirect;

        for (int i = 0; i < Spread; i++)
        {
            // TDIGEST.MERGE declares its destination and every source as keys, so they share a hash tag
            RedisKey key = $"{{td{i}}}a", other = $"{{td{i}}}b", merged = $"{{td{i}}}m";
            await td.CreateAsync(key, flags: flags);
            await td.CreateAsync(other, 50, flags: flags);
            await td.AddAsync(key, [1, 2, 3], flags);
            await td.AddAsync(other, [10], flags);
            Assert.Equal(1, await td.MinAsync(key, flags));
            Assert.Equal(3, await td.MaxAsync(key, flags));
            Assert.Equal(2, await td.TrimmedMeanAsync(key, 0.1, 0.9, flags));
            Assert.Equal(3, (await td.QuantileAsync(key, [1], flags))[0]);
            Assert.Equal(1, (await td.CdfAsync(key, [99], flags))[0]);
            using (var ranks = await td.RankAsync(key, [-5, 99], flags)) Assert.Equal([-1L, 3], ranks.ToArray());
            using (var ranks = await td.RevRankAsync(key, [99], flags)) Assert.Equal(-1, ranks.Span[0]);
            Assert.Equal(double.PositiveInfinity, (await td.ByRankAsync(key, [100], flags))[0]);
            Assert.Equal(double.NegativeInfinity, (await td.ByRevRankAsync(key, [100], flags))[0]);

            await td.MergeAsync(merged, [key, other], flags: flags);
            Assert.Equal(10, await td.MaxAsync(merged, flags));
            Assert.Equal(4, (await td.InfoAsync(merged, flags)).Observations);

            await td.ResetAsync(merged, flags);
            Assert.True(double.IsNaN(await td.MinAsync(merged, flags)));
            Assert.True(await db.KeyExistsAsync($"pfx:{{td{i}}}m"));
        }
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task JsonRoutesByItsKeys(string endpointId)
    {
        var db = ClusterDatabase(endpointId);
        var json = db.WithKeyPrefix("pfx:").Json;
        const CommandFlags flags = CommandFlags.NoRedirect;

        for (int i = 0; i < Spread; i++)
        {
            // JSON.MGET and JSON.MSET read and write every key locally, so they share a hash tag
            RedisKey key = $"{{js{i}}}a", other = $"{{js{i}}}b";
            Assert.True(await json.SetAsync(key, "$", """{"arr":[1],"s":"x","n":1,"b":true,"o":{"k":1}}""", flags: flags));
            Assert.False(await json.SetAsync(key, "$", "{}", When.NotExists, flags: flags));
            await json.MSetAsync([new(other, "$", "{\"s\":\"y\"}")], flags);
            await json.MergeAsync(key, "$", """{"m":2}""", flags);

            Assert.Equal([2L], await json.ArrAppendAsync(key, "$.arr", ["2"], flags));
            Assert.Equal([3L], await json.ArrInsertAsync(key, "$.arr", 0, ["0"], flags));
            Assert.Equal([1L], await json.ArrIndexAsync(key, "$.arr", "1", flags: flags));
            Assert.Equal([3L], await json.ArrLenAsync(key, "$.arr", flags));
            Assert.Equal(["2"], (await json.ArrPopAsync(key, "$.arr", flags: flags)).Select(v => (string?)v));
            Assert.Equal([1L], await json.ArrTrimAsync(key, "$.arr", 0, 0, flags));
            Assert.Equal([2L], await json.StrAppendAsync(key, "z", "$.s", flags));
            Assert.Equal([2L], await json.StrLenAsync(key, "$.s", flags));
            Assert.Equal([false], await json.ToggleAsync(key, "$.b", flags));
            Assert.Equal([JsonType.OBJECT], await json.TypeAsync(key, "$.o", flags));
            Assert.Equal([3.5], await json.NumIncrByAsync(key, "$.n", 2.5, flags));
            Assert.Equal(new[] { "k" }, Assert.Single(await json.ObjKeysAsync(key, "$.o", flags))!);
            Assert.Equal([1L], await json.ObjLenAsync(key, "$.o", flags));
            Assert.True(Assert.Single(await json.DebugMemoryAsync(key, flags: flags)) > 0);
            Assert.Equal("[\"xz\"]", (string?)await json.GetAsync(key, "$.s", flags: flags));
            Assert.Equal(["[\"xz\"]", "[\"y\"]"], (await json.MGetAsync([key, other], "$.s", flags)).Select(v => (string?)v));

            Assert.Equal(1, await json.ClearAsync(key, "$.o", flags));
            Assert.Equal(1, await json.DelAsync(other, flags: flags));
            Assert.True(await db.KeyExistsAsync($"pfx:{{js{i}}}a"));
        }
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task JsonMGetAcrossSlotsFailsBeforeSending(string endpointId)
    {
        // the server answers JSON.MGET for a key in another slot with a silent nil, so only the client can catch it
        var db = ClusterDatabase(endpointId);
        var ex = await Assert.ThrowsAnyAsync<Exception>(async () =>
            await db.Json.MGetAsync(["{a}x", "{b}y"], "$", CommandFlags.NoRedirect));
        Assert.Contains("slot", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("MOVED", ex.Message);
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task TimeSeriesRoutesByItsKeys(string endpointId)
    {
        var db = ClusterDatabase(endpointId);
        var ts = db.WithKeyPrefix("pfx:").TimeSeries;
        const CommandFlags flags = CommandFlags.NoRedirect;

        for (int i = 0; i < Spread; i++)
        {
            // a rule's destination, every TS.MADD sample and every TS.NRANGE series are keys, so they share a hash tag
            RedisKey key = $"{{ts{i}}}a", other = $"{{ts{i}}}b", compacted = $"{{ts{i}}}c";
            await ts.CreateAsync(key, labels: [new("routing", $"r{i}")], flags: flags);
            await ts.CreateAsync(other, flags: flags);
            await ts.CreateAsync(compacted, flags: flags);
            await ts.AlterAsync(key, retentionTime: 0, flags: flags);
            await ts.CreateRuleAsync(key, new TimeSeriesRule($"{{ts{i}}}c", 1000, TsAggregation.Sum), flags: flags);

            Assert.Equal(1, (long)await ts.AddAsync(key, 1, 1, flags: flags));
            Assert.Equal([2L, 2], (await ts.MAddAsync([(key, 2, 2), (other, 2, 20)], flags)).Select(t => (long)t));
            Assert.Equal(3, (long)await ts.IncrByAsync(key, 1, 3, flags: flags));
            Assert.Equal(3, (long)await ts.DecrByAsync(other, 1, 3, flags: flags));
            Assert.Equal(3, (await ts.GetAsync(key, flags: flags))!.Val);
            Assert.Equal(3, (await ts.RangeAsync(key, "-", "+", flags: flags)).Length);
            Assert.Equal(3, (await ts.RevRangeAsync(key, "-", "+", flags: flags))[0].Val);
            Assert.Equal(3, (await ts.NRangeAsync([key, other], "-", "+", flags: flags)).Length);
            Assert.Equal(2, (await ts.ReadAsync(key, 2, flags: flags)).Length);
            Assert.Equal(1, (await ts.InfoAsync(key, flags: flags)).Rules!.Count);

            await ts.DeleteRuleAsync(key, compacted, flags);
            Assert.Equal(1, await ts.DelAsync(key, 1, 1, flags));
            Assert.True(await db.KeyExistsAsync($"pfx:{{ts{i}}}c"));
        }

        // the filter queries name no key: they run on whichever node they reach, and see only its shard
        await ts.QueryIndexAsync(["routing=r0"], flags);
        await ts.QueryLabelNamesAsync(flags: flags);
        await ts.MGetAsync(["routing=r0"], flags: flags);
        await ts.MRangeAsync("-", "+", ["routing=r0"], flags: flags);
    }

#pragma warning disable CS0618 // the obsolete builders must route the same way
    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public void CmsMergeBuilderRoutesByItsKeys(string endpointId)
    {
        var db = ClusterDatabase(endpointId);

        for (int i = 0; i < Spread; i++)
        {
            RedisValue dest = $"{{b{i}}}dest", source = $"{{b{i}}}source";
            Send(db, CmsCommandBuilder.InitByDim((string)dest!, 16, 4));
            Send(db, CmsCommandBuilder.InitByDim((string)source!, 16, 4));
            Send(db, CmsCommandBuilder.IncrBy((string)source!, "x", 3));
            Send(db, CmsCommandBuilder.Merge(dest, 1, [source]));
            Assert.Equal(3, (long)Send(db, CmsCommandBuilder.Query((string)dest!, "x"))[0]);
        }

        static RedisResult Send(IDatabase db, SerializedCommand cmd)
            => db.Execute(cmd.Command, cmd.Args, CommandFlags.NoRedirect | cmd.CommandCategory);
    }
#pragma warning restore CS0618
}
