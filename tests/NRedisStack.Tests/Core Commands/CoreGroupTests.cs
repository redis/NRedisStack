#pragma warning disable CS0612, CS0618 // the [Obsolete] forwards, and the obsolete builder, are what is tested
using NRedisStack.Core.DataTypes;
using NRedisStack.RedisStackCommands;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using Xunit;

namespace NRedisStack.Tests.Core;

/// <summary>
/// The original blocking methods, now forwards to StackExchange.Redis's own: what they return, and that they no longer
/// hold up the shared connection.
/// </summary>
public class CoreGroupTests(EndpointsFixture endpointsFixture) : AbstractNRedisStackTest(endpointsFixture)
{
    // a server-side timeout is a nil reply: null, not an exception
    [SkipIfRedisTheory(Is.Enterprise, Comparison.LessThan, "7.0.0")]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task ATimedOutWaitReadsAsNothing(string endpointId)
    {
        var db = GetCleanDatabase(endpointId);
        RedisKey key = "{core}nothing", other = "{core}nothing2";

        Assert.Null(await db.BLMPopAsync(0.01, [key], ListSide.Left));
        Assert.Null(await db.BZMPopAsync(0.01, [key], MinMaxModifier.Min));
        Assert.Null(await db.BLPopAsync([key], 0.01));
        Assert.Null(await db.BZPopMaxAsync([key], 0.01));
        Assert.True((await db.BLMoveAsync(key, other, ListSide.Left, ListSide.Left, 0.01))!.Value.IsNull);
        Assert.True((await db.BRPopLPushAsync(key, other, 0.01))!.Value.IsNull);

        await db.StreamAddAsync(key, "f", "v", "1-1");
        Assert.Null(await db.XReadAsync([key], [StreamSpecialIds.NewMessagesId], timeoutMilliseconds: 10));
        Assert.Null(await db.XReadAsync([key], [StreamSpecialIds.NewMessagesId])); // "$" without a wait: nothing, as before
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task StreamReadsWaitForEntriesWithoutHoldingUpTheSharedConnection(string endpointId)
    {
        var db = GetCleanDatabase(endpointId);
        RedisKey a = "{core}a", b = "{core}b";
        await db.StreamAddAsync(a, "f", "1", "1-1");
        await db.StreamAddAsync(b, "f", "2", "1-1");

        var both = await db.XReadAsync([a, b], ["0-0", "0-0"], count: 10, timeoutMilliseconds: 100);
        Assert.NotNull(both);
        Assert.Equal([a, b], both!.Select(s => s.Key));
        Assert.Equal("1", (string?)both[0].Entries[0]["f"]);

        var now = await db.XReadAsync([a, b], ["0-0", StreamSpecialIds.NewMessagesId], count: 10); // no wait; "$" skipped
        Assert.Equal([a], now!.Select(s => s.Key));

        await db.StreamCreateConsumerGroupAsync(a, "g", "0-0");
        var grouped = await db.XReadGroupAsync("g", "c", [a], [StreamSpecialIds.UndeliveredMessagesId], timeoutMilliseconds: 100, noAck: true);
        Assert.Equal("1-1", (string?)Assert.Single(Assert.Single(grouped!).Entries).Id);

        // one that has to wait: the entry is written through the same multiplexer while the read blocks
        var pending = db.XReadAsync([b], [StreamSpecialIds.NewMessagesId], timeoutMilliseconds: 5000);
        await Task.Delay(100);
        Assert.False(pending.IsCompleted);
        await db.StreamAddAsync(b, "f", "3", "2-1");
        var woken = await pending;
        Assert.Equal("3", (string?)Assert.Single(Assert.Single(woken!).Entries)["f"]);
    }

    // a prefixed database is invisible to its caller: the keys a pop names come back as they went in, as
    // StackExchange.Redis's own LMPOP/ZMPOP return them
    [SkipIfRedisTheory(Is.Enterprise, Comparison.LessThan, "7.0.0")]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task ReturnedKeysMatchStackExchangeRedis(string endpointId)
    {
        var db = GetCleanDatabase(endpointId).WithKeyPrefix("pfx:");
        RedisKey key = "{core}k";
        await db.ListRightPushAsync(key, ["a", "b", "c"]);
        var theirs = await db.ListLeftPopAsync([key], 1);
        Assert.Equal(key, theirs.Key);
        Assert.Equal(key, (await db.BLMPopAsync(1, [key], ListSide.Left, 1))!.Item1);
        Assert.Equal(key, (await db.BLPopAsync([key], 1))!.Item1);

        await db.StreamAddAsync(key + "s", "f", "v", "1-1");
        Assert.Equal(key + "s", Assert.Single((await db.XReadAsync([key + "s"], ["0-0"]))!).Key);
        Assert.Equal(key + "s", Assert.Single((await db.XReadAsync([key + "s"], ["0-0"], timeoutMilliseconds: 100))!).Key);
    }

    // on a leased connection a key on the wrong shard is an error, not a redirect: so a pass here is the routing
    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task TheKeysRouteOnACluster(string endpointId)
    {
        Assert.SkipWhen(endpointId != EndpointsFixture.Env.Cluster, "routing is only observable on a cluster");
        var db = GetCleanDatabase(endpointId).WithKeyPrefix("pfx:");
        for (int i = 0; i < 48; i++)
        {
            RedisKey key = $"{{c{i}}}list", other = $"{{c{i}}}other";
            Assert.Null(await db.BLPopAsync([key, other], 0.01));
            Assert.True((await db.BLMoveAsync(key, other, ListSide.Left, ListSide.Right, 0.01))!.Value.IsNull);
            Assert.Null(await db.XReadAsync([key, other], ["0-0", "0-0"], timeoutMilliseconds: 10));
        }
    }

    [Fact]
    public void TheBuilderRendersTheGroupsRequests()
    {
        static string[] Wire(SerializedCommand cmd) => [cmd.Command, .. Search.BuilderArgs.Wire(cmd.Args)];
        Assert.Equal(["BZMPOP", "1.5", "2", "a", "b", "MAX", "COUNT", "3"], Wire(CoreCommandBuilder.BZMPop(1.5, ["a", "b"], MinMaxModifier.Max, 3)));
        Assert.Equal(["BLMPOP", "0", "1", "a", "LEFT"], Wire(CoreCommandBuilder.BLMPop(0, ["a"], ListSide.Left, null)));
        Assert.Equal(["BRPOP", "a", "b", "0.5"], Wire(CoreCommandBuilder.BRPop(["a", "b"], 0.5)));
        Assert.Equal(["BLMOVE", "a", "b", "RIGHT", "LEFT", "1"], Wire(CoreCommandBuilder.BLMove("a", "b", ListSide.Right, ListSide.Left, 1)));
        Assert.Equal(["XREAD", "COUNT", "2", "BLOCK", "100", "STREAMS", "a", "b", "0-0", "$"],
            Wire(CoreCommandBuilder.XRead(["a", "b"], ["0-0", "$"], 2, 100)));
        Assert.Equal(["XREADGROUP", "GROUP", "g", "c", "NOACK", "STREAMS", "a", ">"],
            Wire(CoreCommandBuilder.XReadGroup("g", "c", ["a"], [">"], null, null, true)));
        Assert.Throws<ArgumentException>(() => CoreCommandBuilder.BLPop([], 0));
        Assert.Throws<ArgumentException>(() => CoreCommandBuilder.XRead(["a"], [], null, null));
    }
}
