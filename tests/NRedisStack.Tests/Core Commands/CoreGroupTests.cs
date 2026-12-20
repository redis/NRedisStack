#pragma warning disable CS0618 // the obsolete builder is still tested: it renders the group's request
using NRedisStack.Core.DataTypes;
using NRedisStack.RedisStackCommands;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using Xunit;

namespace NRedisStack.Tests.Core;

/// <summary>
/// The <c>db.Core</c> group: the blocking commands, with StackExchange.Redis's own result types where the reply
/// has their shape.
/// </summary>
public class CoreGroupTests(EndpointsFixture endpointsFixture) : AbstractNRedisStackTest(endpointsFixture)
{
    [SkipIfRedisTheory(Is.Enterprise, Comparison.LessThan, "7.0.0")]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task PopsReadAsStackExchangeRedisResults(string endpointId)
    {
        var db = GetCleanDatabase(endpointId);
        var core = db.Core;
        RedisKey list = "{core}list", set = "{core}set", empty = "{core}empty";

        await db.ListRightPushAsync(list, ["a", "b", "c", "d"]);
        await db.SortedSetAddAsync(set, [new("x", 1.5), new("y", 2.5), new("z", 3.5)]);

        var popped = await core.BLMPopAsync(1, [empty, list], ListSide.Left, 2);
        Assert.Equal(list, popped.Key);
        Assert.Equal(["a", "b"], popped.Values);

        var one = await core.BLPopAsync([empty, list], 1);
        Assert.Equal(new KeyValuePair<RedisKey, RedisValue>(list, "c"), one);
        Assert.Equal(new KeyValuePair<RedisKey, RedisValue>(list, "d"), await core.BRPopAsync([list], 1));

        var scored = await core.BZMPopAsync(1, [empty, set], MinMaxModifier.Max, 2);
        Assert.Equal(set, scored.Key);
        Assert.Equal([new SortedSetEntry("z", 3.5), new SortedSetEntry("y", 2.5)], scored.Entries);
        Assert.Equal(new KeyValuePair<RedisKey, SortedSetEntry>(set, new("x", 1.5)), await core.BZPopMinAsync([set], 1));

        await db.ListRightPushAsync(list, ["m"]);
        Assert.Equal("m", await core.BLMoveAsync(list, empty, ListSide.Left, ListSide.Right, 1));
        Assert.Equal("m", await core.BRPopLPushAsync(empty, list, 1));
    }

    // a server-side timeout is a nil reply: each result's empty form, not an exception
    [SkipIfRedisTheory(Is.Enterprise, Comparison.LessThan, "7.0.0")]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task ATimedOutWaitReadsAsNothing(string endpointId)
    {
        var db = GetCleanDatabase(endpointId);
        var core = db.Core;
        RedisKey key = "{core}nothing", other = "{core}nothing2";

        Assert.True((await core.BLMPopAsync(0.01, [key], ListSide.Left)).IsNull);
        Assert.True((await core.BZMPopAsync(0.01, [key], MinMaxModifier.Min)).IsNull);
        Assert.Null(await core.BLPopAsync([key], 0.01));
        Assert.Null(await core.BZPopMaxAsync([key], 0.01));
        Assert.True((await core.BLMoveAsync(key, other, ListSide.Left, ListSide.Left, 0.01)).IsNull);
        Assert.True((await core.BRPopLPushAsync(key, other, 0.01)).IsNull);

        await db.StreamAddAsync(key, "f", "v", "1-1");
        using var reply = await core.XReadAsync([key], [StreamSpecialIds.NewMessagesId], timeoutMilliseconds: 10);
        Assert.Equal(0, reply.Count);
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task StreamReadsWaitForEntries(string endpointId)
    {
        var db = GetCleanDatabase(endpointId);
        var core = db.Core;
        RedisKey a = "{core}a", b = "{core}b";
        await db.StreamAddAsync(a, "f", "1", "1-1");
        await db.StreamAddAsync(b, "f", "2", "1-1");

        using (var reply = await core.XReadAsync([a, b], ["0-0", "0-0"], count: 10, timeoutMilliseconds: 100))
        {
            var streams = reply.ToArray();
            Assert.Equal([a, b], streams.Select(s => s.Key));
            Assert.Equal("1", (string?)streams[0].Entries[0]["f"]);
        }

        await db.StreamCreateConsumerGroupAsync(a, "g", "0-0");
        using (var reply = await core.XReadGroupAsync("g", "c", [a], [StreamSpecialIds.UndeliveredMessagesId], timeoutMilliseconds: 100, noAck: true))
        {
            Assert.Equal("1-1", (string?)Assert.Single(Assert.Single(reply.ToArray()).Entries).Id);
        }

        // and one that has to wait: an entry added while the read blocks
        var pending = core.XReadAsync([b], [StreamSpecialIds.NewMessagesId], timeoutMilliseconds: 5000);
        await Task.Delay(100);
        using var writerConnection = GetConnection(endpointId, shareConnection: false); // the reader's connection is blocked
        var writer = writerConnection.GetDatabase();
        await writer.StreamAddAsync(b, "f", "3", "2-1");
        using (var reply = await pending)
        {
            Assert.Equal("3", (string?)Assert.Single(Assert.Single(reply.ToArray()).Entries)["f"]);
        }
    }

    // the keys a pop names come back as the server knows them, prefix and all - as StackExchange.Redis's own
    // LMPOP/ZMPOP return them
    [SkipIfRedisTheory(Is.Enterprise, Comparison.LessThan, "7.0.0")]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task ReturnedKeysMatchStackExchangeRedis(string endpointId)
    {
        var db = GetCleanDatabase(endpointId).WithKeyPrefix("pfx:");
        RedisKey key = "{core}k";
        await db.ListRightPushAsync(key, ["a", "b"]);
        var ours = await db.Core.BLMPopAsync(1, [key], ListSide.Left, 1);
        var theirs = await db.ListLeftPopAsync([key], 1);
        Assert.Equal(theirs.Key, ours.Key);
        await db.ListRightPushAsync(key, ["c"]);
        Assert.Equal(theirs.Key, (await db.Core.BLPopAsync([key], 1))!.Value.Key);
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task TheKeysRouteOnACluster(string endpointId)
    {
        Assert.SkipWhen(endpointId != EndpointsFixture.Env.Cluster, "routing is only observable on a cluster");
        var core = GetCleanDatabase(endpointId).WithKeyPrefix("pfx:").Core;
        const CommandFlags flags = CommandFlags.NoRedirect;
        for (int i = 0; i < 48; i++)
        {
            RedisKey key = $"{{c{i}}}list", other = $"{{c{i}}}other";
            Assert.Null(await core.BLPopAsync([key, other], 0.01, flags));
            Assert.True((await core.BLMoveAsync(key, other, ListSide.Left, ListSide.Right, 0.01, flags)).IsNull);
            using var reply = await core.XReadAsync([key, other], ["0-0", "0-0"], flags: flags);
            Assert.Equal(0, reply.Count);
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
