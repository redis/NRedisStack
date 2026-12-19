using NRedisStack.RedisStackCommands;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using Xunit;

namespace NRedisStack.Tests.Legacy;

/// <summary>
/// The obsolete command builders are served from the command groups: each renders the group's own request and
/// reads it back into a <see cref="SerializedCommand"/>. These pin what that read-back looks like, and that
/// <c>Execute</c> still treats the result as the old builders' output.
/// </summary>
#pragma warning disable CS0618 // the builders are obsolete; that is the point
public class LegacyCommandTests(EndpointsFixture endpointsFixture) : AbstractNRedisStackTest(endpointsFixture)
{
    [Fact]
    public void KeysComeBackAsKeys_EverythingElseAsText()
    {
        var cmd = CmsCommandBuilder.InitByDim("sketch", 16, 4);

        Assert.Equal("CMS.INITBYDIM", cmd.Command);
        Assert.Equal(CommandCategories.WriteAccumulating, cmd.CommandCategory);
        Assert.Equal(3, cmd.Args.Length);
        Assert.Equal((RedisKey)"sketch", Assert.IsType<RedisKey>(cmd.Args[0]));
        Assert.Equal("16", Assert.IsType<string>(cmd.Args[1]));
        Assert.Equal("4", Assert.IsType<string>(cmd.Args[2]));
        Assert.Equal("CMS.INITBYDIM sketch 16 4", cmd.ToString());
    }

    [Fact]
    public void OptionsAndVariableTails()
    {
        Assert.Equal(["k", "16", "4", "CELL_SIZE", "2"],
            CmsCommandBuilder.InitByDim("k", 16, 4, cellSize: 2).Args.Select(a => a.ToString()));
        Assert.Equal(["k", "a", "1", "b", "2"],
            CmsCommandBuilder.IncrBy("k", [Tuple.Create((RedisValue)"a", 1L), Tuple.Create((RedisValue)"b", 2L)]).Args.Select(a => a.ToString()));

        var merge = CmsCommandBuilder.Merge("dest", 2, ["s1", "s2"], [3, 4]);
        Assert.Equal(["dest", "2", "s1", "s2", "WEIGHTS", "3", "4"], merge.Args.Select(a => a.ToString()));
        // CMS.MERGE's legacy signature typed its keys as values; they come back as keys now, so they are
        // prefixed and routed like every other key
        Assert.IsType<RedisKey>(merge.Args[0]);
        Assert.IsType<string>(merge.Args[1]);
        Assert.IsType<RedisKey>(merge.Args[2]);
        Assert.IsType<RedisKey>(merge.Args[3]);
    }

    [Fact]
    public void BinaryValuesComeBackAsBytes()
    {
        byte[] blob = [0xFF, 0x00, 0xC3, 0x28]; // not valid UTF-8
        var cmd = CmsCommandBuilder.Query("k", "text", blob);

        Assert.Equal("text", Assert.IsType<string>(cmd.Args[1]));
        Assert.Equal(blob, Assert.IsType<byte[]>(cmd.Args[2]));
    }

    [Fact]
    public void ValidationIsUnchanged()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => CmsCommandBuilder.InitByDim("k", 16, 4, cellSize: 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => CmsCommandBuilder.InitByDim("k", 16, 4, cellSize: 3));
        Assert.Throws<ArgumentOutOfRangeException>(() => CmsCommandBuilder.Query("k"));
        Assert.Throws<ArgumentOutOfRangeException>(() => CmsCommandBuilder.Merge("dest", 0, []));
    }

    [Fact]
    public void TheBuilderDescribesWhatTheGroupSends()
    {
        // the group's frame, read by the test harness, is the builder's command plus its arguments
        using var frame = CountMinSketchCommands.MergeFrame(new RespContext(), "dest", ["s1", "s2"], [3, 4]);
        var sent = (string[]?)new TestHarness().Read(frame.Span);

        var built = CmsCommandBuilder.Merge("dest", 2, ["s1", "s2"], [3, 4]);
        Assert.Equal([built.Command, .. built.Args.Select(a => a.ToString()!)], sent);
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public void ExecutePrefixesTheKeys(string endpointId)
    {
        var db = GetCleanDatabase(endpointId);
        var prefixed = db.WithKeyPrefix("legacy:");

        prefixed.Execute(CmsCommandBuilder.InitByDim("{s}a", 16, 4));
        prefixed.Execute(CmsCommandBuilder.InitByDim("{s}b", 16, 4));
        prefixed.Execute(CmsCommandBuilder.IncrBy("{s}b", "x", 5));
        prefixed.Execute(CmsCommandBuilder.Merge("{s}a", 1, ["{s}b"]));

        Assert.True(db.KeyExists("legacy:{s}a"));
        Assert.False(db.KeyExists("{s}a"));
        Assert.Equal(5, (long)db.Execute(CmsCommandBuilder.Query("legacy:{s}a", "x"))[0]);
    }
}
