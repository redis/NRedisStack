#pragma  warning disable CS0618, CS0612 // allow testing obsolete methods
using StackExchange.Redis;
using NRedisStack.DataTypes;
using NRedisStack.RedisStackCommands;
using NRedisStack.Literals.Enums;
using Xunit;

namespace NRedisStack.Tests.TimeSeries.TestAPI;

public class TestCreate(EndpointsFixture endpointsFixture) : AbstractNRedisStackTest(endpointsFixture), IDisposable
{
    private readonly string key = "CREATE_TESTS";


    [Fact]
    public void TestCreateOK()
    {
        IDatabase db = GetCleanDatabase();
        var ts = db.TS();
        Assert.True(ts.Create(key));
        TimeSeriesInformation info = ts.Info(key);
    }

    [Fact]
    public void TestCreateRetentionTime()
    {
        long retentionTime = 5000;
        IDatabase db = GetCleanDatabase();
        var ts = db.TS();
        Assert.True(ts.Create(key, retentionTime: retentionTime));
        TimeSeriesInformation info = ts.Info(key);
        Assert.Equal(retentionTime, info.RetentionTime);
    }

    [Fact]
    public void TestCreateLabels()
    {
        TimeSeriesLabel label = new("key", "value");
        var labels = new List<TimeSeriesLabel> { label };
        IDatabase db = GetCleanDatabase();
        var ts = db.TS();
        Assert.True(ts.Create(key, labels: labels));
        TimeSeriesInformation info = ts.Info(key);
        Assert.Equal(labels, info.Labels);
    }

    [Fact]
    public void TestCreateEmptyLabels()
    {
        var labels = new List<TimeSeriesLabel>();
        IDatabase db = GetCleanDatabase();
        var ts = db.TS();
        Assert.True(ts.Create(key, labels: labels));
        TimeSeriesInformation info = ts.Info(key);
        Assert.Equal(labels, info.Labels);
    }

    [Fact]
    public void TestCreateUncompressed()
    {
        IDatabase db = GetCleanDatabase();
        var ts = db.TS();
        Assert.True(ts.Create(key, uncompressed: true));
    }

    [Fact]
    public void TestCreatehDuplicatePolicyFirst()
    {
        IDatabase db = GetCleanDatabase();
        var ts = db.TS();
        Assert.True(ts.Create(key, duplicatePolicy: TsDuplicatePolicy.FIRST));
    }

    [Fact]
    public void TestCreatehDuplicatePolicyLast()
    {
        IDatabase db = GetCleanDatabase();
        var ts = db.TS();
        Assert.True(ts.Create(key, duplicatePolicy: TsDuplicatePolicy.LAST));
    }

    [Fact]
    public void TestCreatehDuplicatePolicyMin()
    {
        IDatabase db = GetCleanDatabase();
        var ts = db.TS();
        Assert.True(ts.Create(key, duplicatePolicy: TsDuplicatePolicy.MIN));
    }

    [Fact]
    public void TestCreatehDuplicatePolicyMax()
    {
        IDatabase db = GetCleanDatabase();
        var ts = db.TS();
        Assert.True(ts.Create(key, duplicatePolicy: TsDuplicatePolicy.MAX));
    }

    [Fact]
    public void TestCreatehDuplicatePolicySum()
    {
        IDatabase db = GetCleanDatabase();
        var ts = db.TS();
        Assert.True(ts.Create(key, duplicatePolicy: TsDuplicatePolicy.SUM));
    }

    [SkipIfRedisTheory(Comparison.LessThan, "7.4.0")]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public void TestCreateAndIgnoreValues(string endpointId)
    {
        IDatabase db = GetCleanDatabase(endpointId);
        var ts = db.TS();
        var parameters = new TsCreateParamsBuilder().AddIgnoreValues(11, 12).build();
        Assert.True(ts.Create(key, parameters));

        int j = -1, k = -1;
        RedisResult info = TimeSeriesHelper.getInfo(db, key, out j, out k);

        Assert.NotEqual(-1, j);
        Assert.NotEqual(-1, k);
        Assert.Equal(11, (long)info[j + 1]);
        Assert.Equal(12, (long)info[k + 1]);
    }

    [Fact]
    public void TestParamsBuilder()
    {
        TsCreateParams parameters = new TsCreateParamsBuilder()
            .AddChunkSizeBytes(1000)
            .AddDuplicatePolicy(TsDuplicatePolicy.FIRST)
            .AddIgnoreValues(11, 12)
            .AddLabels(new List<TimeSeriesLabel>() { new("key", "value") })
            .AddRetentionTime(5000)
            .AddUncompressed(true).build();

#pragma warning disable CS0618 // the obsolete builder reads back the group's frame
        var command = TimeSeriesCommandsBuilder.Create(key, parameters);
        // LABELS goes last: the server reads every argument after it as a label name/value pair
        var expectedArgs = new object[] { key, "RETENTION", "5000", "UNCOMPRESSED", "CHUNK_SIZE", "1000", "DUPLICATE_POLICY", "FIRST", "IGNORE", "11", "12", "LABELS", "key", "value" };
        Assert.Equal(expectedArgs.Select(x => x.ToString()), command.Args.Select(x => x.ToString()));

        parameters = new TsCreateParamsBuilder()
            .AddChunkSizeBytes(1000)
            .AddDuplicatePolicy(TsDuplicatePolicy.FIRST)
            .AddIgnoreValues(11, 12)
            .AddLabels(new List<TimeSeriesLabel>() { new("key", "value") })
            .AddRetentionTime(5000)
            .AddUncompressed(false).build();

        command = TimeSeriesCommandsBuilder.Create(key, parameters);
#pragma warning restore CS0618
        expectedArgs = [key, "RETENTION", "5000", "COMPRESSED", "CHUNK_SIZE", "1000", "DUPLICATE_POLICY", "FIRST", "IGNORE", "11", "12", "LABELS", "key", "value"];
        Assert.Equal(expectedArgs.Select(x => x.ToString()), command.Args.Select(x => x.ToString()));
    }
}