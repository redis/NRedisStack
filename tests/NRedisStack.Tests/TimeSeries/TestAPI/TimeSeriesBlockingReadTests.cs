#pragma warning disable NRS004 // the API under test
using NRedisStack.DataTypes;
using StackExchange.Redis;
using Xunit;

namespace NRedisStack.Tests.TimeSeries.TestAPI;

/// <summary><c>TS.READ ... BLOCK</c>, on a connection leased from StackExchange.Redis for the call.</summary>
public class TimeSeriesBlockingReadTests(EndpointsFixture endpointsFixture) : AbstractNRedisStackTest(endpointsFixture)
{
    private static (long ts, double val)[] Pairs(IEnumerable<TimeSeriesTuple> tuples) =>
        tuples.Select(t => ((long)t.Time, t.Val)).ToArray();

    [SkipIfRedisTheory(Is.Enterprise, Comparison.LessThan, "8.10.0")]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task WakesWhenASampleArrivesWithoutHoldingUpTheSharedConnection(string endpointId)
    {
        SkipClusterPre8(endpointId);
        var db = GetCleanDatabase(endpointId);
        var key = CreateKeyName();
        await db.TimeSeries.CreateAsync(key);

        var reading = db.TimeSeries.BlockingReadAsync(key, 1000, TimeSpan.FromSeconds(10)).AsTask();
        await Task.Delay(200); // in the block

        // the shared connection is not stuck behind the wait
        var ping = db.PingAsync();
        Assert.Same(ping, await Task.WhenAny(ping, Task.Delay(2000)));
        Assert.False(reading.IsCompleted);

        await db.TimeSeries.AddAsync(key, 1500, 7);
        var woken = await reading;
        Assert.Equal([(1500, 7)], Pairs(woken));
    }

    [SkipIfRedisTheory(Is.Enterprise, Comparison.LessThan, "8.10.0")]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task ATimeoutReturnsWhatThereIs(string endpointId)
    {
        SkipClusterPre8(endpointId);
        var db = GetCleanDatabase(endpointId);
        var key = CreateKeyName();
        await db.TimeSeries.CreateAsync(key);

        Assert.Empty(await db.TimeSeries.BlockingReadAsync(key, 0, TimeSpan.FromMilliseconds(200)));

        await db.TimeSeries.AddAsync(key, 1000, 1);
        await db.TimeSeries.AddAsync(key, 2000, 2);
        await db.TimeSeries.AddAsync(key, 3000, 3);

        // wants 5, has 3: the wait runs out and the 3 come back; MAX_COUNT still applies
        var some = await db.TimeSeries.BlockingReadAsync(key, 0, TimeSpan.FromMilliseconds(200), minCount: 5);
        Assert.Equal([(1000, 1), (2000, 2), (3000, 3)], Pairs(some));
        var capped = await db.TimeSeries.BlockingReadAsync(key, 0, TimeSpan.FromSeconds(5), maxCount: 2);
        Assert.Equal([(1000, 1), (2000, 2)], Pairs(capped));
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task BadArgumentsAreRefusedBeforeAnythingIsSent(string endpointId)
    {
        var db = GetCleanDatabase(endpointId);
        var key = CreateKeyName();
        await Assert.ThrowsAsync<ArgumentException>(() => db.TimeSeries.BlockingReadAsync(key, 0, TimeSpan.FromSeconds(1), flags: CommandFlags.FireAndForget).AsTask());
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => db.TimeSeries.BlockingReadAsync(key, 0, TimeSpan.FromSeconds(1), minCount: 0).AsTask());
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => db.TimeSeries.BlockingReadAsync(key, 0, TimeSpan.FromSeconds(-2)).AsTask());
    }
}
