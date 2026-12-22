using System.Reflection;
using NRedisStack.Search;
using NRedisStack.Search.Aggregation;
using StackExchange.Redis;
using Xunit;

namespace NRedisStack.Tests.Search;

/// <summary>
/// Unit tests verifying that <see cref="SearchCommands.ProfileOnSearch"/>,
/// <see cref="SearchCommandsAsync.ProfileOnSearchAsync"/>,
/// <see cref="SearchCommands.ProfileOnAggregate"/>, and
/// <see cref="SearchCommandsAsync.ProfileOnAggregateAsync"/> apply the configured default dialect
/// when the query or aggregation request does not specify one. These tests do not require a
/// running server.
/// </summary>
public class ProfileDialectUnitTests
{
    private sealed class CommandCapturedException(string command, object[] args) : Exception
    {
        public string Command { get; } = command;
        public object[] Args { get; } = args;
    }

    private class CapturingDatabaseProxy : DispatchProxy
    {
        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod is null)
            {
                return null;
            }

            if ((targetMethod.Name == nameof(IDatabase.Execute) || targetMethod.Name == nameof(IDatabaseAsync.ExecuteAsync))
                && args is [string cmd, ICollection<object> cmdArgs, ..]
                && cmd == "FT.PROFILE")
            {
                throw new CommandCapturedException(cmd, cmdArgs.ToArray());
            }

            if (targetMethod.ReturnType == typeof(Task<RedisResult>))
            {
                return Task.FromResult(RedisResult.Create(RedisValue.Null));
            }

            if (targetMethod.ReturnType == typeof(RedisResult))
            {
                return RedisResult.Create(RedisValue.Null);
            }

            return targetMethod.ReturnType.IsValueType
                ? Activator.CreateInstance(targetMethod.ReturnType)
                : null;
        }
    }

    private static IDatabase CreateCapturingDatabase() =>
        DispatchProxy.Create<IDatabase, CapturingDatabaseProxy>();

    private static void AssertDialectInArgs(object[] args, int expectedDialect)
    {
        var stringArgs = args.Select(a => a.ToString()).ToArray();
        var dialectIndex = Array.IndexOf(stringArgs, "DIALECT");
        Assert.True(dialectIndex >= 0, $"Expected DIALECT in FT.PROFILE args, got: [{string.Join(", ", stringArgs)}]");
        Assert.True(dialectIndex + 1 < stringArgs.Length);
        Assert.Equal(expectedDialect.ToString(), stringArgs[dialectIndex + 1]);
    }

    [Fact]
    public void ProfileOnSearchAppliesDefaultDialectWhenUnset()
    {
        var ft = new SearchCommands(CreateCapturingDatabase(), defaultDialect: 3);
        var query = new Query("foo");

        var captured = Assert.Throws<CommandCapturedException>(() => ft.ProfileOnSearch("idx", query));

        Assert.Equal(3, ((IDialectAwareParam)query).Dialect);
        AssertDialectInArgs(captured.Args, 3);
    }

    [Fact]
    public void ProfileOnSearchPreservesExplicitDialect()
    {
        var ft = new SearchCommands(CreateCapturingDatabase(), defaultDialect: 2);
        var query = new Query("foo").Dialect(4);

        var captured = Assert.Throws<CommandCapturedException>(() => ft.ProfileOnSearch("idx", query));

        Assert.Equal(4, ((IDialectAwareParam)query).Dialect);
        AssertDialectInArgs(captured.Args, 4);
    }

    [Fact]
    public async Task ProfileOnSearchAsyncAppliesDefaultDialectWhenUnset()
    {
        var ft = new SearchCommandsAsync(CreateCapturingDatabase(), defaultDialect: 3);
        var query = new Query("foo");

        var captured = await Assert.ThrowsAsync<CommandCapturedException>(() => ft.ProfileOnSearchAsync("idx", query));

        Assert.Equal(3, ((IDialectAwareParam)query).Dialect);
        AssertDialectInArgs(captured.Args, 3);
    }

    [Fact]
    public async Task ProfileOnSearchAsyncPreservesExplicitDialect()
    {
        var ft = new SearchCommandsAsync(CreateCapturingDatabase(), defaultDialect: 2);
        var query = new Query("foo").Dialect(4);

        var captured = await Assert.ThrowsAsync<CommandCapturedException>(() => ft.ProfileOnSearchAsync("idx", query));

        Assert.Equal(4, ((IDialectAwareParam)query).Dialect);
        AssertDialectInArgs(captured.Args, 4);
    }

    [Fact]
    public void ProfileOnAggregateAppliesDefaultDialectWhenUnset()
    {
        var ft = new SearchCommands(CreateCapturingDatabase(), defaultDialect: 3);
        var request = new AggregationRequest("*");

        var captured = Assert.Throws<CommandCapturedException>(() => ft.ProfileOnAggregate("idx", request));

        Assert.Equal(3, ((IDialectAwareParam)request).Dialect);
        AssertDialectInArgs(captured.Args, 3);
    }

    [Fact]
    public async Task ProfileOnAggregateAsyncAppliesDefaultDialectWhenUnset()
    {
        var ft = new SearchCommandsAsync(CreateCapturingDatabase(), defaultDialect: 3);
        var request = new AggregationRequest("*");

        var captured = await Assert.ThrowsAsync<CommandCapturedException>(() => ft.ProfileOnAggregateAsync("idx", request));

        Assert.Equal(3, ((IDialectAwareParam)request).Dialect);
        AssertDialectInArgs(captured.Args, 3);
    }

    [Fact]
    public async Task ProfileOnAggregateAsyncPreservesExplicitDialect()
    {
        var ft = new SearchCommandsAsync(CreateCapturingDatabase(), defaultDialect: 2);
        var request = new AggregationRequest("*").Dialect(4);

        var captured = await Assert.ThrowsAsync<CommandCapturedException>(() => ft.ProfileOnAggregateAsync("idx", request));

        Assert.Equal(4, ((IDialectAwareParam)request).Dialect);
        AssertDialectInArgs(captured.Args, 4);
    }
}
