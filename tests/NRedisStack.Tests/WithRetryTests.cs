using System.Text.RegularExpressions;
using NRedisStack.Core;
using NRedisStack.RedisStackCommands;
using StackExchange.Redis;
using StackExchange.Redis.Availability;
using Xunit;
using static NRedisStack.Auxiliary;

namespace NRedisStack.Tests;

/// <summary>
/// The retry-wrapped database from <c>WithRetry</c> is <see cref="IDatabaseAsync"/> only - it does not
/// implement <see cref="IDatabase"/> - so anything on our async path that reaches for the sync interface
/// breaks every command issued through it, before the command is even sent.
/// </summary>
public class WithRetryTests(EndpointsFixture endpointsFixture) : AbstractNRedisStackTest(endpointsFixture)
{
    [SkipIfRedisTheory(Is.Enterprise, Comparison.LessThan, "7.1.242")]
    [MemberData(nameof(EndpointsFixture.Env.StandaloneOnly), MemberType = typeof(EndpointsFixture.Env))]
    public async Task ModuleCommandsWorkOnRetryWrappedDatabase(string endpointId)
    {
        ResetInfoDefaults(); // demonstrate first connection: the announcement used to demand IDatabase
        var db = GetCleanDatabase(endpointId);

        var json = new JsonCommandsAsync(db.WithRetry(RetryPolicy.Default));

        Assert.True(await json.SetAsync("retry-json", "$", "{\"Name\":\"Shachar\",\"Age\":23}"));
        Assert.Equal("{\"Name\":\"Shachar\",\"Age\":23}", (await json.GetAsync("retry-json")).ToString());
    }

    [SkipIfRedisTheory(Is.Enterprise, Comparison.LessThan, "7.1.242")]
    [MemberData(nameof(EndpointsFixture.Env.StandaloneOnly), MemberType = typeof(EndpointsFixture.Env))]
    public async Task LibraryInfoIsAnnouncedThroughAnAsyncOnlyDatabase(string endpointId)
    {
        var db = FirstUseDatabase(endpointId);
        IDatabaseAsync retrying = db.WithRetry(RetryPolicy.Default);

        await retrying.ExecuteAsync(new SerializedCommand(CommandCategories.Always, "PING"));

        await AssertReportedAsync(db);
    }

    // a retry-wrapped transaction is the same trap again: statically just an ITransactionAsync, and not an
    // IDatabase however it is tested. Kept alongside the announcement test below, because this half - the
    // command working at all - must stay green regardless of what the guard there recognizes.
    [SkipIfRedisTheory(Is.Enterprise, Comparison.LessThan, "7.1.242")]
    [MemberData(nameof(EndpointsFixture.Env.StandaloneOnly), MemberType = typeof(EndpointsFixture.Env))]
    public async Task ModuleCommandsWorkOnRetryWrappedTransaction(string endpointId)
    {
        ResetInfoDefaults(); // demonstrate first connection
        var db = GetCleanDatabase(endpointId);

        var transaction = db.WithRetry(RetryPolicy.Default).CreateTransaction();
        var json = new JsonCommandsAsync(transaction);

        var pending = json.SetAsync("retry-tran-json", "$", "{\"Age\":23}");
        Assert.True(await transaction.ExecuteAsync());
        Assert.True(await pending);
    }

    // The announcement is made through StackExchange.Redis (TryAddLibrary), which tells the multiplexer's own
    // connections; nothing is sent on the caller's context, so nothing can be queued into someone else's MULTI/EXEC
    // or batch - and, unlike the old announcement, it is not deferred until a command outside one comes along.
    [SkipIfRedisTheory(Is.Enterprise, Comparison.LessThan, "7.1.242")]
    [MemberData(nameof(EndpointsFixture.Env.StandaloneOnly), MemberType = typeof(EndpointsFixture.Env))]
    public Task TransactionsDoNotCarryTheAnnouncement(string endpointId)
    {
        var db = FirstUseDatabase(endpointId);
        return AssertTransactionReportsWithoutCarryingAsync(db, db.CreateTransaction(), "tran-json");
    }

    [SkipIfRedisTheory(Is.Enterprise, Comparison.LessThan, "7.1.242")]
    [MemberData(nameof(EndpointsFixture.Env.StandaloneOnly), MemberType = typeof(EndpointsFixture.Env))]
    public Task RetryWrappedTransactionsDoNotCarryTheAnnouncement(string endpointId)
    {
        var db = FirstUseDatabase(endpointId);
        return AssertTransactionReportsWithoutCarryingAsync(db,
            db.WithRetry(RetryPolicy.Default).CreateTransaction(), "retry-tran-announce-json");
    }

    [SkipIfRedisTheory(Is.Enterprise, Comparison.LessThan, "7.1.242")]
    [MemberData(nameof(EndpointsFixture.Env.StandaloneOnly), MemberType = typeof(EndpointsFixture.Env))]
    public async Task BatchesDoNotCarryTheAnnouncement(string endpointId)
    {
        var db = FirstUseDatabase(endpointId);
        var batch = db.CreateBatch();

        var pending = batch.JSON().SetAsync("batch-announce-json", "$", "{\"Age\":23}");
        batch.Execute();
        Assert.True(await pending);

        await AssertReportedAsync(db); // already: no command outside the batch was needed
    }

    // ITransaction and the retry-wrapped transaction have ITransactionAsync in common, so both shapes are
    // held to the same standard here
    private static async Task AssertTransactionReportsWithoutCarryingAsync(IDatabase db, ITransactionAsync transaction, RedisKey key)
    {
        var pending = new JsonCommandsAsync(transaction).SetAsync(key, "$", "{\"Age\":23}");
        Assert.True(await transaction.ExecuteAsync()); // EXEC replies for exactly what the caller queued
        Assert.True(await pending);

        await AssertReportedAsync(db); // already: no command outside the transaction was needed
    }

    private static async Task AssertReportedAsync(IDatabase db)
    {
        // the report on an existing connection is fire-and-forget: wait for it rather than assume an order
        string info = "";
        for (int i = 0; i < 200 && !info.Contains("lib-name=SE.Redis/NRedisStack "); i++)
        {
            if (i > 0) await Task.Delay(25);
            info = (await db.ExecuteAsync("CLIENT", "INFO")).ToString();
        }
        Assert.Contains("lib-name=SE.Redis/NRedisStack ", info);
        Assert.Matches($@"lib-ver=[^/ ]+/{Regex.Escape(GetNRedisStackVersion())}( |$)", info);
    }

    // a connection of our own: NRedisStack reports itself per connection, and a shared one may have had its
    // lib-name overwritten by a test that sets it directly
    private IDatabase FirstUseDatabase(string endpointId)
        => GetConnection(endpointId, shareConnection: false).GetDatabase();

    // the announcement used to rely on this, and callers of ClientSetInfo still do: fire-and-forget must not leave the caller's first command waiting on
    // a reply, so the task it hands back is expected to be complete before we ever look at it
    [SkipIfRedisTheory(Is.Enterprise, Comparison.LessThan, "7.1.242")]
    [MemberData(nameof(EndpointsFixture.Env.StandaloneOnly), MemberType = typeof(EndpointsFixture.Env))]
    public void FireAndForgetClientSetInfoCompletesSynchronously(string endpointId)
    {
        IDatabaseAsync retrying = GetDatabase(endpointId).WithRetry(RetryPolicy.Default);

        var pending = retrying.ClientSetInfoAsync(SetInfoAttr.LibraryName, "TestLibraryName", CommandFlags.FireAndForget);

        Assert.Equal(TaskStatus.RanToCompletion, pending.Status);
        Assert.True(pending.Result); // fire-and-forget: nothing to report, so never a false negative
    }
}
