#pragma warning disable CS0618 // the obsolete builders are still tested: they render the group's request
using NRedisStack.Search;
using NRedisStack.Search.Aggregation;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using StackExchange.Redis.Protocol;
using Xunit;

namespace NRedisStack.Tests.Search;

/// <summary>
/// The <c>db.Search</c> group, and the original-surface behaviours that changed when it was served from the group.
/// </summary>
public class SearchGroupTests(EndpointsFixture endpointsFixture) : AbstractNRedisStackTest(endpointsFixture)
{
    private static string[] Read(RespRequestFrame frame)
    {
        using (frame)
        {
            return (string[])new TestHarness().Read(frame.Span)!;
        }
    }

    [Fact]
    public void TheGroupSendsItsDefaultDialectWithoutChangingTheQuery()
    {
        var context = new RespContext();
        var query = new Query("*");

        Assert.Equal(["FT.SEARCH", "idx", "*", "DIALECT", "2"], Read(SearchGroup.SearchFrame(context, "idx", query, RespSearch.DefaultDialect)));
        Assert.Null(((IDialectAwareParam)query).Dialect);

        // none at all, for the server's own default
        Assert.Equal(["FT.SEARCH", "idx", "*"], Read(SearchGroup.SearchFrame(context, "idx", query, null)));

        // and a query that chooses one keeps it
        query.Dialect(3);
        Assert.Equal(["FT.SEARCH", "idx", "*", "DIALECT", "3"], Read(SearchGroup.SearchFrame(context, "idx", query, RespSearch.DefaultDialect)));

        Assert.Throws<ArgumentOutOfRangeException>(() => new RespSearch(context).WithDefaultDialect(0));
    }

    // previously the builders appended the dialect (and the spell-check options) to the request's own arguments on
    // every send, so the second send carried them twice
    [Fact]
    public void RequestsCanBeSentTwice()
    {
        var aggregation = new AggregationRequest("*").Dialect(2);
        var first = BuilderArgs.Wire(SearchCommandBuilder.Aggregate("idx", aggregation).Args);
        Assert.Equal(first, BuilderArgs.Wire(SearchCommandBuilder.Aggregate("idx", aggregation).Args));
        Assert.Single(first, arg => arg == "DIALECT");

        var spellCheck = new FTSpellCheckParams().IncludeTerm("dict").Distance(2).Dialect(2);
        first = BuilderArgs.Wire(SearchCommandBuilder.SpellCheck("idx", "q", spellCheck).Args);
        Assert.Equal(["idx", "q", "DIALECT", "2", "TERMS", "INCLUDE", "dict", "DISTANCE", "2"], first);
        Assert.Equal(first, BuilderArgs.Wire(SearchCommandBuilder.SpellCheck("idx", "q", spellCheck).Args));
    }

    private static async Task<RespSearch> CreateIndexAsync(IDatabase db, string index, int count)
    {
        var search = db.Search;
        var schema = new Schema().AddTextField("name", sortable: true).AddNumericField("n", sortable: true);
        await search.CreateAsync(index, schema, FTCreateParams.CreateParams().Prefix($"{index}:"));
        for (int i = 0; i < count; i++)
        {
            await db.HashSetAsync($"{index}:{i}", [new("name", $"n{i}"), new("n", i)]);
        }

        for (int attempt = 0; attempt < 100; attempt++)
        {
            if ((await search.InfoAsync(index)).NumDocs == count) return search;
            await Task.Delay(50);
        }
        Assert.Fail("the documents were not indexed");
        return search;
    }

    // on a cluster the cursor's calls must all reach the node that created it, through a context that still blocks
    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task BlockingCursorsCompleteInline(string endpointId)
    {
        SkipIfTargetConnectionDoesNotExist(endpointId);
        var db = GetCleanDatabase(endpointId);
        const string Index = "cursors";
        await CreateIndexAsync(db, Index, 10);

        var search = db.Context.Blocking().Search;
        var request = new AggregationRequest("*").Load(FieldName.Of("@n")).Cursor(3);
        var pending = search.AggregateAsync(Index, request);
        Assert.True(pending.IsCompleted);
        var page = pending.Result;

        var seen = new HashSet<long>();
        while (true)
        {
            for (int i = 0; i < page.RowCount; i++)
            {
                seen.Add(page.GetRow(i).GetLong("n"));
            }
            if (page.CursorId == 0) break;
            pending = search.CursorReadAsync(page);
            Assert.True(pending.IsCompleted);
            page = pending.Result;
        }
        Assert.Equal(10, seen.Count);

        // and released early
        page = search.AggregateAsync(Index, request).Result;
        Assert.NotEqual(0, page.CursorId);
        Assert.True(search.CursorDelAsync(page).IsCompleted);
        await Assert.ThrowsAsync<RedisServerException>(async () => await db.Search.CursorReadAsync(page));
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task TheEnumerationReadsEveryRowAndReleasesItsCursor(string endpointId)
    {
        SkipIfTargetConnectionDoesNotExist(endpointId);
        var db = GetCleanDatabase(endpointId);
        const string Index = "enumerated";
        var search = await CreateIndexAsync(db, Index, 10);

        var rows = new List<long>();
        await foreach (var row in search.AggregateEnumerableAsync(Index, new AggregationRequest("*").Load(FieldName.Of("@n")).Cursor(3)))
        {
            rows.Add(row.GetLong("n"));
        }
        Assert.Equal(Enumerable.Range(0, 10).Select(i => (long)i), rows.OrderBy(n => n));

        // stopped part-way, the cursor is deleted rather than left to expire
        await foreach (var row in search.AggregateEnumerableAsync(Index, new AggregationRequest("*").Cursor(3)))
        {
            break;
        }
        for (int attempt = 0; attempt < 20; attempt++)
        {
            if ((long)(await search.InfoAsync(Index)).CursorStats["index_total"] == 0) return;
            await Task.Delay(50);
        }
        Assert.Fail("the cursor was left open");
    }

    [Theory]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task SuggestionDictionariesRouteByTheirKey(string endpointId)
    {
        Assert.SkipWhen(endpointId != EndpointsFixture.Env.Cluster, "routing is only observable on a cluster");
        var db = GetCleanDatabase(endpointId);
        var search = db.WithKeyPrefix("pfx:").Search;
        const CommandFlags flags = CommandFlags.NoRedirect;

        for (int i = 0; i < 48; i++)
        {
            RedisKey key = $"sug{i}";
            Assert.Equal(1, await search.SugAddAsync(key, "hello", 1, flags: flags));
            var suggestions = await search.SugGetAsync(key, "he", flags: flags);
            Assert.Equal("hello", Assert.Single(suggestions));
            Assert.Equal("hello", Assert.Single(await search.SugGetWithScoresAsync(key, "he", flags: flags)).Suggestion);
            Assert.Equal(1, await search.SugLenAsync(key, flags: flags));
            Assert.True(await search.SugDelAsync(key, "hello", flags: flags));
        }
    }
}
