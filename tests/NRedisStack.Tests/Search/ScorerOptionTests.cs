using NRedisStack.Search;
using NRedisStack.Search.Aggregation;
using Xunit;

namespace NRedisStack.Tests.Search;

/// <summary>
/// Unit tests for the <c>SCORER</c> option of <see cref="AggregationRequest"/> - verify where the builders put it.
/// These tests do not require a running server.
/// </summary>
public class ScorerOptionTests
{
    private static object[] AggregateArgs(AggregationRequest request) =>
        SearchCommandBuilder.Aggregate("idx", request).Args.Skip(1).ToArray();

    private static object[] ProfileAggregateArgs(AggregationRequest request, bool limited = false) =>
        SearchCommandBuilder.ProfileAggregate("idx", request, limited).Args.ToArray();

    [Fact]
    public void AggregationSendsNoScorerOptionByDefault()
    {
        var args = AggregateArgs(new AggregationRequest("hello"));

        Assert.DoesNotContain("SCORER", args);
    }

    [Fact]
    public void AggregationScorerFollowsQueryWhenSetLast()
    {
        // The server rejects the option after a pipeline step such as LOAD, so it has to follow the
        // query even when it is set last.
        var request = new AggregationRequest("hello")
            .AddScores()
            .Load(FieldName.Of("@title"))
            .SortBy(SortedField.Desc("@__score"))
            .Scorer("BM25STD");

        object[] expected =
        [
            "hello", "SCORER", "BM25STD",
            "ADDSCORES",
            "LOAD", 1, "@title",
            "SORTBY", 2, "@__score", "DESC"
        ];

        Assert.Equal(expected, AggregateArgs(request));
    }

    [Fact]
    public void AggregationScorerWorksAlongsideWithCount()
    {
        var request = new AggregationRequest("hello")
            .AddScores()
            .Load(FieldName.Of("@title"))
            .Scorer("BM25STD")
            .WithCount();

        object[] expected =
        [
            "hello", "WITHCOUNT", "SCORER", "BM25STD",
            "ADDSCORES",
            "LOAD", 1, "@title"
        ];

        Assert.Equal(expected, AggregateArgs(request));
    }

    [Fact]
    public void AggregationLaterScorerReplacesEarlierOne()
    {
        var request = new AggregationRequest("hello")
            .Scorer("TFIDF")
            .SortBy(SortedField.Desc("@__score"))
            .Scorer("BM25STD");

        object[] expected = ["hello", "SCORER", "BM25STD", "SORTBY", 2, "@__score", "DESC"];

        Assert.Equal(expected, AggregateArgs(request));
    }

    [Fact]
    public void AggregationScorerCanBeCleared()
    {
        var request = new AggregationRequest("hello")
            .Scorer("BM25STD")
            .SortBy(SortedField.Desc("@__score"))
            .Scorer(null);

        object[] expected = ["hello", "SORTBY", 2, "@__score", "DESC"];

        Assert.Equal(expected, AggregateArgs(request));
    }

    [Fact]
    public void AggregationScorerChangesTakeEffectWhenRequestIsReused()
    {
        var request = new AggregationRequest("hello").Scorer("TFIDF");
        AggregateArgs(request);

        request.Scorer(null);
        object[] cleared = ["hello"];
        Assert.Equal(cleared, AggregateArgs(request));

        request.Scorer("BM25STD");
        object[] updated = ["hello", "SCORER", "BM25STD"];
        Assert.Equal(updated, AggregateArgs(request));
    }

    [Fact]
    public void AggregationScorerLeavesCallerInsertedArgsIntact()
    {
        var request = new AggregationRequest("hello").Scorer("TFIDF");
        request.GetArgs().Insert(1, "VERBATIM");
        request.Scorer("BM25STD");

        object[] expected = ["hello", "SCORER", "BM25STD", "VERBATIM"];

        Assert.Equal(expected, AggregateArgs(request));
    }

    [Fact]
    public void ProfileAggregateIncludesScorerAfterQuery()
    {
        var request = new AggregationRequest("hello")
            .AddScores()
            .Load(FieldName.Of("@title"))
            .Scorer("BM25STD");

        object[] expected =
        [
            "idx", "AGGREGATE", "QUERY",
            "hello", "SCORER", "BM25STD",
            "ADDSCORES",
            "LOAD", 1, "@title"
        ];

        Assert.Equal(expected, ProfileAggregateArgs(request));
    }
}
