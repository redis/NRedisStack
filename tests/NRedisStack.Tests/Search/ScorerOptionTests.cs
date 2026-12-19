#pragma warning disable CS0618 // the obsolete builders are still tested: they render the group's request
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
    private static string[] AggregateArgs(AggregationRequest request) =>
        BuilderArgs.Wire(SearchCommandBuilder.Aggregate("idx", request).Args.Skip(1));

    private static string[] ProfileAggregateArgs(AggregationRequest request, bool limited = false) =>
        BuilderArgs.Wire(SearchCommandBuilder.ProfileAggregate("idx", request, limited).Args);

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
            .Scorer(Scorer.BM25Std);

        object[] expected =
        [
            "hello", "SCORER", "BM25STD",
            "ADDSCORES",
            "LOAD", 1, "@title",
            "SORTBY", 2, "@__score", "DESC"
        ];

        Assert.Equal(BuilderArgs.Wire(expected), AggregateArgs(request));
    }

    [Fact]
    public void AggregationParameterizedScorerEmitsAllScorerArgs()
    {
        var request = new AggregationRequest("hello")
            .AddScores()
            .Load(FieldName.Of("@title"))
            .Scorer(Scorer.BM25StdTanh(12));

        object[] expected =
        [
            "hello", "SCORER", "BM25STD.TANH", "BM25STD_TANH_FACTOR", 12,
            "ADDSCORES",
            "LOAD", 1, "@title"
        ];

        Assert.Equal(BuilderArgs.Wire(expected), AggregateArgs(request));
    }

    [Fact]
    public void AggregationScorerWorksAlongsideWithCount()
    {
        var request = new AggregationRequest("hello")
            .AddScores()
            .Load(FieldName.Of("@title"))
            .Scorer(Scorer.BM25Std)
            .WithCount();

        object[] expected =
        [
            "hello", "WITHCOUNT", "SCORER", "BM25STD",
            "ADDSCORES",
            "LOAD", 1, "@title"
        ];

        Assert.Equal(BuilderArgs.Wire(expected), AggregateArgs(request));
    }

    [Fact]
    public void AggregationLaterScorerReplacesEarlierOne()
    {
        var request = new AggregationRequest("hello")
            .Scorer(Scorer.TfIdf)
            .SortBy(SortedField.Desc("@__score"))
            .Scorer(Scorer.BM25Std);

        object[] expected = ["hello", "SCORER", "BM25STD", "SORTBY", 2, "@__score", "DESC"];

        Assert.Equal(BuilderArgs.Wire(expected), AggregateArgs(request));
    }

    [Fact]
    public void AggregationScorerCanBeCleared()
    {
        var request = new AggregationRequest("hello")
            .Scorer(Scorer.BM25Std)
            .SortBy(SortedField.Desc("@__score"))
            .Scorer(null);

        object[] expected = ["hello", "SORTBY", 2, "@__score", "DESC"];

        Assert.Equal(BuilderArgs.Wire(expected), AggregateArgs(request));
    }

    [Fact]
    public void AggregationScorerChangesTakeEffectWhenRequestIsReused()
    {
        var request = new AggregationRequest("hello").Scorer(Scorer.TfIdf);
        AggregateArgs(request);

        request.Scorer(null);
        object[] cleared = ["hello"];
        Assert.Equal(BuilderArgs.Wire(cleared), AggregateArgs(request));

        request.Scorer(Scorer.BM25Std);
        object[] updated = ["hello", "SCORER", "BM25STD"];
        Assert.Equal(BuilderArgs.Wire(updated), AggregateArgs(request));
    }

    [Fact]
    public void AggregationScorerLeavesCallerInsertedArgsIntact()
    {
        var request = new AggregationRequest("hello").Scorer(Scorer.TfIdf);
        request.GetArgs().Insert(1, "VERBATIM");
        request.Scorer(Scorer.BM25Std);

        object[] expected = ["hello", "SCORER", "BM25STD", "VERBATIM"];

        Assert.Equal(BuilderArgs.Wire(expected), AggregateArgs(request));
    }

    [Fact]
    public void ProfileAggregateIncludesScorerAfterQuery()
    {
        var request = new AggregationRequest("hello")
            .AddScores()
            .Load(FieldName.Of("@title"))
            .Scorer(Scorer.BM25Std);

        object[] expected =
        [
            "idx", "AGGREGATE", "QUERY",
            "hello", "SCORER", "BM25STD",
            "ADDSCORES",
            "LOAD", 1, "@title"
        ];

        Assert.Equal(BuilderArgs.Wire(expected), ProfileAggregateArgs(request));
    }
}
