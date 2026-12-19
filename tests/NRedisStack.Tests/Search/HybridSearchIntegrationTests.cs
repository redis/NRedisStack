using System.Buffers;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using NRedisStack.RedisStackCommands;
using NRedisStack.Search;
using NRedisStack.Search.Aggregation;
using StackExchange.Redis;
using Xunit;
using static NRedisStack.Tests.CustomAssertions;
using static NRedisStack.Tests.Search.SearchTestUtils;

namespace NRedisStack.Tests.Search;

// [RunPerProtocol]
public class HybridSearchIntegrationTests(EndpointsFixture endpointsFixture, ITestOutputHelper log)
    : AbstractNRedisStackTest(endpointsFixture, log), IDisposable
{
    private readonly struct Api(SearchCommands ft, string index, IDatabase db)
    {
        // ReSharper disable once ConditionIsAlwaysTrueOrFalseAccordingToNullableAPIContract
        public bool IsNull => Index is null;
        public string Index { get; } = index;
        public SearchCommands FT { get; } = ft;
        public IDatabase DB { get; } = db;
    }

    private const int V1DIM = 5;

    private async Task<Api> CreateIndexAsync(string endpointId, [CallerMemberName] string caller = "",
        bool populate = true, string? overrideVersion = null)
    {
        var index = $"ix_{caller}";
        var db = GetCleanDatabase(endpointId);
        AssertVersion(db, caller, overrideVersion);
        // ReSharper disable once RedundantArgumentDefaultValue
        var ft = db.FT(2);

        var vectorAttrs = new Dictionary<string, object>()
        {
            ["TYPE"] = "FLOAT16",
            ["DIM"] = V1DIM,
            ["DISTANCE_METRIC"] = "L2",
        };
        Schema sc = new Schema()
            // ReSharper disable once RedundantArgumentDefaultValue
            .AddTextField("text1", 1.0, missingIndex: true)
            .AddTagField("tag1", missingIndex: true)
            .AddNumericField("numeric1", missingIndex: true)
            .AddVectorField("vector1", Schema.VectorField.VectorAlgo.HNSW, vectorAttrs, missingIndex: true);

        var ftCreateParams = FTCreateParams.CreateParams();
        Assert.True(await ft.CreateAsync(index, ftCreateParams, sc));

        if (populate)
        {
#if NET
            var rand = new Random(12345);
            string[] tags = ["foo", "bar", "blap"];
            using var vectorData = VectorData.Lease<Half>(V1DIM);
            for (int i = 0; i < 16; i++)
            {
                foreach (ref Half val in vectorData.Span)
                {
                    val = (Half)rand.NextDouble();
                }

                HashEntry[] entry =
                [
                    new("text1", $"Search entry {i}"),
                    new("tag1", tags[rand.Next(tags.Length)]),
                    new("numeric1", rand.Next(0, 32)),
                    new("vector1", vectorData.AsRedisValue())
                ];
                await db.HashSetAsync($"{index}_entry{i}", entry);
            }
#else
            // throw SkipException.ForSkip("FP16 not supported");
            return default;
#endif
        }

        return new(ft, index, db);
    }

    [SkipIfRedisTheory(Comparison.LessThan, "8.3.224", deferVersionCheck: true)]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task TestSetup(string endpointId)
    {
        var api = await CreateIndexAsync(endpointId, populate: false);
        Dictionary<string, object> args = new() { ["x"] = "abc" };
        using var vector = VectorData.LeaseWithValues<float>(1, 2, 3, 4);
        var query = new HybridSearchQuery()
            .Search("*")
            .VectorSearch("@vector1", vector)
            .ReturnFields("@text1");
        var result = api.FT.HybridSearch(api.Index, query, args);
        Assert.Equal(0, result.TotalResults);
        Assert.NotEqual(TimeSpan.Zero, result.ExecutionTime);
        Assert.Empty(result.Warnings);
        Assert.Empty(result.Results);
    }

    [SkipIfRedisTheory(Comparison.LessThan, "8.3.224", deferVersionCheck: true)]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task TestSearchWithBM25StdTanhScorer(string endpointId)
    {
        var api = await CreateIndexAsync(endpointId, populate: true);
        if (api.IsNull) return;

        var hash = (await api.DB.HashGetAllAsync($"{api.Index}_entry2")).ToDictionary(k => k.Name, v => v.Value);
        var vec = (byte[])hash["vector1"]!;
        var text = (string)hash["text1"]!;

        // without a factor, FT.HYBRID accepts BM25STD.TANH (it rejects BM25STD_TANH_FACTOR; see Scenario.SearchWithComplexScorer)
        var query = new HybridSearchQuery()
            .Search(new(text, scorer: Scorer.BM25StdTanh(), scoreAlias: "text_score"))
            .VectorSearch("@vector1", VectorData.Raw(vec));
        WriteArgs(api.Index, query);

        // the text leg's own score is what FT.SEARCH reports for the same text with the same scorer
        var expected = api.FT.Search(api.Index, new Query(text).SetScorer("BM25STD.TANH").SetWithScores().Limit(0, 100))
            .Documents.ToDictionary(d => d.Id, d => d.Score);
        Assert.NotEmpty(expected);

        foreach (var result in new[] { api.FT.HybridSearch(api.Index, query), await api.FT.HybridSearchAsync(api.Index, query) })
        {
            int scored = 0;
            foreach (var row in result.Results)
            {
                var textScore = row["text_score"];
                if (textScore.IsNull) continue; // matched by the vector leg only
                scored++;
                var score = (double)textScore;
                Assert.InRange(score, 0, 1); // tanh-normalized
                Assert.Equal(expected[row.Id], score, precision: 6);
            }

            Assert.True(scored > 0, "expected rows scored by the text leg");
        }
    }

    [SkipIfRedisTheory(Comparison.LessThan, "8.3.224", deferVersionCheck: true)]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task TestSearch(string endpointId)
    {
        var api = await CreateIndexAsync(endpointId, populate: true);
        if (api.IsNull) return;

        var hash = (await api.DB.HashGetAllAsync($"{api.Index}_entry2")).ToDictionary(k => k.Name, v => v.Value);
        var vec = (byte[])hash["vector1"]!;
        var text = (string)hash["text1"]!;
        var query = new HybridSearchQuery()
            .Search(text)
            .VectorSearch("@vector1", VectorData.Raw(vec))
            .ReturnFields("@text1", HybridSearchQuery.Fields.Key, HybridSearchQuery.Fields.Score);

        WriteArgs(api.Index, query);

        var result = api.FT.HybridSearch(api.Index, query);
        Assert.Equal(10, result.TotalResults);
        Assert.NotEqual(TimeSpan.Zero, result.ExecutionTime);
        Assert.Empty(result.Warnings);
        Assert.Same(result.Results, result.Results); // check this is not allocating each time
        Assert.Equal(10, result.Results.Length);
        foreach (var row in result.Results)
        {
            Assert.NotNull(row.Id);
            Assert.NotEqual("", row.Id);
            Assert.False(double.IsNaN(row.Score));
            var text1 = (string)row["text1"]!;
            Assert.False(string.IsNullOrWhiteSpace(text1));
            Log($"{row.Id}, {row.Score}, {text1}");
        }
    }

    public enum Scenario
    {
        Simple,
        ForcedDollarValue,
        ForcedDollarValueWithParameters,
        NoSort,
        Apply,
        LinearNoScore,
        LinearWithWindow,
        RrfNoScore,
        PostFilterByNumber,
        LimitFirstPage,
        LimitSecondPage,
        LimitEmptyPage,
        SortBySingle,
        SortByMultiple,
        Timeout,
        ReduceSingleSimpleWithAlias,
        ReduceSingleSimpleWithoutAlias,
        ReduceSingleComplexWithAlias,
        ReduceMulti,
        GroupByNoReduce,
        SearchWithAlias,
        SearchWithSimpleScorer,
        VectorWithAlias,
        VectorWithRange,
        VectorWithTagFilter,
        VectorWithNumericFilter,
        VectorWithNearest,
        VectorWithNearestCount,
        VectorWithNearestWithRatio,
        VectorWithNearestCountWithRatio,
        PreFilterByTag,
        PreFilterByNumeric,
        ParamSearch,
        ParamVsim,
        ParamPreFilter,
        ParamMultiPreFilter,
        VectorWithRangeAndEpsilon,
        VectorWithNearestMaxCandidates,
        VectorWithNearestMaxCandidatesWithRatio,

        [NotYetImplemented] ExplainScore,
        LinearWithScore,
        RrfWithScore,
        [NotYetImplemented] PostFilterByTag,
        [NotYetImplemented] SearchWithComplexScorer,
        [NotYetImplemented] VectorWithRangeAndDistanceAlias,
        [NotYetImplemented] VectorWithNearestDistAlias,
        [NotYetImplemented] VectorWithNearestDistAliasWithRatio,
        [NotYetImplemented] ParamPostFilter,
        [NotYetImplemented] ParamMultiPostFilter,
    }

    private sealed class NotYetImplementedAttribute : Attribute
    {
    }

    private static class EnumCache<T>
    {
        public static IEnumerable<T> AllValues { get; } = (
            from field in typeof(T).GetFields(BindingFlags.Public | BindingFlags.Static)
            let val = field.GetRawConstantValue()
            where val is not null
            select (T)val).ToArray();

        public static IEnumerable<T> BadValues { get; } = (
            from field in typeof(T).GetFields(BindingFlags.Public | BindingFlags.Static)
            where Attribute.IsDefined(field, typeof(NotYetImplementedAttribute))
            let val = field.GetRawConstantValue()
            where val is not null
            select (T)val).ToArray();


    }

    internal static IEnumerable<object[]> CrossJoin<T>(Func<IEnumerable<object[]>> environments)
        where T : unmanaged, Enum
    {
        foreach (var arr in environments())
        {
            foreach (T scenario in EnumCache<T>.AllValues)
            {
                yield return [.. arr, scenario];
            }
        }
    }

    public static IEnumerable<object[]> AllEnvironments_Scenarios() =>
        CrossJoin<Scenario>(EndpointsFixture.Env.AllEnvironments);

    [SkipIfRedisTheory(Comparison.LessThan, "8.3.224", deferVersionCheck: true)]
    [MemberData(nameof(AllEnvironments_Scenarios))]
    public async Task TestSearchScenarios(string endpointId, Scenario scenario)
    {
        if (EnumCache<Scenario>.BadValues.Contains(scenario))
        {
            // throw SkipException.ForSkip("Not expected to work right now");
            return;
        }

        string? overrideVersion = scenario switch
        {
            Scenario.VectorWithNearestMaxCandidatesWithRatio
                or Scenario.VectorWithNearestCountWithRatio
                or Scenario.VectorWithNearestWithRatio
                or Scenario.VectorWithNearestDistAliasWithRatio => "8.6.1",
            _ => null,
        };
        var api = await CreateIndexAsync(endpointId, populate: true, overrideVersion: overrideVersion);
        if (api.IsNull) return;

        var hash = (await api.DB.HashGetAllAsync($"{api.Index}_entry2")).ToDictionary(k => k.Name, v => v.Value);
        var vec = (byte[])hash["vector1"]!;
        if (scenario is Scenario.ForcedDollarValue or Scenario.ForcedDollarValueWithParameters)
        {
            vec[0] = (byte)'$';
        }
        var text = (string)hash["text1"]!;
        string[] fields = ["@text1", HybridSearchQuery.Fields.Key, HybridSearchQuery.Fields.Score];
        var query = new HybridSearchQuery()
            .Search(text)
            .VectorSearch("@vector1", VectorData.Raw(vec))
            .ReturnFields(fields);

#pragma warning disable CS0612
        query = scenario switch
        {
            Scenario.Simple or Scenario.ForcedDollarValue => query,
            Scenario.SearchWithAlias => query.Search(new(text, scoreAlias: "score_alias")),
            Scenario.SearchWithSimpleScorer => query.Search(new(text, scorer: Scorer.TfIdf)),
            Scenario.SearchWithComplexScorer => query.Search(new(text, scorer: Scorer.BM25StdTanh(7))),
            Scenario.VectorWithAlias => query.VectorSearch(new("@vector1", VectorData.Raw(vec),
                scoreAlias: "score_alias")),
            Scenario.VectorWithRange => query.VectorSearch(new("@vector1", VectorData.Raw(vec),
                method: VectorSearchMethod.Range(42))),
            Scenario.VectorWithRangeAndDistanceAlias => query.VectorSearch(new("@vector1", VectorData.Raw(vec),
                method: VectorSearchMethod.Range(42, null, distanceAlias: "dist_alias"))),
            Scenario.VectorWithRangeAndEpsilon => query.VectorSearch(new("@vector1", VectorData.Raw(vec),
                method: VectorSearchMethod.Range(42, epsilon: 0.1))),
            Scenario.VectorWithNearest => query.VectorSearch(new("@vector1", VectorData.Raw(vec),
                method: VectorSearchMethod.NearestNeighbour())),
            Scenario.VectorWithNearestWithRatio => query.VectorSearch(new("@vector1", VectorData.Raw(vec),
                method: VectorSearchMethod.NearestNeighbour(shardRatio: 0.5))),
            Scenario.VectorWithNearestCount => query.VectorSearch(new("@vector1", VectorData.Raw(vec),
                method: VectorSearchMethod.NearestNeighbour(20))),
            Scenario.VectorWithNearestCountWithRatio => query.VectorSearch(new("@vector1", VectorData.Raw(vec),
                method: VectorSearchMethod.NearestNeighbour(20, shardRatio: 0.5))),
            Scenario.VectorWithNearestDistAlias => query.VectorSearch(new("@vector1", VectorData.Raw(vec),
                method: VectorSearchMethod.NearestNeighbour(null, null, distanceAlias: "dist_alias"))),
            Scenario.VectorWithNearestDistAliasWithRatio => query.VectorSearch(new("@vector1", VectorData.Raw(vec),
                method: VectorSearchMethod.NearestNeighbour(null, null, distanceAlias: "dist_alias", shardRatio: 0.5))),
            Scenario.VectorWithNearestMaxCandidates => query.VectorSearch(new("@vector1", VectorData.Raw(vec),
                method: VectorSearchMethod.NearestNeighbour(null, maxTopCandidates: 10))),
            Scenario.VectorWithNearestMaxCandidatesWithRatio => query.VectorSearch(new("@vector1", VectorData.Raw(vec),
                method: VectorSearchMethod.NearestNeighbour(null, maxTopCandidates: 10, shardRatio: 0.5))),
            Scenario.VectorWithTagFilter => query.VectorSearch(new("@vector1", VectorData.Raw(vec),
                filter: "@tag1:{foo}")),
            Scenario.VectorWithNumericFilter => query.VectorSearch(new("@vector1", VectorData.Raw(vec),
                filter: "@numeric1!=0")),
            Scenario.NoSort => query.NoSort(),
            Scenario.ExplainScore => query.ExplainScore(),
            Scenario.Apply => query.ReturnFields([.. fields, "@numeric1"])
                .Apply(new("@numeric1 * 2", "x2"), new("@x2 * 3")), // non-aliased, comes back as the expression
            Scenario.LinearNoScore => query.Combine(HybridSearchQuery.Combiner.Linear(0.4, 0.6)),
            Scenario.LinearWithWindow => query.Combine(HybridSearchQuery.Combiner.Linear(0.4, 0.6, window: 10)),
            Scenario.LinearWithScore => query.Combine(HybridSearchQuery.Combiner.Linear(), "lin_score"),
            Scenario.RrfNoScore => query.Combine(HybridSearchQuery.Combiner.ReciprocalRankFusion(10, 1.2)),
            Scenario.RrfWithScore => query.Combine(HybridSearchQuery.Combiner.ReciprocalRankFusion(), "rrf_score"),
            Scenario.PreFilterByTag => query.VectorSearch(new("@vector1", VectorData.Raw(vec), filter: "@tag1:{foo}")),
            Scenario.PreFilterByNumeric => query.VectorSearch(new("@vector1", VectorData.Raw(vec),
                filter: "@numeric1!=0")),
            Scenario.PostFilterByTag => query.Filter("@tag1:{foo}"),
            Scenario.PostFilterByNumber => query.ReturnFields([.. fields, "@numeric1"]).Filter("@numeric1!=0"),
            Scenario.LimitFirstPage => query.Limit(0, 2),
            Scenario.LimitSecondPage => query.Limit(2, 2),
            Scenario.LimitEmptyPage => query.Limit(0, 0),
            Scenario.SortBySingle => query.SortBy("@numeric1"),
            Scenario.SortByMultiple => query.SortBy("@text1", "@numeric1", HybridSearchQuery.Fields.Score),
            Scenario.Timeout => query.Timeout(TimeSpan.FromSeconds(1)),
            Scenario.GroupByNoReduce => query.GroupBy("@tag1"),
            Scenario.ReduceSingleSimpleWithAlias => query.GroupBy("@tag1").Reduce(Reducers.Avg("@numeric1").As("avg")),
            Scenario.ReduceSingleSimpleWithoutAlias => query.GroupBy("@tag1").Reduce(Reducers.Sum("@numeric1")),
            Scenario.ReduceSingleComplexWithAlias => query.GroupBy("@tag1")
                .Reduce(Reducers.Quantile("@numeric1", 0.5).As("qt")),
            Scenario.ReduceMulti => query.GroupBy("@tag1").Reduce(Reducers.Count().As("count"),
                Reducers.Min("@numeric1").As("min"), Reducers.Max("@numeric1").As("max")),
            Scenario.ParamVsim => query.VectorSearch("@vector1", VectorData.Parameter("$v")),
            Scenario.ParamSearch or Scenario.ForcedDollarValueWithParameters => query.Search("$q"),
            Scenario.ParamPreFilter =>
                query.VectorSearch(new("@vector1", VectorData.Raw(vec), filter: "@numeric1!=$n")),
            Scenario.ParamPostFilter => query.ReturnFields([.. fields, "@numeric1"]).Filter("@numeric1!=$n"),
            Scenario.ParamMultiPreFilter => query.VectorSearch(new("@vector1", VectorData.Raw(vec),
                filter: "@numeric1!=$n | @tag1:{$t}")),
            Scenario.ParamMultiPostFilter => query.ReturnFields([.. fields, "@numeric1"])
                .Filter("@numeric1!=$n | @tag1:{$t}"),
            _ => throw new ArgumentOutOfRangeException(scenario.ToString()),
        };
#pragma warning restore CS0612
        Dictionary<string, object>? args = scenario switch
        {
            Scenario.ParamPostFilter or Scenario.ParamPreFilter => new Dictionary<string, object>() { ["n"] = 42 },
            Scenario.ParamMultiPostFilter or Scenario.ParamMultiPreFilter => new Dictionary<string, object>()
            { ["n"] = 42, ["t"] = "foo" },
            Scenario.ParamSearch or Scenario.ForcedDollarValueWithParameters => new Dictionary<string, object>() { ["q"] = text },
            Scenario.ParamVsim => new Dictionary<string, object>() { ["v"] = VectorData.Raw(vec) },
            _ => null,
        };
        WriteArgs(api.Index, query, args);

        var result = api.FT.HybridSearch(api.Index, query, args);
        Assert.True(result.TotalResults > 0);
        Assert.NotEqual(TimeSpan.Zero, result.ExecutionTime);
        Assert.Empty(result.Warnings);
        Assert.Same(result.Results, result.Results); // check this is not allocating each time
        Assert.True(scenario == Scenario.LimitEmptyPage | result.Results.Length > 0);
        foreach (var row in result.Results)
        {
            Log($"{row.Id}, {row.Score}");
            if (!(scenario is Scenario.ReduceSingleSimpleWithAlias or Scenario.ReduceSingleComplexWithAlias
                    or Scenario.ReduceMulti or Scenario.ReduceSingleSimpleWithoutAlias or Scenario.GroupByNoReduce))
            {
                Assert.NotNull(row.Id);
                Assert.NotEqual("", row.Id);
                Assert.False(double.IsNaN(row.Score));
                switch (scenario)
                {
                    case Scenario.LinearWithScore:
                        Assert.False(row["lin_score"].IsNull);
                        Assert.Equal((double)row["lin_score"], row.Score);
                        break;
                    case Scenario.RrfWithScore:
                        Assert.False(row["rrf_score"].IsNull);
                        Assert.Equal((double)row["rrf_score"], row.Score);
                        break;
                }
            }

            foreach (var prop in row._properties)
            {
                Log($"{prop.Key}={prop.Value}");
            }
        }
    }

    private void WriteArgs(string indexName, HybridSearchQuery query,
        IReadOnlyDictionary<string, object>? parameters = null)
    {
        byte[] scratch = [];

        var sb = new StringBuilder(query.Command).Append(' ');
        var args = query.GetArgs(indexName, parameters);
        foreach (var arg in args)
        {
            sb.Append(' ');
            if (arg is string s)
            {
                sb.Append('"').Append(s.Replace("\"", "\\\"")).Append('"');
            }
            else if (arg is RedisValue v)
            {
                var len = v.GetByteCount();
                if (len > scratch.Length)
                {
                    ArrayPool<byte>.Shared.Return(scratch);
                    scratch = ArrayPool<byte>.Shared.Rent(len);
                }

                v.CopyTo(scratch);
                WriteEscaped(scratch.AsSpan(0, len), sb);
            }
            else
            {
                sb.Append(arg);
            }
        }

        Log(sb.ToString());

        ArrayPool<byte>.Shared.Return(scratch);

        static void WriteEscaped(ReadOnlySpan<byte> span, StringBuilder sb)
        {
            // write resp-cli style
            sb.Append("\"");
            foreach (var b in span)
            {
                if (b < ' ' | b >= 127 | b == '"' | b == '\\')
                {
                    switch (b)
                    {
                        case (byte)'\\': sb.Append("\\\\"); break;
                        case (byte)'"': sb.Append("\\\""); break;
                        case (byte)'\n': sb.Append("\\n"); break;
                        case (byte)'\r': sb.Append("\\r"); break;
                        case (byte)'\t': sb.Append("\\t"); break;
                        case (byte)'\b': sb.Append("\\b"); break;
                        case (byte)'\a': sb.Append("\\a"); break;
                        default: sb.Append("\\x").Append(b.ToString("X2")); break;
                    }
                }
                else
                {
                    sb.Append((char)b);
                }
            }

            sb.Append('"');
        }
    }

    // Number of documents indexed by the on-timeout test. Enough that the hybrid query cannot
    // complete within the 1ms per-query timeout, so the on-timeout policy is guaranteed to kick in.
    private const int TimeoutDocCount = 10_000;

    // FT.HYBRID counterpart of the FT.SEARCH/FT.AGGREGATE on-timeout tests: under the `return`
    // policy a timed-out query must return (possibly partial) results plus a warning rather than
    // failing. FT.HYBRID reports warnings on both RESP2 and RESP3, so no protocol skip is needed.
    // See CAE-3003.
    //
    // Floor is 8.11, not 8.9: on 8.10, FT.HYBRID with TIMEOUT under the `return` policy can leave the client
    // blocked forever, with no reply at all (CLIENT LIST shows it parked as flags=b cmd=FT.HYBRID); see
    // https://github.com/RediSearch/RediSearch/issues/12748. Reproduced with a few concurrent connections replaying
    // this query against redislabs/client-libs-test:8.10.0 and 8.10.3 (the latest 8.10 patch, less often); the same
    // load against 8.12.0 never stalls. In CI the stall surfaced as a 10s client timeout here, then cascaded: the next
    // test's FLUSHALL queued behind the never-answered FT.HYBRID on the shared connection and timed out too.
    [SkipIfRedisTheory(Comparison.LessThan, "8.11.0", deferVersionCheck: true)]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task TestHybridOnTimeoutReturnPopulatesWarnings(string endpointId)
    {
        var api = await CreateIndexAsync(endpointId, populate: false);
        if (api.IsNull) return;
#if NET
        // Bulk-load with fire-and-forget so many documents load quickly, then Ping so all writes
        // have been processed before we wait for indexing.
        var rand = new Random(12345);
        using var vectorData = VectorData.Lease<Half>(V1DIM);
        for (int i = 0; i < TimeoutDocCount; i++)
        {
            foreach (ref Half val in vectorData.Span)
            {
                val = (Half)rand.NextDouble();
            }

            HashEntry[] entry =
            [
                new("text1", $"hello world {i}"),
                new("vector1", vectorData.AsRedisValue())
            ];
            api.DB.HashSet($"{api.Index}_e{i}", entry, flags: CommandFlags.FireAndForget);
        }

        api.DB.Ping();

        AssertIndexSize(api.FT, api.Index, TimeoutDocCount);

        // Ensure the RETURN policy is active on every primary. A stored vector guarantees the query
        // vector matches the field type/dimension.
        SetSearchOnTimeout(api.DB.Multiplexer, "return");

        var hash = (await api.DB.HashGetAllAsync($"{api.Index}_e0")).ToDictionary(k => k.Name, v => v.Value);
        var vec = (byte[])hash["vector1"]!;
        var query = new HybridSearchQuery()
            .Search("hello world")
            .VectorSearch(new("@vector1", VectorData.Raw(vec),
                method: VectorSearchMethod.NearestNeighbour(TimeoutDocCount)))
            .Combine(HybridSearchQuery.Combiner.Linear(0.5, 0.5, window: TimeoutDocCount))
            .ReturnFields("@text1")
            .Apply(new("format(\"%s%s%s\",@text1,@text1,@text1)", "a"), new("format(\"%s%s%s\",@a,@a,@a)", "a"),
                new("format(\"%s%s%s\",@a,@a,@a)", "a"), new("format(\"%s%s%s\",@a,@a,@a)", "a"),
                new("format(\"%s%s%s\",@a,@a,@a)", "a"))
            .SortBy(SortedField.Desc("@a"))
            .Timeout(TimeSpan.FromMilliseconds(1));

        var result = api.FT.HybridSearch(api.Index, query);
        Assert.NotNull(result);
        Assert.NotEmpty(result.Warnings);
        Assert.Contains(result.Warnings, w => w.ToLowerInvariant().Contains("timeout"));
#else
        await Task.CompletedTask;
#endif
    }

    [SkipIfRedisTheory(Comparison.LessThan, "8.3.224", deferVersionCheck: true)]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task TestCombineYieldScoreAsInApplyAndSortBy(string endpointId)
    {
        var api = await CreateIndexAsync(endpointId, populate: true);
        if (api.IsNull) return;

        var hash = (await api.DB.HashGetAllAsync($"{api.Index}_entry2")).ToDictionary(k => k.Name, v => v.Value);
        var vec = (byte[])hash["vector1"]!;
        var text = (string)hash["text1"]!;

        foreach (var (combiner, alias) in new (HybridSearchQuery.Combiner, string)[]
        {
            (HybridSearchQuery.Combiner.ReciprocalRankFusion(window: 10, constant: 60), "rrf_score"),
            (HybridSearchQuery.Combiner.Linear(0.4, 0.6, window: 10), "lin_score"),
        })
        {
            // Intentionally omit @__score from ReturnFields: the YIELD_SCORE_AS alias must be
            // directly usable in APPLY and SORTBY, populate Document.Score, and remain in the document properties.
            // Also materialize an explicit __score via APPLY to verify Document.Score still reads from the alias
            // while __score is preserved in properties.
            var query = new HybridSearchQuery()
                .Search(text)
                .VectorSearch("@vector1", VectorData.Raw(vec))
                .Combine(combiner, alias)
                .ReturnFields("@text1", HybridSearchQuery.Fields.Key)
                .Apply(new($"@{alias} * 2", "doubled"), new("42", "__score"))
                .SortBy(SortedField.Desc("@doubled"));

            var syncResult = api.FT.HybridSearch(api.Index, query);
            var asyncResult = await api.FT.HybridSearchAsync(api.Index, query);

            foreach (var result in new[] { syncResult, asyncResult })
            {
                Assert.True(result.TotalResults > 0);
                Assert.NotEmpty(result.Results);
                double previousDoubled = double.PositiveInfinity;
                foreach (var row in result.Results)
                {
                    Assert.False(row[alias].IsNull, $"Expected combined score alias '{alias}' on result row.");
                    Assert.False(row["doubled"].IsNull);
                    var score = (double)row[alias];
                    var doubled = (double)row["doubled"];
                    Assert.Equal(score, row.Score);
                    Assert.Equal(42.0, (double)row["__score"]);
                    Assert.Equal(score * 2, doubled, precision: 6);
                    Assert.True(doubled <= previousDoubled);
                    previousDoubled = doubled;
                }
            }
        }
    }

    private static void SkipIfHybridProfileUnsupported(IDatabase db)
    {
        // FT.PROFILE HYBRID landed in 8.8.0 (RediSearch#8060) and was backported to 8.4.8 (#8261)
        // and 8.6.7 (#8249), leaving 8.6.0-8.6.6 (including CI's 8.6.3 image) without it.
        var version = db.Multiplexer.GetServer((RedisKey)"any key").Version;
        Assert.SkipWhen(version.Major == 8 && version.Minor == 6 && version.Build < 7,
            $"FT.PROFILE HYBRID was backported to 8.6 in 8.6.7 (server is {version}).");
    }

    private static void AssertHybridProfileInfo(ProfilingInformation profile, bool expectShardEntries = true)
    {
        Assert.NotNull(profile);
        Assert.NotNull(profile.Info);

        var info = (RedisResult[])profile.Info!;
        int shardsIndex = Array.FindIndex(info, item => item.ToString() == "Shards");
        int coordinatorIndex = Array.FindIndex(info, item => item.ToString() == "Coordinator");
        GreaterThan(shardsIndex, -1);
        GreaterThan(coordinatorIndex, -1);

        if (expectShardEntries)
        {
            var shards = (RedisResult[])info[shardsIndex + 1]!;
            Assert.NotEmpty(shards);
            var firstShard = (RedisResult[])shards[0]!;
            Assert.Contains(firstShard, item => item.ToString() == "SEARCH");
            Assert.Contains(firstShard, item => item.ToString() == "VSIM");
        }
    }

    [SkipIfRedisTheory(Is.Enterprise, Comparison.LessThan, "8.4.8", deferVersionCheck: true)]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task TestProfileOnHybrid(string endpointId)
    {
        var api = await CreateIndexAsync(endpointId);
        if (api.IsNull) return;
        SkipIfHybridProfileUnsupported(api.DB);
#if NET
        var hash = (await api.DB.HashGetAllAsync($"{api.Index}_entry0")).ToDictionary(k => k.Name, v => v.Value);
        var vec = (byte[])hash["vector1"]!;

        var query = new HybridSearchQuery()
            .Search("$s")
            .VectorSearch("@vector1", "$v");
        var parameters = new Dictionary<string, object>
        {
            ["s"] = "Search",
            ["v"] = VectorData.Raw(vec),
        };

        var baseline = api.FT.HybridSearch(api.Index, query, parameters);
        GreaterThan(baseline.TotalResults, 0);

        foreach (bool limited in new[] { false, true })
        {
            var profiled = api.FT.ProfileOnHybrid(api.Index, query, parameters, limited);
            Assert.Equal(baseline.TotalResults, profiled.Item1.TotalResults);
            Assert.Equal(baseline.Results.Length, profiled.Item1.Results.Length);
            Assert.NotEqual(TimeSpan.Zero, profiled.Item1.ExecutionTime);
            Assert.Empty(profiled.Item1.Warnings);
            AssertHybridProfileInfo(profiled.Item2);
        }
#endif
    }

    [SkipIfRedisTheory(Is.Enterprise, Comparison.LessThan, "8.4.8", deferVersionCheck: true)]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task TestProfileOnHybridAsync(string endpointId)
    {
        var api = await CreateIndexAsync(endpointId);
        if (api.IsNull) return;
        SkipIfHybridProfileUnsupported(api.DB);
#if NET
        var hash = (await api.DB.HashGetAllAsync($"{api.Index}_entry0")).ToDictionary(k => k.Name, v => v.Value);
        var vec = (byte[])hash["vector1"]!;

        var query = new HybridSearchQuery()
            .Search("$s")
            .VectorSearch("@vector1", "$v");
        var parameters = new Dictionary<string, object>
        {
            ["s"] = "Search",
            ["v"] = VectorData.Raw(vec),
        };

        var baseline = await api.FT.HybridSearchAsync(api.Index, query, parameters);
        GreaterThan(baseline.TotalResults, 0);

        foreach (bool limited in new[] { false, true })
        {
            var profiled = await api.FT.ProfileOnHybridAsync(api.Index, query, parameters, limited);
            Assert.Equal(baseline.TotalResults, profiled.Item1.TotalResults);
            Assert.Equal(baseline.Results.Length, profiled.Item1.Results.Length);
            Assert.NotEqual(TimeSpan.Zero, profiled.Item1.ExecutionTime);
            Assert.Empty(profiled.Item1.Warnings);
            AssertHybridProfileInfo(profiled.Item2);
        }
#endif
    }

    [SkipIfRedisTheory(Is.Enterprise, Comparison.LessThan, "8.4.8", deferVersionCheck: true)]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task TestProfileOnHybridEmptyResults(string endpointId)
    {
        var api = await CreateIndexAsync(endpointId, populate: false);
        if (api.IsNull) return;
        SkipIfHybridProfileUnsupported(api.DB);

        var query = new HybridSearchQuery()
            .Search("*")
            .VectorSearch("@vector1", VectorData.Raw(new byte[V1DIM * 2]));

        var syncProfile = api.FT.ProfileOnHybrid(api.Index, query);
        Assert.Equal(0, syncProfile.Item1.TotalResults);
        Assert.Empty(syncProfile.Item1.Results);
        Assert.Empty(syncProfile.Item1.Warnings);
        AssertHybridProfileInfo(syncProfile.Item2);

        var asyncProfile = await api.FT.ProfileOnHybridAsync(api.Index, query, limited: true);
        Assert.Equal(0, asyncProfile.Item1.TotalResults);
        Assert.Empty(asyncProfile.Item1.Results);
        Assert.Empty(asyncProfile.Item1.Warnings);
        AssertHybridProfileInfo(asyncProfile.Item2);
    }

    [SkipIfRedisTheory(Is.Enterprise, Comparison.LessThan, "8.4.8", deferVersionCheck: true)]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task TestProfileOnHybridWithCombineScoreAlias(string endpointId)
    {
        var api = await CreateIndexAsync(endpointId);
        if (api.IsNull) return;
        SkipIfHybridProfileUnsupported(api.DB);
#if NET
        var hash = (await api.DB.HashGetAllAsync($"{api.Index}_entry0")).ToDictionary(k => k.Name, v => v.Value);
        var vec = (byte[])hash["vector1"]!;

        var query = new HybridSearchQuery()
            .Search("Search")
            .VectorSearch("@vector1", VectorData.Raw(vec))
            .Combine(HybridSearchQuery.Combiner.ReciprocalRankFusion(), "rrf_score");

        var baseline = api.FT.HybridSearch(api.Index, query);
        GreaterThan(baseline.TotalResults, 0);

        var syncProfile = api.FT.ProfileOnHybrid(api.Index, query);
        var asyncProfile = await api.FT.ProfileOnHybridAsync(api.Index, query);

        foreach (var profiled in new[] { syncProfile, asyncProfile })
        {
            Assert.Equal(baseline.TotalResults, profiled.Item1.TotalResults);
            Assert.Equal(baseline.Results.Length, profiled.Item1.Results.Length);
            Assert.NotEmpty(profiled.Item1.Results);
            foreach (var row in profiled.Item1.Results)
            {
                Assert.False(row["rrf_score"].IsNull);
                Assert.False(double.IsNaN(row.Score));
                Assert.Equal((double)row["rrf_score"], row.Score);
            }
            AssertHybridProfileInfo(profiled.Item2);
        }
#endif
    }

    // Under search-on-oom=return when memory exceeds maxmemory, RediSearch#8959 (Redis 8.8+) replies
    // with the wrapped pair shape ({"Results": ..., "Profile": ...} on RESP3; [results, profile] on RESP2).
    [SkipIfRedisTheory(Is.Enterprise, Comparison.LessThan, "8.8.0", deferVersionCheck: true)]
    [MemberData(nameof(EndpointsFixture.Env.AllEnvironments), MemberType = typeof(EndpointsFixture.Env))]
    public async Task TestProfileOnHybridOnOom(string endpointId)
    {
        var api = await CreateIndexAsync(endpointId, populate: false);
        if (api.IsNull) return;

        var primaries = new List<(IServer Server, string PrevMaxMemory, string PrevOnOom)>();
        foreach (var endpoint in api.DB.Multiplexer.GetEndPoints())
        {
            var server = api.DB.Multiplexer.GetServer(endpoint);
            if (!server.IsReplica)
            {
                var prevMaxMemory = server.ConfigGet("maxmemory").FirstOrDefault().Value ?? "0";
                var prevOnOom = server.ConfigGet("search-on-oom").FirstOrDefault().Value ?? "return";
                primaries.Add((server, prevMaxMemory, prevOnOom));
            }
        }

        try
        {
            foreach (var (server, _, _) in primaries)
            {
                server.ConfigSet("search-on-oom", "return");
                server.ConfigSet("maxmemory", "1");
            }

            var query = new HybridSearchQuery()
                .Search("*")
                .VectorSearch("@vector1", VectorData.Raw(new byte[V1DIM * 2]));

            var syncProfile = api.FT.ProfileOnHybrid(api.Index, query);
            Assert.Equal(0, syncProfile.Item1.TotalResults);
            Assert.Empty(syncProfile.Item1.Results);
            Assert.Contains(syncProfile.Item1.Warnings, w => w.ToLowerInvariant().Contains("memory"));
            AssertHybridProfileInfo(syncProfile.Item2, expectShardEntries: false);

            var asyncProfile = await api.FT.ProfileOnHybridAsync(api.Index, query);
            Assert.Equal(0, asyncProfile.Item1.TotalResults);
            Assert.Empty(asyncProfile.Item1.Results);
            Assert.Contains(asyncProfile.Item1.Warnings, w => w.ToLowerInvariant().Contains("memory"));
            AssertHybridProfileInfo(asyncProfile.Item2, expectShardEntries: false);
        }
        finally
        {
            foreach (var (server, prevMaxMemory, prevOnOom) in primaries)
            {
                server.ConfigSet("maxmemory", prevMaxMemory);
                server.ConfigSet("search-on-oom", prevOnOom);
            }
        }
    }
}