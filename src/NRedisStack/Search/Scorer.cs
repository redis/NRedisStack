using System.Diagnostics.CodeAnalysis;

namespace NRedisStack.Search;

/// <summary>
/// See https://redis.io/docs/latest/develop/ai/search-and-query/advanced-concepts/scoring/ for more details
/// </summary>
public abstract class Scorer
{
    private protected Scorer()
    {
    }

    /// <inheritdoc />
    public override string ToString() => Method;

    internal abstract string Method { get; }

    /// <summary>
    /// Basic TF-IDF scoring with a few extra features,
    /// </summary>
    public static Scorer TfIdf { get; } = new SimpleScorer("TFIDF");

    /// <summary>
    /// Identical to the default TFIDF scorer, with one important distinction: Term frequencies are normalized by the length of the document, expressed as the total number of terms.
    /// </summary>
    public static Scorer TfIdfDocNorm { get; } = new SimpleScorer("TFIDF.DOCNORM");

    /// <summary>
    /// A variation on the basic TFIDF scorer.
    /// </summary>
    // ReSharper disable InconsistentNaming
    public static Scorer BM25Std { get; } = new SimpleScorer("BM25STD");

    /// <summary>
    /// A variation of BM25STD, where the scores are normalized by the minimum and maximum scores.
    /// </summary>
    public static Scorer BM25StdNorm { get; } = new SimpleScorer("BM25STD.NORM");

    /// <summary>
    /// A variation of BM25STD.NORM, where the scores are normalized by the function tanh(x).
    /// </summary>
    /// <param name="factor">Smooths the function and the score values (<c>BM25STD_TANH_FACTOR</c>, an integer the server
    /// accepts from 1 to 10000). <see langword="null"/> (the default) sends no factor, so the server uses its configured
    /// value (<c>search-bm25std-tanh-factor</c>, 4 unless changed).</param>
    /// <remarks>
    /// <para>
    /// Without a factor, this works wherever a scorer can be given. An explicit factor is not accepted everywhere:
    /// as of Redis 8.12, <c>FT.SEARCH</c> and <c>FT.AGGREGATE</c> accept it, but the <c>SEARCH</c> clause of
    /// <c>FT.HYBRID</c> (<see cref="HybridSearchQuery.SearchConfig"/>) does not, and the server rejects the command
    /// with <c>Unknown argument `BM25STD_TANH_FACTOR`</c>.
    /// </para>
    /// <para>
    /// The library does not check either the command or the range, so a server that starts accepting the factor in
    /// more places needs no library change; the server reports anything it does not accept.
    /// </para>
    /// </remarks>
    /// <seealso href="https://redis.io/docs/latest/develop/ai/search-and-query/advanced-concepts/scoring/"/>
    public static Scorer BM25StdTanh(int? factor = null) => Bm25StdTanh.Create(factor);
    // ReSharper restore InconsistentNaming

    /// <summary>
    /// A simple scorer that sums up the frequencies of matched terms. In the case of union clauses, it will give the maximum value of those matches. No other penalties or factors are applied.
    /// </summary>
    public static Scorer DisMax { get; } = new SimpleScorer("DISMAX");

    /// <summary>
    /// A scoring function that just returns the presumptive score of the document without applying any calculations to it. Since document scores can be updated, this can be useful if you'd like to use an external score and nothing further.
    /// </summary>
    public static Scorer DocScore { get; } = new SimpleScorer("DOCSCORE");

    /// <summary>
    /// Scoring by the inverse Hamming distance between the document's payload and the query payload is performed.
    /// </summary>
    public static Scorer Hamming { get; } = new SimpleScorer("HAMMING");

    private sealed class Bm25StdTanh : Scorer
    {
        private readonly int? _factor;

        private Bm25StdTanh(int? factor) => _factor = factor;

        private static Bm25StdTanh? s_Default;
        internal static Bm25StdTanh Create(int? factor) => factor is null
            ? (s_Default ??= new Bm25StdTanh(null)) : new(factor);
        internal override string Method => "BM25STD.TANH";

        /// <inheritdoc />
        public override string ToString() => _factor is null ? Method : $"{Method} BM25STD_TANH_FACTOR {_factor}";

        internal override int GetOwnArgsCount() => _factor is null ? 1 : 3;
        internal override void AddOwnArgs(List<object> args)
        {
            args.Add(Method);
            if (_factor is not null)
            {
                args.Add("BM25STD_TANH_FACTOR");
                args.Add(_factor.GetValueOrDefault());
            }
        }
    }

    private sealed class SimpleScorer(string method) : Scorer // no args
    {
        internal override string Method => method;
        internal override int GetOwnArgsCount() => 1;
        internal override void AddOwnArgs(List<object> args) => args.Add(method);
    }

    internal abstract int GetOwnArgsCount();

    internal abstract void AddOwnArgs(List<object> args);
}