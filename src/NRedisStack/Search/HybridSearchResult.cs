using System.Diagnostics.CodeAnalysis;
using System.Text;
using StackExchange.Redis;

namespace NRedisStack.Search;

public sealed class HybridSearchResult
{
    private readonly string? _scoreAlias;
    private HybridSearchResult(string? scoreAlias = null) => _scoreAlias = scoreAlias;
    internal static HybridSearchResult Parse(RedisResult? result, string? scoreAlias = null)
        => Parse(result, out _, scoreAlias);

    internal static HybridSearchResult Parse(RedisResult? result, out RedisResult? profile, string? scoreAlias = null)
    {
        profile = null;
        if (result is null || result.IsNull) return null!;
        var obj = new HybridSearchResult(scoreAlias);
        var len = result.Length / 2;
        if (len > 0)
        {
            int index = 0;
            for (int i = 0; i < len; i++)
            {
                var key = ParseKey(result[index++]);
                if (key is not ResultKey.Unknown)
                {
                    var value = result[index];
                    if (!value.IsNull)
                    {
                        switch (key)
                        {
                            case ResultKey.TotalResults:
                                obj.TotalResults = (long)value;
                                break;
                            case ResultKey.ExecutionTime:
                                obj.ExecutionTime = TimeSpan.FromSeconds((double)value);
                                break;
                            case ResultKey.Warnings when value.Length > 0:
                                var warnings = new string[value.Length];
                                for (int j = 0; j < value.Length; j++)
                                {
                                    warnings[j] = value[j].ToString();
                                }
                                obj.Warnings = warnings;
                                break;
                            case ResultKey.Results when value.Length > 0:
                                obj._rawResults = value.ToArray();
                                break;
                            case ResultKey.Profile:
                                profile = value;
                                break;
                        }
                    }
                }

                index++; // move past value
            }
        }
        return obj;

        static ResultKey ParseKey(RedisResult key)
        {
            if (!key.IsNull && key.Resp2Type is ResultType.BulkString or ResultType.SimpleString)
            {
                return key.ToString().ToLowerInvariant() switch
                {
                    "total_results" => ResultKey.TotalResults,
                    "execution_time" => ResultKey.ExecutionTime,
                    "warnings" => ResultKey.Warnings,
                    "results" => ResultKey.Results,
                    "profile" => ResultKey.Profile,
                    _ => ResultKey.Unknown
                };
            }

            return ResultKey.Unknown;
        }
    }

    private static IReadOnlyDictionary<string, object> ParseRow(RedisResult value)
    {
        var arr = (RedisResult[])value!;
        var row = new Dictionary<string, object>(arr.Length / 2);
        for (int i = 0; i < arr.Length; i += 2)
        {
            var key = arr[i].ToString();
            var parsed = ParseValue(arr[i + 1]);
            row.Add(key, parsed);
        }

        return row;
    }

    private static object ParseValue(RedisResult? value)
    {
        if (value is null || value.IsNull) return null!;
        switch (value.Resp2Type) // for now, only use RESP2 types, to avoid unexpected changes
        {
            case ResultType.BulkString:
            case ResultType.SimpleString:
                return value.ToString();
            case ResultType.Integer:
                return (long)value;
            default:
                return value;
        }
    }

    private enum ResultKey
    {
        Unknown,
        TotalResults,
        ExecutionTime,
        Warnings,
        Results,
        Profile,
    }

    /// <summary>
    /// The number of records matched.
    /// </summary>
    public long TotalResults { get; private set; } = -1; // initialize to -1 to indicate not set

    /// <summary>
    /// The time taken to execute this query.
    /// </summary>
    public TimeSpan ExecutionTime { get; private set; }

    /// <summary>
    /// Warnings reported by the server for this query (for example a timeout warning under the
    /// <c>return</c>/<c>return-strict</c> on-timeout policy). FT.HYBRID reports warnings on both
    /// RESP2 and RESP3.
    /// </summary>
    public string[] Warnings { get; private set; } = [];

    private RedisResult[] _rawResults = [];
    private Document[]? _docResults;

    /// <summary>
    /// Obtain the results as <see cref="Document"/> entries.
    /// </summary>
    public Document[] Results => _docResults ??= ParseDocResults();

    private Document[] ParseDocResults()
    {
        var raw = _rawResults;
        if (raw.Length == 0) return [];
        byte[]? scoreAliasUtf8 = _scoreAlias is not null ? Encoding.UTF8.GetBytes(_scoreAlias) : null;
        Document[] docs = new Document[raw.Length];
        for (int i = 0; i < raw.Length; i++)
        {
            docs[i] = Document.Load(raw[i], scoreAliasUtf8);
        }

        return docs;
    }
}