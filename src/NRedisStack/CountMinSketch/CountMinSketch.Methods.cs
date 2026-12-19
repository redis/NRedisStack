using NRedisStack.CountMinSketch.DataTypes;
using NRedisStack.RedisStackCommands;
using RESPite;
using RESPite.Messages;
using StackExchange.Redis;
using StackExchange.Redis.Protocol;

namespace NRedisStack;

/// <summary>
/// The Count-Min Sketch commands, as extension methods on <see cref="RespCountMinSketch"/>.
/// </summary>
/// <remarks>
/// <para>
/// Each command is written as an interpolated string over the group's context. The hole <b>type</b> decides
/// whether an argument is a key: <see cref="RedisKey"/> holes are routed, prefixed and tracked; everything
/// else is a value. Commands with a variable tail (<c>CMS.MERGE ... WEIGHTS</c>) start from
/// <c>Compose</c> and append.
/// </para>
/// <para>
/// Every command declares its retry category via <c>WithRetryCategory</c>, which is caller-wins: an explicit
/// category in the <c>flags</c> argument is respected, otherwise the command's own applies. The read-only
/// category is also what makes <c>CMS.QUERY</c> and <c>CMS.INFO</c> eligible for client-side caching; a
/// <c>CMS.INCRBY</c> invalidates them, because the module marks its write as a key modification. <b>Not on
/// Redis Stack 6.2</b>: that module build does not announce its writes, so with a client-side cache enabled a
/// read there can return another client's superseded count until the cache's <c>TimeToLive</c> retires it.
/// Your own writes through the same multiplexer are always seen. Redis 7.2 and later announce correctly.
/// </para>
/// <para>
/// Multi-value replies come back as a <see cref="ReadOnlyLease{T}"/> over a pooled buffer, as the
/// StackExchange.Redis groups return theirs: <b>dispose it</b>. An empty input yields an empty lease without a
/// round trip.
/// </para>
/// </remarks>
public static partial class CountMinSketchGroup
{
    /// <summary>The fields of a <c>CMS.INFO</c> reply; anything else (a newer server's additions) is skipped.</summary>
    internal enum CmsInfoField
    {
        [AsciiHash("")] Unknown = 0,
        [AsciiHash("width")] Width,
        [AsciiHash("depth")] Depth,
        [AsciiHash("count")] Count,
        [AsciiHash("cell_size")] CellSize,
    }

    [AsciiHash]
    private static partial bool TryParse(ReadOnlySpan<byte> value, out CmsInfoField field);

    // the command names, declared once: the generator shipped in the StackExchange.Redis package supplies the
    // bodies and checks the names at build time. A name the client does not know (all of these) is framed once
    // at startup; a name it does know would stay deferred, so the command map could still rename it.
    [Resp("CMS.INITBYDIM")]
    private static partial RespCommand InitByDim { get; }

    [Resp("CMS.INITBYPROB")]
    private static partial RespCommand InitByProb { get; }

    [Resp("CMS.INCRBY")]
    private static partial RespCommand IncrBy { get; }

    [Resp("CMS.QUERY")]
    private static partial RespCommand Query { get; }

    [Resp("CMS.MERGE")]
    private static partial RespCommand Merge { get; }

    [Resp("CMS.INFO")]
    private static partial RespCommand Info { get; }

    /// <summary>The <c>WEIGHTS</c> operand of <c>CMS.MERGE</c>; pre-framed at build time.</summary>
    [Resp]
    private static partial RespFragment Weights { get; }

    /// <summary>The <c>CELL_SIZE</c> option of <c>CMS.INITBYDIM</c> and <c>CMS.INITBYPROB</c>; pre-framed at build time.</summary>
    [Resp("CELL_SIZE")]
    private static partial RespFragment CellSize { get; }

    /// <summary>
    /// Initializes a Count-Min Sketch to dimensions specified by user.
    /// </summary>
    /// <param name="cms">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="width">Number of counters in each array. Reduces the error size.</param>
    /// <param name="depth">Number of counter-arrays. Reduces the probability for an error
    /// of a certain size (percentage of total count).</param>
    /// <param name="cellSize">The number of bytes per counter: 1, 2, 4 or 8; or 0 to leave it to the server
    /// (4 bytes). Needs Redis 8.12 or later when not 0.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="cellSize"/> is not 0, 1, 2, 4 or 8.</exception>
    /// <remarks><seealso href="https://redis.io/commands/cms.initbydim"/></remarks>
    public static ValueTask InitByDimAsync(this RespCountMinSketch cms, RedisKey key, long width, long depth,
        int cellSize = 0, CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = InitByDimFrame(cms.Context, key, width, depth, cellSize);
        return cms.Context.SendVoidAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken);
    }

    internal static RespRequestFrame InitByDimFrame(RespContext context, RedisKey key, long width, long depth, int cellSize)
        => cellSize == 0
            ? context.Render($"{InitByDim}{key}{width}{depth}")
            : context.Render($"{InitByDim}{key}{width}{depth}{CellSize}{CheckCellSize(cellSize)}");

    /// <summary>
    /// Initializes a Count-Min Sketch to accommodate requested tolerances.
    /// </summary>
    /// <param name="cms">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="error">Estimate size of error.</param>
    /// <param name="probability">The desired probability for inflated count.</param>
    /// <param name="cellSize">The number of bytes per counter: 1, 2, 4 or 8; or 0 to leave it to the server
    /// (4 bytes). Needs Redis 8.12 or later when not 0.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="cellSize"/> is not 0, 1, 2, 4 or 8.</exception>
    /// <remarks><seealso href="https://redis.io/commands/cms.initbyprob"/></remarks>
    public static ValueTask InitByProbAsync(this RespCountMinSketch cms, RedisKey key, double error, double probability,
        int cellSize = 0, CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = InitByProbFrame(cms.Context, key, error, probability, cellSize);
        return cms.Context.SendVoidAsync(ref frame, flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken);
    }

    internal static RespRequestFrame InitByProbFrame(RespContext context, RedisKey key, double error, double probability, int cellSize)
        => cellSize == 0
            ? context.Render($"{InitByProb}{key}{error}{probability}")
            : context.Render($"{InitByProb}{key}{error}{probability}{CellSize}{CheckCellSize(cellSize)}");

    private static int CheckCellSize(int cellSize) => cellSize is 1 or 2 or 4 or 8
        ? cellSize
        : throw new ArgumentOutOfRangeException(nameof(cellSize), cellSize, "Cell size must be 1, 2, 4, or 8.");

    /// <summary>
    /// Increases the count of an item by an increment.
    /// </summary>
    /// <param name="cms">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="item">The item whose counter is to be increased.</param>
    /// <param name="increment">Amount by which the item counter is to be increased.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The count of the item after the increment.</returns>
    /// <remarks><seealso href="https://redis.io/commands/cms.incrby"/></remarks>
    public static ValueTask<long> IncrByAsync(this RespCountMinSketch cms, RedisKey key, RedisValue item, long increment,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = IncrByFrame(cms.Context, key, item, increment);
        return cms.Context.SendAsync(ref frame,
            flags.WithRetryCategory(CommandCategories.WriteAccumulating), SingletonInt64Handler.Instance, cancellationToken);
    }

    internal static RespRequestFrame IncrByFrame(RespContext context, RedisKey key, RedisValue item, long increment)
        => context.Render($"{IncrBy}{key}{item}{increment}");

    /// <summary>
    /// Increases the counts of several items, each by its own increment.
    /// </summary>
    /// <param name="cms">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="increments">The items and the amounts by which to increase them.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The count of each item after its increment, in the order given; dispose it. Empty when no items were given, without a round trip.</returns>
    /// <remarks><seealso href="https://redis.io/commands/cms.incrby"/></remarks>
    public static ValueTask<ReadOnlyLease<long>> IncrByAsync(this RespCountMinSketch cms, RedisKey key,
        ReadOnlySpan<(RedisValue Item, long Increment)> increments,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (increments.IsEmpty) return new(ReadOnlyLease<long>.Empty);

        var frame = IncrByFrame(cms.Context, key, increments);
        return cms.Context.SendAsync<ReadOnlyLease<long>>(ref frame,
            flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame IncrByFrame(RespContext context, RedisKey key, ReadOnlySpan<(RedisValue Item, long Increment)> increments)
    {
        // a pair hole does not exist for (value, number), so this is the cumulative form: start the
        // command, then append the pairs
        var cmd = context.Compose($"{IncrBy}{key}");
        try
        {
            foreach (var (item, increment) in increments)
            {
                cmd.AppendFormatted(item);
                cmd.AppendFormatted(increment);
            }
        }
        catch
        {
            cmd.Dispose();
            throw;
        }

        return cmd.Complete();
    }

    /// <summary>
    /// Returns the count for one or more items in a sketch.
    /// </summary>
    /// <param name="cms">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="items">The items for which to return the count.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <returns>The min-count of each of the items in the sketch, in the order given; dispose it. Empty when no items were given, without a round trip.</returns>
    /// <remarks><seealso href="https://redis.io/commands/cms.query"/></remarks>
    public static ValueTask<ReadOnlyLease<long>> QueryAsync(this RespCountMinSketch cms, RedisKey key, ReadOnlySpan<RedisValue> items,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        if (items.IsEmpty) return new(ReadOnlyLease<long>.Empty);

        var frame = QueryFrame(cms.Context, key, items);
        return cms.Context.SendAsync<ReadOnlyLease<long>>(ref frame,
            flags.WithRetryCategory(CommandCategories.ReadOnly), cancellationToken: cancellationToken);
    }

    internal static RespRequestFrame QueryFrame(RespContext context, RedisKey key, ReadOnlySpan<RedisValue> items)
        => context.Render($"{Query}{key}{items}");

    /// <summary>
    /// Merges several sketches into one sketch.
    /// </summary>
    /// <param name="cms">The command group.</param>
    /// <param name="destination">The name of the destination sketch; must already be initialized.</param>
    /// <param name="sources">The names of the source sketches to be merged.</param>
    /// <param name="weights">A multiplier per source sketch, or empty for a weight of 1 each.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <exception cref="ArgumentException">No sources were given, or the weights do not match the sources one for one.</exception>
    /// <remarks>
    /// <seealso href="https://redis.io/commands/cms.merge"/>. Categorized as an accumulating write, which is
    /// never replayed: a replay would give the same result only if no source changed in between, and nothing
    /// here can know that.
    /// </remarks>
    public static ValueTask MergeAsync(this RespCountMinSketch cms, RedisKey destination, ReadOnlySpan<RedisKey> sources,
        ReadOnlySpan<long> weights = default, CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = MergeFrame(cms.Context, destination, sources, weights);
        return cms.Context.SendVoidAsync(ref frame,
            flags.WithRetryCategory(CommandCategories.WriteAccumulating), cancellationToken);
    }

    internal static RespRequestFrame MergeFrame(RespContext context, RedisKey destination, ReadOnlySpan<RedisKey> sources, ReadOnlySpan<long> weights)
    {
        if (sources.IsEmpty) throw new ArgumentException("At least one source sketch is required.", nameof(sources));
        if (!weights.IsEmpty && weights.Length != sources.Length)
            throw new ArgumentException("When specified, there must be one weight per source.", nameof(weights));

        // the fixed part as one interpolation - the keys hole handles the whole span - then the optional
        // WEIGHTS tail appended; the fragment writes nothing when there are no weights
        var cmd = context.Compose($"{Merge}{destination}{sources.Length}{sources}{Weights.When(!weights.IsEmpty)}");
        try
        {
            foreach (var weight in weights)
            {
                cmd.AppendFormatted(weight);
            }
        }
        catch
        {
            cmd.Dispose();
            throw;
        }

        return cmd.Complete();
    }

    /// <summary>
    /// Returns information about a sketch.
    /// </summary>
    /// <param name="cms">The command group.</param>
    /// <param name="key">The name of the sketch.</param>
    /// <param name="flags">Command flags.</param>
    /// <param name="cancellationToken">Cancels the request: one not yet written is never sent; one already written still runs on the server, and its reply is discarded.</param>
    /// <remarks><seealso href="https://redis.io/commands/cms.info"/></remarks>
    public static ValueTask<CmsInformation> InfoAsync(this RespCountMinSketch cms, RedisKey key,
        CommandFlags flags = CommandFlags.None, CancellationToken cancellationToken = default)
    {
        var frame = InfoFrame(cms.Context, key);
        return cms.Context.SendAsync(ref frame,
            flags.WithRetryCategory(CommandCategories.ReadOnly), CmsInformationHandler.Instance, cancellationToken);
    }

    internal static RespRequestFrame InfoFrame(RespContext context, RedisKey key)
        => context.Render($"{Info}{key}");

    /// <summary>Reads a one-element integer array as the integer: <c>CMS.INCRBY</c> with a single item.</summary>
    private sealed class SingletonInt64Handler : IRespHandler<long>
    {
        public static readonly SingletonInt64Handler Instance = new();

        public long Parse(ref RespReader reader)
        {
            reader.MoveNext();
            return reader.ReadInt64();
        }
    }

    /// <summary>Reads the <c>CMS.INFO</c> reply: label/value pairs, as an array (RESP2) or a map (RESP3).</summary>
    private sealed class CmsInformationHandler : IRespHandler<CmsInformation>
    {
        public static readonly CmsInformationHandler Instance = new();

        public CmsInformation Parse(ref RespReader reader)
        {
            long width = -1, depth = -1, count = -1;
            int cellSize = -1;

            // both shapes enumerate as an interleaved label, value, label, value sequence; the labels
            // are matched by content, so an unknown one is skipped rather than breaking the parse
            var iter = reader.AggregateChildren();
            while (iter.MoveNext())
            {
                var label = iter.Value;
                if (!iter.MoveNext()) break;
                var value = iter.Value;

                switch (RespFields.Read<CmsInfoField>(label, TryParse))
                {
                    case CmsInfoField.Width: width = value.ReadInt64(); break;
                    case CmsInfoField.Depth: depth = value.ReadInt64(); break;
                    case CmsInfoField.Count: count = value.ReadInt64(); break;
                    case CmsInfoField.CellSize: cellSize = value.ReadInt32(); break;
                }
            }

            return new(width, depth, count, cellSize);
        }
    }
}
