using System.Runtime.CompilerServices;
using NRedisStack.Core;
using NRedisStack.RedisStackCommands;
using StackExchange.Redis;

namespace NRedisStack;

public static class Auxiliary
{
    // multiplexers whose owner asked, via GetDatabase(null), for NRedisStack not to report itself
    private static ConditionalWeakTable<IConnectionMultiplexer, object> _optedOut = new();

    /// <summary>Forget every <see cref="GetDatabase(ConnectionMultiplexer, string?)"/> opt-out.</summary>
    /// <remarks>
    /// NRedisStack reports itself per connection now, not once per process, so there is nothing else to reset: a
    /// new connection reports itself on its first NRedisStack command.
    /// </remarks>
    public static void ResetInfoDefaults()
    {
        _optedOut = new();
        Volatile.Write(ref _anyOptedOut, false);
    }

    public static List<object> MergeArgs(RedisKey key, params RedisValue[] items)
    {
        var args = new List<object>(items.Length + 1) { key };
        args.AddRange(items.Cast<object>());
        return args;
    }

    public static object[] AssembleNonNullArguments(params object?[] arguments)
    {
        var args = new List<object>();
        foreach (var arg in arguments)
        {
            if (arg != null)
            {
                args.Add(arg);
            }
        }

        return args.ToArray();
    }

    /// <summary>Get a database, choosing how NRedisStack identifies itself on this connection.</summary>
    /// <param name="redis">The connection.</param>
    /// <param name="LibraryName">
    /// A name for your own library or application, reported after NRedisStack's
    /// (<c>lib-name SE.Redis/NRedisStack-YourName</c>); or <see langword="null"/> for NRedisStack not to report
    /// itself on this connection at all, which has to happen before its first NRedisStack command.
    /// </param>
    /// <remarks>
    /// To report nothing at all, StackExchange.Redis included, set <see cref="ConfigurationOptions.SetClientLibrary"/>
    /// to <see langword="false"/> instead.
    /// </remarks>
    public static IDatabase GetDatabase(this ConnectionMultiplexer redis,
        string? LibraryName)
    {
        if (LibraryName == null) // the user wants to disable the library name and version sending
        {
            _optedOut.GetValue(redis, static _ => _optedOut); // too late if already told; see the param docs
            Volatile.Write(ref _anyOptedOut, true);
        }
        else // the user set their own library name
        {
            redis.AddLibraryNameSuffix(LibraryName);
        }

        return redis.GetDatabase();
    }

    /// <summary>
    /// Report NRedisStack, name and version, on the connection behind <paramref name="db"/>.
    /// </summary>
    /// <remarks>
    /// StackExchange.Redis does the work (<see cref="RespConnectionExtensions.TryAddLibrary"/>): every connection of
    /// the multiplexer is told, including later ones and reconnects, and NRedisStack is reported beside
    /// StackExchange.Redis rather than in place of it (<c>SE.Redis/NRedisStack</c>, <c>4.0.0/1.2.0</c>). After the
    /// first call this is a lock-free lookup, so it is made on every command; and as nothing is sent from here, it
    /// is as safe in a batch or transaction as anywhere. Nothing here holds the multiplexer.
    /// </remarks>
    internal static void SetLibraryInfoOnce(this IDatabaseAsync db)
    {
        // the opt-out table is only consulted once someone has opted out, which is rare
        var muxer = db.Multiplexer;
        if (muxer is null || (Volatile.Read(ref _anyOptedOut) && _optedOut.TryGetValue(muxer, out _))) return;
        try
        {
            muxer.TryAddLibrary(Library); // after the first, a lookup of this instance
        }
        catch
        {
            // reporting who we are is never worth failing the caller's command over
        }
    }

    // cleaned up once, by StackExchange.Redis; the version as NRedisStack has always reported it (major.minor.build)
    private static readonly ClientLibrary Library = new("NRedisStack", GetNRedisStackVersion());
    private static bool _anyOptedOut;

    internal static void ThrowIfDeferred(this IDatabaseAsync db, string methodName)
    {
        if (db is IBatch or ITransactionAsync)
        {
            throw new NotSupportedException(
                $"{methodName} issues multiple commands sequentially and cannot be used on a batch or transaction.");
        }
    }

    public static RedisResult Execute(this IDatabase db, SerializedCommand command)
    {
        db.SetLibraryInfoOnce();
        return db.Execute(command.Command, command.Args, flags: command.EffectiveFlags);
    }

    internal static RedisResult Execute(this IServer server, int? db, SerializedCommand command)
    {
        return server.Execute(db, command.Command, command.Args, flags: command.EffectiveFlags);
    }

    public static async Task<RedisResult> ExecuteAsync(this IDatabaseAsync db, SerializedCommand command)
    {
        db.SetLibraryInfoOnce();
        return await db.ExecuteAsync(command.Command, command.Args, flags: command.EffectiveFlags);
    }

    /// <summary>
    /// Dispatch a command with additional flags beyond its category.
    /// </summary>
    /// <remarks>
    /// Deliberately does not announce the library name: this overload exists for the announcement itself.
    /// </remarks>
    internal static Task<RedisResult> ExecuteAsync(this IDatabaseAsync db, SerializedCommand command, CommandFlags flags)
        => db.ExecuteAsync(command.Command, command.Args, flags: command.EffectiveFlags | flags);

    internal static async Task<RedisResult> ExecuteAsync(this IServer server, int? db, SerializedCommand command)
    {
        return await server.ExecuteAsync(db, command.Command, command.Args, flags: command.EffectiveFlags);
    }

    public static List<RedisResult> ExecuteBroadcast(this IDatabase db, string command)
        => db.ExecuteBroadcast(SerializedCommand.Uncategorized(command));

    public static List<RedisResult> ExecuteBroadcast(this IDatabase db, CommandFlags category, string command)
        => db.ExecuteBroadcast(new SerializedCommand(category, command));

    public static List<RedisResult> ExecuteBroadcast(this IDatabase db, SerializedCommand command)
    {
        var redis = db.Multiplexer;
        var endpoints = redis.GetEndPoints();
        var results = new List<RedisResult>(endpoints.Length);

        foreach (var endPoint in endpoints)
        {
            var server = redis.GetServer(endPoint);

            if (server.IsReplica)
            {
                continue; // Skip replica nodes
            }
            // Send your command to the master node

            results.Add(server.Multiplexer.GetDatabase().Execute(command));
        }
        return results;
    }

    public static async Task<List<RedisResult>> ExecuteBroadcastAsync(this IDatabaseAsync db, string command)
        => await db.ExecuteBroadcastAsync(SerializedCommand.Uncategorized(command));

    public static async Task<List<RedisResult>> ExecuteBroadcastAsync(this IDatabaseAsync db, CommandFlags category, string command)
        => await db.ExecuteBroadcastAsync(new SerializedCommand(category, command));

    private static async Task<List<RedisResult>> ExecuteBroadcastAsync(this IDatabaseAsync db, SerializedCommand command)
    {
        var redis = db.Multiplexer;
        var endpoints = redis.GetEndPoints();
        var results = new List<RedisResult>(endpoints.Length);

        foreach (var endPoint in endpoints)
        {
            var server = redis.GetServer(endPoint);

            if (server.IsReplica)
            {
                continue; // Skip replica nodes
            }
            // Send your command to the master node

            results.Add(await server.Multiplexer.GetDatabase().ExecuteAsync(command));
        }
        return results;
    }

    public static string GetNRedisStackVersion()
    {
        Version version = typeof(Auxiliary).Assembly.GetName().Version!;
        return $"{version.Major}.{version.Minor}.{version.Build}";
    }
}