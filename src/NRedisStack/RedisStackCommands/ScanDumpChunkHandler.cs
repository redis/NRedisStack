using RESPite.Messages;
using StackExchange.Redis.Protocol;

namespace NRedisStack.RedisStackCommands;

/// <summary>Reads a <c>BF.SCANDUMP</c> / <c>CF.SCANDUMP</c> reply: the next iterator, then the chunk.</summary>
internal sealed class ScanDumpChunkHandler : IRespHandler<ScanDumpChunk>
{
    public static readonly ScanDumpChunkHandler Instance = new();

    public ScanDumpChunk Parse(ref RespReader reader)
    {
        reader.MoveNext();
        long iterator = reader.ReadInt64();
        reader.MoveNext();
        return new(iterator, reader.IsNull ? null : reader.ReadByteArray());
    }
}
