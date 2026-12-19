using RESPite.Messages;

namespace NRedisStack.RedisStackCommands;

/// <summary>
/// Reads the name of a reply field as one of a known set, via an <c>[AsciiHash]</c> parser: no string is
/// allocated to compare, and a name the parser does not know reads as the enum's default (by convention
/// <c>Unknown = 0</c>), which handlers skip so that a newer server's additions are ignored.
/// </summary>
internal static class RespFields
{
    internal static T Read<T>(in RespReader reader, RespReader.ScalarParser<byte, T> parser) where T : struct, Enum
        => reader.IsScalar && reader.TryParseScalar(parser, out var field) ? field : default;
}
