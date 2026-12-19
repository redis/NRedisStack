using System.Text;
using StackExchange.Redis;
using StackExchange.Redis.Protocol;

namespace NRedisStack.RedisStackCommands;

/// <summary>
/// Serves the obsolete command builders (<c>CmsCommandBuilder</c> and friends) from the command groups.
/// </summary>
/// <remarks>
/// <para>
/// Each group command composes its request in one internal method. The group sends that request; a builder
/// renders the same request on a bare context and reads the frame back into the <see cref="SerializedCommand"/>
/// shape that <c>Execute(SerializedCommand)</c> takes. That is <c>Execute</c> in reverse, and it means there is
/// one serialisation of each command, not two that can drift apart.
/// </para>
/// <para>
/// The bare context has no key prefix and no executor, so rendering never touches a connection. Key
/// positions come back as <see cref="RedisKey"/>, so <c>Execute</c> still prefixes and routes them. Every
/// other argument comes back as its <see cref="RedisValue.Box"/> form: a <see cref="string"/> when the bytes are
/// text, which includes numbers (a frame holds only bytes), otherwise a fresh <see cref="byte"/>[].
/// </para>
/// </remarks>
internal static class LegacyCommand
{
    /// <summary>The context the builders render on: no executor, no key prefix, database 0.</summary>
    internal static readonly RespContext Context = new();

    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    /// <summary>Reads <paramref name="frame"/> back as a <see cref="SerializedCommand"/>, and disposes it.</summary>
    /// <param name="category">The command's side-effect category.</param>
    /// <param name="frame">A request rendered on <see cref="Context"/>; this takes ownership of it.</param>
    internal static SerializedCommand From(CommandFlags category, ref RespRequestFrame frame)
    {
        try
        {
            return Read(category, in frame);
        }
        finally
        {
            frame.Dispose();
            frame = default;
        }
    }

    private static SerializedCommand Read(CommandFlags category, in RespRequestFrame frame)
    {
        var span = frame.Span;

        // where each key starts within Span; KeyRange.Offset counts from the frame's buffer, so map through
        // the key's own span rather than trusting the raw offset
        int keyCount = frame.KeyCount;
        int[] keyStarts = keyCount == 0 ? [] : new int[keyCount];
        if (keyCount != 0)
        {
            var ranges = new KeyRange[keyCount];
            keyCount = frame.TryGetKeys(ranges);
            for (int i = 0; i < keyCount; i++)
            {
                if (!span.Overlaps(frame.GetKey(ranges[i]), out keyStarts[i]))
                {
                    throw new InvalidOperationException("A key does not lie within its frame.");
                }
            }
        }

        int offset = 0;
        int count = ReadHeader(span, ref offset, (byte)'*');
        if (count < 1) throw new InvalidOperationException("The frame has no command.");

        string command = Decode(ReadBulk(span, ref offset, out _));
        var args = new object[count - 1];
        for (int i = 0; i < args.Length; i++)
        {
            var payload = ReadBulk(span, ref offset, out int start);
            args[i] = Array.IndexOf(keyStarts, start, 0, keyCount) >= 0
                ? (RedisKey)payload.ToArray()
                : Box(payload);
        }

        return new SerializedCommand(category, command, args);
    }

    private static object Box(ReadOnlySpan<byte> payload)
    {
        // text as a string, so Args[i].ToString() reads as it always did; anything else (vector blobs, say)
        // as the byte[] the old builders held. Never byte-backed text: that would box to a byte[], whose
        // ToString() is "System.Byte[]".
        if (TryDecode(payload, out var text)) return ((RedisValue)text).Box()!;
        return ((RedisValue)payload.ToArray()).Box()!;
    }

    private static bool TryDecode(ReadOnlySpan<byte> payload, out string text)
    {
        try
        {
            text = Decode(payload);
        }
        catch (DecoderFallbackException)
        {
            text = "";
            return false;
        }

        // strict UTF-8 can still decode to something that does not re-encode identically (an overlong
        // form, say); only a lossless round trip counts as text
        return StrictUtf8.GetByteCount(text) == payload.Length;
    }

    private static string Decode(ReadOnlySpan<byte> payload)
    {
#if NETCOREAPP || NETSTANDARD2_1_OR_GREATER
        return StrictUtf8.GetString(payload);
#else
        return StrictUtf8.GetString(payload.ToArray());
#endif
    }

    private static ReadOnlySpan<byte> ReadBulk(ReadOnlySpan<byte> span, ref int offset, out int start)
    {
        int length = ReadHeader(span, ref offset, (byte)'$');
        start = offset;
        var payload = span.Slice(offset, length);
        offset += length + 2; // payload, CRLF
        return payload;
    }

    private static int ReadHeader(ReadOnlySpan<byte> span, ref int offset, byte prefix)
    {
        if (span[offset] != prefix) throw new InvalidOperationException($"Expected '{(char)prefix}' at {offset}.");
        int value = 0;
        int i = offset + 1;
        for (; span[i] != (byte)'\r'; i++)
        {
            value = (value * 10) + (span[i] - '0');
        }

        offset = i + 2; // CRLF
        return value;
    }
}
