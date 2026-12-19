namespace NRedisStack;

/// <summary>
/// One chunk of a <c>SCANDUMP</c> of a Bloom or Cuckoo filter: pass it to <c>LOADCHUNK</c> to restore it.
/// </summary>
public readonly struct ScanDumpChunk
{
    /// <summary>Create a chunk.</summary>
    /// <param name="iterator">The iterator that follows this chunk.</param>
    /// <param name="data">The chunk's data.</param>
    public ScanDumpChunk(long iterator, byte[]? data)
    {
        Iterator = iterator;
        Data = data;
    }

    /// <summary>
    /// The iterator to pass to the next <c>SCANDUMP</c>, and with this chunk to <c>LOADCHUNK</c>. 0 means the
    /// dump is complete, and there is no data.
    /// </summary>
    public long Iterator { get; }

    /// <summary>The chunk's data; <see langword="null"/> when the dump is complete.</summary>
    public byte[]? Data { get; }

    /// <summary>Whether the dump is complete.</summary>
    public bool IsComplete => Iterator == 0;
}
