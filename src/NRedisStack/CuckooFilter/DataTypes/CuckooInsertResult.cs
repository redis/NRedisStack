namespace NRedisStack.CuckooFilter.DataTypes;

/// <summary>The outcome for one item of <c>CF.INSERTNX</c>.</summary>
public enum CuckooInsertResult
{
    /// <summary>The filter is full, and the item was not added.</summary>
    Full = -1,

    /// <summary>The item may already be in the filter, so it was not added again.</summary>
    Exists = 0,

    /// <summary>The item was added.</summary>
    Added = 1,
}
