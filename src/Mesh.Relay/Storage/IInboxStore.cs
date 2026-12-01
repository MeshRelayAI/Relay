namespace Mesh.Relay.Storage;

/// <summary>
/// One encrypted Messages v2 envelope waiting for a recipient device. The relay cannot read it: it
/// holds the opaque ciphertext, the stamped sender and the device ids that have a key slot.
/// </summary>
public sealed record StoredInboxItem(
    string Id,
    string Handle,
    string FromHandle,
    string FromDevice,
    IReadOnlyList<string> ToDevices,
    string Class,
    string Ciphertext,
    DateTimeOffset AcceptedAt,
    DateTimeOffset ExpiresAt,
    int Bytes);

/// <summary>Per-recipient inbox caps applied atomically with a store.</summary>
public sealed record InboxLimits(int MaxItems, long MaxBytes, int MaxItemsPerSender);

public enum InboxPutOutcome
{
    Stored = 0,
    /// <summary>The same envelope id is already waiting; a retry is accepted without a second copy.</summary>
    Duplicate = 1,
    /// <summary>The recipient's inbox reached its item or byte cap.</summary>
    Full = 2,
    /// <summary>This sender already has its maximum waiting in the recipient's inbox.</summary>
    SenderFull = 3
}

/// <summary>Request units are what the store charged (Cosmos) or an estimate (in memory).</summary>
public sealed record InboxPutResult(InboxPutOutcome Outcome, double RequestUnits);

public sealed record InboxReadResult(IReadOnlyList<StoredInboxItem> Items, bool More, double RequestUnits);

public sealed record InboxDeleteResult(int Deleted, double RequestUnits);

public sealed record InboxStats(int Count, long Bytes);

/// <summary>
/// The Messages v2 inbox. Items expire after their TTL and are deleted when a recipient device
/// collects them. Nothing is stored for an account whose inbox an admin switched off.
/// </summary>
public interface IInboxStore
{
    Task<InboxPutResult> PutAsync(StoredInboxItem item, InboxLimits limits, CancellationToken ct = default);

    /// <summary>Unexpired items addressed to one device, oldest first.</summary>
    Task<InboxReadResult> ReadAsync(string handle, string deviceId, int max, DateTimeOffset now, CancellationToken ct = default);

    /// <summary>
    /// One unexpired item by its <see cref="Mesh.Shared.MessagePushProtocol.InboxRef"/>, only if it is addressed to
    /// <paramref name="deviceId"/>. Reading does not collect or delete it.
    /// </summary>
    Task<(StoredInboxItem? Item, double RequestUnits)> PeekAsync(
        string handle, string deviceId, string inboxRef, DateTimeOffset now, CancellationToken ct = default);

    /// <summary>Deletes items by id, but only those addressed to the calling device.</summary>
    Task<InboxDeleteResult> DeleteAsync(string handle, string deviceId, IReadOnlyCollection<string> ids, CancellationToken ct = default);

    Task<InboxStats> GetStatsAsync(string handle, DateTimeOffset now, CancellationToken ct = default);

    /// <summary>Removes every item for a handle (account deletion). Returns how many were removed.</summary>
    Task<int> DeleteAllAsync(string handle, CancellationToken ct = default);
}

/// <summary>Monthly usage for one account, as shown in the admin center.</summary>
public sealed record RelayUsage(long InboxWrites, long InboxReads, long InboxDeletes, long BytesWritten, double RequestUnits)
{
    public static readonly RelayUsage Zero = new(0, 0, 0, 0, 0);

    public RelayUsage Add(RelayUsage other)
        => new(InboxWrites + other.InboxWrites, InboxReads + other.InboxReads, InboxDeletes + other.InboxDeletes,
            BytesWritten + other.BytesWritten, RequestUnits + other.RequestUnits);

    public bool IsZero => InboxWrites == 0 && InboxReads == 0 && InboxDeletes == 0 && BytesWritten == 0 && RequestUnits == 0;
}

public sealed record StoredAuditEntry(
    string Id,
    DateTimeOffset At,
    string Admin,
    string AdminDevice,
    string Action,
    string Target,
    string Before,
    string After);

/// <summary>Admin center persistence: monthly usage counters and the audit log.</summary>
public interface IRelayAdminStore
{
    /// <summary>Adds a usage delta for one account and month ("yyyy-MM").</summary>
    Task AddUsageAsync(string month, string handle, RelayUsage delta, CancellationToken ct = default);

    Task<IReadOnlyDictionary<string, RelayUsage>> GetUsageAsync(
        string month, IReadOnlyCollection<string> handles, CancellationToken ct = default);

    Task AppendAuditAsync(StoredAuditEntry entry, CancellationToken ct = default);

    /// <summary>Newest first.</summary>
    Task<IReadOnlyList<StoredAuditEntry>> ListAuditAsync(int max, CancellationToken ct = default);
}

/// <summary>One page of registered accounts for the admin center.</summary>
public sealed record HandlePage(IReadOnlyList<StoredHandle> Handles, string? NextCursor);
