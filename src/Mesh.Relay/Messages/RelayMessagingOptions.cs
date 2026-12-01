using System.Globalization;
using Mesh.Relay.Storage;
using Mesh.Shared;

namespace Mesh.Relay.Messages;

/// <summary>One MESH_RELAY_ADMINS entry: a handle, optionally pinned to its recovery key fingerprint.</summary>
public sealed record RelayAdminEntry(string Handle, string? RecoveryFingerprint)
{
    /// <summary>True when the stored account matches this entry (handle and, when pinned, the recovery key).</summary>
    public bool Matches(StoredHandle account)
    {
        ArgumentNullException.ThrowIfNull(account);
        if (!string.Equals(MessagesV2Protocol.NormalizeHandle(account.Handle), Handle, StringComparison.Ordinal))
            return false;
        if (RecoveryFingerprint is null) return true;
        return !string.IsNullOrWhiteSpace(account.RecoveryPublicKey)
               && RelayAdminProtocol.RecoveryFingerprint(account.RecoveryPublicKey)
                   .StartsWith(RecoveryFingerprint, StringComparison.Ordinal);
    }
}

/// <summary>Messages v2 inbox limits and admin configuration, read from the environment at startup.</summary>
public sealed record RelayMessagingOptions(
    TimeSpan InboxTtl,
    int MaxInboxItemBytes,
    int MaxInboxItems,
    long MaxInboxBytes,
    int MaxInboxItemsPerSender,
    double CostPerMillionRequestUnits,
    IReadOnlyList<RelayAdminEntry> Admins,
    TimeSpan UsageFlushInterval)
{
    public const int MinFingerprintLength = 16;

    public static RelayMessagingOptions Default { get; } = new(
        TimeSpan.FromHours(72),
        MessagesV2Protocol.MaxCiphertextBytes,
        500,
        8L * 1024 * 1024,
        100,
        RelayAdminProtocol.DefaultCostPerMillionRequestUnits,
        Array.Empty<RelayAdminEntry>(),
        TimeSpan.FromMinutes(1));

    public InboxLimits Limits => new(MaxInboxItems, MaxInboxBytes, MaxInboxItemsPerSender);

    /// <summary>Reads MESH_INBOX_* and MESH_RELAY_ADMINS through <paramref name="read"/>; invalid values keep defaults.</summary>
    public static RelayMessagingOptions FromConfiguration(Func<string, string?> read)
    {
        ArgumentNullException.ThrowIfNull(read);
        var d = Default;
        return d with
        {
            InboxTtl = TimeSpan.FromHours(Int(read("MESH_INBOX_TTL_HOURS"), (int)d.InboxTtl.TotalHours, 1, 24 * 14)),
            MaxInboxItemBytes = Int(read("MESH_INBOX_MAX_ITEM_BYTES"), d.MaxInboxItemBytes, 1024, MessagesV2Protocol.MaxCiphertextBytes),
            MaxInboxItems = Int(read("MESH_INBOX_MAX_ITEMS"), d.MaxInboxItems, 1, 100_000),
            MaxInboxBytes = Int(read("MESH_INBOX_MAX_BYTES"), (int)d.MaxInboxBytes, 1024, int.MaxValue),
            MaxInboxItemsPerSender = Int(read("MESH_INBOX_MAX_PER_SENDER"), d.MaxInboxItemsPerSender, 1, 100_000),
            CostPerMillionRequestUnits = double.TryParse(read("MESH_COSMOS_COST_PER_MILLION_RU"), NumberStyles.Float,
                CultureInfo.InvariantCulture, out var cost) && cost >= 0 ? cost : d.CostPerMillionRequestUnits,
            Admins = ParseAdmins(read("MESH_RELAY_ADMINS")),
            UsageFlushInterval = TimeSpan.FromSeconds(Int(read("MESH_USAGE_FLUSH_SECONDS"), (int)d.UsageFlushInterval.TotalSeconds, 5, 3600))
        };
    }

    /// <summary>
    /// Parses "alice, bob:3f2a9c...". A fingerprint shorter than <see cref="MinFingerprintLength"/> hex
    /// characters is rejected so an entry cannot be pinned to a guessable prefix.
    /// </summary>
    public static IReadOnlyList<RelayAdminEntry> ParseAdmins(string? value)
    {
        if (string.IsNullOrWhiteSpace(value)) return Array.Empty<RelayAdminEntry>();
        var entries = new List<RelayAdminEntry>();
        foreach (var raw in value.Split([',', ';', ' ', '\n', '\r', '\t'], StringSplitOptions.RemoveEmptyEntries))
        {
            var parts = raw.Split(':', 2);
            var handle = MessagesV2Protocol.NormalizeHandle(parts[0]);
            if (handle.Length == 0) continue;
            string? fingerprint = null;
            if (parts.Length == 2)
            {
                fingerprint = parts[1].Trim().ToLowerInvariant();
                if (fingerprint.Length < MinFingerprintLength || !fingerprint.All(Uri.IsHexDigit)) continue;
            }
            entries.Add(new RelayAdminEntry(handle, fingerprint));
        }
        return entries;
    }

    private static int Int(string? value, int fallback, int min, int max)
        => int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed)
            ? Math.Clamp(parsed, min, max)
            : fallback;
}
