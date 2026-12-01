using System.Globalization;
using Mesh.Relay.Storage;
using Mesh.Shared;

namespace Mesh.Relay.Messages;

/// <summary>Messages v2 inbox limits and the admin endpoint switch, read from the environment at startup.</summary>
public sealed record RelayMessagingOptions(
    TimeSpan InboxTtl,
    int MaxInboxItemBytes,
    int MaxInboxItems,
    long MaxInboxBytes,
    int MaxInboxItemsPerSender,
    double CostPerMillionRequestUnits,
    bool AdminEndpointEnabled,
    TimeSpan UsageFlushInterval)
{
    /// <summary>
    /// How often one account's last-online time may be saved. Reconnects in between stay in memory,
    /// so an account costs at most one small Cosmos write per interval.
    /// </summary>
    public TimeSpan LastOnlineWriteInterval { get; init; } = TimeSpan.FromHours(1);

    /// <summary>
    /// The MESH_RELAY_ADMINS value when it is neither "true" nor "false" (for example an old list of
    /// handles). The admin endpoint stays off and the Relay logs it at startup.
    /// </summary>
    public string? UnrecognizedAdminSwitch { get; init; }

    public static RelayMessagingOptions Default { get; } = new(
        TimeSpan.FromHours(72),
        MessagesV2Protocol.MaxCiphertextBytes,
        500,
        8L * 1024 * 1024,
        100,
        RelayAdminApi.DefaultCostPerMillionRequestUnits,
        false,
        TimeSpan.FromMinutes(1));

    public InboxLimits Limits => new(MaxInboxItems, MaxInboxBytes, MaxInboxItemsPerSender);

    /// <summary>Reads MESH_INBOX_* and MESH_RELAY_ADMINS through <paramref name="read"/>; invalid values keep defaults.</summary>
    public static RelayMessagingOptions FromConfiguration(Func<string, string?> read)
    {
        ArgumentNullException.ThrowIfNull(read);
        var d = Default;
        var (adminEndpoint, unrecognized) = ParseAdminSwitch(read("MESH_RELAY_ADMINS"));
        return d with
        {
            InboxTtl = TimeSpan.FromHours(Int(read("MESH_INBOX_TTL_HOURS"), (int)d.InboxTtl.TotalHours, 1, 24 * 14)),
            MaxInboxItemBytes = Int(read("MESH_INBOX_MAX_ITEM_BYTES"), d.MaxInboxItemBytes, 1024, MessagesV2Protocol.MaxCiphertextBytes),
            MaxInboxItems = Int(read("MESH_INBOX_MAX_ITEMS"), d.MaxInboxItems, 1, 100_000),
            MaxInboxBytes = Int(read("MESH_INBOX_MAX_BYTES"), (int)d.MaxInboxBytes, 1024, int.MaxValue),
            MaxInboxItemsPerSender = Int(read("MESH_INBOX_MAX_PER_SENDER"), d.MaxInboxItemsPerSender, 1, 100_000),
            CostPerMillionRequestUnits = double.TryParse(read("MESH_COSMOS_COST_PER_MILLION_RU"), NumberStyles.Float,
                CultureInfo.InvariantCulture, out var cost) && cost >= 0 ? cost : d.CostPerMillionRequestUnits,
            AdminEndpointEnabled = adminEndpoint,
            UnrecognizedAdminSwitch = unrecognized,
            UsageFlushInterval = TimeSpan.FromSeconds(Int(read("MESH_USAGE_FLUSH_SECONDS"), (int)d.UsageFlushInterval.TotalSeconds, 5, 3600))
        };
    }

    /// <summary>
    /// MESH_RELAY_ADMINS only turns Mesh Admin's endpoint on or off; it lists no admins. "true" turns it on.
    /// Unset, "false" or anything else leaves it off; anything but "true" and "false" is returned so it can
    /// be logged.
    /// </summary>
    public static (bool Enabled, string? Unrecognized) ParseAdminSwitch(string? value)
    {
        if (string.IsNullOrWhiteSpace(value)) return (false, null);
        return bool.TryParse(value.Trim(), out var enabled) ? (enabled, null) : (false, value.Trim());
    }

    private static int Int(string? value, int fallback, int min, int max)
        => int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed)
            ? Math.Clamp(parsed, min, max)
            : fallback;
}
