using System.Collections.Concurrent;
using Mesh.Relay.Storage;
using Mesh.Shared;

namespace Mesh.Relay.Push;

public enum PushSendStatus { Sent, Rejected, InvalidToken }

public sealed record PushSendResult(PushSendStatus Status, int StatusCode = 0, string? Reason = null)
{
    public static PushSendResult Sent() => new(PushSendStatus.Sent);
    public static PushSendResult Rejected(int statusCode, string? reason = null)
        => new(PushSendStatus.Rejected, statusCode, reason);
    public static PushSendResult InvalidToken(int statusCode, string? reason = null)
        => new(PushSendStatus.InvalidToken, statusCode, reason);
}

public interface IPushSender
{
    string Platform { get; }
    Task<PushSendResult> SendWakeAsync(
        string token,
        PushWakeMode mode,
        string wakeId,
        CancellationToken ct = default);

    /// <summary>A visible message alert. Only APNs sends one; other platforms keep contentless wakes.</summary>
    Task<PushSendResult> SendMessageAsync(string token, MessagePush push, CancellationToken ct = default)
        => Task.FromResult(PushSendResult.Rejected(0, "unsupported"));
}

/// <summary>
/// A visible alert for one iPhone: the message id, its ciphertext with only that phone's key slot (dropped when
/// the alert would be too large), and the inbox reference when a copy waits there.
/// </summary>
public sealed record MessagePush(string WakeId, string MessageId, string? Ciphertext, string? InboxRef);

public enum PushDispatchOutcome { Sent, Coalesced, Throttled, NoTarget, Failed }

/// <summary>Sends contentless sync wakes with stable wake-ID deduplication and per-device throttles.</summary>
public sealed class PushDispatcher(
    IRelayStore store,
    IEnumerable<IPushSender> senders,
    ILogger<PushDispatcher> logger)
{
    internal static readonly TimeSpan VisibleWakeMinimumInterval = TimeSpan.FromSeconds(5);
    internal static readonly TimeSpan SilentWakeMinimumInterval = TimeSpan.FromSeconds(30);
    internal static readonly TimeSpan WakeDeduplicationInterval = VisibleWakeMinimumInterval;
    private static readonly TimeSpan WakeWindow = TimeSpan.FromHours(1);
    internal const int MaxVisibleWakesPerWindow = 60;
    internal const int MaxSilentWakesPerWindow = 12;
    internal static readonly TimeSpan MessagePushMinimumInterval = TimeSpan.FromSeconds(1);
    internal const int MaxMessagePushesPerWindow = 120;
    internal static readonly TimeSpan MessagePushDeduplicationInterval = TimeSpan.FromMinutes(10);
    private readonly ConcurrentDictionary<string, DateTimeOffset> recentWakeIds = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTimeOffset> recentMessagePushes = new(StringComparer.Ordinal);
    private readonly Dictionary<string, IPushSender> byPlatform =
        senders.ToDictionary(sender => sender.Platform, StringComparer.OrdinalIgnoreCase);

    public bool Enabled => byPlatform.Count > 0;


    public async Task<PushDispatchOutcome> RequestWakeAsync(
        string toHandle,
        string? deviceId,
        string wakeId,
        bool notificationWorthy,
        CancellationToken ct = default)
    {
        if (!Enabled || string.IsNullOrWhiteSpace(wakeId)) return PushDispatchOutcome.NoTarget;
        var handle = Normalize(toHandle);
        var dedupKey = $"{handle}:{deviceId ?? "*"}:{wakeId}";
        var now = DateTimeOffset.UtcNow;
        PruneWakeIds(now);
        if (!TryClaimWakeId(dedupKey, now)) return PushDispatchOutcome.Coalesced;

        var record = await store.GetHandleAsync(handle, ct).ConfigureAwait(false);
        if (record is null || record.DevicePushTokens.Count == 0)
        {
            recentWakeIds.TryRemove(dedupKey, out _);
            return PushDispatchOutcome.NoTarget;
        }
        var targets = (deviceId is null
                ? record.DevicePushTokens
                : record.DevicePushTokens.Where(item =>
                    string.Equals(item.Key, deviceId, StringComparison.Ordinal)))
            .ToArray();
        if (targets.Length == 0)
        {
            recentWakeIds.TryRemove(dedupKey, out _);
            return PushDispatchOutcome.NoTarget;
        }

        var outcomes = new List<PushDispatchOutcome>(targets.Length);
        foreach (var (targetDeviceId, token) in targets)
        {
            outcomes.Add(await TryWakeAsync(handle, targetDeviceId, token, wakeId, notificationWorthy, ct)
                .ConfigureAwait(false));
        }

        var aggregate = outcomes.Contains(PushDispatchOutcome.Sent)
            ? PushDispatchOutcome.Sent
            : outcomes.Contains(PushDispatchOutcome.Coalesced)
                ? PushDispatchOutcome.Coalesced
                : outcomes.Contains(PushDispatchOutcome.Throttled)
                    ? PushDispatchOutcome.Throttled
                    : outcomes.Contains(PushDispatchOutcome.Failed)
                        ? PushDispatchOutcome.Failed
                        : PushDispatchOutcome.NoTarget;
        if (aggregate is PushDispatchOutcome.Throttled or PushDispatchOutcome.NoTarget or PushDispatchOutcome.Failed)
            recentWakeIds.TryRemove(dedupKey, out _);
        return aggregate;
    }

    private async Task<PushDispatchOutcome> TryWakeAsync(
        string handle,
        string deviceId,
        DevicePushToken token,
        string wakeId,
        bool notificationWorthy,
        CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(token.Token)
            || !byPlatform.TryGetValue(token.Platform, out var sender))
            return PushDispatchOutcome.NoTarget;

        var mode = notificationWorthy && token.AlertsEnabled
            && !string.Equals(token.Platform, DevicePlatforms.IOS, StringComparison.OrdinalIgnoreCase)
            ? PushWakeMode.AlertAndSync
            : PushWakeMode.SyncOnly;
        var maxCount = mode == PushWakeMode.AlertAndSync
            ? MaxVisibleWakesPerWindow
            : MaxSilentWakesPerWindow;
        var minimumInterval = mode == PushWakeMode.AlertAndSync
            ? VisibleWakeMinimumInterval
            : SilentWakeMinimumInterval;
        var acquired = await store.TryAcquireBackgroundPushAsync(
            handle,
            deviceId,
            mode,
            DateTimeOffset.UtcNow,
            minimumInterval,
            WakeWindow,
            maxCount,
            ct).ConfigureAwait(false);
        if (!acquired)
        {
            logger.LogDebug("wake throttled for {Handle} device {DeviceId}", handle, deviceId);
            return PushDispatchOutcome.Throttled;
        }

        var result = await sender.SendWakeAsync(token.Token, mode, wakeId, ct).ConfigureAwait(false);
        if (result.Status == PushSendStatus.Sent)
        {
            logger.LogInformation(
                "wake sent to {Handle} (platform {Platform}, mode {Mode})",
                handle,
                token.Platform,
                mode);
            return PushDispatchOutcome.Sent;
        }
        if (result.Status == PushSendStatus.InvalidToken)
        {
            await store.RemoveDevicePushTokenAsync(handle, deviceId, ct).ConfigureAwait(false);
            logger.LogWarning(
                "removed invalid push token for {Handle} device {DeviceId}: {Reason}",
                handle,
                deviceId,
                result.Reason ?? result.StatusCode.ToString());
            return PushDispatchOutcome.NoTarget;
        }
        logger.LogWarning(
            "wake rejected for {Handle} (platform {Platform}, status {Status}): {Reason}",
            handle,
            token.Platform,
            result.StatusCode,
            result.Reason ?? "unknown");
        return PushDispatchOutcome.Failed;
    }

    /// <summary>
    /// Sends one iPhone a visible alert for a message its notification extension decrypts. A resent message is
    /// coalesced for 10 minutes; bursts are limited per device on the visible lane.
    /// </summary>
    public async Task<PushDispatchOutcome> RequestMessagePushAsync(
        string toHandle, string deviceId, DevicePushToken token, MessagePush push, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(token);
        ArgumentNullException.ThrowIfNull(push);
        if (string.IsNullOrWhiteSpace(token.Token) || !byPlatform.TryGetValue(token.Platform, out var sender))
            return PushDispatchOutcome.NoTarget;
        var handle = Normalize(toHandle);
        var now = DateTimeOffset.UtcNow;
        foreach (var item in recentMessagePushes)
            if (now - item.Value >= MessagePushDeduplicationInterval)
                recentMessagePushes.TryRemove(item.Key, out _);
        var dedupKey = $"{handle}:{deviceId}:{push.WakeId}";
        if (!recentMessagePushes.TryAdd(dedupKey, now)) return PushDispatchOutcome.Coalesced;

        var acquired = await store.TryAcquireBackgroundPushAsync(
            handle, deviceId, PushWakeMode.AlertAndSync, now, MessagePushMinimumInterval, WakeWindow,
            MaxMessagePushesPerWindow, ct).ConfigureAwait(false);
        if (!acquired)
        {
            recentMessagePushes.TryRemove(dedupKey, out _);
            logger.LogDebug("message push throttled for {Handle} device {DeviceId}", handle, deviceId);
            return PushDispatchOutcome.Throttled;
        }

        var result = await sender.SendMessageAsync(token.Token, push, ct).ConfigureAwait(false);
        switch (result.Status)
        {
            case PushSendStatus.Sent:
                logger.LogInformation("message push sent to {Handle}", handle);
                return PushDispatchOutcome.Sent;
            case PushSendStatus.InvalidToken:
                recentMessagePushes.TryRemove(dedupKey, out _);
                await store.RemoveDevicePushTokenAsync(handle, deviceId, ct).ConfigureAwait(false);
                logger.LogWarning("removed invalid push token for {Handle} device {DeviceId}: {Reason}",
                    handle, deviceId, result.Reason ?? result.StatusCode.ToString());
                return PushDispatchOutcome.NoTarget;
            default:
                recentMessagePushes.TryRemove(dedupKey, out _);
                logger.LogWarning("message push rejected for {Handle} (status {Status}): {Reason}",
                    handle, result.StatusCode, result.Reason ?? "unknown");
                return PushDispatchOutcome.Failed;
        }
    }

    private void PruneWakeIds(DateTimeOffset now)
    {
        foreach (var item in recentWakeIds)
            if (now - item.Value >= WakeDeduplicationInterval)
                recentWakeIds.TryRemove(item.Key, out _);
    }

    private bool TryClaimWakeId(string dedupKey, DateTimeOffset now)
    {
        while (true)
        {
            if (recentWakeIds.TryAdd(dedupKey, now)) return true;
            if (!recentWakeIds.TryGetValue(dedupKey, out var previous)) continue;
            if (now - previous < WakeDeduplicationInterval) return false;
            if (recentWakeIds.TryUpdate(dedupKey, now, previous)) return true;
        }
    }


    private static string Normalize(string handle) => handle.Trim().TrimStart('@').ToLowerInvariant();
}
