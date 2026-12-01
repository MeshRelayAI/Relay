using System.Security.Cryptography;
using System.Text;
using Mesh.Relay.Backplane;
using Mesh.Relay.Hub;
using Mesh.Relay.Observability;
using Mesh.Relay.Push;
using Mesh.Relay.RateLimiting;
using Mesh.Relay.Storage;
using Mesh.Shared;

namespace Mesh.Relay.Messages;

/// <summary>
/// Messages v2 on the relay. A sender's envelope goes live to the recipient's online addressed
/// devices; when none is online and the recipient's inbox is on, one encrypted copy waits for the
/// first of those devices to collect it; otherwise the sender gets not_online and retries. The relay
/// stamps the sender and time and never sees the payload.
/// </summary>
public sealed class RelayMessaging(
    IRelayStore store,
    IInboxStore inbox,
    MeshRouter router,
    IMessageRateLimiter rateLimiter,
    PushDispatcher push,
    RelayUsageMeter usage,
    RelayMessagingOptions options,
    RelayMetrics metrics,
    TimeProvider clock,
    ILogger<RelayMessaging> logger)
{
    public RelayMessagingOptions Options => options;

    public async Task<MessageV2SendResult> SendAsync(
        string fromHandle, string fromDevice, MessageV2Envelope? envelope, CancellationToken ct)
    {
        if (envelope is null
            || !MessagesV2Protocol.IsValidId(envelope.Id)
            || string.IsNullOrWhiteSpace(envelope.ToHandle)
            || !MessageV2Classes.IsKnown(envelope.Class)
            || string.IsNullOrEmpty(envelope.Ciphertext)
            || envelope.ToDevices is null
            || envelope.ToDevices.Count is 0 or > MessagesV2Protocol.MaxDevicesPerEnvelope
            || envelope.ToDevices.Any(device => !DeviceProtocol.IsValidDeviceId(device)))
            return MessageV2SendResult.Reject(MessageV2SendCodes.Invalid);

        var toHandle = MessagesV2Protocol.NormalizeHandle(envelope.ToHandle);
        // Own devices converge through Protocol 9; v2 messages are only for other accounts.
        if (toHandle.Length == 0 || string.Equals(toHandle, fromHandle, StringComparison.Ordinal))
            return MessageV2SendResult.Reject(MessageV2SendCodes.Invalid);

        var bytes = Encoding.UTF8.GetByteCount(envelope.Ciphertext);
        if (bytes > MessagesV2Protocol.MaxCiphertextBytes)
        {
            metrics.FrameRejectedTooLarge();
            return MessageV2SendResult.Reject(MessageV2SendCodes.TooLarge);
        }

        var bucket = envelope.Class == MessageV2Classes.Group ? MessageRateBucket.Group : MessageRateBucket.Direct;
        var (decision, policy) = await rateLimiter.TryAcquireAsync(fromHandle, bucket, ct).ConfigureAwait(false);
        if (!policy.Enabled) return MessageV2SendResult.Reject(MessageV2SendCodes.Invalid);
        if (!decision.Allowed)
        {
            metrics.RateLimitRejected();
            return MessageV2SendResult.Reject(MessageV2SendCodes.RateLimited, decision.RetryAfterMs);
        }

        var target = await store.GetHandleAsync(toHandle, ct).ConfigureAwait(false);
        if (target is null) return MessageV2SendResult.Reject(MessageV2SendCodes.UnknownRecipient);
        var authorized = target.DevicePublicKeys.Select(DeviceProtocol.DeviceId).ToHashSet(StringComparer.Ordinal);
        var devices = envelope.ToDevices.Distinct(StringComparer.Ordinal).Where(authorized.Contains).ToArray();
        // Every addressed device was revoked: the sender must refresh the recipient's keys.
        if (devices.Length == 0) return MessageV2SendResult.Reject(MessageV2SendCodes.UnknownRecipient);

        var now = clock.GetUtcNow();
        var delivery = new MessageV2Delivery(
            envelope.Id, fromHandle, fromDevice, toHandle, envelope.Class, envelope.Ciphertext, now);
        var offline = new List<string>(devices.Length);
        foreach (var device in devices)
        {
            var outcome = await router.ForwardMessageToDeviceAsync(toHandle, device, delivery, ct).ConfigureAwait(false);
            if (outcome != BackplaneDeliveryOutcome.Delivered) offline.Add(device);
        }
        var delivered = devices.Length - offline.Count;
        if (delivered > 0)
        {
            metrics.OnlineDelivered(delivered);
            // Another device took it; an offline iPhone still shows it, decrypted by its extension.
            await PushMessageAsync(fromHandle, target, envelope, offline, inboxRef: null, ct).ConfigureAwait(false);
            return new MessageV2SendResult(true, MessageV2SendCodes.Delivered, delivered);
        }

        if (target.InboxEnabled && bytes <= options.MaxInboxItemBytes)
        {
            var item = new StoredInboxItem(envelope.Id, toHandle, fromHandle, fromDevice, devices, envelope.Class,
                envelope.Ciphertext, now, now + options.InboxTtl, bytes);
            var put = await inbox.PutAsync(item, options.Limits, ct).ConfigureAwait(false);
            usage.Record(toHandle, new RelayUsage(
                put.Outcome == InboxPutOutcome.Stored ? 1 : 0, 0, 0,
                put.Outcome == InboxPutOutcome.Stored ? bytes : 0, put.RequestUnits));
            switch (put.Outcome)
            {
                case InboxPutOutcome.Stored:
                case InboxPutOutcome.Duplicate:
                {
                    var pushed = await PushMessageAsync(fromHandle, target, envelope, devices,
                        MessagePushProtocol.InboxRef(fromHandle, envelope.Id), ct).ConfigureAwait(false);
                    await WakeAsync(fromHandle, toHandle, envelope, devices.Except(pushed).ToArray(), ct).ConfigureAwait(false);
                    return new MessageV2SendResult(true, MessageV2SendCodes.Stored);
                }
                default:
                    logger.LogInformation("inbox full for {Handle} ({Outcome})", toHandle, put.Outcome);
                    return MessageV2SendResult.Reject(MessageV2SendCodes.InboxFull, 60_000);
            }
        }

        metrics.OfflineNack(devices.Length);
        var notified = await PushMessageAsync(fromHandle, target, envelope, devices, inboxRef: null, ct).ConfigureAwait(false);
        await WakeAsync(fromHandle, toHandle, envelope, devices.Except(notified).ToArray(), ct).ConfigureAwait(false);
        return MessageV2SendResult.Reject(MessageV2SendCodes.NotOnline);
    }

    /// <summary>
    /// One inbox item for the signing device, so its notification extension can show a message too large to
    /// travel in the push. Reading does not collect it. Null when there is nothing for this device.
    /// </summary>
    public async Task<MessageV2Delivery?> PeekAsync(InboxPeekRequest request, CancellationToken ct)
    {
        var account = await store.GetHandleAsync(MessagesV2Protocol.NormalizeHandle(request.Handle), ct).ConfigureAwait(false);
        if (account is null || !account.DevicePublicKeys.Contains(request.PublicKey, StringComparer.Ordinal)) return null;
        var deviceId = DeviceProtocol.DeviceId(request.PublicKey);
        var (item, units) = await inbox.PeekAsync(account.Handle, deviceId, request.Ref, clock.GetUtcNow(), ct).ConfigureAwait(false);
        usage.Record(account.Handle, new RelayUsage(0, item is null ? 0 : 1, 0, 0, units));
        return item is null
            ? null
            : new MessageV2Delivery(item.Id, item.FromHandle, item.FromDevice, item.Handle, item.Class,
                MessageCrypto.ForRecipient(item.Ciphertext, deviceId) ?? item.Ciphertext, item.AcceptedAt, FromInbox: true);
    }

    // Visible alerts for offline iPhones whose notification extension decrypts messages. Returns the devices
    // that take visible pushes, so they get no silent wake as well.
    private async Task<IReadOnlyCollection<string>> PushMessageAsync(
        string fromHandle, StoredHandle target, MessageV2Envelope envelope, IReadOnlyList<string> devices,
        string? inboxRef, CancellationToken ct)
    {
        if (!push.Enabled || !MessageV2Classes.IsNotificationWorthy(envelope.Class) || devices.Count == 0)
            return Array.Empty<string>();
        var handled = new List<string>();
        foreach (var device in devices)
        {
            if (!target.DevicePushTokens.TryGetValue(device, out var token) || !token.VisibleMessages
                || !string.Equals(token.Platform, DevicePlatforms.IOS, StringComparison.OrdinalIgnoreCase))
                continue;
            handled.Add(device);
            try
            {
                var message = new MessagePush(
                    MessagePushProtocol.WakeId(target.Handle, device, fromHandle, envelope.Id), envelope.Id,
                    MessageCrypto.ForRecipient(envelope.Ciphertext, device), inboxRef);
                if (await push.RequestMessagePushAsync(target.Handle, device, token, message, ct).ConfigureAwait(false)
                    == PushDispatchOutcome.Sent)
                    metrics.PushWake();
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger.LogWarning(ex, "v2 message push failed for {Handle}", target.Handle);
            }
        }
        return handled;
    }

    /// <summary>Items waiting for this device, oldest first. Collecting does not delete; <see cref="AckAsync"/> does.</summary>
    public async Task<MessageV2InboxBatch> CollectAsync(string handle, string deviceId, int max, CancellationToken ct)
    {
        var take = Math.Clamp(max, 1, MessagesV2Protocol.MaxCollectBatch);
        var read = await inbox.ReadAsync(handle, deviceId, take, clock.GetUtcNow(), ct).ConfigureAwait(false);
        usage.Record(handle, new RelayUsage(0, read.Items.Count, 0, 0, read.RequestUnits));
        var items = read.Items.Select(item => new MessageV2Delivery(
            item.Id, item.FromHandle, item.FromDevice, item.Handle, item.Class, item.Ciphertext, item.AcceptedAt,
            FromInbox: true)).ToArray();
        return new MessageV2InboxBatch(items, read.More);
    }

    public async Task<int> AckAsync(string handle, string deviceId, IReadOnlyCollection<string>? ids, CancellationToken ct)
    {
        var valid = (ids ?? Array.Empty<string>())
            .Where(MessagesV2Protocol.IsValidId)
            .Distinct(StringComparer.Ordinal)
            .Take(MessagesV2Protocol.MaxAckBatch)
            .ToArray();
        if (valid.Length == 0) return 0;
        var deleted = await inbox.DeleteAsync(handle, deviceId, valid, ct).ConfigureAwait(false);
        usage.Record(handle, new RelayUsage(0, 0, deleted.Deleted, 0, deleted.RequestUnits));
        return deleted.Deleted;
    }

    // A contentless wake so an offline phone connects and collects. Receipts never wake anyone.
    private async Task WakeAsync(
        string fromHandle, string toHandle, MessageV2Envelope envelope, IReadOnlyList<string> devices, CancellationToken ct)
    {
        if (!push.Enabled || envelope.Class == MessageV2Classes.Receipt || devices.Count == 0) return;
        var wakeId = "v2-" + Convert.ToHexString(SHA256.HashData(
            Encoding.UTF8.GetBytes(fromHandle + "|" + envelope.Id)))[..32].ToLowerInvariant();
        foreach (var device in devices)
        {
            try
            {
                var outcome = await push.RequestWakeAsync(
                    toHandle, device, wakeId, MessageV2Classes.IsNotificationWorthy(envelope.Class), ct).ConfigureAwait(false);
                if (outcome == PushDispatchOutcome.Sent) metrics.PushWake();
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger.LogWarning(ex, "v2 wake failed for {Handle}", toHandle);
            }
        }
    }
}
