using System.Collections.Concurrent;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Mesh.Relay.Messages;
using Mesh.Relay.Storage;
using Mesh.Shared;
using Microsoft.AspNetCore.Http.Features;

namespace Mesh.Relay.Admin;

/// <summary>
/// Checks Mesh Admin's signed requests: the key's fingerprint is on the admin list, the signature over
/// <see cref="RelayAdminApi.SigningMessage"/> verifies, the time is within <see cref="RelayAdminApi.MaxSkew"/>
/// and the same request was not accepted before. Failures are counted per client address and limited.
/// </summary>
public sealed class RelayAdminAuthenticator(
    RelayAdminCenter center,
    IRelayAdminReplayGuard replay,
    TimeProvider clock,
    ILogger<RelayAdminAuthenticator> logger)
{
    public const int MaxFailuresPerMinute = 20;
    private static readonly TimeSpan FailureWindow = TimeSpan.FromMinutes(1);
    private readonly ConcurrentDictionary<string, (DateTimeOffset Start, int Count)> failures = new(StringComparer.Ordinal);

    public bool IsLimited(string client)
        => failures.TryGetValue(client, out var window)
           && clock.GetUtcNow() - window.Start < FailureWindow
           && window.Count >= MaxFailuresPerMinute;

    public void RecordFailure(string client)
    {
        var now = clock.GetUtcNow();
        failures.AddOrUpdate(client, (now, 1),
            (_, window) => now - window.Start >= FailureWindow ? (now, 1) : (window.Start, window.Count + 1));
        if (failures.Count <= 10_000) return;
        foreach (var (key, window) in failures.ToArray())
            if (now - window.Start >= FailureWindow) failures.TryRemove(key, out _);
    }

    /// <summary>The admin who signed the request, or null to answer 401.</summary>
    public async Task<StoredAdmin?> AuthenticateAsync(HttpRequest request, byte[] body, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        var publicKey = request.Headers[RelayAdminApi.PublicKeyHeader].ToString();
        var signature = request.Headers[RelayAdminApi.SignatureHeader].ToString();
        var fingerprint = RelayAdminApi.Fingerprint(publicKey);
        if (fingerprint is null || string.IsNullOrWhiteSpace(signature)) return null;
        if (!long.TryParse(request.Headers[RelayAdminApi.TimeHeader].ToString(), NumberStyles.None, CultureInfo.InvariantCulture, out var ms)
            || ms <= 0
            || ms > DateTimeOffset.MaxValue.ToUnixTimeMilliseconds()
            || (clock.GetUtcNow() - DateTimeOffset.FromUnixTimeMilliseconds(ms)).Duration() > RelayAdminApi.MaxSkew)
            return null;
        var message = RelayAdminApi.SigningMessage(request.Method, Target(request), RelayAdminApi.BodyHash(body), ms);
        if (!MeshCrypto.Verify(publicKey, message, signature)) return null;

        var admin = await center.FindAdminAsync(fingerprint, ct).ConfigureAwait(false);
        if (admin is null)
        {
            logger.LogInformation("admin request refused: {Fingerprint} is not on the admin list",
                RelayAdminApi.ShortFingerprint(fingerprint));
            return null;
        }

        // Keyed by what was signed rather than by the signature, which ECDSA lets anyone re-encode.
        var key = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(fingerprint + "|" + message)));
        return await replay.TryUseAsync(key, RelayAdminApi.MaxSkew * 2, ct).ConfigureAwait(false) ? admin : null;
    }

    /// <summary>The request target as the client sent it, which is what it signed.</summary>
    public static string Target(HttpRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        var raw = request.HttpContext.Features.Get<IHttpRequestFeature>()?.RawTarget;
        if (!string.IsNullOrEmpty(raw) && raw.StartsWith('/')) return raw;
        return request.PathBase.ToUriComponent() + request.Path.ToUriComponent() + request.QueryString.ToUriComponent();
    }
}

/// <summary>
/// Recent results of admin changes by operation id, so a repeated operation answers the same and changes
/// nothing. A change repeated after its entry expired still changes nothing: switching an inbox to its
/// current state, deleting a deleted account and adding an existing admin leave the Relay as it is.
/// </summary>
public sealed class RelayAdminOperationCache(TimeProvider clock)
{
    private static readonly TimeSpan Lifetime = TimeSpan.FromHours(1);
    private const int MaxEntries = 10_000;
    private readonly ConcurrentDictionary<string, (DateTimeOffset Expires, object Result)> results = new(StringComparer.Ordinal);

    public static string Key(string fingerprint, string operationId, string method, string path, byte[] body)
        => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(
            $"{fingerprint}|{operationId}|{method}|{path}|{RelayAdminApi.BodyHash(body)}")));

    public bool TryGet(string key, out object? result)
    {
        if (results.TryGetValue(key, out var entry) && entry.Expires > clock.GetUtcNow())
        {
            result = entry.Result;
            return true;
        }
        result = null;
        return false;
    }

    public void Set(string key, object result)
    {
        var now = clock.GetUtcNow();
        results[key] = (now + Lifetime, result);
        if (results.Count <= MaxEntries) return;
        foreach (var (entry, value) in results.ToArray().OrderBy(item => item.Value.Expires).Take(results.Count - MaxEntries / 2))
            results.TryRemove(new KeyValuePair<string, (DateTimeOffset, object)>(entry, value));
    }
}
