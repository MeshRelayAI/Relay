using System.Text.Json;

namespace Mesh.Shared;

/// <summary>
/// Mesh's OAuth client for remote MCP servers, published as an OAuth Client ID Metadata Document (MCP
/// authorization 2026-07-28). The Relay serves <see cref="Document"/> at <see cref="ClientId"/>; a sign-in server
/// that supports these documents fetches it instead of asking Mesh to register.
/// </summary>
public static class McpClientMetadata
{
    public const string ClientId = "https://meshrelay.net/oauth/mcp-client.json";
    public const string Route = "/oauth/mcp-client.json";
    public const string ClientName = "Mesh";

    /// <summary>The phone return address (reverse-domain private-use scheme, RFC 8252).</summary>
    public const string PhoneRedirectUri = "net.meshrelay.mesh://oauth/mcp";

    /// <summary>
    /// Desktop return ports, tried in order. They sit above widened Windows ephemeral ranges (1024 to 15000) and
    /// below the default one (49152 and up), in separate blocks so one reserved range can't cover all three.
    /// </summary>
    public static IReadOnlyList<int> LoopbackPorts { get; } = [33418, 38291, 42813];

    public static IReadOnlyList<string> RedirectUris { get; } = [.. LoopbackPorts.Select(LoopbackRedirectUri), PhoneRedirectUri];

    public static string LoopbackRedirectUri(int port) => $"http://127.0.0.1:{port}/callback";

    public static string Document() => JsonSerializer.Serialize(new
    {
        client_id = ClientId,
        client_name = ClientName,
        redirect_uris = RedirectUris,
        grant_types = new[] { "authorization_code", "refresh_token" },
        response_types = new[] { "code" },
        token_endpoint_auth_method = "none",
        application_type = "native"
    });
}