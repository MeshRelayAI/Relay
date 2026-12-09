using Mesh.Shared;

namespace Mesh.Relay.OAuth;

/// <summary>
/// The page phones return to from an MCP sign-in with Mesh's client document. It redirects the sign-in server's
/// reply straight to the Mesh app and keeps and logs nothing: the code is useless without the PKCE verifier, which
/// never leaves the phone.
/// </summary>
public static class McpOAuthReturnPage
{
    // The reply values the app reads (RFC 6749 section 4.1.2, RFC 9207), each with a length limit. Others are dropped.
    private static readonly (string Name, int MaxLength)[] Forwarded =
        [("code", 4096), ("state", 1024), ("iss", 2048), ("error", 256), ("error_description", 2048)];

    public static IEndpointConventionBuilder MapMcpOAuthReturnPage(this IEndpointRouteBuilder app)
        => app.MapGet(McpClientMetadata.ReturnPageRoute, (HttpContext context) =>
        {
            var headers = context.Response.Headers;
            headers["Cache-Control"] = "no-store, max-age=0";
            headers["Pragma"] = "no-cache";
            headers["Referrer-Policy"] = "no-referrer";
            headers["X-Content-Type-Options"] = "nosniff";
            return AppAddress(context.Request.Query) is { } target
                ? Results.Redirect(target)
                : Results.BadRequest(new { error = "invalid OAuth callback" });
        });

    /// <summary>The app's return address carrying the reply, or null when the request isn't a sign-in reply.</summary>
    private static string? AppAddress(IQueryCollection query)
    {
        var values = new List<KeyValuePair<string, string?>>();
        foreach (var (name, maxLength) in Forwarded)
        {
            if (!query.TryGetValue(name, out var value)) continue;
            if (value.Count != 1 || value[0] is not { Length: > 0 } text || text.Length > maxLength || text.Any(char.IsControl))
                return null;
            values.Add(new(name, text));
        }
        // A reply carries either a code or an error.
        if (values.Exists(pair => pair.Key == "code") == values.Exists(pair => pair.Key == "error")) return null;
        return McpClientMetadata.PhoneRedirectUri + QueryString.Create(values);
    }
}
