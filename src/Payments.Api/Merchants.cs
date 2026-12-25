using Microsoft.Extensions.Options;

namespace Payments.Api;

/// <summary>
/// Merchants call the API with a key in X-Api-Key. Keys come from configuration
/// (Merchants__Keys__&lt;key&gt;=&lt;merchant id&gt;); the ones in docker-compose.yml are demo values.
/// </summary>
public class MerchantOptions
{
    public Dictionary<string, string> Keys { get; set; } = new();
    /// <summary>Key for GET /admin/summary.</summary>
    public string? AdminKey { get; set; }
}

public static class MerchantAuth
{
    private const string Item = "merchant";

    public static string Merchant(this HttpContext http) => (string)http.Items[Item]!;

    public static RouteGroupBuilder RequireMerchant(this RouteGroupBuilder group) =>
        group.AddEndpointFilter(async (context, next) =>
        {
            var http = context.HttpContext;
            var options = http.RequestServices.GetRequiredService<IOptions<MerchantOptions>>().Value;
            var key = http.Request.Headers["X-Api-Key"].ToString();
            if (key.Length == 0 || !options.Keys.TryGetValue(key, out var merchant))
                return Problems.Create(StatusCodes.Status401Unauthorized, "unauthorized", "Send a valid merchant key in X-Api-Key.");
            http.Items[Item] = merchant;
            return await next(context);
        });

    public static RouteHandlerBuilder RequireAdmin(this RouteHandlerBuilder route) =>
        route.AddEndpointFilter(async (context, next) =>
        {
            var http = context.HttpContext;
            var admin = http.RequestServices.GetRequiredService<IOptions<MerchantOptions>>().Value.AdminKey;
            var key = http.Request.Headers["X-Api-Key"].ToString();
            if (string.IsNullOrEmpty(admin) || key != admin)
                return Problems.Create(StatusCodes.Status401Unauthorized, "unauthorized", "Send the admin key in X-Api-Key.");
            return await next(context);
        });
}

public static class Problems
{
    /// <summary>An RFC 9457 problem document with a stable machine-readable code.</summary>
    public static IResult Create(int status, string code, string detail, IDictionary<string, string[]>? errors = null)
    {
        var extensions = new Dictionary<string, object?> { ["code"] = code };
        if (errors is not null)
            extensions["errors"] = errors;
        return Results.Problem(detail: detail, statusCode: status, extensions: extensions);
    }
}
