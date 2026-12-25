using System.Net.Http.Json;

namespace Payments.Bank;

/// <summary>
/// Typed HttpClient for the bank's API. Timeouts, retries and the circuit breaker are not here:
/// they are a resilience pipeline around the HttpClient (see ServiceRegistration.AddBankClient).
/// </summary>
public class BankClient(HttpClient http) : IBankClient
{
    private record AuthorizeBody(string Reference, decimal Amount, string Currency, string CardToken);
    private record CaptureBody(decimal Amount, string Currency);
    private record BankAnswer(string? Id, string Status, string? Reason);

    public async Task<AuthorizationResult> AuthorizeAsync(Guid paymentId, decimal amount, string currency, string cardToken, CancellationToken ct)
    {
        var answer = await PostAsync("authorizations", $"auth-{paymentId:N}", new AuthorizeBody(paymentId.ToString("N"), amount, currency, cardToken), ct);
        return answer.Status == "authorized"
            ? new AuthorizationResult(true, answer.Id, null)
            : new AuthorizationResult(false, null, answer.Reason ?? answer.Status);
    }

    public async Task<CaptureResult> CaptureAsync(Guid paymentId, string authorizationId, decimal amount, string currency, CancellationToken ct)
    {
        var answer = await PostAsync($"authorizations/{authorizationId}/capture", $"capture-{paymentId:N}", new CaptureBody(amount, currency), ct);
        return answer.Status == "captured"
            ? new CaptureResult(true, answer.Id, null)
            : new CaptureResult(false, null, answer.Reason ?? answer.Status);
    }

    public async Task VoidAsync(Guid paymentId, string authorizationId, CancellationToken ct) =>
        await PostAsync($"authorizations/{authorizationId}/void", $"void-{paymentId:N}", new { }, ct);

    private async Task<BankAnswer> PostAsync<T>(string path, string idempotencyKey, T body, CancellationToken ct)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, path) { Content = JsonContent.Create(body) };
        // The same key on every attempt, whether the retry comes from Polly, MassTransit or the re-drive job.
        request.Headers.Add("Idempotency-Key", idempotencyKey);
        using var response = await http.SendAsync(request, ct);
        response.EnsureSuccessStatusCode();
        return await response.Content.ReadFromJsonAsync<BankAnswer>(ct) ?? throw new HttpRequestException("The bank sent an empty answer.");
    }
}
