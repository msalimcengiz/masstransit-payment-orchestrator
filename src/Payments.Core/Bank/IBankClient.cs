namespace Payments.Bank;

public record AuthorizationResult(bool Authorized, string? AuthorizationId, string? DeclineReason);

public record CaptureResult(bool Captured, string? CaptureId, string? RejectReason);

/// <summary>
/// The bank. Every method is safe to call again for the same payment: the idempotency key is derived
/// from the payment id, so a repeated call gets the first call's answer instead of a second charge.
/// Throws when the bank cannot be reached or does not answer in time; the outcome is then unknown.
/// </summary>
public interface IBankClient
{
    Task<AuthorizationResult> AuthorizeAsync(Guid paymentId, decimal amount, string currency, string cardToken, CancellationToken ct);

    Task<CaptureResult> CaptureAsync(Guid paymentId, string authorizationId, decimal amount, string currency, CancellationToken ct);

    Task VoidAsync(Guid paymentId, string authorizationId, CancellationToken ct);
}
