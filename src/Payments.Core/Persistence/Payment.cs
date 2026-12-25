namespace Payments.Persistence;

/// <summary>What the merchant asked for. Written once by the API and never changed; progress lives in <see cref="PaymentState"/>.</summary>
public class Payment
{
    public Guid Id { get; init; }
    public required string MerchantId { get; init; }
    public required string IdempotencyKey { get; init; }
    public decimal Amount { get; init; }
    public required string Currency { get; init; }
    public required string CardToken { get; init; }
    public DateTime CreatedAt { get; init; }
}
