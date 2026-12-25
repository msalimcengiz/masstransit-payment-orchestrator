using MassTransit;

namespace Payments.Persistence;

/// <summary>The saga instance: one row per payment, keyed by the payment id.</summary>
public class PaymentState : SagaStateMachineInstance
{
    public Guid CorrelationId { get; set; }
    public string CurrentState { get; set; } = null!;

    public string MerchantId { get; set; } = null!;
    public decimal Amount { get; set; }
    public string Currency { get; set; } = null!;
    public string CardToken { get; set; } = null!;

    public string? AuthorizationId { get; set; }
    public string? CaptureId { get; set; }
    public string? FailureReason { get; set; }

    public DateTime SubmittedAt { get; set; }
    /// <summary>Last time the saga moved or was re-driven. The Quartz job looks at this to find stuck payments.</summary>
    public DateTime UpdatedAt { get; set; }
    public DateTime? CompletedAt { get; set; }
    public int Redrives { get; set; }
}
