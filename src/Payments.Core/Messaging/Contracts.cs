namespace Payments.Contracts;

// Published by the API, through the transactional outbox, in the transaction that stores the payment.
public record PaymentSubmitted(Guid PaymentId, string MerchantId, decimal Amount, string Currency, string CardToken, DateTime SubmittedAt);

// Commands from the saga to the consumers that talk to the bank.
public record AuthorizePayment(Guid PaymentId, decimal Amount, string Currency, string CardToken);
public record CapturePayment(Guid PaymentId, string AuthorizationId, decimal Amount, string Currency);
public record VoidAuthorization(Guid PaymentId, string AuthorizationId);

// What the bank answered.
public record PaymentAuthorized(Guid PaymentId, string AuthorizationId);
public record PaymentDeclined(Guid PaymentId, string Reason);
public record PaymentCaptured(Guid PaymentId, string CaptureId);
public record CaptureRejected(Guid PaymentId, string Reason);
public record AuthorizationVoided(Guid PaymentId);

// Published by the Quartz job for payments that have not moved for a while.
public record PaymentStuck(Guid PaymentId);
