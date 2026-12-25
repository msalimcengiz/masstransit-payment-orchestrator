using MassTransit;
using Microsoft.Extensions.Options;
using Payments.Contracts;
using Payments.Persistence;

namespace Payments.Orchestration;

/// <summary>
/// One payment from "submitted" to a final answer.
///
///   Submitted ─► Authorizing ─► Capturing ─► Completed
///                    │              │
///                    ▼              ▼ (capture rejected)
///                 Declined       Voiding ─► Failed
///
/// The saga only decides what happens next; the consumers talk to the bank. Every command can be
/// sent again without harm, because the bank is called with an idempotency key derived from the payment id.
/// </summary>
public class PaymentStateMachine : MassTransitStateMachine<PaymentState>
{
    public static readonly string[] UnfinishedStates = [nameof(Authorizing), nameof(Capturing), nameof(Voiding)];

    public State Authorizing { get; private set; } = null!;
    public State Capturing { get; private set; } = null!;
    public State Voiding { get; private set; } = null!;
    public State Completed { get; private set; } = null!;
    public State Declined { get; private set; } = null!;
    public State Failed { get; private set; } = null!;

    public Event<PaymentSubmitted> Submitted { get; private set; } = null!;
    public Event<PaymentAuthorized> Authorized { get; private set; } = null!;
    public Event<PaymentDeclined> DeclinedByBank { get; private set; } = null!;
    public Event<PaymentCaptured> Captured { get; private set; } = null!;
    public Event<CaptureRejected> CaptureWasRejected { get; private set; } = null!;
    public Event<AuthorizationVoided> Voided { get; private set; } = null!;
    public Event<PaymentStuck> Stuck { get; private set; } = null!;

    public PaymentStateMachine(TimeProvider time, IOptions<OrchestrationOptions> options, PaymentMetrics metrics)
    {
        DateTime Now() => time.GetUtcNow().UtcDateTime;
        // Two workers run the re-drive job; the second "stuck" message for the same payment finds it fresh and is ignored.
        bool IsStale(PaymentState saga) => saga.UpdatedAt <= Now() - options.Value.QuietPeriod(saga.Redrives) / 2;

        InstanceState(x => x.CurrentState);

        Event(() => Submitted, x => x.CorrelateById(c => c.Message.PaymentId));
        Event(() => Authorized, x => { x.CorrelateById(c => c.Message.PaymentId); x.OnMissingInstance(m => m.Discard()); });
        Event(() => DeclinedByBank, x => { x.CorrelateById(c => c.Message.PaymentId); x.OnMissingInstance(m => m.Discard()); });
        Event(() => Captured, x => { x.CorrelateById(c => c.Message.PaymentId); x.OnMissingInstance(m => m.Discard()); });
        Event(() => CaptureWasRejected, x => { x.CorrelateById(c => c.Message.PaymentId); x.OnMissingInstance(m => m.Discard()); });
        Event(() => Voided, x => { x.CorrelateById(c => c.Message.PaymentId); x.OnMissingInstance(m => m.Discard()); });
        Event(() => Stuck, x => { x.CorrelateById(c => c.Message.PaymentId); x.OnMissingInstance(m => m.Discard()); });

        Initially(
            When(Submitted)
                .Then(c =>
                {
                    c.Saga.MerchantId = c.Message.MerchantId;
                    c.Saga.Amount = c.Message.Amount;
                    c.Saga.Currency = c.Message.Currency;
                    c.Saga.CardToken = c.Message.CardToken;
                    c.Saga.SubmittedAt = c.Message.SubmittedAt;
                    c.Saga.UpdatedAt = Now();
                })
                .Publish(c => Authorize(c.Saga))
                .TransitionTo(Authorizing));

        During(Authorizing,
            When(Authorized)
                .Then(c =>
                {
                    c.Saga.AuthorizationId = c.Message.AuthorizationId;
                    c.Saga.UpdatedAt = Now();
                })
                .Publish(c => Capture(c.Saga))
                .TransitionTo(Capturing),
            When(DeclinedByBank)
                .Then(c => Finish(c.Saga, c.Message.Reason))
                .TransitionTo(Declined)
                .Then(_ => metrics.Finished(nameof(Declined))),
            When(Stuck, c => IsStale(c.Saga))
                .Then(c => Redrive(c.Saga))
                .Publish(c => Authorize(c.Saga)));

        During(Capturing,
            When(Captured)
                .Then(c =>
                {
                    c.Saga.CaptureId = c.Message.CaptureId;
                    Finish(c.Saga, null);
                })
                .TransitionTo(Completed)
                .Then(_ => metrics.Finished(nameof(Completed))),
            // The money is on hold but cannot be taken: release the hold before calling the payment failed.
            When(CaptureWasRejected)
                .Then(c =>
                {
                    c.Saga.FailureReason = c.Message.Reason;
                    c.Saga.UpdatedAt = Now();
                })
                .Publish(c => Void(c.Saga))
                .TransitionTo(Voiding),
            When(Stuck, c => IsStale(c.Saga))
                .Then(c => Redrive(c.Saga))
                .Publish(c => Capture(c.Saga)));

        During(Voiding,
            When(Voided)
                .Then(c => Finish(c.Saga, c.Saga.FailureReason))
                .TransitionTo(Failed)
                .Then(_ => metrics.Finished(nameof(Failed))),
            When(Stuck, c => IsStale(c.Saga))
                .Then(c => Redrive(c.Saga))
                .Publish(c => Void(c.Saga)));

        // At-least-once delivery and the re-drive job both produce repeats: a second PaymentSubmitted,
        // a PaymentAuthorized for a payment that is already capturing. They carry nothing new.
        OnUnhandledEvent(c => c.Ignore());

        void Finish(PaymentState saga, string? reason)
        {
            saga.FailureReason = reason;
            saga.UpdatedAt = Now();
            saga.CompletedAt = saga.UpdatedAt;
        }

        void Redrive(PaymentState saga)
        {
            saga.Redrives++;
            saga.UpdatedAt = Now();
            metrics.Redriven(saga.CurrentState);
        }
    }

    private static AuthorizePayment Authorize(PaymentState s) => new(s.CorrelationId, s.Amount, s.Currency, s.CardToken);

    private static CapturePayment Capture(PaymentState s) => new(s.CorrelationId, s.AuthorizationId!, s.Amount, s.Currency);

    private static VoidAuthorization Void(PaymentState s) => new(s.CorrelationId, s.AuthorizationId!);
}
