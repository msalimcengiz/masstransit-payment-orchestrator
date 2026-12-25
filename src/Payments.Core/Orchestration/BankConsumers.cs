using MassTransit;
using Payments.Bank;
using Payments.Contracts;

namespace Payments.Orchestration;

// Each consumer makes one call to the bank and publishes what the bank said.
//
// Delivery is at-least-once, so a call can happen more than once: the worker may be killed after
// the bank answered and before the message was acknowledged. That is safe because the bank
// deduplicates on the idempotency key, and the answer published twice is the same fact twice;
// the saga ignores the repeat. These consumers store nothing, so they need no transaction.
//
// A bank that cannot be reached makes the consumer throw. MassTransit retries a few times and then
// moves the message to the endpoint's _error queue; the re-drive job sends a fresh command later.

public class AuthorizePaymentConsumer(IBankClient bank, PaymentMetrics metrics) : IConsumer<AuthorizePayment>
{
    public async Task Consume(ConsumeContext<AuthorizePayment> context)
    {
        var m = context.Message;
        var result = await metrics.BankCall("authorize", () => bank.AuthorizeAsync(m.PaymentId, m.Amount, m.Currency, m.CardToken, context.CancellationToken));
        if (result.Authorized)
            await context.Publish(new PaymentAuthorized(m.PaymentId, result.AuthorizationId!));
        else
            await context.Publish(new PaymentDeclined(m.PaymentId, result.DeclineReason ?? "declined"));
    }
}

public class CapturePaymentConsumer(IBankClient bank, PaymentMetrics metrics) : IConsumer<CapturePayment>
{
    public async Task Consume(ConsumeContext<CapturePayment> context)
    {
        var m = context.Message;
        var result = await metrics.BankCall("capture", () => bank.CaptureAsync(m.PaymentId, m.AuthorizationId, m.Amount, m.Currency, context.CancellationToken));
        if (result.Captured)
            await context.Publish(new PaymentCaptured(m.PaymentId, result.CaptureId!));
        else
            await context.Publish(new CaptureRejected(m.PaymentId, result.RejectReason ?? "rejected"));
    }
}

public class VoidAuthorizationConsumer(IBankClient bank, PaymentMetrics metrics) : IConsumer<VoidAuthorization>
{
    public async Task Consume(ConsumeContext<VoidAuthorization> context)
    {
        var m = context.Message;
        await metrics.BankCall("void", async () =>
        {
            await bank.VoidAsync(m.PaymentId, m.AuthorizationId, context.CancellationToken);
            return true;
        });
        await context.Publish(new AuthorizationVoided(m.PaymentId));
    }
}
