using MassTransit;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using Payments.Contracts;
using Payments.Orchestration;
using Payments.Persistence;

namespace Payments.Api;

public record SubmitPaymentRequest(decimal Amount, string? Currency, string? CardToken);

public record PaymentResponse(
    Guid Id, string Status, decimal Amount, string Currency, string? FailureReason,
    DateTime SubmittedAt, DateTime? CompletedAt, int Redrives);

public static class PaymentEndpoints
{
    private static readonly string[] Currencies = ["TRY", "USD", "EUR"];

    public static void MapPayments(this WebApplication app)
    {
        var payments = app.MapGroup("/payments").RequireMerchant();
        payments.MapPost("", Submit);
        payments.MapGet("{id:guid}", Get);
        payments.MapGet("", List);
        app.MapGet("/admin/summary", Summary).RequireAdmin();
    }

    /// <summary>
    /// Accepts a payment: 202 means it is stored and will be processed, not that the card was charged.
    /// The payment row and the PaymentSubmitted message are written in one transaction (outbox).
    /// </summary>
    private static async Task<IResult> Submit(
        SubmitPaymentRequest request, [FromHeader(Name = "Idempotency-Key")] string? idempotencyKey,
        HttpContext http, PaymentsDbContext db, IPublishEndpoint publish, TimeProvider time, PaymentMetrics metrics, CancellationToken ct)
    {
        var errors = Validate(request, idempotencyKey);
        if (errors.Count > 0)
            return Problems.Create(StatusCodes.Status400BadRequest, "validation_failed", "The request is not valid.", errors);

        var merchant = http.Merchant();
        if (await Find(db, merchant, idempotencyKey!, ct) is { } existing)
            return Replay(existing, request, metrics);

        var payment = new Payment
        {
            Id = Guid.CreateVersion7(),
            MerchantId = merchant,
            IdempotencyKey = idempotencyKey!,
            Amount = request.Amount + 0.00m, // always two decimals, so a replay prints the same number
            Currency = request.Currency!,
            CardToken = request.CardToken!,
            CreatedAt = Microseconds(time.GetUtcNow().UtcDateTime),
        };
        db.Payments.Add(payment);
        // Goes into the OutboxMessage table, not to RabbitMQ: it is part of the SaveChanges below.
        await publish.Publish(new PaymentSubmitted(payment.Id, merchant, payment.Amount, payment.Currency, payment.CardToken, payment.CreatedAt), ct);
        try
        {
            await db.SaveChangesAsync(ct);
        }
        catch (DbUpdateException e) when (e.InnerException is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation })
        {
            // A concurrent copy of this request won the unique index on (MerchantId, IdempotencyKey).
            // Nothing of ours was stored, neither the payment nor the message.
            db.ChangeTracker.Clear();
            var winner = await Find(db, merchant, idempotencyKey!, ct) ?? throw new InvalidOperationException("Unique violation without a winner.", e);
            return Replay(winner, request, metrics);
        }

        metrics.Submitted(replayed: false);
        return Results.Accepted($"/payments/{payment.Id}", ToResponse(payment, null));
    }

    private static IResult Replay(PaymentView existing, SubmitPaymentRequest request, PaymentMetrics metrics)
    {
        var p = existing.Payment;
        if (p.Amount != request.Amount || p.Currency != request.Currency || p.CardToken != request.CardToken)
            return Problems.Create(StatusCodes.Status422UnprocessableEntity, "idempotency_key_reused", "This Idempotency-Key was used for a different payment.");
        metrics.Submitted(replayed: true);
        return TypedResults.Ok(ToResponse(p, existing.State)).WithHeader("Idempotent-Replayed", "true");
    }

    private static async Task<IResult> Get(Guid id, HttpContext http, PaymentsDbContext db, CancellationToken ct)
    {
        var merchant = http.Merchant();
        // Another merchant's payment is "not found", so ids cannot be probed.
        var view = await Views(db, p => p.Id == id && p.MerchantId == merchant).FirstOrDefaultAsync(ct);
        return view is null
            ? Problems.Create(StatusCodes.Status404NotFound, "not_found", "Payment not found.")
            : Results.Ok(ToResponse(view.Payment, view.State));
    }

    private static async Task<IResult> List(HttpContext http, PaymentsDbContext db, CancellationToken ct, int limit = 20)
    {
        var merchant = http.Merchant();
        var page = db.Payments.Where(p => p.MerchantId == merchant).OrderByDescending(p => p.CreatedAt).Take(Math.Clamp(limit, 1, 100));
        var views = await WithState(db, page).ToListAsync(ct);
        return Results.Ok(views.OrderByDescending(v => v.Payment.CreatedAt).Select(v => ToResponse(v.Payment, v.State)));
    }

    private static async Task<IResult> Summary(PaymentsDbContext db, CancellationToken ct)
    {
        var byState = await db.PaymentStates.GroupBy(s => s.CurrentState)
            .Select(g => new { State = g.Key, Count = g.Count(), Redrives = g.Sum(s => s.Redrives) }).ToListAsync(ct);
        var payments = await db.Payments.CountAsync(ct);
        var unfinished = byState.Where(s => PaymentStateMachine.UnfinishedStates.Contains(s.State)).Sum(s => s.Count);
        return Results.Ok(new
        {
            payments,
            notStarted = payments - byState.Sum(s => s.Count),
            unfinished,
            redrives = byState.Sum(s => s.Redrives),
            byState = byState.ToDictionary(s => s.State, s => s.Count),
        });
    }

    private sealed record PaymentView(Payment Payment, PaymentState? State);

    private static IQueryable<PaymentView> Views(PaymentsDbContext db, System.Linq.Expressions.Expression<Func<Payment, bool>> filter) =>
        WithState(db, db.Payments.Where(filter));

    // LEFT JOIN: until the saga has picked the payment up there is no state row.
    private static IQueryable<PaymentView> WithState(PaymentsDbContext db, IQueryable<Payment> payments) =>
        from p in payments.AsNoTracking()
        join s in db.PaymentStates.AsNoTracking() on p.Id equals s.CorrelationId into states
        from s in states.DefaultIfEmpty()
        select new PaymentView(p, s);

    private static Task<PaymentView?> Find(PaymentsDbContext db, string merchant, string idempotencyKey, CancellationToken ct) =>
        Views(db, p => p.MerchantId == merchant && p.IdempotencyKey == idempotencyKey).FirstOrDefaultAsync(ct);

    private static PaymentResponse ToResponse(Payment p, PaymentState? s) =>
        new(p.Id, s?.CurrentState ?? "Submitted", p.Amount, p.Currency, s?.FailureReason, p.CreatedAt, s?.CompletedAt, s?.Redrives ?? 0);

    private static Dictionary<string, string[]> Validate(SubmitPaymentRequest r, string? idempotencyKey)
    {
        var errors = new Dictionary<string, string[]>();
        if (string.IsNullOrWhiteSpace(idempotencyKey) || idempotencyKey.Length > 100)
            errors["Idempotency-Key"] = ["The Idempotency-Key header is required (at most 100 characters)."];
        if (r.Amount <= 0 || r.Amount > 1_000_000 || decimal.Round(r.Amount, 2) != r.Amount)
            errors["amount"] = ["Must be between 0.01 and 1000000, with at most two decimals."];
        if (r.Currency is null || !Currencies.Contains(r.Currency))
            errors["currency"] = [$"Must be one of {string.Join(", ", Currencies)}."];
        if (string.IsNullOrWhiteSpace(r.CardToken) || r.CardToken.Length > 64)
            errors["cardToken"] = ["Required, at most 64 characters."];
        return errors;
    }

    // PostgreSQL keeps microseconds; cut the extra digit now so the first answer and a replay print the same time.
    private static DateTime Microseconds(DateTime t) => new(t.Ticks - t.Ticks % 10, DateTimeKind.Utc);

    private static IResult WithHeader(this IResult result, string name, string value) => new HeaderResult(result, name, value);

    private sealed class HeaderResult(IResult inner, string name, string value) : IResult
    {
        public Task ExecuteAsync(HttpContext httpContext)
        {
            httpContext.Response.Headers[name] = value;
            return inner.ExecuteAsync(httpContext);
        }
    }
}
