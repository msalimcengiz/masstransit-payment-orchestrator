using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using static Payments.IntegrationTests.PaymentsStack;

namespace Payments.IntegrationTests;

[Collection(StackCollection.Name)]
public sealed class PaymentFlowTests(PaymentsStack stack)
{
    private readonly HttpClient _acme = stack.Merchant();

    [Fact]
    public async Task A_payment_is_accepted_then_authorized_and_captured_once()
    {
        var response = await Submit(_acme, 249.90m);
        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        var accepted = await Read(response);
        Assert.Equal($"/payments/{accepted.Id}", response.Headers.Location?.ToString());

        var payment = await Finished(_acme, accepted.Id);

        Assert.Equal("Completed", payment.Status);
        Assert.NotNull(payment.CompletedAt);
        var ledger = await stack.Ledger();
        var capture = Assert.Single(ledger.CapturesFor(payment.Id));
        Assert.Equal(249.90m, capture.Amount);
        Assert.Equal("captured", Assert.Single(ledger.AuthorizationsFor(payment.Id)).Status);
    }

    [Fact]
    public async Task The_saga_handles_its_messages_behind_the_inbox()
    {
        // Guards the wiring: the outbox middleware is attached by queue name, and a typo there would
        // silently leave the saga without it.
        var payment = await Finished(_acme, (await Read(await Submit(_acme, 15m))).Id);

        var handled = await stack.Count($"""select count(*)::bigint as "Value" from "InboxState" where "Consumed" is not null""");

        Assert.Equal("Completed", payment.Status);
        Assert.True(handled >= 3, "PaymentSubmitted, PaymentAuthorized and PaymentCaptured should each have an inbox row.");
    }

    [Fact]
    public async Task A_declined_card_ends_declined_and_no_money_is_taken()
    {
        var accepted = await Read(await Submit(_acme, 80m, "tok_declined"));

        var payment = await Finished(_acme, accepted.Id);

        Assert.Equal(("Declined", "insufficient_funds"), (payment.Status, payment.FailureReason));
        var ledger = await stack.Ledger();
        Assert.Empty(ledger.CapturesFor(payment.Id));
        Assert.Empty(ledger.AuthorizationsFor(payment.Id));
    }

    [Fact]
    public async Task A_rejected_capture_releases_the_hold_and_the_payment_fails()
    {
        var accepted = await Read(await Submit(_acme, 80m, "tok_capture_fails"));

        var payment = await Finished(_acme, accepted.Id);

        Assert.Equal(("Failed", "capture_refused_by_issuer"), (payment.Status, payment.FailureReason));
        var ledger = await stack.Ledger();
        Assert.Empty(ledger.CapturesFor(payment.Id));
        Assert.Equal("voided", Assert.Single(ledger.AuthorizationsFor(payment.Id)).Status);
    }

    [Fact]
    public async Task The_same_request_twice_is_one_payment_and_one_charge()
    {
        var key = Guid.NewGuid().ToString();
        var first = await Submit(_acme, 60m, key: key);
        var firstBody = await Read(first);
        await Finished(_acme, firstBody.Id);

        var second = await Submit(_acme, 60m, key: key);

        Assert.Equal(HttpStatusCode.OK, second.StatusCode);
        Assert.Equal("true", second.Headers.GetValues("Idempotent-Replayed").Single());
        var secondBody = await Read(second);
        Assert.Equal((firstBody.Id, "Completed", 60.00m), (secondBody.Id, secondBody.Status, secondBody.Amount));
        Assert.Single((await stack.Ledger()).CapturesFor(firstBody.Id));
    }

    [Fact]
    public async Task The_same_key_with_a_different_amount_is_rejected()
    {
        var key = Guid.NewGuid().ToString();
        await Submit(_acme, 60m, key: key);

        var second = await Submit(_acme, 61m, key: key);

        Assert.Equal(HttpStatusCode.UnprocessableEntity, second.StatusCode);
        Assert.Equal("idempotency_key_reused", (await second.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("code").GetString());
    }

    [Fact]
    public async Task Twenty_copies_of_one_request_sent_at_once_create_one_payment()
    {
        var key = Guid.NewGuid().ToString();

        var responses = await Task.WhenAll(Enumerable.Range(0, 20).Select(_ => Task.Run(() => Submit(_acme, 45m, key: key))));

        Assert.Equal(1, responses.Count(r => r.StatusCode == HttpStatusCode.Accepted));
        Assert.Equal(19, responses.Count(r => r.StatusCode == HttpStatusCode.OK));
        var ids = (await Task.WhenAll(responses.Select(Read))).Select(p => p.Id).Distinct().ToList();
        var id = Assert.Single(ids);
        Assert.Equal("Completed", (await Finished(_acme, id)).Status);
        Assert.Single((await stack.Ledger()).CapturesFor(id));
    }

    [Fact]
    public async Task Two_merchants_may_use_the_same_idempotency_key()
    {
        var key = Guid.NewGuid().ToString();

        var acme = await Read(await Submit(_acme, 10m, key: key));
        var globexResponse = await Submit(stack.Merchant(GlobexKey), 10m, key: key);

        Assert.Equal(HttpStatusCode.Accepted, globexResponse.StatusCode);
        Assert.NotEqual(acme.Id, (await Read(globexResponse)).Id);
    }

    [Fact]
    public async Task A_request_without_a_merchant_key_is_refused()
    {
        Assert.Equal(HttpStatusCode.Unauthorized, (await Submit(stack.Merchant(apiKey: null), 10m)).StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, (await Submit(stack.Merchant("not-a-key"), 10m)).StatusCode);
    }

    [Fact]
    public async Task A_merchant_cannot_see_another_merchants_payment()
    {
        var payment = await Read(await Submit(_acme, 10m));

        var response = await stack.Merchant(GlobexKey).GetAsync($"/payments/{payment.Id}");

        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
    }

    [Theory]
    [InlineData(0, "TRY", "tok_visa", "amount")]
    [InlineData(-5, "TRY", "tok_visa", "amount")]
    [InlineData(10.005, "TRY", "tok_visa", "amount")]
    [InlineData(10, "GBP", "tok_visa", "currency")]
    [InlineData(10, "TRY", "", "cardToken")]
    public async Task Invalid_requests_are_explained(decimal amount, string currency, string cardToken, string field)
    {
        var response = await Submit(_acme, amount, cardToken, currency: currency);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        var problem = await response.Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal("validation_failed", problem.GetProperty("code").GetString());
        Assert.True(problem.GetProperty("errors").TryGetProperty(field, out _));
    }

    [Fact]
    public async Task The_idempotency_key_is_required()
    {
        var response = await _acme.PostAsJsonAsync("/payments", new { amount = 10, currency = "TRY", cardToken = "tok_visa" });

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }

    [Fact]
    public async Task The_list_shows_the_merchants_own_payments_newest_first()
    {
        var merchant = stack.Merchant(GlobexKey);
        var older = await Read(await Submit(merchant, 11m));
        var newer = await Read(await Submit(merchant, 12m));

        var list = (await merchant.GetFromJsonAsync<List<PaymentResponse>>("/payments?limit=2", Json))!;

        Assert.Equal([newer.Id, older.Id], list.Select(p => p.Id));
    }

    [Fact]
    public async Task The_summary_needs_the_admin_key()
    {
        Assert.Equal(HttpStatusCode.Unauthorized, (await _acme.GetAsync("/admin/summary")).StatusCode);

        var summary = await stack.Merchant(AdminKey).GetFromJsonAsync<JsonElement>("/admin/summary");

        Assert.True(summary.GetProperty("payments").GetInt32() >= 0);
    }
}

public record PaymentResponse(Guid Id, string Status, decimal Amount, string Currency, string? FailureReason, DateTime SubmittedAt, DateTime? CompletedAt, int Redrives);
