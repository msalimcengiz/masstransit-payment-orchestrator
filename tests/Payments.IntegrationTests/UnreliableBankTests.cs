using System.Net.Http.Json;
using static Payments.IntegrationTests.PaymentsStack;

namespace Payments.IntegrationTests;

/// <summary>The bank misbehaves; every payment must still end in the right state, charged at most once.</summary>
[Collection(StackCollection.Name)]
public sealed class UnreliableBankTests(PaymentsStack stack)
{
    private readonly HttpClient _acme = stack.Merchant();

    [Fact]
    public async Task A_bank_that_fails_and_loses_answers_still_charges_every_payment_exactly_once()
    {
        var before = await stack.Ledger();
        await stack.SetFaults(new { errorRate = 0.3, lostResponseRate = 0.2 });
        try
        {
            var accepted = await Task.WhenAll(Enumerable.Range(0, 40).Select(async i => await Read(await Submit(_acme, 10 + i))));
            var payments = await Task.WhenAll(accepted.Select(p => Finished(_acme, p.Id, timeoutSeconds: 90)));

            Assert.All(payments, p => Assert.Equal("Completed", p.Status));
            var ledger = await stack.Ledger();
            Assert.All(payments, p =>
            {
                Assert.Equal(p.Amount, Assert.Single(ledger.CapturesFor(p.Id)).Amount);
                Assert.Single(ledger.AuthorizationsFor(p.Id));
            });
            // The faults really happened, and the repeats they caused reached the bank with the same key.
            Assert.True(ledger.LostResponses > before.LostResponses);
            Assert.True(ledger.Refused > before.Refused);
            Assert.True(ledger.DuplicateRequests > before.DuplicateRequests);
        }
        finally
        {
            await stack.SetFaults(new { });
        }
    }

    [Fact]
    public async Task Slow_answers_are_abandoned_and_asked_for_again()
    {
        var before = await stack.Ledger();
        // Half the requests take 1.2 s; one attempt may take 0.5 s. The bank finishes them anyway.
        await stack.SetFaults(new { slowRate = 0.5, slowMs = 1200 });
        try
        {
            var accepted = await Task.WhenAll(Enumerable.Range(0, 10).Select(async i => await Read(await Submit(_acme, 20 + i))));
            var payments = await Task.WhenAll(accepted.Select(p => Finished(_acme, p.Id, timeoutSeconds: 90)));

            Assert.All(payments, p => Assert.Equal("Completed", p.Status));
            var ledger = await stack.Ledger();
            Assert.All(payments, p => Assert.Single(ledger.CapturesFor(p.Id)));
            Assert.True(ledger.DuplicateRequests > before.DuplicateRequests);
        }
        finally
        {
            await stack.SetFaults(new { });
        }
    }

    [Fact]
    public async Task Payments_submitted_while_the_bank_is_down_finish_after_it_comes_back()
    {
        await stack.SetFaults(new { down = true });
        PaymentResponse[] accepted;
        try
        {
            accepted = await Task.WhenAll(Enumerable.Range(0, 5).Select(async i => await Read(await Submit(_acme, 30 + i))));
            // Longer than Polly's and MassTransit's retries together: the commands end up in the error queue.
            await Task.Delay(TimeSpan.FromSeconds(6));
            foreach (var p in accepted)
                Assert.Equal("Authorizing", (await _acme.GetFromJsonAsync<PaymentResponse>($"/payments/{p.Id}", Json))!.Status);
            Assert.DoesNotContain((await stack.Ledger()).Authorizations, a => accepted.Any(p => p.Id.ToString("N") == a.Reference));
        }
        finally
        {
            await stack.SetFaults(new { });
        }

        var payments = await Task.WhenAll(accepted.Select(p => Finished(_acme, p.Id, timeoutSeconds: 60)));

        Assert.All(payments, p => Assert.Equal("Completed", p.Status));
        Assert.All(payments, p => Assert.True(p.Redrives > 0, "Only the re-drive job could have moved this payment."));
        var ledger = await stack.Ledger();
        Assert.All(payments, p => Assert.Single(ledger.CapturesFor(p.Id)));
    }
}
