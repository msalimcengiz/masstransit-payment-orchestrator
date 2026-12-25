using System.Net;
using System.Net.Http.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Payments.Bank;
using Polly.CircuitBreaker;
using Polly.Timeout;

namespace Payments.UnitTests;

/// <summary>The real HttpClient and Polly pipeline against a scripted bank.</summary>
public sealed class BankClientTests
{
    private static readonly Guid PaymentId = Guid.Parse("11111111-2222-3333-4444-555555555555");

    /// <summary>Answers each request from a script; remembers the idempotency keys it was sent.</summary>
    private sealed class ScriptedBank(Func<int, CancellationToken, Task<HttpResponseMessage>> script) : HttpMessageHandler
    {
        public List<string> Keys { get; } = [];

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            lock (Keys)
                Keys.Add(request.Headers.GetValues("Idempotency-Key").Single());
            return script(Keys.Count, ct);
        }
    }

    private static HttpResponseMessage Ok(object body) => new(HttpStatusCode.OK) { Content = JsonContent.Create(body) };

    private static HttpResponseMessage Unavailable() => new(HttpStatusCode.ServiceUnavailable);

    private static (IBankClient Client, ScriptedBank Bank) Create(
        Func<int, CancellationToken, Task<HttpResponseMessage>> script, int breakerMinimumCalls = 100)
    {
        var bank = new ScriptedBank(script);
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Bank:BaseUrl"] = "http://bank.test",
            ["Bank:AttemptTimeout"] = "00:00:00.200",
            ["Bank:Retries"] = "2",
            ["Bank:BreakerMinimumCalls"] = breakerMinimumCalls.ToString(),
            ["Bank:BreakDuration"] = "00:00:30",
        }).Build();
        var services = new ServiceCollection();
        services.AddBankClient(config).ConfigurePrimaryHttpMessageHandler(() => bank);
        return (services.BuildServiceProvider().GetRequiredService<IBankClient>(), bank);
    }

    private static Task<AuthorizationResult> Authorize(IBankClient client) =>
        client.AuthorizeAsync(PaymentId, 100m, "TRY", "tok_visa", CancellationToken.None);

    [Fact]
    public async Task An_authorization_is_mapped_from_the_banks_answer()
    {
        var (client, bank) = Create((_, _) => Task.FromResult(Ok(new { id = "auth_7", status = "authorized" })));

        var result = await Authorize(client);

        Assert.Equal(new AuthorizationResult(true, "auth_7", null), result);
        Assert.Equal(["auth-11111111222233334444555555555555"], bank.Keys);
    }

    [Fact]
    public async Task A_decline_is_an_answer_not_an_error()
    {
        var (client, bank) = Create((_, _) => Task.FromResult(Ok(new { status = "declined", reason = "insufficient_funds" })));

        var result = await Authorize(client);

        Assert.Equal(new AuthorizationResult(false, null, "insufficient_funds"), result);
        Assert.Single(bank.Keys); // a decline is final: no retry
    }

    [Fact]
    public async Task A_rejected_capture_is_mapped()
    {
        var (client, bank) = Create((_, _) => Task.FromResult(Ok(new { status = "rejected", reason = "capture_refused_by_issuer" })));

        var result = await client.CaptureAsync(PaymentId, "auth_7", 100m, "TRY", CancellationToken.None);

        Assert.Equal(new CaptureResult(false, null, "capture_refused_by_issuer"), result);
        Assert.Equal(["capture-11111111222233334444555555555555"], bank.Keys);
    }

    [Fact]
    public async Task A_503_is_retried_with_the_same_idempotency_key()
    {
        var (client, bank) = Create((attempt, _) => Task.FromResult(attempt < 3 ? Unavailable() : Ok(new { id = "auth_7", status = "authorized" })));

        var result = await Authorize(client);

        Assert.True(result.Authorized);
        Assert.Equal(3, bank.Keys.Count);
        Assert.Single(bank.Keys.Distinct());
    }

    [Fact]
    public async Task An_attempt_that_takes_too_long_is_abandoned_and_retried()
    {
        var (client, bank) = Create(async (attempt, ct) =>
        {
            if (attempt == 1)
                await Task.Delay(TimeSpan.FromSeconds(30), ct); // cancelled by the 200 ms attempt timeout
            return Ok(new { id = "auth_7", status = "authorized" });
        });

        var result = await Authorize(client);

        Assert.True(result.Authorized);
        Assert.Equal(2, bank.Keys.Count);
    }

    [Fact]
    public async Task When_every_attempt_fails_the_caller_gets_an_exception()
    {
        var (client, bank) = Create((_, _) => Task.FromResult(Unavailable()));

        await Assert.ThrowsAsync<HttpRequestException>(() => Authorize(client));

        Assert.Equal(3, bank.Keys.Count); // the first attempt and two retries
    }

    [Fact]
    public async Task When_every_attempt_times_out_the_caller_gets_an_exception()
    {
        var (client, _) = Create(async (_, ct) =>
        {
            await Task.Delay(TimeSpan.FromSeconds(30), ct);
            return Unavailable();
        });

        await Assert.ThrowsAsync<TimeoutRejectedException>(() => Authorize(client));
    }

    [Fact]
    public async Task After_enough_failures_the_circuit_opens_and_the_bank_is_no_longer_called()
    {
        var (client, bank) = Create((_, _) => Task.FromResult(Unavailable()), breakerMinimumCalls: 6);

        // Two calls of three attempts each: six failures, the minimum the breaker needs to judge.
        await Assert.ThrowsAsync<HttpRequestException>(() => Authorize(client));
        await Assert.ThrowsAnyAsync<Exception>(() => Authorize(client));
        var callsWhenOpened = bank.Keys.Count;

        await Assert.ThrowsAsync<BrokenCircuitException>(() => Authorize(client));
        await Assert.ThrowsAsync<BrokenCircuitException>(() => Authorize(client));

        Assert.Equal(6, callsWhenOpened);
        Assert.Equal(callsWhenOpened, bank.Keys.Count);
    }
}
