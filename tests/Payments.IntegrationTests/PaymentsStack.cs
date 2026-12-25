using System.Net.Http.Json;
using System.Text.Json;
using Bank.Simulator;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Payments.Api;
using Payments.Bank;
using Payments.Persistence;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;

namespace Payments.IntegrationTests;

/// <summary>
/// The whole system for the test run: a real PostgreSQL and RabbitMQ (Testcontainers), and in this
/// process the API, one worker, and the bank simulator. The worker calls the bank through the
/// simulator's in-memory test server, with the real Polly pipeline in between.
/// </summary>
public sealed class PaymentsStack : IAsyncLifetime
{
    public const string AcmeKey = "test-key-acme", GlobexKey = "test-key-globex", AdminKey = "test-key-admin";
    public static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:16-alpine").Build();
    private readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4-management-alpine").Build();
    private WebApplicationFactory<ApiMarker> _api = null!;
    private WebApplicationFactory<BankMarker> _bank = null!;
    private IHost _worker = null!;

    public HttpClient Bank { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        await Task.WhenAll(_postgres.StartAsync(), _rabbit.StartAsync());
        var amqp = new Uri(_rabbit.GetConnectionString());
        var credentials = amqp.UserInfo.Split(':');
        var settings = new Dictionary<string, string?>
        {
            ["ConnectionStrings:Payments"] = _postgres.GetConnectionString() + ";Maximum Pool Size=100",
            ["RabbitMq:Host"] = amqp.Host,
            ["RabbitMq:Port"] = amqp.Port.ToString(),
            ["RabbitMq:Username"] = credentials[0],
            ["RabbitMq:Password"] = credentials[1],
            [$"Merchants:Keys:{AcmeKey}"] = "acme",
            [$"Merchants:Keys:{GlobexKey}"] = "globex",
            ["Merchants:AdminKey"] = AdminKey,
            // Short times, so an outage test takes seconds.
            ["Orchestration:StuckAfter"] = "00:00:02",
            ["Orchestration:RedriveInterval"] = "00:00:00.500",
            ["Bank:BaseUrl"] = "http://bank.test",
            ["Bank:AttemptTimeout"] = "00:00:00.500",
            ["Bank:BreakDuration"] = "00:00:01",
        };
        // The API's Program reads its configuration before a test host could override it, so use the environment.
        foreach (var (key, value) in settings)
            Environment.SetEnvironmentVariable(key.Replace(":", "__"), value);

        _bank = new WebApplicationFactory<BankMarker>();
        Bank = _bank.CreateClient();

        _api = new WebApplicationFactory<ApiMarker>();
        await using (var scope = _api.Services.CreateAsyncScope())
            await scope.ServiceProvider.GetRequiredService<PaymentsDbContext>().Database.MigrateAsync();

        var worker = Host.CreateApplicationBuilder();
        worker.Configuration.AddInMemoryCollection(settings);
        worker.Services.AddPaymentsCore(worker.Configuration, "payment-worker-tests");
        worker.Services.AddOrchestration(worker.Configuration);
        worker.Services.AddHttpClient<IBankClient, BankClient>().ConfigurePrimaryHttpMessageHandler(() => _bank.Server.CreateHandler());
        _worker = worker.Build();
        await _worker.StartAsync();
    }

    public async Task DisposeAsync()
    {
        await _worker.StopAsync();
        _worker.Dispose();
        await _api.DisposeAsync();
        await _bank.DisposeAsync();
        await Task.WhenAll(_postgres.DisposeAsync().AsTask(), _rabbit.DisposeAsync().AsTask());
    }

    public HttpClient Merchant(string? apiKey = AcmeKey)
    {
        var client = _api.CreateClient();
        if (apiKey is not null)
            client.DefaultRequestHeaders.Add("X-Api-Key", apiKey);
        return client;
    }

    public static async Task<HttpResponseMessage> Submit(HttpClient client, decimal amount, string cardToken = "tok_visa", string? key = null, string currency = "TRY")
    {
        var request = new HttpRequestMessage(HttpMethod.Post, "/payments") { Content = JsonContent.Create(new { amount, currency, cardToken }) };
        request.Headers.Add("Idempotency-Key", key ?? Guid.NewGuid().ToString());
        return await client.SendAsync(request);
    }

    public static async Task<PaymentResponse> Read(HttpResponseMessage response) =>
        (await response.Content.ReadFromJsonAsync<PaymentResponse>(Json))!;

    /// <summary>Polls GET /payments/{id} until the payment is in a final state.</summary>
    public static async Task<PaymentResponse> Finished(HttpClient client, Guid id, int timeoutSeconds = 30)
    {
        var deadline = DateTime.UtcNow.AddSeconds(timeoutSeconds);
        PaymentResponse? payment = null;
        while (DateTime.UtcNow < deadline)
        {
            payment = await client.GetFromJsonAsync<PaymentResponse>($"/payments/{id}", Json);
            if (payment!.Status is "Completed" or "Declined" or "Failed")
                return payment;
            await Task.Delay(50);
        }
        throw new TimeoutException($"Payment {id} is still {payment?.Status} after {timeoutSeconds} s.");
    }

    /// <summary>Runs a scalar SQL query against the test database.</summary>
    public async Task<long> Count(FormattableString sql)
    {
        await using var scope = _api.Services.CreateAsyncScope();
        return await scope.ServiceProvider.GetRequiredService<PaymentsDbContext>().Database.SqlQuery<long>(sql).SingleAsync();
    }

    public async Task<BankLedgerView> Ledger() => (await Bank.GetFromJsonAsync<BankLedgerView>("/admin/ledger", Json))!;

    public async Task SetFaults(object faults) => (await Bank.PostAsJsonAsync("/admin/faults", faults)).EnsureSuccessStatusCode();
}

public record BankAuthorization(string Id, string Reference, decimal Amount, string Status);

public record BankCapture(string Id, string AuthorizationId, string Reference, decimal Amount);

public record BankLedgerView(long Requests, long DuplicateRequests, long Refused, long LostResponses, List<BankAuthorization> Authorizations, List<BankCapture> Captures)
{
    public List<BankCapture> CapturesFor(Guid paymentId) => Captures.Where(c => c.Reference == paymentId.ToString("N")).ToList();

    public List<BankAuthorization> AuthorizationsFor(Guid paymentId) => Authorizations.Where(a => a.Reference == paymentId.ToString("N")).ToList();
}

[CollectionDefinition(Name)]
public sealed class StackCollection : ICollectionFixture<PaymentsStack>
{
    public const string Name = "payments stack";
}
