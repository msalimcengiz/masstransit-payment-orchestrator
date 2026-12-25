using Payments;
using Payments.Api;
using Scalar.AspNetCore;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddPaymentsCore(builder.Configuration, "payment-api");
builder.Services.AddApiMessaging(builder.Configuration);
builder.Services.Configure<MerchantOptions>(builder.Configuration.GetSection("Merchants"));
builder.Services.AddProblemDetails();
builder.Services.AddOpenApi();

var app = builder.Build();
app.UseExceptionHandler();
app.MapOpenApi();
app.MapScalarApiReference();
app.MapHealthChecks("/healthz", new() { Predicate = _ => false });
// Ready means "can store a payment": the database only. MassTransit registers a health check for the
// broker too, but the API must keep taking payments while RabbitMQ is down; that is what the outbox is for.
app.MapHealthChecks("/readyz", new() { Predicate = c => c.Name == "postgres" });
app.MapPrometheusScrapingEndpoint("/metrics");
app.MapPayments();
await app.RunAsync();

namespace Payments.Api
{
    /// <summary>Lets the integration tests point WebApplicationFactory at this assembly.</summary>
    public sealed class ApiMarker;
}
