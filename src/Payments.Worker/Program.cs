using Microsoft.EntityFrameworkCore;
using Payments;
using Payments.Persistence;

// The worker has no API of its own. It is a web host only so that Kubernetes can probe it
// and Prometheus can scrape it; the work is done by MassTransit's and Quartz's hosted services.
var builder = WebApplication.CreateBuilder(args);
builder.Services.AddPaymentsCore(builder.Configuration, "payment-worker");

// `dotnet Payments.Worker.dll --migrate` applies the EF Core migrations and exits:
// a one-shot compose service locally, a Job on Kubernetes.
if (args.Contains("--migrate"))
{
    await using var migrator = builder.Build();
    await using var scope = migrator.Services.CreateAsyncScope();
    await scope.ServiceProvider.GetRequiredService<PaymentsDbContext>().Database.MigrateAsync();
    return;
}

builder.Services.AddOrchestration(builder.Configuration);
builder.Host.ConfigureHostOptions(o => o.ShutdownTimeout = TimeSpan.FromSeconds(25));

var app = builder.Build();
app.MapHealthChecks("/healthz", new() { Predicate = _ => false });
app.MapHealthChecks("/readyz", new() { Predicate = c => c.Tags.Contains("ready") });
app.MapPrometheusScrapingEndpoint("/metrics");
await app.RunAsync();
