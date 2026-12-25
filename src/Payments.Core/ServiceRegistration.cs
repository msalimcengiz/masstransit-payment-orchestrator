using System.Data;
using MassTransit;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Http.Resilience;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using Payments.Bank;
using Payments.Orchestration;
using Payments.Persistence;
using Polly;
using Polly.CircuitBreaker;
using Quartz;

namespace Payments;

public static class ServiceRegistration
{
    /// <summary>
    /// MassTransit's default here is REPEATABLE READ. Under it, a transaction that waited for a row lock
    /// (SELECT ... FOR UPDATE on an outbox or saga row) fails with "could not serialize access" when the
    /// row changed meanwhile, and the outbox delivery service backs off for at least 3 s on every such
    /// failure. The row lock already gives the mutual exclusion; READ COMMITTED lets the waiter simply
    /// continue with the current row. (Measured: see "Bugs the tests caught" in the README.)
    /// </summary>
    private const IsolationLevel OutboxIsolation = IsolationLevel.ReadCommitted;

    /// <summary>The saga's queue: "PaymentState" through the kebab-case formatter.</summary>
    public const string SagaQueue = "payment-state";

    /// <summary>Database, metrics and health checks. Used by the API and the worker.</summary>
    public static IServiceCollection AddPaymentsCore(this IServiceCollection services, IConfiguration config, string serviceName)
    {
        services.AddDbContext<PaymentsDbContext>(o => o.UseNpgsql(config.GetConnectionString("Payments")));
        services.AddSingleton(TimeProvider.System);
        services.AddSingleton<PaymentMetrics>();
        services.AddHealthChecks().AddDbContextCheck<PaymentsDbContext>("postgres", tags: ["ready"]);
        services.AddOpenTelemetry()
            .ConfigureResource(r => r.AddService(serviceName))
            .WithMetrics(m => m.AddAspNetCoreInstrumentation().AddMeter(PaymentMetrics.MeterName).AddMeter("MassTransit").AddPrometheusExporter());
        return services;
    }

    /// <summary>
    /// The API only publishes. With the bus outbox, Publish writes a row into the OutboxMessage table
    /// through the request's DbContext, so the payment and its message commit together or not at all.
    /// A background service in the API then delivers the rows to RabbitMQ.
    /// </summary>
    public static IServiceCollection AddApiMessaging(this IServiceCollection services, IConfiguration config) =>
        services.AddMassTransit(x =>
        {
            x.AddEntityFrameworkOutbox<PaymentsDbContext>(o =>
            {
                o.UsePostgres();
                o.IsolationLevel = OutboxIsolation;
                o.UseBusOutbox();
                o.QueryDelay = TimeSpan.FromMilliseconds(100);
            });
            x.UsingRabbitMq((_, cfg) => cfg.ConnectTo(config));
        });

    /// <summary>The saga, the consumers that call the bank, and the Quartz job. Used by the worker.</summary>
    public static IServiceCollection AddOrchestration(this IServiceCollection services, IConfiguration config)
    {
        var orchestration = config.GetSection("Orchestration").Get<OrchestrationOptions>() ?? new();
        var bank = config.GetSection("Bank").Get<BankOptions>() ?? new();
        services.Configure<OrchestrationOptions>(config.GetSection("Orchestration"));
        services.AddBankClient(config);
        services.AddSingleton<RecentRedrives>();

        services.AddMassTransit(x =>
        {
            x.SetKebabCaseEndpointNameFormatter();
            x.AddEntityFrameworkOutbox<PaymentsDbContext>(o =>
            {
                o.UsePostgres();
                o.IsolationLevel = OutboxIsolation;
                o.DuplicateDetectionWindow = TimeSpan.FromMinutes(30);
            });

            x.AddConsumer<AuthorizePaymentConsumer>();
            x.AddConsumer<CapturePaymentConsumer>();
            x.AddConsumer<VoidAuthorizationConsumer>();
            x.AddSagaStateMachine<PaymentStateMachine, PaymentState>()
                .EntityFrameworkRepository(r =>
                {
                    // SELECT ... FOR UPDATE on the saga row: two messages for one payment are handled one after the other.
                    r.ConcurrencyMode = ConcurrencyMode.Pessimistic;
                    r.IsolationLevel = OutboxIsolation;
                    r.ExistingDbContext<PaymentsDbContext>();
                    r.UsePostgres();
                });

            x.AddConfigureEndpointsCallback((context, name, endpoint) =>
            {
                if (name != SagaQueue)
                {
                    // The circuit to the bank is open: retrying at once would fail at once, and moving every
                    // waiting command to the error queue would only hand the work to the re-drive job.
                    // Wait about as long as the circuit stays open and try again, three times. Meanwhile
                    // the worker's prefetch slots are taken, so the other commands simply stay in RabbitMQ.
                    endpoint.UseMessageRetry(r =>
                    {
                        r.Handle<BrokenCircuitException>();
                        r.Interval(3, bank.BreakDuration);
                    });
                }

                // Everything else: quick retries in memory; after the last one the message goes to <queue>_error.
                endpoint.UseMessageRetry(r =>
                {
                    r.Ignore<BrokenCircuitException>();
                    r.Intervals(100, 300, 800);
                });

                // Inbox + outbox, on the saga's queue only: the new saga state, the "message handled" marker
                // and the next command commit in one transaction, so a state change can never be stored
                // without its command, or the other way round.
                // The bank consumers do not get it. They store nothing; if one dies between the bank's
                // answer and the publish, the command is redelivered, the bank repeats its answer for the
                // same idempotency key, and the saga ignores an answer it has already seen. Wrapping them
                // in a database transaction would add several commits per payment and protect nothing.
                if (name == SagaQueue)
                    endpoint.UseEntityFrameworkOutbox<PaymentsDbContext>(context);

                // Replicated, durable queues; with one node this mainly means "survives a broker crash".
                if (endpoint is IRabbitMqReceiveEndpointConfigurator rabbit)
                    rabbit.SetQuorumQueue();
            });

            x.UsingRabbitMq((context, cfg) =>
            {
                cfg.ConnectTo(config);
                cfg.PrefetchCount = orchestration.PrefetchCount;
                cfg.ConfigureEndpoints(context);
            });
        });

        services.AddQuartz(q =>
        {
            q.AddJob<RedriveStuckPaymentsJob>(j => j.WithIdentity(RedriveStuckPaymentsJob.Key));
            q.AddTrigger(t => t.ForJob(RedriveStuckPaymentsJob.Key).WithIdentity("redrive-every-interval")
                .StartAt(DateTimeOffset.UtcNow.Add(orchestration.RedriveInterval))
                .WithSimpleSchedule(s => s.WithInterval(orchestration.RedriveInterval).RepeatForever()));
        });
        services.AddQuartzHostedService(o => o.WaitForJobsToComplete = true);
        return services;
    }

    /// <summary>
    /// HttpClient for the bank wrapped in a Polly pipeline. From the outside in:
    /// retry → circuit breaker → timeout per attempt. Retrying a POST is safe here only because
    /// every request carries an idempotency key.
    /// </summary>
    public static IHttpClientBuilder AddBankClient(this IServiceCollection services, IConfiguration config)
    {
        var bank = config.GetSection("Bank").Get<BankOptions>() ?? new();
        var builder = services.AddHttpClient<IBankClient, BankClient>(c =>
        {
            c.BaseAddress = new Uri(bank.BaseUrl.TrimEnd('/') + "/");
            c.Timeout = Timeout.InfiniteTimeSpan; // the pipeline below owns the timeouts
        });
        builder.AddResilienceHandler("bank", pipeline =>
        {
            pipeline.AddRetry(new HttpRetryStrategyOptions
            {
                MaxRetryAttempts = bank.Retries,
                Delay = TimeSpan.FromMilliseconds(100),
                BackoffType = DelayBackoffType.Exponential,
                UseJitter = true,
            });
            // Many calls failing means the bank is down, not this request: stop calling for a while
            // instead of queueing every payment behind a timeout.
            pipeline.AddCircuitBreaker(new HttpCircuitBreakerStrategyOptions
            {
                FailureRatio = bank.BreakerFailureRatio,
                MinimumThroughput = bank.BreakerMinimumCalls,
                SamplingDuration = bank.BreakerWindow,
                BreakDuration = bank.BreakDuration,
            });
            pipeline.AddTimeout(bank.AttemptTimeout);
        });
        return builder;
    }

    private static void ConnectTo(this IRabbitMqBusFactoryConfigurator cfg, IConfiguration config)
    {
        var rabbit = config.GetSection("RabbitMq").Get<RabbitMqOptions>() ?? new();
        cfg.Host(rabbit.Host, rabbit.Port, "/", h =>
        {
            h.Username(rabbit.Username);
            h.Password(rabbit.Password);
        });
    }
}
