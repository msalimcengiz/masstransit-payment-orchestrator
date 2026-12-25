namespace Payments.Orchestration;

public class OrchestrationOptions
{
    /// <summary>A payment that has not moved for this long is pushed again.</summary>
    public TimeSpan StuckAfter { get; set; } = TimeSpan.FromSeconds(10);
    public TimeSpan RedriveInterval { get; set; } = TimeSpan.FromSeconds(2);

    public const int MaxBackoffSteps = 3;

    /// <summary>
    /// How long a payment that was already pushed <paramref name="redrives"/> times is left alone:
    /// StuckAfter, doubled for every earlier push, up to 8×. Without this, a payment that is only
    /// waiting in a long queue would be pushed again and again, and every push adds to that queue.
    /// </summary>
    public TimeSpan QuietPeriod(int redrives) => StuckAfter * (1 << Math.Clamp(redrives, 0, MaxBackoffSteps));
    public int RedriveBatch { get; set; } = 500;
    /// <summary>Messages a worker instance handles at the same time, per queue.</summary>
    public ushort PrefetchCount { get; set; } = 32;
}

public class BankOptions
{
    public string BaseUrl { get; set; } = "http://localhost:8099";
    /// <summary>One HTTP attempt may take this long.</summary>
    public TimeSpan AttemptTimeout { get; set; } = TimeSpan.FromSeconds(1.5);
    public int Retries { get; set; } = 2;
    /// <summary>Open the circuit when this share of calls failed within <see cref="BreakerWindow"/>.</summary>
    public double BreakerFailureRatio { get; set; } = 0.5;
    public int BreakerMinimumCalls { get; set; } = 20;
    public TimeSpan BreakerWindow { get; set; } = TimeSpan.FromSeconds(10);
    public TimeSpan BreakDuration { get; set; } = TimeSpan.FromSeconds(5);
}

public class RabbitMqOptions
{
    public string Host { get; set; } = "localhost";
    public ushort Port { get; set; } = 5672;
    public string Username { get; set; } = "guest";
    public string Password { get; set; } = "guest";
}
