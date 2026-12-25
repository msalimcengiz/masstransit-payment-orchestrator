using MassTransit;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Payments.Contracts;
using Payments.Persistence;
using Quartz;

namespace Payments.Orchestration;

/// <summary>
/// Quartz job: finds payments that have not moved for a while and pushes them again.
///
/// A payment stops moving when a command ended up in an _error queue (the bank was down for longer
/// than the retries lasted) or when the saga could not store its state (the database was down).
/// Nothing is decided here. The job only publishes a message; the saga re-sends the command for
/// its current step, and the bank's idempotent answer says what really happened.
/// </summary>
[DisallowConcurrentExecution]
public class RedriveStuckPaymentsJob(
    PaymentsDbContext db, IBus bus, RecentRedrives recent, TimeProvider time, IOptions<OrchestrationOptions> options, ILogger<RedriveStuckPaymentsJob> log) : IJob
{
    public static readonly JobKey Key = new("redrive-stuck-payments");

    public async Task Execute(IJobExecutionContext context)
    {
        var ct = context.CancellationToken;
        var o = options.Value;
        var now = time.GetUtcNow().UtcDateTime;
        var cutoff = now - o.StuckAfter;
        // One cutoff per number of earlier pushes: 1×, 2×, 4×, 8× StuckAfter (see QuietPeriod).
        var cutoffs = Enumerable.Range(0, OrchestrationOptions.MaxBackoffSteps + 1).Select(n => now - o.QuietPeriod(n)).ToArray();
        DateTime c0 = cutoffs[0], c1 = cutoffs[1], c2 = cutoffs[2], c3 = cutoffs[3];
        try
        {
            var unfinished = PaymentStateMachine.UnfinishedStates;
            var stuck = await db.PaymentStates.AsNoTracking()
                .Where(s => unfinished.Contains(s.CurrentState) && (
                    (s.Redrives == 0 && s.UpdatedAt < c0) || (s.Redrives == 1 && s.UpdatedAt < c1) ||
                    (s.Redrives == 2 && s.UpdatedAt < c2) || (s.Redrives >= 3 && s.UpdatedAt < c3)))
                .OrderBy(s => s.UpdatedAt).Select(s => s.CorrelationId).Take(o.RedriveBatch).ToListAsync(ct);
            foreach (var id in stuck)
                await bus.Publish(new PaymentStuck(id), ct);

            // Stored by the API, but the saga never started: its first message went to the error queue.
            // There is no saga row to count pushes on, so this worker remembers what it pushed recently.
            var neverStarted = (await db.Payments.AsNoTracking()
                    .Where(p => p.CreatedAt < cutoff && !db.PaymentStates.Any(s => s.CorrelationId == p.Id))
                    .OrderBy(p => p.CreatedAt).Take(o.RedriveBatch).ToListAsync(ct))
                .Where(p => recent.TryClaim(p.Id, now, o.QuietPeriod(2))).ToList();
            foreach (var p in neverStarted)
                await bus.Publish(new PaymentSubmitted(p.Id, p.MerchantId, p.Amount, p.Currency, p.CardToken, p.CreatedAt), ct);

            if (stuck.Count + neverStarted.Count > 0)
                log.LogInformation("Re-drove {Stuck} stuck and {NeverStarted} never-started payments", stuck.Count, neverStarted.Count);
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            // Database or broker down: the next run tries again.
            log.LogWarning("Re-drive run failed: {Error}", e.Message);
        }
    }
}

/// <summary>Which never-started payments this worker pushed lately, so a slow queue is not fed the same message every run.</summary>
public sealed class RecentRedrives
{
    private readonly Dictionary<Guid, DateTime> _pushedAt = new();

    public bool TryClaim(Guid paymentId, DateTime now, TimeSpan quietPeriod)
    {
        lock (_pushedAt)
        {
            if (_pushedAt.Count > 50_000)
                foreach (var old in _pushedAt.Where(e => e.Value < now - quietPeriod).Select(e => e.Key).ToList())
                    _pushedAt.Remove(old);
            if (_pushedAt.TryGetValue(paymentId, out var last) && last > now - quietPeriod)
                return false;
            _pushedAt[paymentId] = now;
            return true;
        }
    }
}
