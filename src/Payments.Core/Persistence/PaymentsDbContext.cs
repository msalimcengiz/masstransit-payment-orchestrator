using MassTransit;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace Payments.Persistence;

public class PaymentsDbContext(DbContextOptions<PaymentsDbContext> options) : DbContext(options)
{
    public DbSet<Payment> Payments => Set<Payment>();
    public DbSet<PaymentState> PaymentStates => Set<PaymentState>();

    protected override void OnModelCreating(ModelBuilder model)
    {
        model.Entity<Payment>(e =>
        {
            e.ToTable("Payments");
            e.HasKey(p => p.Id);
            e.Property(p => p.MerchantId).HasMaxLength(64);
            e.Property(p => p.IdempotencyKey).HasMaxLength(100);
            e.Property(p => p.Amount).HasPrecision(18, 2);
            e.Property(p => p.Currency).HasMaxLength(3).IsFixedLength();
            e.Property(p => p.CardToken).HasMaxLength(64);
            // The rule behind "a retried request never creates a second payment".
            e.HasIndex(p => new { p.MerchantId, p.IdempotencyKey }).IsUnique();
            e.HasIndex(p => new { p.MerchantId, p.CreatedAt });
        });

        model.Entity<PaymentState>(e =>
        {
            e.ToTable("PaymentStates");
            e.HasKey(s => s.CorrelationId);
            e.Property(s => s.CurrentState).HasMaxLength(32);
            e.Property(s => s.MerchantId).HasMaxLength(64);
            e.Property(s => s.Amount).HasPrecision(18, 2);
            e.Property(s => s.Currency).HasMaxLength(3).IsFixedLength();
            e.Property(s => s.CardToken).HasMaxLength(64);
            e.Property(s => s.AuthorizationId).HasMaxLength(64);
            e.Property(s => s.CaptureId).HasMaxLength(64);
            e.Property(s => s.FailureReason).HasMaxLength(200);
            // The Quartz job's query: unfinished payments, oldest first.
            e.HasIndex(s => new { s.CurrentState, s.UpdatedAt });
        });

        // MassTransit's transactional outbox and inbox tables.
        model.AddInboxStateEntity();
        model.AddOutboxMessageEntity();
        model.AddOutboxStateEntity();
    }
}

/// <summary>Used only by `dotnet ef migrations add`.</summary>
public class DesignTimeFactory : IDesignTimeDbContextFactory<PaymentsDbContext>
{
    public PaymentsDbContext CreateDbContext(string[] args) =>
        new(new DbContextOptionsBuilder<PaymentsDbContext>().UseNpgsql("Host=localhost;Database=design").Options);
}
