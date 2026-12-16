using Microsoft.EntityFrameworkCore;
using VyshMarket.PaymentsService.Models;

namespace VyshMarket.PaymentsService.Data;

public sealed class PaymentsDbContext(DbContextOptions<PaymentsDbContext> options) : DbContext(options)
{
    public DbSet<Account> Accounts => Set<Account>();
    public DbSet<InboxMessage> InboxMessages => Set<InboxMessage>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Account>(entity =>
        {
            entity.ToTable("accounts", t =>
                t.HasCheckConstraint("CK_accounts_balance_non_negative", "\"Balance\" >= 0"));

            entity.HasKey(a => a.Id);

            entity.Property(a => a.UserId)
                .IsRequired()
                .HasMaxLength(128);

            entity.HasIndex(a => a.UserId)
                .IsUnique();

            entity.Property(a => a.Balance)
                .HasPrecision(18, 2);

            entity.Property(a => a.CreatedAt)
                .IsRequired();
        });

        modelBuilder.Entity<InboxMessage>(entity =>
        {
            entity.ToTable("inbox_messages");

            entity.HasKey(m => m.Id);

            entity.HasIndex(m => m.OrderId)
                .IsUnique();

            entity.Property(m => m.Payload)
                .IsRequired();

            entity.Property(m => m.ReceivedAt)
                .IsRequired();

            entity.HasIndex(m => m.ProcessedAt);
        });

        modelBuilder.Entity<OutboxMessage>(entity =>
        {
            entity.ToTable("outbox_messages");

            entity.HasKey(m => m.Id);

            entity.Property(m => m.Topic)
                .IsRequired()
                .HasMaxLength(128);

            entity.Property(m => m.Key)
                .IsRequired()
                .HasMaxLength(128);

            entity.Property(m => m.Payload)
                .IsRequired();

            entity.Property(m => m.CreatedAt)
                .IsRequired();

            entity.HasIndex(m => m.ProcessedAt);
        });
    }
}
