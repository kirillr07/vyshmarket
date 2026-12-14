using Microsoft.EntityFrameworkCore;
using VyshMarket.PaymentsService.Models;

namespace VyshMarket.PaymentsService.Data;

public sealed class PaymentsDbContext(DbContextOptions<PaymentsDbContext> options) : DbContext(options)
{
    public DbSet<Account> Accounts => Set<Account>();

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
    }
}
