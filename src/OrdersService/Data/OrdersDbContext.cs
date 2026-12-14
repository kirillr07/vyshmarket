using Microsoft.EntityFrameworkCore;
using VyshMarket.OrdersService.Models;

namespace VyshMarket.OrdersService.Data;

public sealed class OrdersDbContext(DbContextOptions<OrdersDbContext> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Order>(entity =>
        {
            entity.ToTable("orders", t =>
                t.HasCheckConstraint("CK_orders_amount_positive", "\"Amount\" > 0"));

            entity.HasKey(o => o.Id);

            entity.Property(o => o.UserId)
                .IsRequired()
                .HasMaxLength(128);

            entity.HasIndex(o => o.UserId);

            entity.Property(o => o.Amount)
                .HasPrecision(18, 2);

            entity.Property(o => o.Description)
                .IsRequired()
                .HasMaxLength(500);

            entity.Property(o => o.Status)
                .IsRequired()
                .HasMaxLength(32)
                .HasConversion(
                    status => status.ToString().ToUpperInvariant(),
                    value => Enum.Parse<OrderStatus>(value, true));

            entity.Property(o => o.CreatedAt)
                .IsRequired();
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
