namespace VyshMarket.OrdersService.Models;

public sealed class Order
{
    public Guid Id { get; set; }
    public required string UserId { get; set; }
    public decimal Amount { get; set; }
    public string Description { get; set; } = string.Empty;
    public OrderStatus Status { get; set; }
    public DateTimeOffset CreatedAt { get; set; }
}
