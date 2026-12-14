namespace VyshMarket.PaymentsService.Models;
public sealed class Account
{
    public Guid Id { get; set; }
    public required string UserId { get; set; }
    public decimal Balance { get; set; }
    public DateTimeOffset CreatedAt { get; set; }
}
