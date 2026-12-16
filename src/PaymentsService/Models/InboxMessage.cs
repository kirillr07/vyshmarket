namespace VyshMarket.PaymentsService.Models;

public sealed class InboxMessage
{
    public Guid Id { get; set; }
    public Guid OrderId { get; set; }
    public required string Payload { get; set; }
    public DateTimeOffset ReceivedAt { get; set; }
    public DateTimeOffset? ProcessedAt { get; set; }
}
