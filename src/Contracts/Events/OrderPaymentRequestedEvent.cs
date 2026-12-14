namespace VyshMarket.Contracts.Events;

public sealed record OrderPaymentRequestedEvent(
    Guid MessageId,
    Guid OrderId,
    string UserId,
    decimal Amount,
    DateTimeOffset CreatedAt);
