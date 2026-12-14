namespace VyshMarket.Contracts.Events;

public sealed record OrderPaymentResultEvent(
    Guid MessageId,
    Guid OrderId,
    bool IsSuccess,
    string? FailureReason,
    DateTimeOffset ProcessedAt);
