namespace VyshMarket.OrdersService.Contracts;

public sealed record CreateOrderRequest(
    string UserId,
    decimal Amount,
    string? Description);

public sealed record OrderResponse(
    Guid Id,
    string UserId,
    decimal Amount,
    string Description,
    string Status,
    DateTimeOffset CreatedAt);
